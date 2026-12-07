import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { processOneJob } from "../../../apps/worker/src/worker.js";
import { createJob } from "../src/jobs.js";
import { claimJob, finishJob, recoverExpiredJob, renewLease } from "../src/worker.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL required");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await pool.query(await readFile(new URL("../migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
  await pool.query(await readFile(new URL("../migrations/004_manual_retry.sql", import.meta.url), "utf8"));
});
after(async () => {
  await pool.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

test("heartbeats keep a long job running beyond its initial lease", { timeout: 10000 }, async () => {
  const job = await createJob(pool, { jobType: "demo.sleep", payload: { durationMs: 2200 } });
  const processing = processOneJob(pool, "heartbeat-worker", { leaseMs: 1000, heartbeatMs: 100 });
  try {
    const deadline = Date.now() + 2000;
    let initial: Date | undefined;
    while (Date.now() < deadline) {
      const result = await pool.query("SELECT status, lease_expires_at FROM jobs WHERE id = $1", [job.id]);
      if (result.rows[0].status === "running") { initial = result.rows[0].lease_expires_at; break; }
      await delay(10);
    }
    assert.ok(initial);
    await delay(1300);
    const current = await pool.query("SELECT status, lease_expires_at FROM jobs WHERE id = $1", [job.id]);
    assert.equal(current.rows[0].status, "running");
    assert.ok(current.rows[0].lease_expires_at.getTime() > initial.getTime());
    assert.equal(await recoverExpiredJob(pool, "test-recovery"), null);
  } finally { await processing; }
  const result = await pool.query("SELECT status, attempts_started, result FROM jobs WHERE id = $1", [job.id]);
  assert.deepEqual(result.rows[0], { status: "succeeded", attempts_started: 1, result: { durationMs: 2200 } });
});

test("a stale token or expired claim cannot renew", async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: { a: 1, b: 1 } });
  const claim = await claimJob(pool, "worker-a");
  assert.ok(claim);
  assert.equal(await renewLease(pool, { ...claim, token: randomUUID() }), false);
  assert.equal(await renewLease(pool, claim), true);
  await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  assert.equal(await renewLease(pool, claim), false);
  assert.equal(await recoverExpiredJob(pool, "test-recovery"), job.id);
  await pool.query("UPDATE jobs SET run_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  const next = await claimJob(pool, "worker-b");
  assert.ok(next);
  assert.equal(await renewLease(pool, claim), false);
  assert.equal(await finishJob(pool, next, { result: { sum: 2 } }), true);
});

test("renewal and completion check expiry after waiting for a lock", { timeout: 5000 }, async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: { a: 1, b: 1 } });
  const claim = await claimJob(pool, "worker-a");
  assert.ok(claim);
  const blocker = await pool.connect();
  try {
    await blocker.query("BEGIN");
    await blocker.query("SELECT id FROM jobs WHERE id = $1 FOR UPDATE", [job.id]);
    await blocker.query("UPDATE jobs SET lease_expires_at = clock_timestamp() + interval '200 milliseconds' WHERE id = $1", [job.id]);
    const renewal = renewLease(pool, claim);
    const completion = finishJob(pool, claim, { result: { sum: 2 } });
    await delay(350);
    await blocker.query("COMMIT");
    assert.equal(await renewal, false);
    assert.equal(await completion, false);
    const row = await pool.query("SELECT status, result FROM jobs WHERE id = $1", [job.id]);
    assert.deepEqual(row.rows[0], { status: "running", result: null });
  } finally { await blocker.query("ROLLBACK"); blocker.release(); }
});

test("lost lease cancels the sleep handler and does not save its result", { timeout: 5000 }, async () => {
  const job = await createJob(pool, { jobType: "demo.sleep", payload: { durationMs: 3000 } });
  const processing = processOneJob(pool, "heartbeat-worker", { leaseMs: 1000, heartbeatMs: 100 });
  // Attach a rejection handler immediately in case the worker loses its claim quickly.
  const outcome = processing.then(() => null, (error: unknown) => error);
  const deadline = Date.now() + 1500;
  while (true) {
    const row = await pool.query("SELECT status FROM jobs WHERE id = $1", [job.id]);
    if (row.rows[0].status === "running") break;
    if (Date.now() >= deadline) throw new Error("Worker did not start");
    await delay(10);
  }
  await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  const error = await outcome;
  assert.ok(error instanceof Error);
  assert.match(error.message, /Lease lost/);
  const row = await pool.query("SELECT status, result FROM jobs WHERE id = $1", [job.id]);
  assert.deepEqual(row.rows[0], { status: "running", result: null });
});
