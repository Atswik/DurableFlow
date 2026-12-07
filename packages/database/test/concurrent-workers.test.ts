import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { grantTestSchema } from "./role-fixture.js";
import { createJob } from "../src/jobs.js";
import { claimJob, finishJob, recoverExpiredJob } from "../src/worker.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is required for PostgreSQL integration tests");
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

test("three worker processes run six jobs without duplicate attempts", { timeout: 30000 }, async (t) => {
  const jobIds = await Promise.all(Array.from({ length: 6 }, async () => (
    await createJob(pool, { jobType: "demo.sleep", payload: { durationMs: 4000 } })
  ).id));
  const workers: ChildProcess[] = [];
  let observedConcurrentClaims = false;
  try {
    for (let i = 0; i < 3; i++) {
      workers.push(spawn(process.execPath, ["--import", "tsx", "apps/worker/src/main.ts"], {
        cwd: process.cwd(), env: { ...process.env, PGOPTIONS: `-c search_path=${schema}` }, stdio: "ignore",
      }));
    }
    const deadline = Date.now() + 25000;
    while (Date.now() < deadline) {
      assert.ok(workers.every((worker) => worker.exitCode === null && worker.signalCode === null), "a worker exited early");
      const active = await pool.query(`SELECT j.id, j.worker_id, j.lease_token, j.current_attempt_id,
        a.worker_id AS attempt_worker, a.lease_token AS attempt_token, a.status AS attempt_status
        FROM jobs j JOIN job_attempts a ON a.id = j.current_attempt_id
        WHERE j.id = ANY($1::uuid[]) AND j.status = 'running'`, [jobIds]);
      for (const row of active.rows) {
        assert.equal(row.worker_id, row.attempt_worker);
        assert.equal(row.lease_token, row.attempt_token);
        assert.equal(row.attempt_status, "running");
      }
      if (active.rows.length === 3) {
        assert.equal(new Set(active.rows.map((row) => row.worker_id)).size, 3);
        assert.equal(new Set(active.rows.map((row) => row.id)).size, 3);
        observedConcurrentClaims = true;
      }
      const states = await pool.query(`SELECT count(*)::int AS completed FROM jobs
        WHERE id = ANY($1::uuid[]) AND status = 'succeeded'`, [jobIds]);
      if (states.rows[0].completed === jobIds.length) break;
      await delay(50);
    }
    assert.ok(observedConcurrentClaims, "did not observe all three workers running distinct jobs together");
    t.diagnostic("Observed three distinct workers running three different jobs at once.");
    const results = await pool.query(`SELECT j.id, j.status, j.result, j.attempts_started,
      count(a.id)::int AS attempt_count, array_agg(a.status) AS attempt_statuses
      FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id
      WHERE j.id = ANY($1::uuid[]) GROUP BY j.id`, [jobIds]);
    assert.equal(results.rowCount, jobIds.length);
    for (const row of results.rows) {
      assert.equal(row.status, "succeeded");
      assert.deepEqual(row.result, { durationMs: 4000 });
      assert.equal(row.attempts_started, 1);
      assert.equal(row.attempt_count, 1);
      assert.deepEqual(row.attempt_statuses, ["succeeded"]);
    }
    t.diagnostic("All six jobs succeeded with one attempt and the expected result.");
    const history = await pool.query(`SELECT job_id, array_agg(event_type ORDER BY sequence_no) AS types,
      array_agg(sequence_no ORDER BY sequence_no) AS sequences FROM job_events
      WHERE job_id = ANY($1::uuid[]) GROUP BY job_id`, [jobIds]);
    assert.equal(history.rowCount, jobIds.length);
    for (const row of history.rows) {
      assert.deepEqual(row.types, ["job.created", "attempt.started", "attempt.succeeded", "job.succeeded"]);
      assert.deepEqual(row.sequences, ["1", "2", "3", "4"]);
    }
  } finally {
    for (const worker of workers) {
      if (worker.exitCode !== null || worker.signalCode !== null) continue;
      const exited = new Promise<void>((resolve) => worker.once("exit", () => resolve()));
      worker.kill("SIGKILL");
      await exited;
    }
  }
});

test("competing claimers cannot claim one job twice, and a superseded claimant cannot finish", async (t) => {
  const job = await createJob(pool, { jobType: "demo.add", payload: { a: 4, b: 5 }, maxAttempts: 2 });
  const firstClaims = await Promise.all(["a", "b", "c"].map((id) => claimJob(pool, `worker-${id}`)));
  const first = firstClaims.filter((claim) => claim !== null);
  assert.equal(first.length, 1);
  assert.equal(first[0].id, job.id);
  await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  assert.equal(await recoverExpiredJob(pool, "recovery-test"), job.id);
  await pool.query("UPDATE jobs SET run_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  const secondClaims = await Promise.all(["a", "b", "c"].map((id) => claimJob(pool, `retry-${id}`)));
  const second = secondClaims.filter((claim) => claim !== null);
  assert.equal(second.length, 1);
  assert.equal(second[0].id, job.id);
  assert.equal(second[0].attemptNo, 2);
  assert.notEqual(first[0].token, second[0].token);
  assert.equal(await finishJob(pool, first[0], { result: { sum: -1 } }), false);
  assert.equal(await finishJob(pool, second[0], { result: { sum: 9 } }), true);
  const result = await pool.query("SELECT status, result FROM jobs WHERE id = $1", [job.id]);
  assert.deepEqual(result.rows[0], { status: "succeeded", result: { sum: 9 } });
  const attempts = await pool.query("SELECT status FROM job_attempts WHERE job_id = $1 ORDER BY attempt_no", [job.id]);
  assert.deepEqual(attempts.rows.map((row) => row.status), ["expired", "succeeded"]);
  t.diagnostic("One claimant won each race; the expired claimant's completion was rejected.");
});
