import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { buildApp } from "../../api/src/app.js";
import { claimJob, finishJob } from "@durableflow/database/worker";
import { processOneJob } from "../src/worker.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL required");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const app = buildApp(pool);
before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await pool.query(await readFile(new URL("../../../packages/database/migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
  await pool.query(await readFile(new URL("../../../packages/database/migrations/004_manual_retry.sql", import.meta.url), "utf8"));
});
after(async () => {
  await app.close();
  await pool.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

test("API submission runs through worker and exposes result and ordered history", async () => {
  const created = await app.inject({ method: 'POST', url: '/api/v1/jobs', payload: { jobType: 'demo.add', payload: { a: 2, b: 3 } } });
  assert.equal(created.statusCode, 201);
  const id = created.json().id;
  assert.equal(await processOneJob(pool, 'test-worker'), true);
  const job = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${id}` })).json();
  assert.equal(job.status, 'succeeded');
  assert.deepEqual(job.result, { sum: 5 });
  assert.equal(job.currentAttempt.status, 'succeeded');
  const events = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${id}/events` })).json().events;
  assert.deepEqual(events.map((e: { type: string }) => e.type), ['job.created', 'attempt.started', 'attempt.succeeded', 'job.succeeded']);
  assert.deepEqual(events.map((e: { sequenceNo: string }) => e.sequenceNo), ['1', '2', '3', '4']);
  assert.equal(events[1].actor.id, 'test-worker');
  assert.ok(events[1].attemptId);
  assert.equal(await processOneJob(pool, 'test-worker'), false);
});

test("worker ignores unsupported pending jobs and records invalid results as failed", async () => {
  const unsupportedId = randomUUID();
  await pool.query("INSERT INTO jobs (id, job_type, payload, status) VALUES ($1, 'other', '{}', 'pending')", [unsupportedId]);
  const bad = await app.inject({ method: 'POST', url: '/api/v1/jobs', payload: { jobType: 'demo.add', payload: { a: 1e308, b: 1e308 } } });
  assert.equal(await processOneJob(pool, 'test-worker'), true);
  const job = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${bad.json().id}` })).json();
  assert.equal(job.status, 'failed');
  assert.equal(job.currentAttempt.status, 'failed');
  const events = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${bad.json().id}/events` })).json().events;
  assert.deepEqual(events.map((e: { type: string }) => e.type), ['job.created', 'attempt.started', 'attempt.failed', 'job.failed']);
  const sleepJob = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${unsupportedId}` })).json();
  assert.equal(sleepJob.status, 'pending');
  assert.equal(await processOneJob(pool, 'test-worker'), false);
});

test("expired claim cannot complete the job", async () => {
  const created = await app.inject({ method: 'POST', url: '/api/v1/jobs', payload: { jobType: 'demo.add', payload: { a: 1, b: 1 } } });
  const claim = await claimJob(pool, 'test-worker');
  assert.ok(claim);
  await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [claim.id]);
  assert.equal(await finishJob(pool, claim, { result: { sum: 2 } }), false);
  const job = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${created.json().id}` })).json();
  assert.equal(job.status, 'running');
  assert.equal(job.result, null);
});

test("sleep job is visible while running and succeeds after waiting", async () => {
  const created = await app.inject({ method: 'POST', url: '/api/v1/jobs', payload: { jobType: 'demo.sleep', payload: { durationMs: 2000 } } });
  assert.equal(created.statusCode, 201);
  const id = created.json().id;
  const processing = processOneJob(pool, 'sleep-worker');
  try {
    let job;
    const deadline = Date.now() + 1500;
    do {
      job = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${id}` })).json();
      if (job.status === 'running') break;
      await new Promise((resolve) => setTimeout(resolve, 20));
    } while (Date.now() < deadline);
    assert.equal(job.status, 'running');
    assert.equal(job.result, null);
    const runningEvents = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${id}/events` })).json().events;
    assert.deepEqual(runningEvents.map((e: { type: string }) => e.type), ['job.created', 'attempt.started']);
  } finally {
    await processing;
  }
  const finished = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${id}` })).json();
  assert.equal(finished.status, 'succeeded');
  assert.deepEqual(finished.result, { durationMs: 2000 });
  const events = (await app.inject({ method: 'GET', url: `/api/v1/jobs/${id}/events` })).json().events;
  assert.deepEqual(events.map((e: { type: string }) => e.type), ['job.created', 'attempt.started', 'attempt.succeeded', 'job.succeeded']);
});

test("invalid stored sleep duration fails safely", async () => {
  const id = randomUUID();
  await pool.query("INSERT INTO jobs (id, job_type, payload, status) VALUES ($1, 'demo.sleep', $2::jsonb, 'pending')", [id, JSON.stringify({ durationMs: -1 })]);
  assert.equal(await processOneJob(pool, 'sleep-worker'), true);
  const job = await pool.query("SELECT status, last_error FROM jobs WHERE id = $1", [id]);
  assert.equal(job.rows[0].status, 'failed');
  assert.equal(job.rows[0].last_error.code, 'INVALID_SLEEP');
});
