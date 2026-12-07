import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { grantTestSchema } from "../../../packages/database/test/role-fixture.js";
import { processOneJob } from "../../worker/src/worker.js";
import { buildApp } from "../src/app.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL || !process.env.APP_DATABASE_URL) throw new Error("Database URLs are required");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const owner = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const appPool = new pg.Pool({ connectionString: process.env.APP_DATABASE_URL, options: `-c search_path=${schema}` });
const app = buildApp(appPool);
before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  for (const file of ["002_create_job_tables.sql", "004_manual_retry.sql"]) await owner.query(await readFile(new URL(`../../../packages/database/migrations/${file}`, import.meta.url), "utf8"));
  await grantTestSchema(admin, schema);
});
after(async () => {
  await app.close(); await appPool.end(); await owner.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

test("manual retry grants one attempt, preserves history and submission idempotency, and rejects stale requests", async () => {
  const input = { jobType: "demo.flaky", payload: { failAttempts: 1 }, maxAttempts: 1 };
  const key = randomUUID();
  const created = await app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": key }, payload: input });
  const id = created.json().id as string;
  const post = (expectedAttempt: number) => app.inject({ method: "POST", url: `/api/v1/jobs/${id}/retry`, payload: { expectedAttempt } });
  assert.equal((await post(1)).statusCode, 409); // Pending jobs cannot be retried.
  assert.equal(await processOneJob(appPool, "first-worker"), true);
  assert.equal((await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` })).json().status, "failed");
  const results = await Promise.all([post(1), post(1)]);
  assert.deepEqual(results.map((r) => r.statusCode).sort(), [202, 409]);
  const queued = (await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` })).json();
  assert.equal(queued.maxAttempts, 1);
  assert.equal(queued.attemptLimit, 2);
  assert.equal(queued.status, "pending");
  assert.equal(await processOneJob(appPool, "second-worker"), true);
  const finished = (await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` })).json();
  assert.equal(finished.status, "succeeded");
  assert.equal(finished.attemptsStarted, 2);
  assert.equal((await post(1)).statusCode, 409);
  const duplicate = await app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": key }, payload: input });
  assert.equal(duplicate.statusCode, 200);
  assert.equal(duplicate.json().id, id);
  const events = (await app.inject({ method: "GET", url: `/api/v1/jobs/${id}/events` })).json().events;
  assert.deepEqual(events.map((event: { type: string }) => event.type), ["job.created", "attempt.started", "attempt.failed", "job.failed", "job.manual_retry_requested", "attempt.started", "attempt.succeeded", "job.succeeded"]);
  assert.deepEqual(events[4].details, { previousAttemptNo: 1, nextAttemptNo: 2 });
  assert.equal(events[4].actor.type, "user");
});

test("manual retry validates input, tenant, and rolls back when the event fails", async () => {
  const created = await app.inject({ method: "POST", url: "/api/v1/jobs", payload: { jobType: "demo.flaky", payload: { failAttempts: 3 }, maxAttempts: 1 } });
  const id = created.json().id as string;
  assert.equal(await processOneJob(appPool, "failure-worker"), true);
  const retry = (jobId: string, payload: object) => app.inject({ method: "POST", url: `/api/v1/jobs/${jobId}/retry`, payload });
  assert.equal((await retry(id, { expectedAttempt: 0 })).statusCode, 400);
  assert.equal((await retry(id, { expectedAttempt: 1, extra: true })).statusCode, 400);
  assert.equal((await retry(randomUUID(), { expectedAttempt: 1 })).statusCode, 404);
  const foreign = randomUUID();
  await owner.query("INSERT INTO jobs (id, tenant_id, job_type, payload, status, attempts_started) VALUES ($1, 'other', 'demo.flaky', '{}', 'failed', 1)", [foreign]);
  assert.equal((await retry(foreign, { expectedAttempt: 1 })).statusCode, 404);
  await owner.query(`CREATE FUNCTION reject_manual_retry() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event_type = 'job.manual_retry_requested' THEN RAISE EXCEPTION 'injected failure'; END IF; RETURN NEW; END $$`);
  await owner.query("CREATE TRIGGER reject_manual_retry BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION reject_manual_retry()");
  try {
    assert.equal((await retry(id, { expectedAttempt: 1 })).statusCode, 500);
    const row = (await owner.query("SELECT status, manual_attempt_limit FROM jobs WHERE id = $1", [id])).rows[0];
    assert.deepEqual(row, { status: "failed", manual_attempt_limit: null });
  } finally { await owner.query("DROP TRIGGER reject_manual_retry ON job_events"); await owner.query("DROP FUNCTION reject_manual_retry()"); }
  assert.equal((await retry(id, { expectedAttempt: 1 })).statusCode, 202);
  assert.equal(await processOneJob(appPool, "second-failure-worker"), true);
  const failedAgain = (await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` })).json();
  assert.equal(failedAgain.status, "failed");
  assert.equal(failedAgain.attemptsStarted, 2);
  assert.equal((await retry(id, { expectedAttempt: 1 })).statusCode, 409);
  assert.equal((await retry(id, { expectedAttempt: 2 })).statusCode, 202);
});
