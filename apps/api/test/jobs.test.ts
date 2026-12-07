import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { buildApp } from "../src/app.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is required for PostgreSQL integration tests");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const app = buildApp(pool);

before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  const sql = await readFile(new URL("../../../packages/database/migrations/002_create_job_tables.sql", import.meta.url), "utf8");
  await pool.query(sql);
  await pool.query(await readFile(new URL("../../../packages/database/migrations/004_manual_retry.sql", import.meta.url), "utf8"));
});
after(async () => {
  await app.close();
  await pool.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
  finally { await admin.end(); }
});

test("valid job request creates a pending job and its first event", async () => {
  const response = await app.inject({ method: "POST", url: "/api/v1/jobs", payload: { jobType: "demo.add", payload: { a: 2, b: 3 } } });
  assert.equal(response.statusCode, 201);
  const job = response.json();
  assert.equal(job.status, "pending");
  assert.match(job.id, /^[0-9a-f-]{36}$/);
  const result = await pool.query(`SELECT j.status, j.payload, e.event_type, e.sequence_no
    FROM jobs j JOIN job_events e ON e.job_id = j.id WHERE j.id = $1`, [job.id]);
  assert.deepEqual(result.rows, [{ status: "pending", payload: { a: 2, b: 3 }, event_type: "job.created", sequence_no: "1" }]);
});

test("invalid or unsupported requests do not create jobs", async () => {
  const invalid = [
    { jobType: "demo.add", payload: { a: "two", b: 3 } },
    { jobType: "unknown", payload: {} },
    { jobType: "demo.sleep", payload: { durationMs: 60_001 } },
    { jobType: "demo.add", payload: { a: 1, b: 2 }, maxAttempts: 0 },
  ];
  const beforeCount = await pool.query("SELECT count(*)::int AS count FROM jobs");
  for (const payload of invalid) {
    const response = await app.inject({ method: "POST", url: "/api/v1/jobs", payload });
    assert.equal(response.statusCode, 400);
  }
  const afterCount = await pool.query("SELECT count(*)::int AS count FROM jobs");
  assert.equal(afterCount.rows[0].count, beforeCount.rows[0].count);
});

test("GET returns the job and its ordered, paginated events", async () => {
  const created = await app.inject({ method: "POST", url: "/api/v1/jobs", payload: { jobType: "demo.add", payload: { a: 4, b: 5 } } });
  const { id } = created.json();
  // Insert two test events out of order to verify that the endpoint orders by sequence.
  await pool.query(`INSERT INTO job_events (job_id, sequence_no, event_type, actor_type)
    VALUES ($1, 3, 'test.third', 'system'), ($1, 2, 'test.second', 'system')`, [id]);
  const job = await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` });
  assert.equal(job.statusCode, 200);
  assert.equal(job.json().status, "pending");
  assert.deepEqual(job.json().payload, { a: 4, b: 5 });
  assert.equal(job.json().currentAttempt, null);
  assert.equal(job.json().lease_token, undefined);

  const first = await app.inject({ method: "GET", url: `/api/v1/jobs/${id}/events?limit=2` });
  assert.equal(first.statusCode, 200);
  assert.deepEqual(first.json().events.map((event: { sequenceNo: string }) => event.sequenceNo), ["1", "2"]);
  assert.equal(first.json().nextCursor, "2");
  assert.equal(first.json().hasMore, true);
  assert.equal(first.json().events[0].type, "job.created");
  const second = await app.inject({ method: "GET", url: `/api/v1/jobs/${id}/events?after=2&limit=2` });
  assert.deepEqual(second.json().events.map((event: { sequenceNo: string }) => event.sequenceNo), ["3"]);
  assert.equal(second.json().nextCursor, "3");
  assert.equal(second.json().hasMore, false);
  const empty = await app.inject({ method: "GET", url: `/api/v1/jobs/${id}/events?after=3` });
  assert.deepEqual(empty.json(), { events: [], nextCursor: "3", hasMore: false });
});

test("GET validates IDs and cursors, and returns 404 for missing or different-tenant jobs", async () => {
  const id = randomUUID();
  for (const suffix of ["", "/events"]) {
    assert.equal((await app.inject({ method: "GET", url: `/api/v1/jobs/not-a-uuid${suffix}` })).statusCode, 400);
    assert.equal((await app.inject({ method: "GET", url: `/api/v1/jobs/${id}${suffix}` })).statusCode, 404);
  }
  await pool.query("INSERT INTO jobs (id, tenant_id, job_type, payload, status) VALUES ($1, 'other', 'demo.add', '{}', 'pending')", [id]);
  assert.equal((await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` })).statusCode, 404);
  assert.equal((await app.inject({ method: "GET", url: `/api/v1/jobs/${id}/events` })).statusCode, 404);
  for (const query of ["after=abc", "after=-1", "after=9223372036854775808", "limit=0", "limit=101", "limit=1.5", "extra=1"]) {
    assert.equal((await app.inject({ method: "GET", url: `/api/v1/jobs/${id}/events?${query}` })).statusCode, 400, query);
  }
});

test("idempotency keys return the same job for equivalent submissions and conflict for changes", async () => {
  const key = `same-${randomUUID()}`;
  const submit = (payload: object, idempotencyKey = key) => app.inject({
    method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": idempotencyKey }, payload,
  });
  const first = await submit({ jobType: "demo.add", payload: { a: 2, b: 3 } });
  assert.equal(first.statusCode, 201);
  const id = first.json().id;
  // JSON object property order and omitted versus explicit default are equivalent.
  const repeat = await submit({ maxAttempts: 3, payload: { b: 3, a: 2 }, jobType: "demo.add" });
  assert.equal(repeat.statusCode, 200);
  assert.deepEqual(repeat.json(), { id, status: "pending" });
  for (const request of [
    { jobType: "demo.add", payload: { a: 2, b: 4 } },
    { jobType: "demo.add", payload: { a: 2, b: 3 }, maxAttempts: 4 },
    { jobType: "demo.sleep", payload: { durationMs: 1 } },
  ]) assert.equal((await submit(request)).statusCode, 409);
  await pool.query("UPDATE jobs SET status = 'succeeded' WHERE id = $1", [id]);
  const afterCompletion = await submit({ jobType: "demo.add", payload: { a: 2, b: 3 } });
  assert.deepEqual(afterCompletion.json(), { id, status: "succeeded" });
  assert.equal(afterCompletion.statusCode, 200);
  const counts = await pool.query(`SELECT count(DISTINCT j.id)::int AS jobs, count(e.id)::int AS events
    FROM jobs j LEFT JOIN job_events e ON e.job_id = j.id WHERE j.idempotency_key = $1`, [key]);
  assert.deepEqual(counts.rows[0], { jobs: 1, events: 1 });
  const newRun = await submit({ jobType: "demo.add", payload: { a: 2, b: 3 } }, `${key}-new`);
  assert.equal(newRun.statusCode, 201);
  assert.notEqual(newRun.json().id, id);
});

test("concurrent matching and conflicting requests produce one job per key", async () => {
  const key = `race-${randomUUID()}`;
  const post = (a: number) => app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": key }, payload: { jobType: "demo.add", payload: { a, b: 2 } } });
  const same = await Promise.all(Array.from({ length: 12 }, () => post(1)));
  assert.equal(same.filter((r) => r.statusCode === 201).length, 1);
  assert.equal(same.filter((r) => r.statusCode === 200).length, 11);
  assert.equal(new Set(same.map((r) => r.json().id)).size, 1);
  const count = await pool.query(`SELECT count(DISTINCT j.id)::int AS jobs, count(e.id)::int AS events
    FROM jobs j LEFT JOIN job_events e ON e.job_id = j.id WHERE j.idempotency_key = $1`, [key]);
  assert.deepEqual(count.rows[0], { jobs: 1, events: 1 });

  const conflictKey = `race-conflict-${randomUUID()}`;
  const different = await Promise.all([1, 2].map((a) => app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": conflictKey }, payload: { jobType: "demo.add", payload: { a, b: 2 } } })));
  assert.deepEqual(different.map((r) => r.statusCode).sort(), [201, 409]);
});

test("submissions without keys create separate jobs and invalid keys are rejected", async () => {
  const payload = { jobType: "demo.add", payload: { a: 1, b: 2 } };
  const first = await app.inject({ method: "POST", url: "/api/v1/jobs", payload });
  const second = await app.inject({ method: "POST", url: "/api/v1/jobs", payload });
  assert.equal(first.statusCode, 201);
  assert.equal(second.statusCode, 201);
  assert.notEqual(first.json().id, second.json().id);
  for (const key of ["", "a b", "a,b", "x".repeat(201)]) {
    const response = await app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": key }, payload });
    assert.equal(response.statusCode, 400, `key: ${JSON.stringify(key)}`);
  }
});

test("a failed creation does not reserve the idempotency key", async () => {
  const key = `rollback-${randomUUID()}`;
  const payload = { jobType: "demo.add", payload: { a: 1, b: 2 } };
  await pool.query(`CREATE FUNCTION reject_idempotent_created() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.event_type = 'job.created' THEN RAISE EXCEPTION 'injected creation failure'; END IF; RETURN NEW; END $$`);
  await pool.query("CREATE TRIGGER reject_idempotent_created BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION reject_idempotent_created()");
  try {
    const failed = await app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": key }, payload });
    assert.equal(failed.statusCode, 500);
    const rows = await pool.query("SELECT id FROM jobs WHERE idempotency_key = $1", [key]);
    assert.equal(rows.rowCount, 0);
  } finally {
    await pool.query("DROP TRIGGER reject_idempotent_created ON job_events");
    await pool.query("DROP FUNCTION reject_idempotent_created()");
  }
  const retry = await app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": key }, payload });
  assert.equal(retry.statusCode, 201);
});
