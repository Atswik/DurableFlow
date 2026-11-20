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
  const keyed = await app.inject({ method: "POST", url: "/api/v1/jobs", headers: { "idempotency-key": "abc" }, payload: { jobType: "demo.add", payload: { a: 1, b: 2 } } });
  assert.equal(keyed.statusCode, 400);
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
