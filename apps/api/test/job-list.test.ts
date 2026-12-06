import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { grantTestSchema } from "../../../packages/database/test/role-fixture.js";
import { buildApp } from "../src/app.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL || !process.env.APP_DATABASE_URL) throw new Error("Database URLs are required");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const owner = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const appPool = new pg.Pool({ connectionString: process.env.APP_DATABASE_URL, options: `-c search_path=${schema}` });
const app = buildApp(appPool);
const ids = Array.from({ length: 7 }, (_, i) => `10000000-0000-4000-8000-${String(i + 1).padStart(12, "0")}`);

before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await owner.query(await readFile(new URL("../../../packages/database/migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
  await grantTestSchema(admin, schema);
  // Microsecond differences are intentionally smaller than JavaScript Date precision.
  const rows = [
    [ids[0], "local", "demo.add", "pending", "2026-01-01T00:00:00.000124Z"],
    [ids[1], "local", "demo.sleep", "succeeded", "2026-01-01T00:00:00.000123Z"],
    [ids[2], "local", "demo.add", "failed", "2026-01-01T00:00:00.000123Z"],
    [ids[3], "local", "demo.add", "pending", "2026-01-01T00:00:00.000122Z"],
    [ids[4], "local", "demo.sleep", "pending", "2026-01-01T00:00:00.000121Z"],
    [ids[5], "other", "demo.add", "pending", "2026-01-02T00:00:00.000000Z"],
  ];
  for (const [id, tenant, type, status, createdAt] of rows) {
    await owner.query("INSERT INTO jobs (id, tenant_id, job_type, payload, status, created_at) VALUES ($1, $2, $3, '{}', $4, $5)", [id, tenant, type, status, createdAt]);
  }
});
after(async () => {
  await app.close();
  await appPool.end();
  await owner.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

test("lists local jobs newest first across timestamp ties and microseconds", async () => {
  const first = await app.inject({ method: "GET", url: "/api/v1/jobs?limit=2" });
  assert.equal(first.statusCode, 200);
  assert.deepEqual(first.json().jobs.map((job: { id: string }) => job.id), [ids[0], ids[2]]);
  assert.equal(first.json().hasMore, true);
  assert.ok(first.json().nextCursor);
  assert.equal(first.json().jobs[0].payload, undefined);
  assert.equal(first.json().jobs[0].leaseToken, undefined);
  await owner.query("INSERT INTO jobs (id, job_type, payload, status, created_at) VALUES ($1, 'demo.add', '{}', 'pending', '2026-01-03T00:00:00Z')", [ids[6]]);
  const second = await app.inject({ method: "GET", url: `/api/v1/jobs?limit=2&after=${first.json().nextCursor}` });
  assert.equal(second.statusCode, 200);
  assert.deepEqual(second.json().jobs.map((job: { id: string }) => job.id), [ids[1], ids[3]]);
  assert.equal(second.json().hasMore, true);
  const third = await app.inject({ method: "GET", url: `/api/v1/jobs?limit=2&after=${second.json().nextCursor}` });
  assert.deepEqual(third.json().jobs.map((job: { id: string }) => job.id), [ids[4]]);
  assert.equal(third.json().hasMore, false);
  assert.equal(third.json().nextCursor, null);
});

test("status and type filters apply together and empty lists are explicit", async () => {
  const response = await app.inject({ method: "GET", url: "/api/v1/jobs?status=pending&type=demo.add&limit=2" });
  assert.equal(response.statusCode, 200);
  assert.deepEqual(response.json().jobs.map((job: { id: string }) => job.id), [ids[6], ids[0]]);
  const next = await app.inject({ method: "GET", url: `/api/v1/jobs?status=pending&type=demo.add&limit=2&after=${response.json().nextCursor}` });
  assert.deepEqual(next.json().jobs.map((job: { id: string }) => job.id), [ids[3]]);
  const empty = await app.inject({ method: "GET", url: "/api/v1/jobs?status=canceled" });
  assert.deepEqual(empty.json(), { jobs: [], nextCursor: null, hasMore: false });
  const wrongFilter = await app.inject({ method: "GET", url: `/api/v1/jobs?status=failed&type=demo.add&after=${response.json().nextCursor}` });
  assert.equal(wrongFilter.statusCode, 400);
});

test("invalid list input is rejected before reaching the database", async () => {
  const invalidCursor = Buffer.from(JSON.stringify({ v: 1, createdAt: "2026-02-30T00:00:00.000000Z", id: ids[0], status: null, type: null })).toString("base64url");
  const yearZero = Buffer.from(JSON.stringify({ v: 1, createdAt: "0000-01-01T00:00:00.000000Z", id: ids[0], status: null, type: null })).toString("base64url");
  for (const query of ["status=unknown", "type=bad%20type", "limit=0", "limit=101", "limit=1.5", "other=1", "after=not_json", `after=${invalidCursor}`, `after=${yearZero}`, `after=${"A".repeat(513)}`]) {
    const response = await app.inject({ method: "GET", url: `/api/v1/jobs?${query}` });
    assert.equal(response.statusCode, 400, query);
  }
});

test("list summary shows the latest attempt worker and completed duration", async () => {
  const attemptId = randomUUID();
  await owner.query(`INSERT INTO job_attempts (id, job_id, attempt_no, worker_id, lease_token, status)
    VALUES ($1, $2, 1, 'worker-list-test', $3, 'succeeded')`, [attemptId, ids[4], randomUUID()]);
  await owner.query(`UPDATE jobs SET status = 'succeeded', current_attempt_id = $2, attempts_started = 1,
    started_at = '2026-01-01T00:00:00Z', finished_at = '2026-01-01T00:00:05Z' WHERE id = $1`, [ids[4], attemptId]);
  const response = await app.inject({ method: "GET", url: "/api/v1/jobs?status=succeeded&type=demo.sleep" });
  const job = response.json().jobs.find((row: { id: string }) => row.id === ids[4]);
  assert.equal(job.workerId, "worker-list-test");
  assert.equal(job.attemptsStarted, 1);
  assert.equal(job.durationMs, 5000);
});
