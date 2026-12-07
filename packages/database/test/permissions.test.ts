import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { buildApp } from "../../../apps/api/src/app.js";
import { processOneJob } from "../../../apps/worker/src/worker.js";
import { assertRestrictedRole } from "../src/security.js";
import { grantTestSchema } from "./role-fixture.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL || !process.env.APP_DATABASE_URL) throw new Error("Both DATABASE_URL and APP_DATABASE_URL are required; run npm run db:migrate first");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const owner = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const appPool = new pg.Pool({ connectionString: process.env.APP_DATABASE_URL, options: `-c search_path=${schema}` });
const app = buildApp(appPool);
before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await owner.query(await readFile(new URL("../migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
  await owner.query(await readFile(new URL("../migrations/004_manual_retry.sql", import.meta.url), "utf8"));
  await grantTestSchema(admin, schema);
});
after(async () => {
  await app.close();
  await appPool.end();
  await owner.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

test("restricted role can run the API and worker but cannot alter event history", async () => {
  await assertRestrictedRole(appPool);
  const response = await app.inject({ method: "POST", url: "/api/v1/jobs", payload: { jobType: "demo.add", payload: { a: 4, b: 3 } } });
  assert.equal(response.statusCode, 201);
  const id = response.json().id;
  assert.equal(await processOneJob(appPool, "restricted-worker"), true);
  const job = (await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` })).json();
  assert.equal(job.status, "succeeded");
  assert.deepEqual(job.result, { sum: 7 });
  const events = (await app.inject({ method: "GET", url: `/api/v1/jobs/${id}/events` })).json().events;
  assert.deepEqual(events.map((event: { type: string }) => event.type), ["job.created", "attempt.started", "attempt.succeeded", "job.succeeded"]);
  for (const sql of ["UPDATE job_events SET message = 'changed'", "DELETE FROM job_events", "TRUNCATE job_events", "ALTER TABLE job_events DISABLE TRIGGER ALL"]) {
    await assert.rejects(appPool.query(sql), (error: unknown) => (error as { code?: string }).code === "42501", sql);
  }
  const history = await owner.query("SELECT count(*)::int AS count FROM job_events WHERE job_id = $1", [id]);
  assert.equal(history.rows[0].count, 4);
});

test("startup guard rejects the database owner", async () => {
  const unsafe = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
  await assert.rejects(assertRestrictedRole(unsafe), /restricted role/);
});

test("the migration itself creates a role with append-only event privileges", async () => {
  const client = await admin.connect();
  const role = `df_test_${randomUUID().replaceAll("-", "")}`;
  const temporarySchema = `test_${randomUUID().replaceAll("-", "")}`;
  try {
    // PostgreSQL roles and DDL are transactional; rollback removes this test role and schema.
    await client.query("BEGIN");
    await client.query(`CREATE SCHEMA "${temporarySchema}"`);
    await client.query(`SET LOCAL search_path TO "${temporarySchema}"`);
    await client.query(await readFile(new URL("../migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
    await client.query(await readFile(new URL("../migrations/004_manual_retry.sql", import.meta.url), "utf8"));
    const migration = await readFile(new URL("../migrations/003_restrict_application_role.sql", import.meta.url), "utf8");
    await client.query(migration.replaceAll("durableflow_app", role));
    await client.query(`SET LOCAL ROLE "${role}"`);
    const id = randomUUID();
    await client.query("INSERT INTO jobs (id, job_type, payload, status) VALUES ($1, 'demo.add', '{}', 'pending')", [id]);
    await client.query("INSERT INTO job_events (job_id, sequence_no, event_type, actor_type) VALUES ($1, 1, 'job.created', 'api')", [id]);
    assert.equal((await client.query("SELECT id FROM job_events WHERE job_id = $1", [id])).rowCount, 1);
    for (const sql of ["UPDATE job_events SET message = 'changed'", "DELETE FROM job_events", "TRUNCATE job_events"]) {
      await client.query("SAVEPOINT permission_check");
      await assert.rejects(client.query(sql), (error: unknown) => (error as { code?: string }).code === "42501");
      await client.query("ROLLBACK TO SAVEPOINT permission_check");
    }
  } finally {
    await client.query("ROLLBACK");
    client.release();
  }
});
