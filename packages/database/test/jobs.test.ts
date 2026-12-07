import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { appendJobEvent, createJob } from "../src/jobs.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is required for PostgreSQL integration tests");

// Each test run gets its own schema; cleanup never touches the application's tables.
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const event = { type: "job.created" as const, details: { jobType: "demo.add", maxAttempts: 3 } };

before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  const sql = await readFile(new URL("../migrations/002_create_job_tables.sql", import.meta.url), "utf8");
  await pool.query(sql);
  await pool.query(await readFile(new URL("../migrations/004_manual_retry.sql", import.meta.url), "utf8"));
});
after(async () => {
  await pool.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
  finally { await admin.end(); }
});

test("creating a job commits its pending state and first event", async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: { a: 2, b: 3 } });
  const rows = await pool.query(
    `SELECT j.status, j.payload, j.next_event_seq, e.sequence_no, e.event_type, e.details
     FROM jobs j JOIN job_events e ON e.job_id = j.id WHERE j.id = $1`, [job.id],
  );
  assert.equal(rows.rowCount, 1);
  assert.deepEqual(rows.rows[0], {
    status: "pending", payload: { a: 2, b: 3 }, next_event_seq: "2", sequence_no: "1",
    event_type: "job.created", details: { jobType: "demo.add", maxAttempts: 3 },
  });
});

test("an event insert failure rolls back the job", async () => {
  await pool.query(`CREATE FUNCTION reject_event() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'injected event failure'; END $$`);
  await pool.query("CREATE TRIGGER reject_event BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION reject_event()");
  try {
    await assert.rejects(createJob(pool, { jobType: "rollback.test", payload: {} }), /injected event failure/);
    const result = await pool.query("SELECT count(*)::int AS count FROM jobs WHERE job_type = 'rollback.test'");
    assert.equal(result.rows[0].count, 0);
  } finally {
    await pool.query("DROP TRIGGER reject_event ON job_events");
    await pool.query("DROP FUNCTION reject_event()");
  }
});

test("concurrent transactions allocate distinct contiguous sequences", async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: {} });
  await Promise.all(Array.from({ length: 8 }, async () => {
    const client = await pool.connect();
    try {
      await client.query("BEGIN");
      await appendJobEvent(client, job.id, event);
      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally { client.release(); }
  }));
  const result = await pool.query("SELECT sequence_no FROM job_events WHERE job_id = $1 ORDER BY sequence_no", [job.id]);
  assert.deepEqual(result.rows.map((row) => row.sequence_no), ["1", "2", "3", "4", "5", "6", "7", "8", "9"]);
});

test("rolling back an event also restores the sequence counter", async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: {} });
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    assert.equal(await appendJobEvent(client, job.id, event), "2");
    await client.query("ROLLBACK");
    await client.query("BEGIN");
    assert.equal(await appendJobEvent(client, job.id, event), "2");
    await client.query("COMMIT");
  } finally { client.release(); }
});
