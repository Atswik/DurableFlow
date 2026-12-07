import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { createJob } from "@durableflow/database";
import { processOneJob } from "../../worker/src/worker.js";
import { grantTestSchema } from "../../../packages/database/test/role-fixture.js";
import { buildApp } from "../src/app.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL || !process.env.APP_DATABASE_URL) throw new Error("Both database URLs are required");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const owner = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const appPool = new pg.Pool({ connectionString: process.env.APP_DATABASE_URL, options: `-c search_path=${schema}` });
const app = buildApp(appPool);
let baseUrl: string;
before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await owner.query(await readFile(new URL("../../../packages/database/migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
  await owner.query(await readFile(new URL("../../../packages/database/migrations/004_manual_retry.sql", import.meta.url), "utf8"));
  await grantTestSchema(admin, schema);
  baseUrl = await app.listen({ port: 0, host: "127.0.0.1" });
});
after(async () => {
  await app.close();
  await appPool.end();
  await owner.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

async function openStream(path: string, headers?: Record<string, string>) {
  const controller = new AbortController();
  const response = await fetch(`${baseUrl}${path}`, { headers, signal: controller.signal });
  assert.equal(response.status, 200);
  assert.match(response.headers.get("content-type") ?? "", /^text\/event-stream/);
  assert.ok(response.body);
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffered = "";
  return {
    controller,
    async next(): Promise<{ id: string; data: { sequenceNo: string; type: string } }> {
      while (true) {
        const boundary = buffered.indexOf("\n\n");
        if (boundary !== -1) {
          const frame = buffered.slice(0, boundary);
          buffered = buffered.slice(boundary + 2);
          if (frame.startsWith(":")) continue;
          const lines = frame.split("\n");
          const id = lines.find((line) => line.startsWith("id: "))?.slice(4);
          const data = lines.find((line) => line.startsWith("data: "))?.slice(6);
          assert.ok(id);
          assert.ok(data);
          return { id, data: JSON.parse(data) };
        }
        const timeout = AbortSignal.timeout(5000);
        const read = reader.read();
        const chunk = await Promise.race([read, new Promise<never>((_, reject) => timeout.addEventListener("abort", () => reject(new Error("Timed out waiting for SSE event")), { once: true }))]);
        if (chunk.done) throw new Error("Stream closed unexpectedly");
        buffered += decoder.decode(chunk.value, { stream: true });
      }
    },
    close() { controller.abort(); },
  };
}

test("streams history, follows new events, and catches up from Last-Event-ID", { timeout: 12000 }, async () => {
  const job = await createJob(appPool, { jobType: "demo.add", payload: { a: 2, b: 3 } });
  const stream = await openStream(`/api/v1/jobs/${job.id}/events/stream`);
  try {
    const first = await stream.next();
    assert.equal(first.id, "1");
    assert.equal(first.data.type, "job.created");
    assert.equal(await processOneJob(appPool, "sse-test-worker"), true);
    const second = await stream.next();
    assert.equal(second.id, "2");
    assert.equal(second.data.type, "attempt.started");
  } finally { stream.close(); }
  // The browser retains the original URL, so the header must override its old after=0.
  const resumed = await openStream(`/api/v1/jobs/${job.id}/events/stream?after=0`, { "Last-Event-ID": "2" });
  try {
    const third = await resumed.next();
    const fourth = await resumed.next();
    assert.deepEqual([third.id, fourth.id], ["3", "4"]);
    assert.deepEqual([third.data.type, fourth.data.type], ["attempt.succeeded", "job.succeeded"]);
  } finally { resumed.close(); }
});

test("replays more than one bounded page in sequence order", { timeout: 12000 }, async () => {
  const job = await createJob(appPool, { jobType: "demo.add", payload: { a: 1, b: 1 } });
  const client = await owner.connect();
  try {
    await client.query("BEGIN");
    await client.query("UPDATE jobs SET next_event_seq = 106 WHERE id = $1", [job.id]);
    await client.query(`INSERT INTO job_events (job_id, sequence_no, event_type, actor_type)
      SELECT $1, n, 'test.event', 'system' FROM generate_series(2, 105) n`, [job.id]);
    await client.query("COMMIT");
  } catch (error) { await client.query("ROLLBACK"); throw error; } finally { client.release(); }
  const stream = await openStream(`/api/v1/jobs/${job.id}/events/stream?after=0`);
  try {
    const sequences: string[] = [];
    for (let i = 0; i < 105; i++) sequences.push((await stream.next()).id);
    assert.deepEqual(sequences, Array.from({ length: 105 }, (_, index) => String(index + 1)));
  } finally { stream.close(); }
});

test("validates requests and keeps other tenants' jobs out of the stream", async () => {
  const missing = randomUUID();
  const foreign = randomUUID();
  await owner.query("INSERT INTO jobs (id, tenant_id, job_type, payload, status) VALUES ($1, 'other', 'demo.add', '{}', 'pending')", [foreign]);
  for (const path of [
    "/api/v1/jobs/not-a-uuid/events/stream",
    `/api/v1/jobs/${missing}/events/stream?after=-1`,
    `/api/v1/jobs/${missing}/events/stream?after=9223372036854775808`,
    `/api/v1/jobs/${missing}/events/stream?extra=1`,
  ]) assert.equal((await fetch(`${baseUrl}${path}`)).status, 400, path);
  assert.equal((await fetch(`${baseUrl}/api/v1/jobs/${missing}/events/stream`)).status, 404);
  assert.equal((await fetch(`${baseUrl}/api/v1/jobs/${foreign}/events/stream`)).status, 404);
  assert.equal((await fetch(`${baseUrl}/api/v1/jobs/${missing}/events/stream`, { headers: { "Last-Event-ID": "bad" } })).status, 400);
});

test("disconnect stops database polling", { timeout: 6000 }, async () => {
  const job = await createJob(appPool, { jobType: "demo.add", payload: { a: 1, b: 2 } });
  let acquisitions = 0;
  const count = () => { acquisitions++; };
  appPool.on("acquire", count);
  try {
    const stream = await openStream(`/api/v1/jobs/${job.id}/events/stream`);
    await stream.next();
    stream.close();
    await delay(300);
    const afterDisconnect = acquisitions;
    await delay(1500);
    assert.equal(acquisitions, afterDisconnect);
  } finally { appPool.removeListener("acquire", count); }
});

test("server shutdown closes active event streams", { timeout: 5000 }, async () => {
  const job = await createJob(appPool, { jobType: "demo.add", payload: { a: 1, b: 2 } });
  const stream = await openStream(`/api/v1/jobs/${job.id}/events/stream`);
  try {
    await stream.next();
    await Promise.race([
      app.close(),
      delay(2000).then(() => { throw new Error("Server shutdown waited for an open stream"); }),
    ]);
  } finally { stream.close(); }
});
