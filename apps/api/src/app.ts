import Fastify from "fastify";
import { z } from "zod";
import type { Pool } from "pg";
import { streamJobEvents } from "./event-stream.js";
import { createJob, getJob, getJobAttempts, getJobEvents, listJobs, requestManualRetry, IdempotencyConflictError } from "@durableflow/database";

// Only these trusted job types and payload shapes can enter the queue.
const jobSchema = z.discriminatedUnion("jobType", [
  z.strictObject({
    jobType: z.literal("demo.add"),
    payload: z.strictObject({ a: z.number().finite(), b: z.number().finite() }),
    maxAttempts: z.number().int().min(1).max(100).optional(),
  }),
  z.strictObject({
    jobType: z.literal("demo.flaky"),
    payload: z.strictObject({ failAttempts: z.number().int().min(0).max(100) }),
    maxAttempts: z.number().int().min(1).max(100).optional(),
  }),
  z.strictObject({
    jobType: z.literal("demo.sleep"),
    payload: z.strictObject({ durationMs: z.number().int().min(0).max(60_000) }),
    maxAttempts: z.number().int().min(1).max(100).optional(),
  }),
]);

// Sequence cursors are strings so PostgreSQL BIGINT values retain full precision.
const eventCursor = z.string().regex(/^(0|[1-9][0-9]{0,18})$/).refine(
  (value) => /^(0|[1-9][0-9]{0,18})$/.test(value) && BigInt(value) <= 9223372036854775807n,
);

const jobStatus = z.enum(["pending", "running", "retry_wait", "succeeded", "failed", "canceled"]);
const jobType = z.string().regex(/^[A-Za-z0-9._-]{1,128}$/);
const timestamp = z.string().regex(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/).refine((value) => {
  const date = new Date(value);
  return Number.isFinite(date.getTime()) && date.getUTCFullYear() >= 1 && date.toISOString().slice(0, 19) === value.slice(0, 19);
});
const listCursorSchema = z.strictObject({
  v: z.literal(1), createdAt: timestamp, id: z.uuid(),
  status: jobStatus.nullable(), type: jobType.nullable(),
});

export function buildApp(pool: Pool) {
  const app = Fastify({ logger: true, bodyLimit: 64 * 1024 });
  const shutdown = new AbortController();
  // Long-lived streams must end before the server can close.
  app.addHook("preClose", async () => { shutdown.abort(); });

  app.post("/api/v1/jobs", async (request, reply) => {
    // Visible ASCII without commas prevents empty, ambiguous, or combined header values.
    const key = request.headers["idempotency-key"];
    if (key !== undefined && (typeof key !== "string" || !/^[\x21-\x2b\x2d-\x7e]{1,200}$/.test(key))) {
      return reply.code(400).send({ error: "Invalid Idempotency-Key" });
    }
    const parsed = jobSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: "Invalid job request", details: parsed.error.issues.map(({ path, message }) => ({ path, message })) });
    }
    try {
      const job = await createJob(pool, { ...parsed.data, idempotencyKey: key });
      return reply.code(job.created ? 201 : 200).send({ id: job.id, status: job.status });
    } catch (error) {
      if (error instanceof IdempotencyConflictError) return reply.code(409).send({ error: error.message });
      throw error;
    }
  });

  app.get("/api/v1/jobs", async (request, reply) => {
    const query = z.strictObject({
      status: jobStatus.optional(), type: jobType.optional(),
      limit: z.string().regex(/^[1-9][0-9]{0,2}$/).transform(Number)
        .refine((value) => value <= 100).default(20),
      after: z.string().min(1).max(512).regex(/^[A-Za-z0-9_-]+$/).optional(),
    }).safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "Invalid job list query" });

    let after: { createdAt: string; id: string } | undefined;
    if (query.data.after) {
      try {
        const bytes = Buffer.from(query.data.after, "base64url");
        if (bytes.toString("base64url") !== query.data.after) throw new Error("Invalid encoding");
        const cursor = listCursorSchema.parse(JSON.parse(bytes.toString("utf8")));
        if (cursor.status !== (query.data.status ?? null) || cursor.type !== (query.data.type ?? null)) {
          throw new Error("Cursor filters do not match");
        }
        after = { createdAt: cursor.createdAt, id: cursor.id };
      } catch {
        return reply.code(400).send({ error: "Invalid job list cursor" });
      }
    }
    const page = await listJobs(pool, { ...query.data, after });
    const nextCursor = page.nextPosition
      ? Buffer.from(JSON.stringify({ v: 1, ...page.nextPosition, status: query.data.status ?? null, type: query.data.type ?? null })).toString("base64url")
      : null;
    return { jobs: page.jobs, nextCursor, hasMore: page.hasMore };
  });

  app.post("/api/v1/jobs/:id/retry", async (request, reply) => {
    const params = z.object({ id: z.uuid() }).safeParse(request.params);
    if (!params.success) return reply.code(400).send({ error: "Invalid job ID" });
    const input = z.strictObject({ expectedAttempt: z.number().int().min(1).max(2147483647) }).safeParse(request.body);
    if (!input.success) return reply.code(400).send({ error: "Invalid retry request" });
    const outcome = await requestManualRetry(pool, params.data.id, input.data.expectedAttempt);
    if (outcome === "missing") return reply.code(404).send({ error: "Job not found" });
    if (outcome === "conflict") return reply.code(409).send({ error: "Job is not failed or has changed; refresh before retrying" });
    return reply.code(202).send({ id: params.data.id, status: "pending" });
  });

  app.get("/api/v1/jobs/:id", async (request, reply) => {
    const params = z.object({ id: z.uuid() }).safeParse(request.params);
    if (!params.success) return reply.code(400).send({ error: "Invalid job ID" });

    const job = await getJob(pool, params.data.id);
    if (!job) return reply.code(404).send({ error: "Job not found" });
    return job;
  }); 

  app.get("/api/v1/jobs/:id/attempts", async (request, reply) => {
    const params = z.object({ id: z.uuid() }).safeParse(request.params);
    if (!params.success) return reply.code(400).send({ error: "Invalid job ID" });
    const query = z.strictObject({
      after: z.string().regex(/^(0|[1-9][0-9]{0,9})$/).transform(Number).refine((n) => n <= 2147483647).default(0),
      limit: z.string().regex(/^[1-9][0-9]{0,2}$/).transform(Number).refine((n) => n <= 100).default(100),
    }).safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "Invalid attempt pagination" });
    const page = await getJobAttempts(pool, params.data.id, query.data.after, query.data.limit);
    if (!page) return reply.code(404).send({ error: "Job not found" });
    return page;
  });

  app.get("/api/v1/jobs/:id/events", async (request, reply) => {
    const params = z.object({ id: z.uuid() }).safeParse(request.params);
    if (!params.success) return reply.code(400).send({ error: "Invalid job ID" });

    // PostgreSQL BIGINT values travel as strings to avoid JavaScript precision loss.
    const query = z.object({
      after: eventCursor.default("0"),
      limit: z.string().regex(/^[1-9][0-9]{0,2}$/).transform(Number)
        .refine((value) => value <= 100).default(100),
    }).strict().safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "Invalid event pagination" });

    const page = await getJobEvents(pool, params.data.id, query.data.after, query.data.limit);
    if (!page) return reply.code(404).send({ error: "Job not found" });
    return page;
  });

  app.get("/api/v1/jobs/:id/events/stream", async (request, reply) => {
    const params = z.object({ id: z.uuid() }).safeParse(request.params);
    if (!params.success) return reply.code(400).send({ error: "Invalid job ID" });
    const query = z.strictObject({ after: eventCursor.optional() }).safeParse(request.query);
    const lastEventId = request.headers["last-event-id"];
    const header = lastEventId === undefined ? undefined : eventCursor.safeParse(lastEventId);
    if (!query.success || (header && !header.success)) return reply.code(400).send({ error: "Invalid event cursor" });
    // On reconnect the browser's last delivered ID overrides the original query parameter.
    const cursor = header?.success ? header.data : query.data.after ?? "0";
    const page = await getJobEvents(pool, params.data.id, cursor, 100);
    if (!page) return reply.code(404).send({ error: "Job not found" });
    if (shutdown.signal.aborted) return reply.code(503).send({ error: "Server shutting down" });
    await streamJobEvents(reply, pool, params.data.id, cursor, page, shutdown.signal);
  });

  return app;
}
