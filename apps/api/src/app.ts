import Fastify from "fastify";
import { z } from "zod";
import type { Pool } from "pg";
import { createJob, getJob, getJobEvents } from "@durableflow/database";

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

export function buildApp(pool: Pool) {
  const app = Fastify({ logger: true, bodyLimit: 64 * 1024 });

  app.post("/api/v1/jobs", async (request, reply) => {
    // Do not silently accept a key until its idempotency semantics are implemented.
    if (request.headers["idempotency-key"] !== undefined) {
      return reply.code(400).send({ error: "Idempotency keys are not supported yet" });
    }
    const parsed = jobSchema.safeParse(request.body);
    if (!parsed.success) {
      return reply.code(400).send({ error: "Invalid job request", details: parsed.error.issues.map(({ path, message }) => ({ path, message })) });
    }
    const job = await createJob(pool, parsed.data);
    return reply.code(201).send(job);
  });

  app.get("/api/v1/jobs/:id", async (request, reply) => {
    const params = z.object({ id: z.uuid() }).safeParse(request.params);
    if (!params.success) return reply.code(400).send({ error: "Invalid job ID" });

    const job = await getJob(pool, params.data.id);
    if (!job) return reply.code(404).send({ error: "Job not found" });
    return job;
  }); 

  app.get("/api/v1/jobs/:id/events", async (request, reply) => {
    const params = z.object({ id: z.uuid() }).safeParse(request.params);
    if (!params.success) return reply.code(400).send({ error: "Invalid job ID" });

    // PostgreSQL BIGINT values travel as strings to avoid JavaScript precision loss.
    const query = z.object({
      after: z.string().regex(/^(0|[1-9][0-9]{0,18})$/).refine(
        (value) => /^(0|[1-9][0-9]{0,18})$/.test(value) && BigInt(value) <= 9223372036854775807n,
      ).default("0"),
      limit: z.string().regex(/^[1-9][0-9]{0,2}$/).transform(Number)
        .refine((value) => value <= 100).default(100),
    }).strict().safeParse(request.query);
    if (!query.success) return reply.code(400).send({ error: "Invalid event pagination" });

    const page = await getJobEvents(pool, params.data.id, query.data.after, query.data.limit);
    if (!page) return reply.code(404).send({ error: "Job not found" });
    return page;
  });

  return app;
}
