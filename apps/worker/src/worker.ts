import { setTimeout as delay } from "node:timers/promises";
import type { Pool } from "pg";
import { claimJob, finishJob, renewLease } from "@durableflow/database/worker";

export async function processOneJob(
  pool: Pool, workerId: string, options: { leaseMs?: number; heartbeatMs?: number } = {},
): Promise<boolean> {
  const leaseMs = options.leaseMs ?? 300_000;
  const heartbeatMs = options.heartbeatMs ?? 30_000;
  if (!Number.isSafeInteger(leaseMs) || !Number.isSafeInteger(heartbeatMs) || heartbeatMs <= 0 || heartbeatMs >= leaseMs) {
    throw new Error("heartbeatMs and leaseMs must be positive integers, with heartbeatMs less than leaseMs");
  }
  const claim = await claimJob(pool, workerId, leaseMs);
  if (!claim) return false;
  const controller = new AbortController();
  let heartbeatError: Error | null = null;
  // Keep at most one heartbeat in flight; stop before finalizing the job.
  const heartbeat = (async () => {
    while (!controller.signal.aborted) {
      try { await delay(heartbeatMs, undefined, { signal: controller.signal }); }
      catch (error) { if (controller.signal.aborted) return; throw error; }
      try {
        if (!await renewLease(pool, claim, leaseMs)) throw new Error(`Lease lost for job ${claim.id}`);
      } catch (error) {
        heartbeatError = error instanceof Error ? error : new Error("Lease renewal failed");
        controller.abort();
        return;
      }
    }
  })();
  const payload = claim.payload;
  let outcome!: { result: Record<string, number> } | { error: string; code: string; retryable?: boolean };
  try {
    if (claim.jobType === "demo.add") {
      if (typeof payload !== "object" || payload === null || !("a" in payload) || !("b" in payload) ||
          typeof payload.a !== "number" || typeof payload.b !== "number" ||
          !Number.isFinite(payload.a) || !Number.isFinite(payload.b) || !Number.isFinite(payload.a + payload.b)) {
        outcome = { error: "Expected two numbers with a finite sum", code: "INVALID_ADD" };
      } else {
        outcome = { result: { sum: payload.a + payload.b } };
      }
    } else if (claim.jobType === "demo.flaky") {
      if (typeof payload !== "object" || payload === null || !("failAttempts" in payload) ||
          typeof payload.failAttempts !== "number" || !Number.isInteger(payload.failAttempts) ||
          payload.failAttempts < 0 || payload.failAttempts > 100) {
        outcome = { error: "Expected failAttempts from 0 to 100", code: "INVALID_FLAKY" };
      } else if (claim.attemptNo <= payload.failAttempts) {
        outcome = { error: "Simulated temporary failure", code: "DEMO_TEMPORARY", retryable: true };
      } else {
        outcome = { result: { attemptNo: claim.attemptNo } };
      }
    } else if (typeof payload !== "object" || payload === null || !("durationMs" in payload) ||
               typeof payload.durationMs !== "number" || !Number.isInteger(payload.durationMs) ||
               payload.durationMs < 0 || payload.durationMs > 60_000) {
      outcome = { error: "Expected a duration from 0 to 60000 milliseconds", code: "INVALID_SLEEP" };
    } else {
      // Do not keep a database transaction open while the handler waits.
      await delay(payload.durationMs, undefined, { signal: controller.signal });
      outcome = { result: { durationMs: payload.durationMs } };
    }
  } catch (error) {
    if (!heartbeatError) throw error;
  } finally {
    controller.abort();
    await heartbeat;
  }
  if (heartbeatError) throw heartbeatError;
  if (!await finishJob(pool, claim, outcome)) throw new Error(`Job ${claim.id} could not be finalized: its claim is no longer valid`);
  console.log(JSON.stringify({ jobId: claim.id, workerId, outcome: "result" in outcome ? "attempt_succeeded" : "attempt_failed" }));
  return true;
}
