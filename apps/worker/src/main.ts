import { assertRestrictedRole } from "@durableflow/database/security";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { processOneJob } from "./worker.js";
import { recoverExpiredJob } from "@durableflow/database/worker";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.APP_DATABASE_URL) throw new Error("APP_DATABASE_URL is required; update .env from .env.example and run npm run db:migrate.");
const pool = new pg.Pool({ connectionString: process.env.APP_DATABASE_URL });
await assertRestrictedRole(pool);
const workerId = `worker-${randomUUID()}`;
let stopping = false;
for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => { stopping = true; });
console.log(JSON.stringify({ workerId, message: "Worker started" }));
try {
  while (!stopping) {
    try {
      // Check one expired job between handlers; busy workers cannot recover other jobs.
      const recovered = await recoverExpiredJob(pool, workerId);
      if (recovered) console.log(JSON.stringify({ workerId, jobId: recovered, message: "Expired job recovered" }));
      if (!await processOneJob(pool, workerId)) await delay(1000);
    }
    catch (error) {
      console.error(JSON.stringify({ workerId, message: "Worker error", error: error instanceof Error ? error.message : "Unknown error" }));
      await delay(1000);
    }
  }
} finally { await pool.end(); }
