import { assertRestrictedRole } from "@durableflow/database/security";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { buildApp } from "./app.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.APP_DATABASE_URL) throw new Error("APP_DATABASE_URL is required; update .env from .env.example and run npm run db:migrate.");

const pool = new pg.Pool({ connectionString: process.env.APP_DATABASE_URL });
await assertRestrictedRole(pool);
const app = buildApp(pool);
app.addHook("onClose", async () => { await pool.end(); });

try {
  await app.listen({ port: 4000, host: "127.0.0.1" });
} catch (error) {
  app.log.error(error);
  await app.close();
  process.exitCode = 1;
}

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => { void app.close(); });
}
