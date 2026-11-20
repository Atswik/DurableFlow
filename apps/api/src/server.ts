import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { buildApp } from "./app.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is required; copy .env.example to .env first.");

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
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
