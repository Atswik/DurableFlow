import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL || !process.env.APP_DATABASE_URL) {
  throw new Error("DATABASE_URL and APP_DATABASE_URL are required; update .env from .env.example.");
}
const adminUrl = new URL(process.env.DATABASE_URL);
const appUrl = new URL(process.env.APP_DATABASE_URL);
if (decodeURIComponent(appUrl.username) !== "durableflow_app" || !appUrl.password ||
    appUrl.hostname !== adminUrl.hostname || (appUrl.port || "5432") !== (adminUrl.port || "5432") ||
    appUrl.pathname !== adminUrl.pathname) {
  throw new Error("APP_DATABASE_URL must use durableflow_app with a password on the same database as DATABASE_URL.");
}

const migrationsDir = fileURLToPath(new URL("../migrations/", import.meta.url));
const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
await client.connect();
try {
  // A session lock prevents two runners from applying migrations at once.
  await client.query("SELECT pg_advisory_lock(1836412775)");
  await client.query(`CREATE TABLE IF NOT EXISTS schema_migrations (
    name TEXT PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
  )`);
  const files = (await readdir(migrationsDir)).filter((file) => /^\d+.*\.sql$/.test(file)).sort();
  for (const file of files) {
    const sql = await readFile(new URL(`../migrations/${file}`, import.meta.url), "utf8");
    const checksum = createHash("sha256").update(sql).digest("hex");
    const existing = await client.query<{ checksum: string }>("SELECT checksum FROM schema_migrations WHERE name = $1", [file]);
    if (existing.rows.length) {
      if (existing.rows[0].checksum !== checksum) throw new Error(`Applied migration has changed: ${file}`);
      console.log(`Already applied: ${file}`);
      continue;
    }
    // The SQL and its migration record commit together, or neither does.
    await client.query("BEGIN");
    try {
      await client.query(sql);
      await client.query("INSERT INTO schema_migrations (name, checksum) VALUES ($1, $2)", [file, checksum]);
      await client.query("COMMIT");
      console.log(`Applied: ${file}`);
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    }
  }
  // PostgreSQL utility statements do not accept a password as a bind parameter.
  // format(%L) quotes it server-side; never log the resulting statement.
  const statement = await client.query<{ sql: string }>(
    "SELECT format('ALTER ROLE durableflow_app PASSWORD %L', $1::text) AS sql",
    [decodeURIComponent(appUrl.password)],
  );
  await client.query(statement.rows[0].sql);
  console.log("Application role configured");
} finally {
  // Closing the session also releases the advisory lock, including on errors.
  await client.end();
}
