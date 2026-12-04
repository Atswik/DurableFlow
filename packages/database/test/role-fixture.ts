import type { Pool } from "pg";

// Temporary schemas need their own grants; the real migration grants the application schema.
export async function grantTestSchema(pool: Pool, schema: string): Promise<void> {
  if (!/^test_[0-9a-f]{32}$/.test(schema)) throw new Error("Invalid test schema");
  await pool.query(`GRANT USAGE ON SCHEMA "${schema}" TO durableflow_app`);
  await pool.query(`GRANT SELECT, INSERT, UPDATE ON "${schema}".jobs, "${schema}".job_attempts TO durableflow_app`);
  await pool.query(`GRANT SELECT, INSERT ON "${schema}".job_events TO durableflow_app`);
  await pool.query(`GRANT USAGE ON SEQUENCE "${schema}".job_events_id_seq TO durableflow_app`);
}
