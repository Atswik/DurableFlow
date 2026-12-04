import type { Pool } from "pg";

/** Refuse an overprivileged connection instead of silently weakening event history. */
export async function assertRestrictedRole(pool: Pool): Promise<void> {
  const result = await pool.query<{ unsafe: boolean }>(`SELECT
    has_table_privilege(current_user, 'job_events', 'UPDATE') OR
    has_table_privilege(current_user, 'job_events', 'DELETE') OR
    has_table_privilege(current_user, 'job_events', 'TRUNCATE') OR
    has_schema_privilege(current_user, current_schema(), 'CREATE') AS unsafe`);
  if (result.rows[0].unsafe) {
    await pool.end();
    throw new Error("APP_DATABASE_URL must use a restricted role without event modification or schema creation privileges");
  }
}
