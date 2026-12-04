-- This local login owns no tables. Migrations run as the separate database owner.
-- Role names are cluster-wide: fail rather than modify an existing unrelated role.
CREATE ROLE durableflow_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;

DO $$ BEGIN
  EXECUTE format('GRANT USAGE ON SCHEMA %I TO durableflow_app', current_schema());
END $$;
GRANT SELECT, INSERT, UPDATE ON jobs, job_attempts TO durableflow_app;
GRANT SELECT, INSERT ON job_events TO durableflow_app;
GRANT USAGE ON SEQUENCE job_events_id_seq TO durableflow_app;
