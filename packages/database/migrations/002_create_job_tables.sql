-- Current state is stored separately from the history of attempts and events.
CREATE TABLE jobs (
  id UUID PRIMARY KEY,
  tenant_id TEXT NOT NULL DEFAULT 'local',
  job_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  result JSONB,
  status TEXT NOT NULL CHECK (status IN
    ('pending', 'running', 'retry_wait', 'succeeded', 'failed', 'canceled')),
  priority INTEGER NOT NULL DEFAULT 0,
  run_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 100),
  attempts_started INTEGER NOT NULL DEFAULT 0 CHECK (attempts_started >= 0),
  current_attempt_id UUID,
  worker_id TEXT,
  lease_token UUID,
  lease_expires_at TIMESTAMPTZ,
  idempotency_key TEXT,
  last_error JSONB,
  next_event_seq BIGINT NOT NULL DEFAULT 1 CHECK (next_event_seq >= 1),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  CONSTRAINT job_lease_consistency CHECK (
    status <> 'running' OR
    (worker_id IS NOT NULL AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
  )
);

CREATE UNIQUE INDEX jobs_submission_idempotency_unique
  ON jobs (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX jobs_claimable_idx ON jobs (priority DESC, run_at ASC, created_at ASC)
  WHERE status IN ('pending', 'retry_wait');
CREATE INDEX jobs_list_idx ON jobs (created_at DESC, id DESC);

CREATE TABLE job_attempts (
  id UUID PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES jobs(id),
  attempt_no INTEGER NOT NULL CHECK (attempt_no >= 1),
  worker_id TEXT NOT NULL,
  lease_token UUID NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'expired', 'canceled')),
  started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  ended_at TIMESTAMPTZ,
  duration_ms BIGINT,
  error_code TEXT,
  error_message TEXT,
  error_details JSONB,
  result_summary JSONB,
  UNIQUE (job_id, attempt_no),
  UNIQUE (job_id, id)
);
CREATE INDEX job_attempts_job_idx ON job_attempts (job_id, attempt_no DESC);

-- The composite foreign key prevents a job from pointing at another job's attempt.
ALTER TABLE jobs ADD CONSTRAINT jobs_current_attempt_fk
  FOREIGN KEY (id, current_attempt_id) REFERENCES job_attempts (job_id, id);

CREATE TABLE job_events (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES jobs(id),
  sequence_no BIGINT NOT NULL CHECK (sequence_no >= 1),
  attempt_id UUID,
  workflow_run_id UUID,
  step_run_id UUID,
  event_type TEXT NOT NULL,
  actor_type TEXT NOT NULL CHECK (actor_type IN ('api', 'worker', 'scheduler', 'recovery', 'user', 'system')),
  actor_id TEXT,
  message TEXT,
  details JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(details) = 'object'),
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  request_id TEXT,
  trace_id TEXT,
  schema_version INTEGER NOT NULL DEFAULT 1,
  UNIQUE (job_id, sequence_no),
  FOREIGN KEY (job_id, attempt_id) REFERENCES job_attempts (job_id, id)
);
-- The unique constraint above also provides the (job_id, sequence_no) index.
CREATE INDEX job_events_job_cursor_idx ON job_events (job_id, id);
CREATE INDEX job_events_workflow_idx ON job_events (workflow_run_id, id)
  WHERE workflow_run_id IS NOT NULL;
CREATE INDEX job_events_attempt_idx ON job_events (attempt_id, id)
  WHERE attempt_id IS NOT NULL;
