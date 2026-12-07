CREATE TABLE job_definitions (
    id UUID PRIMARY KEY,
    name VARCHAR(120) NOT NULL UNIQUE,
    description VARCHAR(500),
    handler_type VARCHAR(60) NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    cron_expression VARCHAR(100),
    timezone VARCHAR(64) NOT NULL DEFAULT 'UTC',
    max_retries INT NOT NULL DEFAULT 3,
    initial_backoff_ms BIGINT NOT NULL DEFAULT 1000,
    backoff_multiplier DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    max_backoff_ms BIGINT NOT NULL DEFAULT 60000,
    lease_duration_seconds INT NOT NULL DEFAULT 30,
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    next_run_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    version BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX idx_job_definitions_status_next_run
    ON job_definitions (status, next_run_at);

CREATE TABLE job_executions (
    id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES job_definitions(id) ON DELETE CASCADE,
    idempotency_key VARCHAR(200) UNIQUE,
    status VARCHAR(30) NOT NULL,
    attempt_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    payload_json TEXT NOT NULL DEFAULT '{}',
    scheduled_for TIMESTAMP WITH TIME ZONE NOT NULL,
    locked_by VARCHAR(120),
    lease_expires_at TIMESTAMP WITH TIME ZONE,
    heartbeat_at TIMESTAMP WITH TIME ZONE,
    started_at TIMESTAMP WITH TIME ZONE,
    finished_at TIMESTAMP WITH TIME ZONE,
    last_error TEXT,
    result_json TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_job_executions_claim
    ON job_executions (status, scheduled_for)
    WHERE status IN ('PENDING', 'RETRY_SCHEDULED');

CREATE INDEX idx_job_executions_lease_expiry
    ON job_executions (status, lease_expires_at)
    WHERE status IN ('LEASED', 'RUNNING');

CREATE INDEX idx_job_executions_job_id
    ON job_executions (job_id, created_at DESC);

CREATE TABLE dead_letter_jobs (
    id UUID PRIMARY KEY,
    execution_id UUID NOT NULL UNIQUE REFERENCES job_executions(id) ON DELETE CASCADE,
    job_id UUID NOT NULL REFERENCES job_definitions(id) ON DELETE CASCADE,
    job_name VARCHAR(120) NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    failure_reason TEXT NOT NULL,
    attempt_count INT NOT NULL,
    failed_at TIMESTAMP WITH TIME ZONE NOT NULL,
    requeued_at TIMESTAMP WITH TIME ZONE,
    requeued_execution_id UUID
);

CREATE INDEX idx_dead_letter_jobs_failed_at
    ON dead_letter_jobs (failed_at DESC);

CREATE TABLE worker_nodes (
    worker_id VARCHAR(120) PRIMARY KEY,
    hostname VARCHAR(200) NOT NULL,
    status VARCHAR(20) NOT NULL,
    active_leases INT NOT NULL DEFAULT 0,
    last_heartbeat_at TIMESTAMP WITH TIME ZONE NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE NOT NULL
);
