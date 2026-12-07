ALTER TABLE job_executions
    ADD COLUMN lease_token UUID;

ALTER TABLE job_executions
    DROP CONSTRAINT IF EXISTS job_executions_idempotency_key_key;

CREATE UNIQUE INDEX uq_job_executions_job_idempotency
    ON job_executions (job_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
