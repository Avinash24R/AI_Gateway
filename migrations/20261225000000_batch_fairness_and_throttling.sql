ALTER TABLE batch_jobs
    ADD COLUMN run_after TIMESTAMPTZ,
    ADD COLUMN throttled_since TIMESTAMPTZ;

CREATE TABLE batch_client_turns (
    client_id TEXT PRIMARY KEY,
    last_served TIMESTAMPTZ
);

INSERT INTO batch_client_turns (client_id, last_served)
SELECT client_id, MAX(started_at)
FROM batch_jobs
GROUP BY client_id;

CREATE INDEX idx_batch_jobs_runnable
    ON batch_jobs (client_id, created_at, item_index)
    WHERE status IN ('queued', 'running');

CREATE TABLE batch_pause (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    resume_at TIMESTAMPTZ NOT NULL
);