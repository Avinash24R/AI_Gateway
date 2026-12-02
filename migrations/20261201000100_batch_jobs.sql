-- Async batch lane: one row per prompt, claimed by background workers with
-- FOR UPDATE SKIP LOCKED so several workers never process the same item.
CREATE TABLE batch_jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    batch_id UUID NOT NULL,
    item_index INTEGER NOT NULL,
    client_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    request JSONB NOT NULL,
    response JSONB,
    error TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    UNIQUE (batch_id, item_index)
);

CREATE INDEX batch_jobs_claim_idx ON batch_jobs (status, created_at, item_index);
CREATE INDEX batch_jobs_batch_idx ON batch_jobs (batch_id);
