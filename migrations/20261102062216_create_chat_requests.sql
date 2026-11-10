CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE chat_requests (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id UUID NOT NULL UNIQUE,
    completion_id TEXT,
    model TEXT NOT NULL,
    status TEXT NOT NULL
        CHECK (status IN ('success', 'failed')),
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    total_tokens INTEGER,
    latency_ms BIGINT NOT NULL,
    error_code TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);