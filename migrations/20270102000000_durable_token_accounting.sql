CREATE TABLE IF NOT EXISTS token_budget_daily (
    client_id TEXT NOT NULL,
    budget_date DATE NOT NULL,
    used_tokens BIGINT NOT NULL DEFAULT 0 CHECK (used_tokens >= 0),
    reserved_tokens BIGINT NOT NULL DEFAULT 0 CHECK (reserved_tokens >= 0),
    PRIMARY KEY (client_id, budget_date)
);

CREATE TABLE IF NOT EXISTS budget_reservations (
    reservation_id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    request_id UUID NOT NULL,
    client_id TEXT NOT NULL,
    budget_date DATE NOT NULL,
    reserved_tokens BIGINT NOT NULL CHECK (reserved_tokens > 0),
    actual_tokens BIGINT,
    status TEXT NOT NULL DEFAULT 'reserved'
        CHECK (status IN ('reserved', 'settled', 'unknown', 'released')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    settled_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS budget_reservations_client_created_idx
    ON budget_reservations (client_id, created_at DESC);

CREATE TABLE IF NOT EXISTS usage_events (
    event_id UUID PRIMARY KEY,
    reservation_id UUID NOT NULL UNIQUE REFERENCES budget_reservations(reservation_id),
    request_id UUID NOT NULL,
    client_id TEXT NOT NULL,
    budget_date DATE NOT NULL,
    tokens BIGINT NOT NULL CHECK (tokens >= 0),
    usage_source TEXT NOT NULL CHECK (usage_source IN ('provider_reported', 'conservative_estimate')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS usage_events_client_created_idx
    ON usage_events (client_id, created_at DESC);
