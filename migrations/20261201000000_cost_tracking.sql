-- Cost accounting + routing metadata for every request the gateway serves.
ALTER TABLE chat_requests
    ADD COLUMN IF NOT EXISTS client_id TEXT NOT NULL DEFAULT 'default-client',
    ADD COLUMN IF NOT EXISTS requested_model TEXT,
    ADD COLUMN IF NOT EXISTS route TEXT NOT NULL DEFAULT 'explicit',
    ADD COLUMN IF NOT EXISTS cache_layer TEXT,
    ADD COLUMN IF NOT EXISTS origin TEXT NOT NULL DEFAULT 'interactive',
    ADD COLUMN IF NOT EXISTS cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS baseline_cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0;

ALTER TABLE chat_requests
    DROP CONSTRAINT IF EXISTS chat_requests_cache_layer_check;
ALTER TABLE chat_requests
    ADD CONSTRAINT chat_requests_cache_layer_check
    CHECK (cache_layer IS NULL OR cache_layer IN ('exact', 'semantic'));

CREATE INDEX IF NOT EXISTS chat_requests_created_at_idx
    ON chat_requests (created_at DESC);
CREATE INDEX IF NOT EXISTS chat_requests_client_created_idx
    ON chat_requests (client_id, created_at DESC);
