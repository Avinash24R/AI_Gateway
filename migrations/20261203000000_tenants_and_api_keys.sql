-- Database-backed API keys. Only a SHA-256 hash of each key is stored; the
-- plaintext is shown once at creation. Revoking a key takes effect on the
-- next request because every request looks the key up.
CREATE TABLE IF NOT EXISTS tenants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL REFERENCES tenants(id),
    key_hash TEXT NOT NULL UNIQUE,
    scope TEXT NOT NULL DEFAULT 'default',
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS api_keys_tenant_idx ON api_keys (tenant_id);

-- The authorization scope travels with batch items so cached answers made
-- for a batch are partitioned exactly like interactive ones.
ALTER TABLE batch_jobs ADD COLUMN IF NOT EXISTS scope TEXT NOT NULL DEFAULT 'default';
