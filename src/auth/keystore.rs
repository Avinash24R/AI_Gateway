//! Database-backed API keys (tenants + hashed keys).
//!
//! The tenant identity used for rate limits, budgets, usage and every cache
//! key comes from here (or from the env-configured keys), never from the
//! request body or an untrusted header.

use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

/// Keys issued by the gateway start with this prefix. Only tokens that carry
/// it are looked up in the database, so random junk never costs a query.
pub const KEY_PREFIX: &str = "gw_";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRecord {
    pub key_id: Uuid,
    pub tenant: String,
    pub scope: String,
}

#[derive(Debug, Clone)]
pub struct CreatedKey {
    pub key_id: Uuid,
    pub tenant: String,
    pub scope: String,
    /// Shown once; only its hash is stored.
    pub api_key: String,
}

pub fn hash_key(key: &str) -> String {
    Sha256::digest(key.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// 64 hex characters from two random UUIDs (OS CSPRNG) with the gateway prefix.
pub fn generate_key() -> String {
    format!(
        "{KEY_PREFIX}{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    )
}

/// Finds an active (not revoked) key. `Err` means the store is unreachable.
pub async fn lookup(pool: &PgPool, key: &str) -> Result<Option<KeyRecord>, sqlx::Error> {
    if !key.starts_with(KEY_PREFIX) {
        return Ok(None);
    }
    let row = sqlx::query(
        "SELECT k.id, t.name, k.scope FROM api_keys k JOIN tenants t ON t.id = k.tenant_id \
         WHERE k.key_hash = $1 AND k.revoked_at IS NULL",
    )
    .bind(hash_key(key))
    .fetch_optional(pool)
    .await?;

    row.map(|row| {
        Ok(KeyRecord {
            key_id: row.try_get("id")?,
            tenant: row.try_get("name")?,
            scope: row.try_get("scope")?,
        })
    })
    .transpose()
}

pub async fn create(pool: &PgPool, tenant: &str, scope: &str) -> Result<CreatedKey, sqlx::Error> {
    let tenant_id: Uuid = sqlx::query_scalar(
        "INSERT INTO tenants (name) VALUES ($1) \
         ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id",
    )
    .bind(tenant)
    .fetch_one(pool)
    .await?;

    let api_key = generate_key();
    let key_id: Uuid = sqlx::query_scalar(
        "INSERT INTO api_keys (tenant_id, key_hash, scope) VALUES ($1, $2, $3) RETURNING id",
    )
    .bind(tenant_id)
    .bind(hash_key(&api_key))
    .bind(scope)
    .fetch_one(pool)
    .await?;

    Ok(CreatedKey {
        key_id,
        tenant: tenant.to_string(),
        scope: scope.to_string(),
        api_key,
    })
}

/// Returns true when a key was revoked by this call.
pub async fn revoke(pool: &PgPool, key_id: Uuid) -> Result<bool, sqlx::Error> {
    let result =
        sqlx::query("UPDATE api_keys SET revoked_at = NOW() WHERE id = $1 AND revoked_at IS NULL")
            .bind(key_id)
            .execute(pool)
            .await?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_stable_hex_and_keys_are_unique() {
        assert_eq!(hash_key("abc"), hash_key("abc"));
        assert_ne!(hash_key("abc"), hash_key("abd"));
        assert_eq!(hash_key("abc").len(), 64);
        let (a, b) = (generate_key(), generate_key());
        assert_ne!(a, b);
        assert!(a.starts_with(KEY_PREFIX) && a.len() == KEY_PREFIX.len() + 64);
    }
}
