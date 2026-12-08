//! Admin endpoints for database-backed API keys (behind `GATEWAY_ADMIN_KEY`).

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    auth::keystore,
    config::settings::{DEFAULT_SCOPE, is_valid_identifier},
    errors::app_error::{AppError, AppErrorKind},
    services::ollama::AppState,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateKeyRequest {
    pub tenant: String,
    #[serde(default)]
    pub scope: Option<String>,
}

fn fail(kind: AppErrorKind, request_id: String) -> Response {
    AppError { kind, request_id }.into_response()
}

/// `POST /v1/admin/keys` -> creates a key (and the tenant if new). The
/// plaintext key is returned once and cannot be recovered later.
pub async fn create_key(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Json(body): Json<CreateKeyRequest>,
) -> Response {
    let scope = body.scope.unwrap_or_else(|| DEFAULT_SCOPE.to_string());
    if !is_valid_identifier(&body.tenant) || !is_valid_identifier(&scope) {
        return fail(
            AppErrorKind::InvalidRequest(
                "tenant and scope must be 1-64 characters of letters, digits, '-', '_' or '.'",
            ),
            request_id,
        );
    }
    if state
        .settings
        .clients
        .iter()
        .any(|c| c.client_id == body.tenant)
    {
        return fail(
            AppErrorKind::InvalidRequest(
                "tenant name is already used by a client configured in GATEWAY_API_KEYS",
            ),
            request_id,
        );
    }
    match keystore::create(&state.db, &body.tenant, &scope).await {
        Ok(created) => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "key_id": created.key_id,
                "tenant": created.tenant,
                "scope": created.scope,
                "api_key": created.api_key,
                "note": "Store this key now. It is not shown again.",
            })),
        )
            .into_response(),
        Err(err) => {
            eprintln!("creating api key failed: {err}");
            fail(AppErrorKind::InternalServerError, request_id)
        }
    }
}

/// `POST /v1/admin/keys/{key_id}/revoke`
pub async fn revoke_key(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    Path(key_id): Path<Uuid>,
) -> Response {
    match keystore::revoke(&state.db, key_id).await {
        Ok(true) => Json(serde_json::json!({ "key_id": key_id, "revoked": true })).into_response(),
        Ok(false) => fail(AppErrorKind::NotFound, request_id),
        Err(err) => {
            eprintln!("revoking api key failed: {err}");
            fail(AppErrorKind::InternalServerError, request_id)
        }
    }
}
