

use axum::{
    extract::{ Request, State},
    http::{header::{HeaderMap, AUTHORIZATION}, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json
};
use reqwest::header;
use serde_json::json;
use subtle::ConstantTimeEq;


use crate::services::ollama::AppState;

fn extract_api_key(headers: &HeaderMap) -> Option<String> {
    if let Some(val) = headers.get(AUTHORIZATION){
        let auth = val.to_str().ok()?;//bytes to string
        let (scheme, token) = auth.split_once(' ')?;
        if scheme.eq_ignore_ascii_case("Bearer"){
            let token = token.trim();
            if !token.is_empty(){
                return Some(token.to_string());
            }
        }
    }
    
    headers.get("x-api-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub async fn require_api_key(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, Response>{
    let provided = match extract_api_key(request.headers()){
        Some(val) => val,
        None => {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "unauthorized",
                    "message": "Missing or invalid API key. Use Authorization: Bearer YOUR_API_KEY"
                }))
            ).into_response());
        }
    };
    let expected = state.settings.gateway_api_key.as_bytes();
    let provided = provided.as_bytes();
    let is_valid = provided.len() == expected.len() && bool::from(provided.ct_eq(expected));

    if !is_valid {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": "unauthorized",
                "message": "Invalid API key. The supplied secret does not match the configured gateway key."
            })),
        ).into_response());
    }
    Ok(next.run(request).await)

}