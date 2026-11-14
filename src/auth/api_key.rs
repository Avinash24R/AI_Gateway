use axum::http::{header::{HeaderMap, AUTHORIZATION}};

use subtle::ConstantTimeEq;

pub fn extract_api_key(headers: &HeaderMap) -> Option<String> {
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

pub fn validate_api_key(provided: &str, expected: &str) -> bool {
    provided.len() == expected.len()
        && bool::from(provided.as_bytes().ct_eq(expected.as_bytes()))
}

