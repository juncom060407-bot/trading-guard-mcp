//! HTTP server: POST /mcp and GET /health, with optional bearer authentication.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::engine::Engine;
use crate::mcp;

/// Maximum accepted HTTP request body size for `POST /mcp` (1 MiB).
pub const MAX_BODY_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub struct AppState {
    pub engine: Arc<Engine>,
    /// SHA-256 of the configured bearer token, if authentication is enabled.
    pub token_hash: Option<[u8; 32]>,
}

impl AppState {
    pub fn new(engine: Arc<Engine>, token: Option<&str>) -> Self {
        let token_hash = token
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(|t| Sha256::digest(t.as_bytes()).into());
        Self { engine, token_hash }
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/mcp", post(mcp_endpoint))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let status = state.engine.status(chrono::Utc::now()).await;
    Json(json!({
        "status": "ok",
        "service": mcp::SERVER_NAME,
        "version": mcp::SERVER_VERSION,
        "paused": status.paused,
        "dry_run": status.dry_run,
        "auth_required": state.token_hash.is_some(),
    }))
}

/// Constant-time bearer check over SHA-256 digests (RFC 9110 case-insensitive scheme).
pub fn bearer_authorized(headers: &HeaderMap, expected: &[u8; 32]) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, token)) = value.trim().split_once(char::is_whitespace) else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    let token = token.trim();
    if token.is_empty() {
        return false;
    }
    let presented: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    presented.ct_eq(expected).into()
}

async fn mcp_endpoint(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    if let Some(expected) = &state.token_hash {
        if !bearer_authorized(&headers, expected) {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32001, "message": "unauthorized" }
                })),
            )
                .into_response();
        }
    }
    match mcp::handle_body(&state.engine, &body).await {
        Some(value) => (StatusCode::OK, Json(value)).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}
