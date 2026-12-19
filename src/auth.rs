use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, Response, StatusCode, header};
use axum::middleware::Next;
use serde_json::json;

use crate::config::TokenPrincipal;
use crate::state::AppState;

/// Fail-closed ConnectRPC authorization middleware backed by the generated
/// `yezelhlev::required_scope_for_procedure` lookup table.
pub async fn require_scope_middleware(
    State(state): State<Arc<AppState>>,
    mut req: Request<Body>,
    next: Next,
) -> Response<Body> {
    let path = req.uri().path();
    if path == "/healthz" {
        return next.run(req).await;
    }

    let Some(required_scope) = yezelhlev::required_scope_for_procedure(path) else {
        return connect_error_response(
            StatusCode::NOT_FOUND,
            "unimplemented",
            format!("unknown or unregistered ConnectRPC procedure: {path}"),
        );
    };

    let Some(auth_header) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return connect_error_response(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "missing Authorization Bearer token",
        );
    };

    let Some(token) = auth_header.strip_prefix("Bearer ").map(str::trim) else {
        return connect_error_response(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "Authorization header must use Bearer scheme",
        );
    };

    let Some(principal) = state.config.tokens.get(token).cloned() else {
        return connect_error_response(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "invalid Bearer token",
        );
    };

    if !principal.scopes.contains(&required_scope) {
        return connect_error_response(
            StatusCode::FORBIDDEN,
            "permission_denied",
            format!(
                "principal '{}' lacks required scope {:?}",
                principal.label, required_scope
            ),
        );
    }

    req.extensions_mut().insert::<TokenPrincipal>(principal);
    next.run(req).await
}

fn connect_error_response(status: StatusCode, code: &str, message: impl Into<String>) -> Response<Body> {
    let payload = json!({
        "code": code,
        "message": message.into(),
    })
    .to_string();

    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload))
        .expect("valid static response")
}
