pub mod runner;

use std::sync::Arc;

use axum::routing::get;
use axum::{Router as AxumRouter, middleware};
use connectrpc::{ConnectRpcService, Router as ConnectRouter};

use crate::auth::require_scope_middleware;
use crate::services::runner::RunnerServiceImpl;
use crate::state::AppState;

pub fn build_app(state: Arc<AppState>) -> AxumRouter {
    let connect_router = ConnectRouter::new()
        .add_service(Arc::new(RunnerServiceImpl {
            state: Arc::clone(&state),
        }));

    let connect_service = ConnectRpcService::new(connect_router);

    AxumRouter::new()
        .route("/healthz", get(|| async { "ok" }))
        .fallback_service(connect_service)
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_scope_middleware,
        ))
}
