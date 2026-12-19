pub mod helpers;
pub mod inbox;
pub mod mandate_control;
pub mod mandate_lease;
pub mod radar;
pub mod runner;
pub mod spool;

use std::sync::Arc;

use axum::routing::get;
use axum::{Router as AxumRouter, middleware};
use connectrpc::{ConnectRpcService, Router as ConnectRouter};

use crate::auth::require_scope_middleware;
use crate::services::inbox::InboxServiceImpl;
use crate::services::mandate_control::MandateControlServiceImpl;
use crate::services::mandate_lease::MandateLeaseServiceImpl;
use crate::services::radar::RadarServiceImpl;
use crate::services::runner::RunnerServiceImpl;
use crate::services::spool::SpoolServiceImpl;
use crate::state::AppState;

pub fn build_app(state: Arc<AppState>) -> AxumRouter {
    let connect_router = ConnectRouter::new()
        .add_service(Arc::new(RunnerServiceImpl {
            state: Arc::clone(&state),
        }))
        .add_service(Arc::new(MandateLeaseServiceImpl {
            state: Arc::clone(&state),
        }))
        .add_service(Arc::new(SpoolServiceImpl {
            state: Arc::clone(&state),
        }))
        .add_service(Arc::new(MandateControlServiceImpl {
            state: Arc::clone(&state),
        }))
        .add_service(Arc::new(InboxServiceImpl {
            state: Arc::clone(&state),
        }))
        .add_service(Arc::new(RadarServiceImpl {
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
