use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use tower::ServiceExt;

use ordo::config::Config;
use ordo::services::build_app;
use ordo::state::AppState;

fn make_test_app() -> axum::Router {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("ordo-test-{}", uuid::Uuid::new_v4()));
    let cfg = Config::for_tests(dir.join("ordo.db"), dir.join("spool"));
    let state = Arc::new(AppState::initialize(cfg).expect("init AppState"));
    build_app(state)
}

#[tokio::test]
async fn healthz_and_fail_closed_scope_guard_work() {
    let app = make_test_app();

    // 1. Health check is open
    let res = app
        .clone()
        .oneshot(Request::builder().uri("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // 2. Missing token -> 401
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/yezelhlev.ordo.orgy.v1.RunnerService/RegisterRunner")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 3. Wrong scope token (giftia token calling runner endpoint) -> 403
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/yezelhlev.ordo.orgy.v1.RunnerService/RegisterRunner")
                .header(header::AUTHORIZATION, "Bearer dev-giftia-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // 4. Valid runner token -> RegisterRunner succeeds (Connect JSON protocol)
    let boot_id = uuid::Uuid::new_v4().to_string();
    let body = serde_json::json!({
        "nodeId": "local-win-01",
        "bootId": boot_id,
        "profile": "RUNNER_PROFILE_FULL",
        "capabilities": ["sandbox.worktree", "harness.dsh"],
        "maxConcurrency": 2,
        "version": "0.1.0"
    })
    .to_string();

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/yezelhlev.ordo.orgy.v1.RunnerService/RegisterRunner")
                .header(header::AUTHORIZATION, "Bearer dev-runner-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // 5. Heartbeat succeeds for registered (node_id, boot_id)
    let hb_body = serde_json::json!({
        "nodeId": "local-win-01",
        "bootId": boot_id,
        "activeLeaseIds": [],
        "availableSlots": 2,
        "observedAt": chrono::Utc::now().to_rfc3339()
    })
    .to_string();

    let res = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/yezelhlev.ordo.orgy.v1.RunnerService/Heartbeat")
                .header(header::AUTHORIZATION, "Bearer dev-runner-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(hb_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}
