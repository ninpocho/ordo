use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use buffa::MessageField;
use connectrpc::Protocol;
use connectrpc::client::{ClientBody, ClientConfig, ClientTransport, Http2Connection};
use http::{HeaderValue, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use yezelhlev::common::v1::{BudgetUsage, TrustLevel};
use yezelhlev::connect::ordo::giftia::v1::{InboxServiceClient, MandateControlServiceClient};
use yezelhlev::connect::ordo::orgy::v1::{MandateLeaseServiceClient, RunnerServiceClient};
use yezelhlev::ordo::giftia::v1::{
    ApprovalActionType, ApprovalActor, CancelMandateRequest, CreateMandateRequest,
    GetLatestDigestRequest, GetMandateRequest, ListTriageInboxRequest, MandateStatus,
    SubmitApprovalActionRequest, WatchMandateEventsRequest,
};
use yezelhlev::ordo::orgy::v1::{
    BudgetCap, CodeTaskSpec, CompleteMandateLeaseRequest, ExecutionStage, Mandate, MandateOutcome,
    PullMandateLeaseRequest, RegisterRunnerRequest, RunnerProfile, mandate,
};

use ordo::config::Config;
use ordo::services::build_app;
use ordo::state::AppState;

#[derive(Clone)]
struct BearerTransport<T> {
    inner: T,
    bearer: HeaderValue,
}

impl<T> BearerTransport<T> {
    fn new(inner: T, token: &str) -> Self {
        Self {
            inner,
            bearer: HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        }
    }
}

impl<T: ClientTransport> ClientTransport for BearerTransport<T> {
    type ResponseBody = T::ResponseBody;
    type Error = T::Error;

    fn send(
        &self,
        mut request: http::Request<ClientBody>,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<http::Response<Self::ResponseBody>, Self::Error>,
                > + Send
                + 'static,
        >,
    > {
        request
            .headers_mut()
            .insert(header::AUTHORIZATION, self.bearer.clone());
        self.inner.send(request)
    }
}

async fn spawn_ordo_with_state() -> (SocketAddr, Arc<AppState>) {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("ordo-hardening-{}", uuid::Uuid::new_v4()));
    let cfg = Config::for_tests(dir.join("ordo.db"), dir.join("spool"));
    let state = Arc::new(AppState::initialize(cfg).expect("init AppState"));
    let app = build_app(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let svc = TowerToHyperService::new(app.clone());
            tokio::spawn(async move {
                let _ = AutoConnBuilder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (addr, state)
}

#[tokio::test]
async fn p0_p1_bound_node_race_guards_oco_gate_digest_reuse_and_stream_close() {
    let (addr, state) = spawn_ordo_with_state().await;
    let uri: http::Uri = format!("http://{addr}").parse().unwrap();
    let h2 = Http2Connection::connect_plaintext(uri.clone())
        .await
        .unwrap()
        .shared(1024);

    let oracle_tr = BearerTransport::new(h2.clone(), "bound-oracle-token");
    let dev_runner_tr = BearerTransport::new(h2.clone(), "dev-runner-token");
    let giftia_tr = BearerTransport::new(h2, "dev-giftia-token");
    let cfg = ClientConfig::new(uri).with_protocol(Protocol::Connect);

    let oracle_runner = RunnerServiceClient::new(oracle_tr.clone(), cfg.clone());
    let runner_cli = RunnerServiceClient::new(dev_runner_tr.clone(), cfg.clone());
    let lease_cli = MandateLeaseServiceClient::new(dev_runner_tr, cfg.clone());
    let control_cli = MandateControlServiceClient::new(giftia_tr.clone(), cfg.clone());
    let inbox_cli = InboxServiceClient::new(giftia_tr, cfg);

    // 1. P1-1: Token bound to 'oracle-exec-01' CANNOT impersonate 'local-win-01'
    let impersonate = oracle_runner
        .register_runner(RegisterRunnerRequest {
            node_id: "local-win-01".into(),
            boot_id: uuid::Uuid::new_v4().to_string(),
            profile: buffa::EnumValue::Known(RunnerProfile::Full),
            capabilities: vec!["harness.dsh".into()],
            max_concurrency: 1,
            version: "0.1.0".into(),
            ..Default::default()
        })
        .await
        .expect_err("bound token must not impersonate another node_id");
    assert_eq!(impersonate.code, connectrpc::ErrorCode::PermissionDenied);

    // Register legitimately as oracle-exec-01 succeeds
    let oracle_boot = uuid::Uuid::new_v4().to_string();
    oracle_runner
        .register_runner(RegisterRunnerRequest {
            node_id: "oracle-exec-01".into(),
            boot_id: oracle_boot,
            profile: buffa::EnumValue::Known(RunnerProfile::Lite),
            capabilities: vec!["harness.dsh".into()],
            max_concurrency: 1,
            version: "0.1.0".into(),
            ..Default::default()
        })
        .await
        .expect("bound token succeeds for its own node_id");

    // Register local-win-01
    let local_boot = uuid::Uuid::new_v4().to_string();
    runner_cli
        .register_runner(RegisterRunnerRequest {
            node_id: "local-win-01".into(),
            boot_id: local_boot.clone(),
            profile: buffa::EnumValue::Known(RunnerProfile::Full),
            capabilities: vec!["harness.agy".into()],
            max_concurrency: 2,
            version: "0.1.0".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    // 2. P1-3 (Cancel vs Late Complete) + P1-5 (WatchMandateEvents closes on terminal status)
    let m_cancel_id = uuid::Uuid::new_v4().to_string();
    control_cli
        .create_mandate(CreateMandateRequest {
            idempotency_key: "hardening-cancel-1".into(),
            mandate: MessageField::some(Mandate {
                mandate_id: m_cancel_id.clone(),
                stage: buffa::EnumValue::Known(ExecutionStage::Commit),
                required_capabilities: vec!["harness.agy".into()],
                min_trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                budget_cap: MessageField::some(BudgetCap {
                    max_cost_usd: 1.0,
                    max_wall_seconds: 120,
                    ..Default::default()
                }),
                spec: Some(mandate::Spec::CodeTask(Box::new(CodeTaskSpec {
                    repo_url: "git@github.com:ninpocho/demo.git".into(),
                    base_ref: "master".into(),
                    goal_summary: "Cancel race test".into(),
                    ..Default::default()
                }))),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();

    let mut watch = control_cli
        .watch_mandate_events(WatchMandateEventsRequest {
            mandate_id: m_cancel_id.clone(),
            after_seq: 0,
            ..Default::default()
        })
        .await
        .unwrap();

    let lease = lease_cli
        .pull_mandate_lease(PullMandateLeaseRequest {
            node_id: "local-win-01".into(),
            boot_id: local_boot.clone(),
            capabilities: vec!["harness.agy".into()],
            max_items: 1,
            requested_ttl_seconds: 60,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .leases
        .pop()
        .unwrap();

    // Owner cancels mandate while leased
    control_cli
        .cancel_mandate(CancelMandateRequest {
            mandate_id: m_cancel_id.clone(),
            reason: Some("owner aborted".into()),
            ..Default::default()
        })
        .await
        .unwrap();

    // WatchMandateEvents stream MUST close cleanly once mandate becomes terminal (Cancelled)
    let stream_end = tokio::time::timeout(Duration::from_secs(3), watch.message())
        .await
        .expect("watch stream must close on terminal state")
        .expect("clean stream close");
    assert!(stream_end.is_none(), "expected EOF on cancelled mandate");

    // Late runner submits Succeeded on aborted lease -> MUST NOT resurrect mandate or add triage item!
    let late = lease_cli
        .complete_mandate_lease(CompleteMandateLeaseRequest {
            lease_id: lease.lease_id,
            node_id: "local-win-01".into(),
            boot_id: local_boot.clone(),
            outcome: buffa::EnumValue::Known(MandateOutcome::Succeeded),
            summary: Some("stale late result".into()),
            usage: MessageField::some(BudgetUsage {
                wall_ms: 1000,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!late.settled, "aborted lease must report settled=false");

    let rec = control_cli
        .get_mandate(GetMandateRequest {
            mandate_id: m_cancel_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .record;
    assert_eq!(rec.status.to_i32(), MandateStatus::Cancelled as i32);

    let inbox_after_cancel = inbox_cli
        .list_triage_inbox(ListTriageInboxRequest::default())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(inbox_after_cancel.total_pending, 0);

    // 3. P1-3 (Duplicate cross-channel approval guard) + P1-4 (GetLatestDigest idempotent reuse)
    let m_ok_id = uuid::Uuid::new_v4().to_string();
    control_cli
        .create_mandate(CreateMandateRequest {
            idempotency_key: "hardening-ok-1".into(),
            mandate: MessageField::some(Mandate {
                mandate_id: m_ok_id.clone(),
                stage: buffa::EnumValue::Known(ExecutionStage::Commit),
                required_capabilities: vec!["harness.agy".into()],
                min_trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                budget_cap: MessageField::some(BudgetCap {
                    max_cost_usd: 1.0,
                    max_wall_seconds: 120,
                    ..Default::default()
                }),
                spec: Some(mandate::Spec::CodeTask(Box::new(CodeTaskSpec {
                    repo_url: "git@github.com:ninpocho/demo.git".into(),
                    base_ref: "master".into(),
                    goal_summary: "Duplicate approval guard test".into(),
                    ..Default::default()
                }))),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();

    let lease2 = lease_cli
        .pull_mandate_lease(PullMandateLeaseRequest {
            node_id: "local-win-01".into(),
            boot_id: local_boot.clone(),
            capabilities: vec!["harness.agy".into()],
            max_items: 1,
            requested_ttl_seconds: 60,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .leases
        .pop()
        .unwrap();

    lease_cli
        .complete_mandate_lease(CompleteMandateLeaseRequest {
            lease_id: lease2.lease_id,
            node_id: "local-win-01".into(),
            boot_id: local_boot.clone(),
            outcome: buffa::EnumValue::Known(MandateOutcome::Succeeded),
            summary: Some("ready".into()),
            usage: MessageField::some(BudgetUsage::default()),
            ..Default::default()
        })
        .await
        .unwrap();

    // GetLatestDigest called twice returns the EXACT SAME digest_id (no duplicate inserts)
    let d1 = inbox_cli
        .get_latest_digest(GetLatestDigestRequest::default())
        .await
        .unwrap()
        .into_owned()
        .digest
        .unwrap();
    let d2 = inbox_cli
        .get_latest_digest(GetLatestDigestRequest::default())
        .await
        .unwrap()
        .into_owned()
        .digest
        .unwrap();
    assert_eq!(d1.digest_id, d2.digest_id);

    let triage_id = d1.items[0].triage_id.clone();
    inbox_cli
        .submit_approval_action(SubmitApprovalActionRequest {
            triage_id: triage_id.clone(),
            idempotency_key: "first-decision".into(),
            action: buffa::EnumValue::Known(ApprovalActionType::Reject),
            actor: buffa::EnumValue::Known(ApprovalActor::WebOwner),
            ..Default::default()
        })
        .await
        .unwrap();

    // Second approval with a DIFFERENT idempotency_key MUST fail with FailedPrecondition!
    let dup = inbox_cli
        .submit_approval_action(SubmitApprovalActionRequest {
            triage_id,
            idempotency_key: "second-conflicting-decision".into(),
            action: buffa::EnumValue::Known(ApprovalActionType::ApproveCommit),
            actor: buffa::EnumValue::Known(ApprovalActor::EmailReply),
            ..Default::default()
        })
        .await
        .expect_err("already resolved triage item must reject conflicting second approval");
    assert_eq!(dup.code, connectrpc::ErrorCode::FailedPrecondition);

    // 4. P1-2: OCO circuit breaker hard-blocks new CreateMandate submissions
    {
        let conn = state.db.lock().unwrap();
        conn.execute("UPDATE oco_budget_daily SET circuit_breaker_tripped = 1", [])
            .unwrap();
    }
    let blocked = control_cli
        .create_mandate(CreateMandateRequest {
            idempotency_key: "blocked-by-oco".into(),
            mandate: MessageField::some(Mandate {
                mandate_id: uuid::Uuid::new_v4().to_string(),
                stage: buffa::EnumValue::Known(ExecutionStage::Commit),
                required_capabilities: vec!["harness.agy".into()],
                min_trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                budget_cap: MessageField::some(BudgetCap {
                    max_cost_usd: 1.0,
                    max_wall_seconds: 60,
                    ..Default::default()
                }),
                spec: Some(mandate::Spec::CodeTask(Box::new(CodeTaskSpec {
                    repo_url: "git@github.com:ninpocho/demo.git".into(),
                    base_ref: "master".into(),
                    goal_summary: "Should be blocked by OCO".into(),
                    ..Default::default()
                }))),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("OCO tripped must reject CreateMandate");
    assert_eq!(blocked.code, connectrpc::ErrorCode::ResourceExhausted);
}
