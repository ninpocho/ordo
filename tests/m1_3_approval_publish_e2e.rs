use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use buffa::MessageField;
use connectrpc::Protocol;
use connectrpc::client::{ClientBody, ClientConfig, ClientTransport, Http2Connection};
use http::{HeaderValue, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use yezelhlev::common::v1::{
    ArtifactKind, ArtifactRef, BudgetUsage, ContentFingerprint, HashAlgorithm, QuotaUsage,
    TrustLevel,
};
use yezelhlev::connect::ordo::giftia::v1::{
    InboxServiceClient, MandateControlServiceClient, RadarServiceClient,
};
use yezelhlev::connect::ordo::orgy::v1::{
    MandateLeaseServiceClient, RunnerServiceClient, SpoolServiceClient,
};
use yezelhlev::ordo::giftia::v1::{
    ApprovalActionType, ApprovalActor, CreateMandateRequest, EmailReplyCommand,
    GetFocusAndBudgetRequest, GetLatestDigestRequest, ListTriageInboxRequest,
    RouteEmailReplyRequest, SubmitApprovalActionRequest, TriageStatus,
};
use yezelhlev::ordo::orgy::v1::{
    BudgetCap, CodeTaskSpec, CompleteMandateLeaseRequest, ExecutionStage, Mandate, MandateOutcome,
    PullMandateLeaseRequest, RegisterRunnerRequest, RunnerProfile, SpoolPurpose, SpoolUploadHeader,
    UploadSpoolBlobRequest, mandate, upload_spool_blob_request,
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

async fn spawn_ordo() -> SocketAddr {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("ordo-m13-{}", uuid::Uuid::new_v4()));
    let cfg = Config::for_tests(dir.join("ordo.db"), dir.join("spool"));
    let state = Arc::new(AppState::initialize(cfg).expect("init AppState"));
    let app = build_app(state);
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
    addr
}

#[tokio::test]
async fn approve_commit_spawns_code_publish_and_email_reply_enforces_dkim() {
    let addr = spawn_ordo().await;
    let uri: http::Uri = format!("http://{addr}").parse().unwrap();
    let h2 = Http2Connection::connect_plaintext(uri.clone())
        .await
        .unwrap()
        .shared(1024);

    let r_tr = BearerTransport::new(h2.clone(), "dev-runner-token");
    let g_tr = BearerTransport::new(h2, "dev-giftia-token");
    let cfg = ClientConfig::new(uri).with_protocol(Protocol::Connect);

    let runner_cli = RunnerServiceClient::new(r_tr.clone(), cfg.clone());
    let lease_cli = MandateLeaseServiceClient::new(r_tr.clone(), cfg.clone());
    let spool_cli = SpoolServiceClient::new(r_tr, cfg.clone());
    let control_cli = MandateControlServiceClient::new(g_tr.clone(), cfg.clone());
    let inbox_cli = InboxServiceClient::new(g_tr.clone(), cfg.clone());
    let radar_cli = RadarServiceClient::new(g_tr, cfg);

    // 1. Register execution node (has harness.agy) & publish node (has git.publish)
    let boot_a = uuid::Uuid::new_v4().to_string();
    runner_cli
        .register_runner(RegisterRunnerRequest {
            node_id: "exec-node-a".into(),
            boot_id: boot_a.clone(),
            profile: buffa::EnumValue::Known(RunnerProfile::Full),
            capabilities: vec!["harness.agy".into()],
            max_concurrency: 2,
            version: "0.1.0".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let boot_b = uuid::Uuid::new_v4().to_string();
    runner_cli
        .register_runner(RegisterRunnerRequest {
            node_id: "pub-node-b".into(),
            boot_id: boot_b.clone(),
            profile: buffa::EnumValue::Known(RunnerProfile::Full),
            capabilities: vec!["git.publish".into()],
            max_concurrency: 2,
            version: "0.1.0".into(),
            ..Default::default()
        })
        .await
        .unwrap();

    // 2. Submit CodeTask, node A runs it, uploads patch, completes with OCO usage + quota telemetry
    let m_id = uuid::Uuid::new_v4().to_string();
    control_cli
        .create_mandate(CreateMandateRequest {
            idempotency_key: "m13-task-1".into(),
            mandate: MessageField::some(Mandate {
                mandate_id: m_id.clone(),
                stage: buffa::EnumValue::Known(ExecutionStage::Commit),
                required_capabilities: vec!["harness.agy".into()],
                min_trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                budget_cap: MessageField::some(BudgetCap {
                    max_cost_usd: 1.0,
                    max_wall_seconds: 300,
                    ..Default::default()
                }),
                spec: Some(mandate::Spec::CodeTask(Box::new(CodeTaskSpec {
                    repo_url: "git@github.com:ninpocho/demo.git".into(),
                    base_ref: "master".into(),
                    goal_summary: "Fix off-by-one bug".into(),
                    allow_pr_creation: true,
                    ..Default::default()
                }))),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();

    let lease = lease_cli
        .pull_mandate_lease(PullMandateLeaseRequest {
            node_id: "exec-node-a".into(),
            boot_id: boot_a.clone(),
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

    let patch = b"diff --git a/a.txt b/a.txt\n--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-1\n+2\n".to_vec();
    let patch_sha = hex::encode(Sha256::digest(&patch));
    let up = spool_cli
        .upload_spool_blob(futures::stream::iter(vec![
            UploadSpoolBlobRequest {
                payload: Some(upload_spool_blob_request::Payload::Header(Box::new(
                    SpoolUploadHeader {
                        node_id: "exec-node-a".into(),
                        boot_id: boot_a.clone(),
                        idempotency_key: "m13-patch-1".into(),
                        artifact: MessageField::some(ArtifactRef {
                            artifact_id: uuid::Uuid::new_v4().to_string(),
                            kind: buffa::EnumValue::Known(ArtifactKind::GitPatch),
                            uri: "spool://pending".into(),
                            trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                            ..Default::default()
                        }),
                        dedup_fingerprint: MessageField::some(ContentFingerprint {
                            algorithm: buffa::EnumValue::Known(HashAlgorithm::Sha256),
                            value: patch_sha.clone(),
                            ..Default::default()
                        }),
                        purpose: buffa::EnumValue::Known(SpoolPurpose::MandateArtifact),
                        source_mandate_id: Some(m_id.clone()),
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            },
            UploadSpoolBlobRequest {
                payload: Some(upload_spool_blob_request::Payload::Chunk(patch)),
                ..Default::default()
            },
        ]))
        .await
        .unwrap()
        .into_owned();

    lease_cli
        .complete_mandate_lease(CompleteMandateLeaseRequest {
            lease_id: lease.lease_id,
            node_id: "exec-node-a".into(),
            boot_id: boot_a,
            outcome: buffa::EnumValue::Known(MandateOutcome::Succeeded),
            summary: Some("Fixed off-by-one bug".into()),
            output_artifacts: vec![ArtifactRef {
                artifact_id: uuid::Uuid::new_v4().to_string(),
                kind: buffa::EnumValue::Known(ArtifactKind::GitPatch),
                uri: format!("spool://blob/{}", up.spool_id),
                fingerprint: MessageField::some(ContentFingerprint {
                    algorithm: buffa::EnumValue::Known(HashAlgorithm::Sha256),
                    value: patch_sha.clone(),
                    ..Default::default()
                }),
                trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                ..Default::default()
            }],
            usage: MessageField::some(BudgetUsage {
                estimated_cost_usd: 0.12,
                wall_ms: 15_000,
                quota_usages: vec![QuotaUsage {
                    provider: "agy:neon".into(),
                    unit: "percent".into(),
                    consumed: 4.5,
                    remaining_percent: Some(95.5),
                    window_label: Some("5h".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();

    // 3. Check Triage Inbox & OCO Budget
    let inbox = inbox_cli
        .list_triage_inbox(ListTriageInboxRequest {
            status: Some(buffa::EnumValue::Known(TriageStatus::PendingReview)),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(inbox.total_pending, 1);
    let triage_id = inbox.items[0].triage_id.clone();

    let budget_resp = radar_cli
        .get_focus_and_budget(GetFocusAndBudgetRequest::default())
        .await
        .unwrap()
        .into_owned();
    let snap = &budget_resp.focus_state.budget;
    assert_eq!(snap.daily_tasks_started, 1);
    assert_eq!(snap.daily_wall_spent_seconds, 15);
    assert!((snap.daily_cost_spent_usd - 0.12).abs() < 1e-6);
    assert_eq!(snap.quota_snapshots.len(), 1);
    assert_eq!(snap.quota_snapshots[0].provider, "agy:neon");

    // 4. Test Email Digest + DKIM fail-closed guard
    let digest = inbox_cli
        .get_latest_digest(GetLatestDigestRequest::default())
        .await
        .unwrap()
        .into_owned()
        .digest
        .unwrap();
    assert_eq!(digest.email_callbacks.len(), 1);
    assert_eq!(digest.email_callbacks[0].reply_code, "R001");

    let unverified_reply = inbox_cli
        .route_email_reply(RouteEmailReplyRequest {
            idempotency_key: "msg-unverified-001".into(),
            digest_id: digest.digest_id.clone(),
            sender_address: "owner@example.com".into(),
            dkim_spf_verified: false,
            commands: vec![EmailReplyCommand {
                reply_code: "R001".into(),
                action: buffa::EnumValue::Known(ApprovalActionType::ApproveCommit),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
    assert!(unverified_reply.is_err(), "unverified DKIM/SPF must be rejected");

    // 5. Approve via Web UI (SubmitApprovalAction) -> automatically spawns CodePublishSpec!
    let approval = inbox_cli
        .submit_approval_action(SubmitApprovalActionRequest {
            triage_id: triage_id.clone(),
            idempotency_key: "approve-001".into(),
            action: buffa::EnumValue::Known(ApprovalActionType::ApproveCommit),
            actor: buffa::EnumValue::Known(ApprovalActor::WebOwner),
            note: Some("LGTM, ship draft PR".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .result
        .unwrap();
    assert_eq!(approval.spawned_mandate_ids.len(), 1);

    // 6. Node B (with git.publish) pulls the spawned CodePublishSpec and verifies SHA-256 matches!
    let pub_leases = lease_cli
        .pull_mandate_lease(PullMandateLeaseRequest {
            node_id: "pub-node-b".into(),
            boot_id: boot_b,
            capabilities: vec!["git.publish".into()],
            max_items: 1,
            requested_ttl_seconds: 60,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .leases;
    assert_eq!(pub_leases.len(), 1);
    match &pub_leases[0].mandate.spec {
        Some(mandate::Spec::CodePublish(spec)) => {
            assert_eq!(spec.patch_spool_id, up.spool_id);
            assert_eq!(spec.expected_patch_fingerprint.value, patch_sha);
            assert!(spec.target_branch.starts_with("agent/"));
        }
        other => panic!("expected CodePublishSpec, got {other:?}"),
    }
}
