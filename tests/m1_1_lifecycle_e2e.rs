use std::net::SocketAddr;
use std::sync::Arc;

use buffa::MessageField;
use connectrpc::Protocol;
use connectrpc::client::{ClientConfig, ClientTransport, Http2Connection};
use http::{HeaderValue, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use yezelhlev::common::v1::{
    ArtifactKind, ArtifactRef, BudgetUsage, ContentFingerprint, HashAlgorithm, TrustLevel,
};
use yezelhlev::connect::ordo::giftia::v1::MandateControlServiceClient;
use yezelhlev::connect::ordo::orgy::v1::{
    MandateLeaseServiceClient, RunnerServiceClient, SpoolServiceClient,
};
use yezelhlev::ordo::giftia::v1::{
    CreateMandateRequest, DownloadMandateArtifactRequest, GetMandateRequest, ListRunnersRequest,
    MandateStatus, WatchMandateEventsRequest, download_mandate_artifact_response,
};
use yezelhlev::ordo::orgy::v1::{
    BudgetCap, CodeTaskSpec, CompleteMandateLeaseRequest, EmitMandateEventRequest, ExecutionStage,
    Mandate, MandateEventKind, MandateOutcome, PullMandateLeaseRequest, RegisterRunnerRequest,
    RenewLeaseRequest, RoleAssignment, RunnerProfile, SpoolPurpose, SpoolUploadHeader,
    UploadSpoolBlobRequest, mandate, upload_spool_blob_request,
};

use ordo::config::Config;
use ordo::services::build_app;
use ordo::state::AppState;

/// Minimal Bearer-token injecting wrapper around connectrpc's HTTP/2 transport.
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
        mut request: http::Request<connectrpc::client::ClientBody>,
    ) -> std::pin::Pin<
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

async fn spawn_live_ordo() -> SocketAddr {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("ordo-m11-{}", uuid::Uuid::new_v4()));
    let cfg = Config::for_tests(dir.join("ordo.db"), dir.join("spool"));
    let state = Arc::new(AppState::initialize(cfg).expect("init AppState"));
    let app = build_app(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let svc = TowerToHyperService::new(app.clone());
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = AutoConnBuilder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });

    addr
}

#[tokio::test]
async fn full_m1_1_http2_lifecycle_spool_streaming_and_crash_reclaim() {
    let addr = spawn_live_ordo().await;
    let uri: http::Uri = format!("http://{addr}").parse().unwrap();

    let h2 = Http2Connection::connect_plaintext(uri.clone())
        .await
        .expect("connect h2c")
        .shared(1024);

    let runner_transport = BearerTransport::new(h2.clone(), "dev-runner-token");
    let giftia_transport = BearerTransport::new(h2.clone(), "dev-giftia-token");
    let runner_cfg = ClientConfig::new(uri.clone()).with_protocol(Protocol::Connect);
    let giftia_cfg = ClientConfig::new(uri).with_protocol(Protocol::Connect);

    let runner_client = RunnerServiceClient::new(runner_transport.clone(), runner_cfg.clone());
    let lease_client = MandateLeaseServiceClient::new(runner_transport.clone(), runner_cfg.clone());
    let spool_client = SpoolServiceClient::new(runner_transport, runner_cfg);
    let control_client = MandateControlServiceClient::new(giftia_transport, giftia_cfg);

    // 1. Register runner and verify giftia ListRunners sees it online
    let boot_1 = uuid::Uuid::new_v4().to_string();
    let reg = runner_client
        .register_runner(RegisterRunnerRequest {
            node_id: "local-win-01".into(),
            boot_id: boot_1.clone(),
            profile: buffa::EnumValue::Known(RunnerProfile::Full),
            capabilities: vec!["sandbox.docker".into(), "harness.agy".into(), "harness.dsh".into()],
            max_concurrency: 2,
            version: "0.1.0".into(),
            ..Default::default()
        })
        .await
        .expect("register runner");
    assert_eq!(reg.view().node_id, "local-win-01");

    let runners = control_client
        .list_runners(ListRunnersRequest {
            online_only: true,
            ..Default::default()
        })
        .await
        .expect("list runners")
        .into_owned();
    assert_eq!(runners.runners.len(), 1);
    assert!(runners.runners[0].online);

    // 2. giftia submits a CodeTask with multi-role collaboration (agy:helium + agy:neon)
    let mandate_id = uuid::Uuid::new_v4().to_string();
    let create_req = CreateMandateRequest {
        idempotency_key: "submit-code-task-001".into(),
        mandate: MessageField::some(Mandate {
            mandate_id: mandate_id.clone(),
            stage: buffa::EnumValue::Known(ExecutionStage::Commit),
            required_capabilities: vec!["sandbox.docker".into(), "harness.agy".into()],
            min_trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
            budget_cap: MessageField::some(BudgetCap {
                max_cost_usd: 1.5,
                max_wall_seconds: 600,
                ..Default::default()
            }),
            spec: Some(mandate::Spec::CodeTask(Box::new(CodeTaskSpec {
                repo_url: "git@github.com:ninpocho/demo.git".into(),
                base_ref: "master".into(),
                goal_summary: "Add unit test for parser".into(),
                allow_pr_creation: true,
                role_assignments: vec![
                    RoleAssignment {
                        role: "coder".into(),
                        agent_profile: "agy:helium".into(),
                        ..Default::default()
                    },
                    RoleAssignment {
                        role: "reviewer".into(),
                        agent_profile: "agy:neon".into(),
                        ..Default::default()
                    },
                ],
                max_rounds: Some(3),
                verification_commands: vec!["cargo test".into()],
                ..Default::default()
            }))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let created = control_client
        .create_mandate(create_req.clone())
        .await
        .expect("create mandate")
        .into_owned();
    assert!(!created.deduplicated);

    // Idempotent retry returns deduplicated=true
    let created_again = control_client
        .create_mandate(create_req)
        .await
        .expect("idempotent create")
        .into_owned();
    assert!(created_again.deduplicated);

    // 3. Start WatchMandateEvents Server-Streaming BEFORE emitting live events
    let mut watch_stream = control_client
        .watch_mandate_events(WatchMandateEventsRequest {
            mandate_id: mandate_id.clone(),
            after_seq: 0,
            ..Default::default()
        })
        .await
        .expect("open WatchMandateEvents stream");

    // 4. Runner pulls lease, renews, and emits live event
    let pulled = lease_client
        .pull_mandate_lease(PullMandateLeaseRequest {
            node_id: "local-win-01".into(),
            boot_id: boot_1.clone(),
            capabilities: vec!["sandbox.docker".into(), "harness.agy".into()],
            max_items: 1,
            requested_ttl_seconds: 60,
            ..Default::default()
        })
        .await
        .expect("pull lease")
        .into_owned();
    assert_eq!(pulled.leases.len(), 1);
    let lease_id = pulled.leases[0].lease_id.clone();

    let renewed = lease_client
        .renew_lease(RenewLeaseRequest {
            lease_id: lease_id.clone(),
            node_id: "local-win-01".into(),
            boot_id: boot_1.clone(),
            extend_seconds: 120,
            ..Default::default()
        })
        .await
        .expect("renew lease")
        .into_owned();
    assert!(!renewed.should_abort);

    let event_id = uuid::Uuid::new_v4().to_string();
    let emitted = lease_client
        .emit_mandate_event(EmitMandateEventRequest {
            lease_id: lease_id.clone(),
            node_id: "local-win-01".into(),
            boot_id: boot_1.clone(),
            event_id: event_id.clone(),
            kind: buffa::EnumValue::Known(MandateEventKind::Progress),
            message: "Round 1: coder (agy:helium) completed patch".into(),
            ..Default::default()
        })
        .await
        .expect("emit event")
        .into_owned();
    assert!(!emitted.deduplicated);

    // Live WatchMandateEvents stream receives the event immediately
    let streamed = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        watch_stream.message(),
    )
    .await
    .expect("stream timeout")
    .expect("stream item ok")
    .expect("stream item some");
    assert_eq!(
        streamed.view().event.message,
        "Round 1: coder (agy:helium) completed patch"
    );

    // 5. Runner uploads unified git patch via HTTP/2 Client-Streaming SpoolService
    let patch_bytes = b"diff --git a/README.md b/README.md\n+hello ninpocho\n".to_vec();
    let patch_sha = hex::encode(Sha256::digest(&patch_bytes));
    let upload_frames = vec![
        UploadSpoolBlobRequest {
            payload: Some(upload_spool_blob_request::Payload::Header(Box::new(
                SpoolUploadHeader {
                    node_id: "local-win-01".into(),
                    boot_id: boot_1.clone(),
                    idempotency_key: format!("patch-{mandate_id}"),
                    artifact: MessageField::some(ArtifactRef {
                        artifact_id: uuid::Uuid::new_v4().to_string(),
                        kind: buffa::EnumValue::Known(ArtifactKind::GitPatch),
                        uri: format!("spool://patch/{mandate_id}"),
                        mime_type: Some("text/x-diff".into()),
                        trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                        ..Default::default()
                    }),
                    dedup_fingerprint: MessageField::some(ContentFingerprint {
                        algorithm: buffa::EnumValue::Known(HashAlgorithm::Sha256),
                        value: patch_sha.clone(),
                        ..Default::default()
                    }),
                    purpose: buffa::EnumValue::Known(SpoolPurpose::MandateArtifact),
                    source_mandate_id: Some(mandate_id.clone()),
                    ..Default::default()
                },
            ))),
            ..Default::default()
        },
        UploadSpoolBlobRequest {
            payload: Some(upload_spool_blob_request::Payload::Chunk(patch_bytes.clone())),
            ..Default::default()
        },
    ];
    let upload_resp = spool_client
        .upload_spool_blob(futures::stream::iter(upload_frames))
        .await
        .expect("upload spool blob")
        .into_owned();
    assert!(upload_resp.accepted);
    assert_eq!(upload_resp.stored_bytes, patch_bytes.len() as u64);

    // 6. giftia downloads the patch via DownloadMandateArtifact (AUTH_SCOPE_GIFTIA_READ)
    let mut dl_stream = control_client
        .download_mandate_artifact(DownloadMandateArtifactRequest {
            spool_id: upload_resp.spool_id.clone(),
            ..Default::default()
        })
        .await
        .expect("download mandate artifact");
    let mut downloaded_bytes = Vec::new();
    let mut got_header = false;
    while let Some(frame) = dl_stream.message().await.expect("dl frame") {
        match frame.to_owned_message().payload {
            Some(download_mandate_artifact_response::Payload::Header(h)) => {
                assert_eq!(h.mandate_id, mandate_id);
                assert_eq!(h.fingerprint.value, patch_sha);
                got_header = true;
            }
            Some(download_mandate_artifact_response::Payload::Chunk(c)) => {
                downloaded_bytes.extend_from_slice(&c);
            }
            None => panic!("empty payload"),
        }
    }
    assert!(got_header);
    assert_eq!(downloaded_bytes, patch_bytes);

    // 7. Complete mandate -> transitions CodeTask to AWAITING_APPROVAL
    let completed = lease_client
        .complete_mandate_lease(CompleteMandateLeaseRequest {
            lease_id,
            node_id: "local-win-01".into(),
            boot_id: boot_1.clone(),
            outcome: buffa::EnumValue::Known(MandateOutcome::Succeeded),
            summary: Some("Patch verified by agy:neon".into()),
            usage: MessageField::some(BudgetUsage {
                wall_ms: 4200,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("complete mandate")
        .into_owned();
    assert!(completed.settled);

    let final_rec = control_client
        .get_mandate(GetMandateRequest {
            mandate_id: mandate_id.clone(),
            ..Default::default()
        })
        .await
        .expect("get mandate")
        .into_owned();
    assert_eq!(
        final_rec.record.status.to_i32(),
        MandateStatus::AwaitingApproval as i32
    );

    // 8. Verify runner crash/restart with new boot_id immediately reclaims an active lease
    let m2_id = uuid::Uuid::new_v4().to_string();
    control_client
        .create_mandate(CreateMandateRequest {
            idempotency_key: "submit-code-task-002".into(),
            mandate: MessageField::some(Mandate {
                mandate_id: m2_id.clone(),
                stage: buffa::EnumValue::Known(ExecutionStage::Commit),
                required_capabilities: vec!["harness.agy".into()],
                min_trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                budget_cap: MessageField::some(BudgetCap {
                    max_cost_usd: 0.0,
                    max_wall_seconds: 120,
                    ..Default::default()
                }),
                spec: Some(mandate::Spec::CodeTask(Box::new(CodeTaskSpec {
                    repo_url: "git@github.com:ninpocho/demo.git".into(),
                    base_ref: "master".into(),
                    goal_summary: "Crash recovery test".into(),
                    ..Default::default()
                }))),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect("create m2");

    let pulled_2 = lease_client
        .pull_mandate_lease(PullMandateLeaseRequest {
            node_id: "local-win-01".into(),
            boot_id: boot_1,
            capabilities: vec!["harness.agy".into()],
            max_items: 1,
            requested_ttl_seconds: 60,
            ..Default::default()
        })
        .await
        .expect("pull m2")
        .into_owned();
    assert_eq!(pulled_2.leases.len(), 1);
    let lost_lease_id = pulled_2.leases[0].lease_id.clone();

    // Runner restarts with fresh boot_2 -> ordo reclaims lost_lease_id & requeues m2!
    let boot_2 = uuid::Uuid::new_v4().to_string();
    let rereg = runner_client
        .register_runner(RegisterRunnerRequest {
            node_id: "local-win-01".into(),
            boot_id: boot_2.clone(),
            profile: buffa::EnumValue::Known(RunnerProfile::Full),
            capabilities: vec!["harness.agy".into()],
            max_concurrency: 2,
            version: "0.1.0".into(),
            ..Default::default()
        })
        .await
        .expect("reregister runner")
        .into_owned();
    assert_eq!(rereg.reclaimed_lease_ids, vec![lost_lease_id]);

    let m2_rec = control_client
        .get_mandate(GetMandateRequest {
            mandate_id: m2_id,
            ..Default::default()
        })
        .await
        .expect("get m2")
        .into_owned();
    assert_eq!(m2_rec.record.status.to_i32(), MandateStatus::Pending as i32);

    // 9. Verify least-privilege isolation: giftia CANNOT download SPOOL_PURPOSE_OFFLINE_INGEST blobs
    let secret_bytes = b"internal offline radar blob".to_vec();
    let secret_sha = hex::encode(Sha256::digest(&secret_bytes));
    let secret_upload = spool_client
        .upload_spool_blob(futures::stream::iter(vec![
            UploadSpoolBlobRequest {
                payload: Some(upload_spool_blob_request::Payload::Header(Box::new(
                    SpoolUploadHeader {
                        node_id: "local-win-01".into(),
                        boot_id: boot_2.clone(),
                        idempotency_key: "offline-radar-blob-001".into(),
                        artifact: MessageField::some(ArtifactRef {
                            artifact_id: uuid::Uuid::new_v4().to_string(),
                            kind: buffa::EnumValue::Known(ArtifactKind::VpsSpoolBlob),
                            uri: "spool://offline/001".into(),
                            trust_level: buffa::EnumValue::Known(TrustLevel::Scouted),
                            ..Default::default()
                        }),
                        source_watch_id: Some("arxiv-ai".into()),
                        dedup_fingerprint: MessageField::some(ContentFingerprint {
                            algorithm: buffa::EnumValue::Known(HashAlgorithm::Sha256),
                            value: secret_sha,
                            ..Default::default()
                        }),
                        purpose: buffa::EnumValue::Known(SpoolPurpose::OfflineIngest),
                        ..Default::default()
                    },
                ))),
                ..Default::default()
            },
            UploadSpoolBlobRequest {
                payload: Some(upload_spool_blob_request::Payload::Chunk(secret_bytes)),
                ..Default::default()
            },
        ]))
        .await
        .expect("upload offline ingest blob")
        .into_owned();

    let forbidden_stream = control_client
        .download_mandate_artifact(DownloadMandateArtifactRequest {
            spool_id: secret_upload.spool_id,
            ..Default::default()
        })
        .await;
    let denied_err = match forbidden_stream {
        Err(e) => e,
        Ok(mut stream) => stream
            .message()
            .await
            .expect_err("giftia must be denied access to OFFLINE_INGEST spool blobs"),
    };
    assert_eq!(denied_err.code, connectrpc::ErrorCode::PermissionDenied);
}
