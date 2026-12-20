use std::sync::Arc;

use buffa::{Message, MessageField};
use chrono::{DateTime, Duration, Utc};
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use yezelhlev::common::v1::{ArtifactKind, ArtifactRef, EvidenceAnchor, TrustLevel};
use yezelhlev::connect::ordo::giftia::v1::InboxService;
use yezelhlev::ordo::giftia::v1::{
    ApprovalActionResult, ApprovalActionType, DigestPayload, EmailCallbackEntry,
    GetLatestDigestRequest, GetLatestDigestResponse, ListTriageInboxRequest,
    ListTriageInboxResponse, MandateStatus, RouteEmailReplyRequest, RouteEmailReplyResponse,
    SubmitApprovalActionRequest, SubmitApprovalActionResponse, TriageItem, TriageStatus,
};
use yezelhlev::ordo::orgy::v1::{
    BudgetCap, CodePublishSpec, ExecutionStage, Mandate, mandate,
};

use crate::services::helpers::{dt_to_ts, now_iso_and_ts, parse_iso_to_ts};
use crate::state::AppState;

pub struct InboxServiceImpl {
    pub state: Arc<AppState>,
}

fn load_triage_items(
    conn: &Connection,
    status_filter: Option<i32>,
    watch_filter: Option<&str>,
    limit: i64,
) -> Result<Vec<TriageItem>, ConnectError> {
    let mut sql = String::from(
        "SELECT triage_id, mandate_id, watch_id, kind, status, resolution_action, \
                title, summary, score, trust_level, artifacts_json, evidence_anchors_json, \
                created_at, resolved_at \
         FROM triage_items WHERE 1=1",
    );
    let mut dyn_params: Vec<rusqlite::types::Value> = Vec::new();
    if let Some(st) = status_filter {
        sql.push_str(" AND status = ?");
        dyn_params.push(rusqlite::types::Value::Integer(st as i64));
    }
    if let Some(w) = watch_filter {
        sql.push_str(" AND watch_id = ?");
        dyn_params.push(rusqlite::types::Value::Text(w.to_string()));
    }
    sql.push_str(" ORDER BY created_at DESC LIMIT ?");
    dyn_params.push(rusqlite::types::Value::Integer(limit));

    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| ConnectError::internal(format!("prepare list triage: {e}")))?;

    let items = stmt
        .query_map(rusqlite::params_from_iter(dyn_params.iter()), |r| {
            let triage_id: String = r.get(0)?;
            let mandate_id: Option<String> = r.get(1)?;
            let watch_id: Option<String> = r.get(2)?;
            let kind: i32 = r.get(3)?;
            let status: i32 = r.get(4)?;
            let resolution_action: Option<i32> = r.get(5)?;
            let title: String = r.get(6)?;
            let summary: String = r.get(7)?;
            let score: Option<f64> = r.get(8)?;
            let trust_level: i32 = r.get(9)?;
            let artifacts_json: String = r.get(10)?;
            let anchors_json: String = r.get(11)?;
            let created_at: String = r.get(12)?;
            let resolved_at: Option<String> = r.get(13)?;

            let artifacts: Vec<ArtifactRef> =
                serde_json::from_str(&artifacts_json).unwrap_or_default();
            let evidence_anchors: Vec<EvidenceAnchor> =
                serde_json::from_str(&anchors_json).unwrap_or_default();

            Ok(TriageItem {
                triage_id,
                mandate_id,
                watch_id,
                kind: buffa::EnumValue::from(kind),
                status: buffa::EnumValue::from(status),
                resolution_action: resolution_action.map(buffa::EnumValue::from),
                title,
                summary,
                score,
                trust_level: buffa::EnumValue::from(trust_level),
                artifacts,
                evidence_anchors,
                created_at: MessageField::some(parse_iso_to_ts(&created_at)),
                resolved_at: resolved_at
                    .as_deref()
                    .map(|s| MessageField::some(parse_iso_to_ts(s)))
                    .unwrap_or_default(),
                ..Default::default()
            })
        })
        .map_err(|e| ConnectError::internal(format!("query triage: {e}")))?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|e| ConnectError::internal(format!("collect triage: {e}")))?;

    Ok(items)
}

fn action_to_status(action: i32) -> Result<TriageStatus, ConnectError> {
    if action == ApprovalActionType::ApproveDeepDive as i32
        || action == ApprovalActionType::ApproveCommit as i32
        || action == ApprovalActionType::PromoteOperator as i32
    {
        Ok(TriageStatus::Approved)
    } else if action == ApprovalActionType::Archive as i32 {
        Ok(TriageStatus::Archived)
    } else if action == ApprovalActionType::DismissNoise as i32 {
        Ok(TriageStatus::DismissedNoise)
    } else if action == ApprovalActionType::Reject as i32 {
        Ok(TriageStatus::Rejected)
    } else {
        Err(ConnectError::invalid_argument(
            "action must not be UNSPECIFIED",
        ))
    }
}

/// Core transactional approval state transition shared by Web UI (`SubmitApprovalAction`)
/// and Email Reply (`RouteEmailReply`).
/// When `APPROVE_COMMIT` is applied to a `CodeTask` triage item, automatically derives and
/// enqueues a stateless `CodePublishSpec` mandate carrying the exact approved patch spool_id
/// and SHA-256 fingerprint.
fn apply_approval_in_tx(
    tx: &Transaction<'_>,
    triage_id: &str,
    action_i32: i32,
    note: Option<&str>,
    now_iso: &str,
) -> Result<ApprovalActionResult, ConnectError> {
    let new_status = action_to_status(action_i32)?;

    let row: Option<(Option<String>, String, i32)> = tx
        .query_row(
            "SELECT mandate_id, artifacts_json, status FROM triage_items WHERE triage_id = ?1",
            params![triage_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| ConnectError::internal(format!("lookup triage_item: {e}")))?;

    let Some((linked_mandate_id, artifacts_json, current_status)) = row else {
        return Err(ConnectError::not_found(format!(
            "triage item '{triage_id}' not found"
        )));
    };

    if current_status != TriageStatus::PendingReview as i32 {
        return Err(ConnectError::failed_precondition(format!(
            "triage item '{triage_id}' has already been resolved (status={current_status})"
        )));
    }

    let updated = tx
        .execute(
            "UPDATE triage_items SET status = ?1, resolution_action = ?2, resolved_at = ?3 \
             WHERE triage_id = ?4 AND status = ?5",
            params![
                new_status as i32,
                action_i32,
                now_iso,
                triage_id,
                TriageStatus::PendingReview as i32
            ],
        )
        .map_err(|e| ConnectError::internal(format!("update triage_item: {e}")))?;
    if updated == 0 {
        return Err(ConnectError::failed_precondition(format!(
            "triage item '{triage_id}' was resolved concurrently"
        )));
    }

    let mut spawned_mandate_ids = Vec::new();

    if let Some(source_mandate_id) = linked_mandate_id {
        if action_i32 == ApprovalActionType::ApproveCommit as i32 {
            // Mark original CodeTask mandate SUCCEEDED
            tx.execute(
                "UPDATE mandates SET status = ?1, updated_at = ?2 WHERE mandate_id = ?3",
                params![MandateStatus::Succeeded as i32, now_iso, &source_mandate_id],
            )
            .map_err(|e| ConnectError::internal(format!("mark source mandate succeeded: {e}")))?;

            // Load original mandate to derive CodePublishSpec if it is a CodeTask with a GitPatch artifact
            let source_bytes: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT mandate_bytes FROM mandates WHERE mandate_id = ?1",
                    params![&source_mandate_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("load source mandate: {e}")))?;

            if let Some(bytes) = source_bytes
                && let Ok(source_mandate) = Mandate::decode_from_slice(&bytes)
                && let Some(mandate::Spec::CodeTask(code_spec)) = source_mandate.spec
            {
                let artifacts: Vec<ArtifactRef> =
                    serde_json::from_str(&artifacts_json).unwrap_or_default();
                let patch_artifact = artifacts
                    .into_iter()
                    .find(|a| a.kind.to_i32() == ArtifactKind::GitPatch as i32);

                if let Some(patch_art) = patch_artifact
                    && let Some(spool_id) = patch_art.uri.strip_prefix("spool://blob/")
                    && let Some(fp) = patch_art.fingerprint.as_option().cloned()
                {
                    let publish_mandate_id = uuid::Uuid::new_v4().to_string();
                    let short_id = &source_mandate_id[..8.min(source_mandate_id.len())];
                    let target_branch = format!("agent/{short_id}");
                    let pr_title = format!(
                        "agent({short_id}): {}",
                        code_spec
                            .goal_summary
                            .lines()
                            .next()
                            .unwrap_or("automated change")
                            .chars()
                            .take(120)
                            .collect::<String>()
                    );
                    let pr_body = match note {
                        Some(n) if !n.trim().is_empty() => {
                            format!("Approved via giftia.\n\nOwner note: {n}\n\nGoal:\n{}", code_spec.goal_summary)
                        }
                        _ => format!("Approved via giftia.\n\nGoal:\n{}", code_spec.goal_summary),
                    };

                    let (_, now_ts) = now_iso_and_ts();
                    let publish_mandate = Mandate {
                        mandate_id: publish_mandate_id.clone(),
                        stage: buffa::EnumValue::Known(ExecutionStage::Commit),
                        required_capabilities: vec!["git.publish".into()],
                        min_trust_level: buffa::EnumValue::Known(TrustLevel::Verified),
                        budget_cap: MessageField::some(BudgetCap {
                            max_cost_usd: 0.0,
                            max_wall_seconds: 180,
                            ..Default::default()
                        }),
                        created_at: MessageField::some(now_ts),
                        spec: Some(mandate::Spec::CodePublish(Box::new(CodePublishSpec {
                            repo_url: code_spec.repo_url,
                            base_ref: code_spec.base_ref,
                            target_branch,
                            patch_spool_id: spool_id.to_string(),
                            expected_patch_fingerprint: MessageField::some(fp),
                            pr_title,
                            pr_body: Some(pr_body),
                            draft: true,
                            allow_pr_creation: code_spec.allow_pr_creation,
                            ..Default::default()
                        }))),
                        ..Default::default()
                    };

                    let req_caps_json = serde_json::to_string(&publish_mandate.required_capabilities)
                        .map_err(|e| ConnectError::internal(format!("serialize caps: {e}")))?;
                    let publish_bytes = publish_mandate.encode_to_vec();

                    tx.execute(
                        "INSERT INTO mandates \
                         (mandate_id, stage, spec_type, mandate_bytes, required_capabilities_json, \
                          status, created_at, updated_at) \
                         VALUES (?1, ?2, 'code_publish', ?3, ?4, ?5, ?6, ?6)",
                        params![
                            &publish_mandate_id,
                            ExecutionStage::Commit as i32,
                            &publish_bytes,
                            &req_caps_json,
                            MandateStatus::Pending as i32,
                            now_iso
                        ],
                    )
                    .map_err(|e| ConnectError::internal(format!("insert publish mandate: {e}")))?;

                    spawned_mandate_ids.push(publish_mandate_id);
                }
            }
        } else if action_i32 == ApprovalActionType::Reject as i32 {
            tx.execute(
                "UPDATE mandates SET status = ?1, updated_at = ?2 WHERE mandate_id = ?3",
                params![MandateStatus::Cancelled as i32, now_iso, &source_mandate_id],
            )
            .map_err(|e| ConnectError::internal(format!("cancel rejected mandate: {e}")))?;
        }
    }

    Ok(ApprovalActionResult {
        triage_id: triage_id.to_string(),
        new_status: buffa::EnumValue::Known(new_status),
        resolution_action: buffa::EnumValue::from(action_i32),
        spawned_mandate_ids,
        ..Default::default()
    })
}

#[allow(refining_impl_trait)]
impl InboxService for InboxServiceImpl {
    async fn list_triage_inbox<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ListTriageInboxRequest>,
    ) -> ServiceResult<ListTriageInboxResponse> {
        let req = request.to_owned_message();
        let limit = req.limit.unwrap_or(50).clamp(1, 100) as i64;
        let status_filter = req.status.map(|s| s.to_i32());

        let (items, total_pending) = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let items =
                load_triage_items(&conn, status_filter, req.watch_id.as_deref(), limit)?;
            let pending: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM triage_items WHERE status = ?1",
                    params![TriageStatus::PendingReview as i32],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            (items, pending.max(0) as u64)
        };

        Ok(Response::new(ListTriageInboxResponse {
            items,
            total_pending,
            next_cursor: None,
            ..Default::default()
        }))
    }

    async fn submit_approval_action<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, SubmitApprovalActionRequest>,
    ) -> ServiceResult<SubmitApprovalActionResponse> {
        let req = request.to_owned_message();
        if req.triage_id.is_empty() || req.idempotency_key.is_empty() {
            return Err(ConnectError::invalid_argument(
                "triage_id and idempotency_key are required",
            ));
        }

        let (now_iso, _) = now_iso_and_ts();
        let result = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            let existing: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT response_bytes FROM idempotency_keys \
                     WHERE scope = 'submit_approval' AND idempotency_key = ?1",
                    params![&req.idempotency_key],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("check approval idempotency: {e}")))?;

            if let Some(saved) = existing {
                let decoded = ApprovalActionResult::decode_from_slice(&saved)
                    .map_err(|e| ConnectError::internal(format!("decode saved approval: {e}")))?;
                tx.commit().ok();
                decoded
            } else {
                let res = apply_approval_in_tx(
                    &tx,
                    &req.triage_id,
                    req.action.to_i32(),
                    req.note.as_deref(),
                    &now_iso,
                )?;
                let encoded = res.encode_to_vec();
                tx.execute(
                    "INSERT INTO idempotency_keys (scope, idempotency_key, response_bytes, created_at) \
                     VALUES ('submit_approval', ?1, ?2, ?3)",
                    params![&req.idempotency_key, &encoded, &now_iso],
                )
                .map_err(|e| ConnectError::internal(format!("save approval idempotency: {e}")))?;
                tx.commit()
                    .map_err(|e| ConnectError::internal(format!("commit approval: {e}")))?;
                res
            }
        };

        Ok(Response::new(SubmitApprovalActionResponse {
            result: MessageField::some(result),
            ..Default::default()
        }))
    }

    async fn get_latest_digest<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, GetLatestDigestRequest>,
    ) -> ServiceResult<GetLatestDigestResponse> {
        let now = Utc::now();
        let window_start = now - Duration::hours(24);
        let callbacks_expire = now + Duration::hours(72);
        let digest_id = uuid::Uuid::new_v4().to_string();

        let payload = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            let items = load_triage_items(
                &tx,
                Some(TriageStatus::PendingReview as i32),
                None,
                50,
            )?;

            // Reuse the latest unexpired digest if the pending triage set has not changed
            // (keeps GetLatestDigest idempotent / avoids invalidating sent email reply codes).
            let current_ids: Vec<&str> = items.iter().map(|i| i.triage_id.as_str()).collect();
            let existing_latest: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT payload_bytes FROM digests \
                     WHERE callbacks_expire_at > ?1 \
                     ORDER BY generated_at DESC LIMIT 1",
                    params![now.to_rfc3339()],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("query latest digest: {e}")))?;

            if let Some(saved_bytes) = existing_latest
                && let Ok(saved_digest) = DigestPayload::decode_from_slice(&saved_bytes)
            {
                let saved_ids: Vec<&str> = saved_digest
                    .items
                    .iter()
                    .map(|i| i.triage_id.as_str())
                    .collect();
                if saved_ids == current_ids {
                    tx.commit().ok();
                    return Ok(Response::new(GetLatestDigestResponse {
                        digest: MessageField::some(saved_digest),
                        ..Default::default()
                    }));
                }
            }

            let mut callbacks = Vec::with_capacity(items.len());
            for (idx, item) in items.iter().enumerate() {
                let reply_code = format!("R{:03}", idx + 1);
                let allowed_actions = vec![
                    buffa::EnumValue::Known(ApprovalActionType::ApproveCommit),
                    buffa::EnumValue::Known(ApprovalActionType::Archive),
                    buffa::EnumValue::Known(ApprovalActionType::Reject),
                ];
                callbacks.push(EmailCallbackEntry {
                    reply_code,
                    triage_id: item.triage_id.clone(),
                    allowed_actions,
                    ..Default::default()
                });
            }

            let digest = DigestPayload {
                digest_id: digest_id.clone(),
                window_start: MessageField::some(dt_to_ts(window_start)),
                window_end: MessageField::some(dt_to_ts(now)),
                items,
                email_callbacks: callbacks.clone(),
                callbacks_expire_at: MessageField::some(dt_to_ts(callbacks_expire)),
                generated_at: MessageField::some(dt_to_ts(now)),
                ..Default::default()
            };

            let payload_bytes = digest.encode_to_vec();
            tx.execute(
                "INSERT INTO digests (digest_id, window_start, window_end, callbacks_expire_at, generated_at, payload_bytes) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    &digest_id,
                    window_start.to_rfc3339(),
                    now.to_rfc3339(),
                    callbacks_expire.to_rfc3339(),
                    now.to_rfc3339(),
                    &payload_bytes
                ],
            )
            .map_err(|e| ConnectError::internal(format!("insert digest: {e}")))?;

            for cb in &callbacks {
                let allowed_i32: Vec<i32> = cb.allowed_actions.iter().map(|a| a.to_i32()).collect();
                let allowed_json = serde_json::to_string(&allowed_i32)
                    .map_err(|e| ConnectError::internal(format!("serialize allowed_actions: {e}")))?;
                tx.execute(
                    "INSERT INTO email_callbacks (digest_id, reply_code, triage_id, allowed_actions_json) \
                     VALUES (?1, ?2, ?3, ?4)",
                    params![&digest_id, &cb.reply_code, &cb.triage_id, &allowed_json],
                )
                .map_err(|e| ConnectError::internal(format!("insert email_callback: {e}")))?;
            }

            tx.commit()
                .map_err(|e| ConnectError::internal(format!("commit digest: {e}")))?;
            digest
        };

        Ok(Response::new(GetLatestDigestResponse {
            digest: MessageField::some(payload),
            ..Default::default()
        }))
    }

    async fn route_email_reply<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, RouteEmailReplyRequest>,
    ) -> ServiceResult<RouteEmailReplyResponse> {
        let req = request.to_owned_message();

        // Fail-closed security guard: giftia MUST have verified DKIM/SPF & owner allowlist.
        if !req.dkim_spf_verified {
            return Err(ConnectError::permission_denied(
                "dkim_spf_verified must be true before routing email replies",
            ));
        }
        if req.idempotency_key.is_empty() || req.digest_id.is_empty() || req.commands.is_empty() {
            return Err(ConnectError::invalid_argument(
                "idempotency_key, digest_id, and at least one command are required",
            ));
        }

        let now = Utc::now();
        let now_iso = now.to_rfc3339();

        let response = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            let existing: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT response_bytes FROM idempotency_keys \
                     WHERE scope = 'route_email_reply' AND idempotency_key = ?1",
                    params![&req.idempotency_key],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("check email reply idempotency: {e}")))?;

            if let Some(saved) = existing {
                let decoded = RouteEmailReplyResponse::decode_from_slice(&saved)
                    .map_err(|e| ConnectError::internal(format!("decode saved email reply: {e}")))?;
                tx.commit().ok();
                decoded
            } else {
                let expire_str: Option<String> = tx
                    .query_row(
                        "SELECT callbacks_expire_at FROM digests WHERE digest_id = ?1",
                        params![&req.digest_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| ConnectError::internal(format!("lookup digest: {e}")))?;

                let Some(expire_str) = expire_str else {
                    return Err(ConnectError::not_found(format!(
                        "digest '{}' not found",
                        req.digest_id
                    )));
                };
                let expires_at = DateTime::parse_from_rfc3339(&expire_str)
                    .map(|dt| dt.with_timezone(&Utc))
                    .map_err(|e| ConnectError::internal(format!("invalid callbacks_expire_at: {e}")))?;
                if now > expires_at {
                    return Err(ConnectError::failed_precondition(
                        "digest callback reply codes have expired",
                    ));
                }

                let mut results = Vec::with_capacity(req.commands.len());
                for cmd in &req.commands {
                    let cb_row: Option<(String, String)> = tx
                        .query_row(
                            "SELECT triage_id, allowed_actions_json FROM email_callbacks \
                             WHERE digest_id = ?1 AND reply_code = ?2",
                            params![&req.digest_id, &cmd.reply_code],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()
                        .map_err(|e| ConnectError::internal(format!("lookup callback: {e}")))?;

                    let Some((triage_id, allowed_json)) = cb_row else {
                        return Err(ConnectError::invalid_argument(format!(
                            "unknown reply_code '{}' for digest '{}'",
                            cmd.reply_code, req.digest_id
                        )));
                    };

                    let allowed: Vec<i32> = serde_json::from_str(&allowed_json).unwrap_or_default();
                    let action_i32 = cmd.action.to_i32();
                    if !allowed.contains(&action_i32) {
                        return Err(ConnectError::permission_denied(format!(
                            "action {:?} is not allowed for reply_code '{}'",
                            cmd.action, cmd.reply_code
                        )));
                    }

                    let res = apply_approval_in_tx(
                        &tx,
                        &triage_id,
                        action_i32,
                        cmd.note.as_deref(),
                        &now_iso,
                    )?;
                    results.push(res);
                }

                let resp = RouteEmailReplyResponse {
                    results,
                    ..Default::default()
                };
                let encoded = resp.encode_to_vec();
                tx.execute(
                    "INSERT INTO idempotency_keys (scope, idempotency_key, response_bytes, created_at) \
                     VALUES ('route_email_reply', ?1, ?2, ?3)",
                    params![&req.idempotency_key, &encoded, &now_iso],
                )
                .map_err(|e| ConnectError::internal(format!("save email reply idempotency: {e}")))?;
                tx.commit()
                    .map_err(|e| ConnectError::internal(format!("commit email reply: {e}")))?;
                resp
            }
        };

        Ok(Response::new(response))
    }
}
