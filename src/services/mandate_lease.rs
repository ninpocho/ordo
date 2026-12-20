use std::collections::HashSet;
use std::sync::Arc;

use buffa::Message;
use chrono::{Duration, Utc};
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use rusqlite::{OptionalExtension, params};
use yezelhlev::common::v1::TrustLevel;
use yezelhlev::connect::ordo::orgy::v1::MandateLeaseService;
use yezelhlev::ordo::giftia::v1::{MandateEventRecord, MandateStatus, TriageKind, TriageStatus};
use yezelhlev::ordo::orgy::v1::{
    CompleteMandateLeaseRequest, CompleteMandateLeaseResponse, EmitMandateEventRequest,
    EmitMandateEventResponse, LeasedMandate, Mandate, MandateOutcome, PullMandateLeaseRequest,
    PullMandateLeaseResponse, RenewLeaseRequest, RenewLeaseResponse,
};

use crate::auth::enforce_bound_node;
use crate::services::helpers::{
    dt_to_ts, now_iso_and_ts, outcome_to_mandate_status, ts_to_iso, validate_event_kind,
};
use crate::services::radar::is_oco_tripped;
use crate::state::AppState;

pub struct MandateLeaseServiceImpl {
    pub state: Arc<AppState>,
}

#[allow(refining_impl_trait)]
impl MandateLeaseService for MandateLeaseServiceImpl {
    async fn pull_mandate_lease<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, PullMandateLeaseRequest>,
    ) -> ServiceResult<PullMandateLeaseResponse> {
        let req = request.to_owned_message();
        enforce_bound_node(&ctx, &req.node_id)?;
        if req.node_id.len() < 3
            || req.boot_id.is_empty()
            || req.capabilities.is_empty()
            || req.max_items == 0
            || req.requested_ttl_seconds < 15
        {
            return Err(ConnectError::invalid_argument(
                "invalid pull_mandate_lease parameters",
            ));
        }

        let runner_caps: HashSet<&str> = req.capabilities.iter().map(String::as_str).collect();
        let max_items = req.max_items.min(10) as usize;
        let ttl_secs = req.requested_ttl_seconds.clamp(15, 3600) as i64;
        let now = Utc::now();
        let now_iso = now.to_rfc3339();
        let expires_dt = now + Duration::seconds(ttl_secs);
        let expires_iso = expires_dt.to_rfc3339();
        let expires_ts = dt_to_ts(expires_dt);

        let (leases, oco_tripped) = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            let registered: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM runners WHERE node_id = ?1 AND boot_id = ?2",
                    params![&req.node_id, &req.boot_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("check runner: {e}")))?;
            if registered.is_none() {
                return Err(ConnectError::not_found(format!(
                    "runner '{}' / '{}' is not registered",
                    req.node_id, req.boot_id
                )));
            }

            let oco_tripped = is_oco_tripped(&tx)?;

            let mut stmt = tx
                .prepare(
                    "SELECT mandate_id, spec_type, mandate_bytes, required_capabilities_json \
                     FROM mandates \
                     WHERE status = ?1 \
                     ORDER BY created_at ASC \
                     LIMIT 64",
                )
                .map_err(|e| ConnectError::internal(format!("query pending mandates: {e}")))?;
            let candidates: Vec<(String, String, Vec<u8>, String)> = stmt
                .query_map(params![MandateStatus::Pending as i32], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })
                .map_err(|e| ConnectError::internal(format!("map pending mandates: {e}")))?
                .collect::<rusqlite::Result<_>>()
                .map_err(|e| ConnectError::internal(format!("collect pending mandates: {e}")))?;
            drop(stmt);

            let mut acquired = Vec::new();
            for (mandate_id, spec_type, mandate_bytes, req_caps_json) in candidates {
                if acquired.len() >= max_items {
                    break;
                }
                // When OCO circuit breaker is tripped, block new execution tasks while still
                // allowing already-approved CodePublish mandates to drain cleanly.
                if oco_tripped && spec_type != "code_publish" {
                    continue;
                }
                let required_caps: Vec<String> =
                    serde_json::from_str(&req_caps_json).unwrap_or_default();
                if !required_caps
                    .iter()
                    .all(|cap| runner_caps.contains(cap.as_str()))
                {
                    continue;
                }

                let mandate = Mandate::decode_from_slice(&mandate_bytes)
                    .map_err(|e| ConnectError::internal(format!("decode mandate: {e}")))?;
                let lease_id = uuid::Uuid::new_v4().to_string();

                tx.execute(
                    "INSERT INTO leases (lease_id, mandate_id, node_id, boot_id, expires_at, aborted, created_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6)",
                    params![&lease_id, &mandate_id, &req.node_id, &req.boot_id, &expires_iso, &now_iso],
                )
                .map_err(|e| ConnectError::internal(format!("insert lease: {e}")))?;

                tx.execute(
                    "UPDATE mandates SET status = ?1, updated_at = ?2 WHERE mandate_id = ?3",
                    params![MandateStatus::Leased as i32, &now_iso, &mandate_id],
                )
                .map_err(|e| ConnectError::internal(format!("mark mandate leased: {e}")))?;

                acquired.push(LeasedMandate {
                    lease_id,
                    lease_expires_at: buffa::MessageField::some(expires_ts.clone()),
                    mandate: buffa::MessageField::some(mandate),
                    ..Default::default()
                });
            }

            tx.commit()
                .map_err(|e| ConnectError::internal(format!("commit pull_mandate_lease: {e}")))?;
            (acquired, oco_tripped)
        };

        let poll_backoff_seconds = if !leases.is_empty() {
            1
        } else if oco_tripped {
            30
        } else {
            5
        };
        Ok(Response::new(PullMandateLeaseResponse {
            leases,
            poll_backoff_seconds,
            ..Default::default()
        }))
    }

    async fn renew_lease<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, RenewLeaseRequest>,
    ) -> ServiceResult<RenewLeaseResponse> {
        let req = request.to_owned_message();
        enforce_bound_node(&ctx, &req.node_id)?;
        let extend_secs = req.extend_seconds.clamp(15, 3600) as i64;
        let new_expires_dt = Utc::now() + Duration::seconds(extend_secs);
        let new_expires_iso = new_expires_dt.to_rfc3339();

        let should_abort = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;

            let row: Option<(i32, Option<String>)> = conn
                .query_row(
                    "SELECT aborted, settled_at FROM leases \
                     WHERE lease_id = ?1 AND node_id = ?2 AND boot_id = ?3",
                    params![&req.lease_id, &req.node_id, &req.boot_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("lookup lease: {e}")))?;

            let Some((aborted, settled_at)) = row else {
                return Err(ConnectError::not_found(format!(
                    "lease '{}' not found for runner '{}' / '{}'",
                    req.lease_id, req.node_id, req.boot_id
                )));
            };
            if settled_at.is_some() {
                return Err(ConnectError::failed_precondition(
                    "lease is already settled or expired",
                ));
            }

            conn.execute(
                "UPDATE leases SET expires_at = ?1 WHERE lease_id = ?2",
                params![&new_expires_iso, &req.lease_id],
            )
            .map_err(|e| ConnectError::internal(format!("extend lease: {e}")))?;

            aborted != 0
        };

        Ok(Response::new(RenewLeaseResponse {
            lease_id: req.lease_id,
            lease_expires_at: buffa::MessageField::some(dt_to_ts(new_expires_dt)),
            should_abort,
            ..Default::default()
        }))
    }

    async fn emit_mandate_event<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, EmitMandateEventRequest>,
    ) -> ServiceResult<EmitMandateEventResponse> {
        let req = request.to_owned_message();
        enforce_bound_node(&ctx, &req.node_id)?;
        let kind_i32 = req.kind.to_i32();
        if req.event_id.is_empty() || req.message.is_empty() || !validate_event_kind(kind_i32) {
            return Err(ConnectError::invalid_argument(
                "event_id, non-empty message, and valid kind are required",
            ));
        }

        let emitted_ts = req
            .emitted_at
            .as_option()
            .cloned()
            .unwrap_or_else(|| now_iso_and_ts().1);
        let emitted_iso = ts_to_iso(&emitted_ts);
        let anchors_json = serde_json::to_string(&req.evidence_anchors)
            .map_err(|e| ConnectError::internal(format!("serialize anchors: {e}")))?;
        let usage_json = req
            .partial_usage
            .as_option()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| ConnectError::internal(format!("serialize usage: {e}")))?;

        let (deduplicated, broadcast_record) = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;

            let existing: Option<i64> = conn
                .query_row(
                    "SELECT seq FROM mandate_events WHERE event_id = ?1",
                    params![&req.event_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("check event dedup: {e}")))?;
            if existing.is_some() {
                (true, None)
            } else {
                let lease_row: Option<(String, Option<String>)> = conn
                    .query_row(
                        "SELECT mandate_id, settled_at FROM leases \
                         WHERE lease_id = ?1 AND node_id = ?2 AND boot_id = ?3",
                        params![&req.lease_id, &req.node_id, &req.boot_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(|e| ConnectError::internal(format!("lookup lease: {e}")))?;

                let Some((mandate_id, settled_at)) = lease_row else {
                    return Err(ConnectError::not_found("active lease not found"));
                };
                if settled_at.is_some() {
                    return Err(ConnectError::failed_precondition(
                        "cannot emit events on a settled lease",
                    ));
                }

                conn.execute(
                    "INSERT INTO mandate_events \
                     (event_id, mandate_id, lease_id, kind, message, evidence_anchors_json, partial_usage_json, emitted_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        &req.event_id,
                        &mandate_id,
                        &req.lease_id,
                        kind_i32,
                        &req.message,
                        &anchors_json,
                        &usage_json,
                        &emitted_iso
                    ],
                )
                .map_err(|e| ConnectError::internal(format!("insert mandate_event: {e}")))?;

                let seq = conn.last_insert_rowid().max(1) as u64;
                let rec = MandateEventRecord {
                    seq,
                    event_id: req.event_id,
                    mandate_id,
                    lease_id: req.lease_id,
                    kind: req.kind,
                    message: req.message,
                    evidence_anchors: req.evidence_anchors,
                    partial_usage: req.partial_usage,
                    emitted_at: buffa::MessageField::some(emitted_ts),
                    ..Default::default()
                };
                (false, Some(rec))
            }
        };

        if let Some(rec) = broadcast_record {
            let _ = self.state.event_tx.send(rec);
        }

        Ok(Response::new(EmitMandateEventResponse {
            deduplicated,
            ..Default::default()
        }))
    }

    async fn complete_mandate_lease<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CompleteMandateLeaseRequest>,
    ) -> ServiceResult<CompleteMandateLeaseResponse> {
        let req = request.to_owned_message();
        enforce_bound_node(&ctx, &req.node_id)?;
        let outcome_i32 = req.outcome.to_i32();
        if outcome_i32 == MandateOutcome::Unspecified as i32 {
            return Err(ConnectError::invalid_argument(
                "outcome must not be UNSPECIFIED",
            ));
        }

        let (now_iso, _) = now_iso_and_ts();
        let completed_iso = req
            .completed_at
            .as_option()
            .map(ts_to_iso)
            .unwrap_or_else(|| now_iso.clone());
        let artifacts_json = serde_json::to_string(&req.output_artifacts)
            .map_err(|e| ConnectError::internal(format!("serialize artifacts: {e}")))?;
        let anchors_json = serde_json::to_string(&req.evidence_anchors)
            .map_err(|e| ConnectError::internal(format!("serialize anchors: {e}")))?;
        let usage_json = req
            .usage
            .as_option()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| ConnectError::internal(format!("serialize usage: {e}")))?;
        let error_json = req
            .error
            .as_option()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| ConnectError::internal(format!("serialize error: {e}")))?;

        let settled = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            let lease_row: Option<(String, i32, Option<String>)> = tx
                .query_row(
                    "SELECT mandate_id, aborted, settled_at FROM leases \
                     WHERE lease_id = ?1 AND node_id = ?2 AND boot_id = ?3",
                    params![&req.lease_id, &req.node_id, &req.boot_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("lookup lease: {e}")))?;

            let Some((mandate_id, lease_aborted, settled_at)) = lease_row else {
                return Err(ConnectError::not_found("lease not found for runner"));
            };
            if settled_at.is_some() {
                tx.commit().ok();
                true
            } else {
                let (current_status, spec_type): (i32, String) = tx
                    .query_row(
                        "SELECT status, spec_type FROM mandates WHERE mandate_id = ?1",
                        params![&mandate_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .map_err(|e| ConnectError::internal(format!("load mandate state: {e}")))?;

                // Guard against race: if the lease was aborted or the mandate was already
                // cancelled/terminal, settle the lease record WITHOUT resurrecting the mandate
                // or inserting a stale TriageItem.
                let is_already_terminal = current_status == MandateStatus::Cancelled as i32
                    || current_status == MandateStatus::Succeeded as i32
                    || current_status == MandateStatus::Failed as i32;
                if lease_aborted != 0 || is_already_terminal {
                    tx.execute(
                        "UPDATE leases SET settled_at = ?1 WHERE lease_id = ?2",
                        params![&completed_iso, &req.lease_id],
                    )
                    .map_err(|e| ConnectError::internal(format!("settle aborted lease: {e}")))?;
                    if let Some(usage) = req.usage.as_option() {
                        crate::services::radar::record_oco_usage(&tx, usage)?;
                    }
                    tx.commit()
                        .map_err(|e| ConnectError::internal(format!("commit aborted settle: {e}")))?;
                    false
                } else {
                    let new_status = outcome_to_mandate_status(outcome_i32, &spec_type);

                    tx.execute(
                        "UPDATE leases SET settled_at = ?1 WHERE lease_id = ?2",
                        params![&completed_iso, &req.lease_id],
                    )
                    .map_err(|e| ConnectError::internal(format!("settle lease: {e}")))?;

                    tx.execute(
                        "UPDATE mandates SET status = ?1, outcome = ?2, summary = ?3, \
                         output_artifacts_json = ?4, evidence_anchors_json = ?5, \
                         usage_json = ?6, error_json = ?7, updated_at = ?8, completed_at = ?9 \
                         WHERE mandate_id = ?10",
                        params![
                            new_status,
                            outcome_i32,
                            &req.summary,
                            &artifacts_json,
                            &anchors_json,
                            &usage_json,
                            &error_json,
                            &now_iso,
                            &completed_iso,
                            &mandate_id
                        ],
                    )
                    .map_err(|e| ConnectError::internal(format!("update mandate: {e}")))?;

                    // If a CodeTask finished awaiting approval, emit a TriageItem for giftia.
                    if new_status == MandateStatus::AwaitingApproval as i32 {
                        let triage_id = uuid::Uuid::new_v4().to_string();
                        let title = format!("CodeTask approval: {}", &mandate_id[..8.min(mandate_id.len())]);
                        let summary = req
                            .summary
                            .clone()
                            .unwrap_or_else(|| "CodeTask completed and ready for diff review.".into());
                        tx.execute(
                            "INSERT INTO triage_items \
                             (triage_id, mandate_id, kind, status, title, summary, trust_level, \
                              artifacts_json, evidence_anchors_json, created_at) \
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                            params![
                                &triage_id,
                                &mandate_id,
                                TriageKind::MandateApproval as i32,
                                TriageStatus::PendingReview as i32,
                                &title,
                                &summary,
                                TrustLevel::Verified as i32,
                                &artifacts_json,
                                &anchors_json,
                                &now_iso
                            ],
                        )
                        .map_err(|e| ConnectError::internal(format!("insert triage_item: {e}")))?;
                    }

                    if let Some(usage) = req.usage.as_option() {
                        crate::services::radar::record_oco_usage(&tx, usage)?;
                    }

                    tx.commit()
                        .map_err(|e| ConnectError::internal(format!("commit complete_mandate: {e}")))?;
                    true
                }
            }
        };

        Ok(Response::new(CompleteMandateLeaseResponse {
            settled,
            ..Default::default()
        }))
    }
}
