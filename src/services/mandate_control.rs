use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;

use buffa::Message;
use chrono::{DateTime, Duration, Utc};
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream};
use rusqlite::{OptionalExtension, params};
use yezelhlev::common::v1::ContentFingerprint;
use yezelhlev::connect::ordo::giftia::v1::MandateControlService;
use yezelhlev::ordo::giftia::v1::{
    CancelMandateRequest, CancelMandateResponse, CreateMandateRequest, CreateMandateResponse,
    DownloadMandateArtifactRequest, DownloadMandateArtifactResponse, GetMandateRequest,
    GetMandateResponse, ListMandateEventsRequest, ListMandateEventsResponse, ListMandatesRequest,
    ListMandatesResponse, ListRunnersRequest, ListRunnersResponse, MandateArtifactHeader,
    MandateStatus, RunnerSummary, WatchMandateEventsRequest, WatchMandateEventsResponse,
    download_mandate_artifact_response,
};
use yezelhlev::ordo::orgy::v1::SpoolPurpose;

use crate::services::helpers::{
    load_mandate_events, load_mandate_record, mandate_spec_type, now_iso_and_ts, parse_iso_to_ts,
    ts_to_iso,
};
use crate::state::AppState;

const ARTIFACT_CHUNK_SIZE: usize = 64 * 1024;

pub struct MandateControlServiceImpl {
    pub state: Arc<AppState>,
}

#[allow(refining_impl_trait)]
impl MandateControlService for MandateControlServiceImpl {
    async fn create_mandate<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, CreateMandateRequest>,
    ) -> ServiceResult<CreateMandateResponse> {
        let req = request.to_owned_message();
        let Some(mut mandate) = req.mandate.as_option().cloned() else {
            return Err(ConnectError::invalid_argument("mandate is required"));
        };
        if req.idempotency_key.is_empty()
            || mandate.mandate_id.is_empty()
            || mandate.required_capabilities.is_empty()
            || mandate.spec.is_none()
        {
            return Err(ConnectError::invalid_argument(
                "idempotency_key, mandate_id, required_capabilities, and spec are required",
            ));
        }

        let (now_iso, now_ts) = now_iso_and_ts();
        if mandate.created_at.as_option().is_none() {
            mandate.created_at = buffa::MessageField::some(now_ts);
        }

        let spec_type = mandate_spec_type(&mandate);
        let req_caps_json = serde_json::to_string(&mandate.required_capabilities)
            .map_err(|e| ConnectError::internal(format!("serialize required_capabilities: {e}")))?;
        let created_iso = mandate
            .created_at
            .as_option()
            .map(ts_to_iso)
            .unwrap_or_else(|| now_iso.clone());
        let deadline_iso = mandate.deadline_at.as_option().map(ts_to_iso);
        let mandate_bytes = mandate.encode_to_vec();

        let (record, deduplicated) = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            let existing_id: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT response_bytes FROM idempotency_keys \
                     WHERE scope = 'create_mandate' AND idempotency_key = ?1",
                    params![&req.idempotency_key],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("check idempotency: {e}")))?;

            if let Some(saved_id_bytes) = existing_id {
                let existing_mandate_id = String::from_utf8(saved_id_bytes)
                    .map_err(|e| ConnectError::internal(format!("invalid idempotency payload: {e}")))?;
                let rec = load_mandate_record(&tx, &existing_mandate_id)?
                    .ok_or_else(|| ConnectError::internal("deduplicated mandate record missing"))?;
                tx.commit().ok();
                (rec, true)
            } else {
                tx.execute(
                    "INSERT INTO mandates \
                     (mandate_id, stage, spec_type, mandate_bytes, required_capabilities_json, \
                      status, created_at, updated_at, deadline_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        &mandate.mandate_id,
                        mandate.stage.to_i32(),
                        spec_type,
                        &mandate_bytes,
                        &req_caps_json,
                        MandateStatus::Pending as i32,
                        &created_iso,
                        &now_iso,
                        &deadline_iso
                    ],
                )
                .map_err(|e| ConnectError::internal(format!("insert mandate: {e}")))?;

                tx.execute(
                    "INSERT INTO idempotency_keys (scope, idempotency_key, response_bytes, created_at) \
                     VALUES ('create_mandate', ?1, ?2, ?3)",
                    params![&req.idempotency_key, mandate.mandate_id.as_bytes(), &now_iso],
                )
                .map_err(|e| ConnectError::internal(format!("insert idempotency_key: {e}")))?;

                crate::services::radar::record_oco_task_started(&tx)?;

                let rec = load_mandate_record(&tx, &mandate.mandate_id)?
                    .ok_or_else(|| ConnectError::internal("created mandate not found"))?;
                tx.commit()
                    .map_err(|e| ConnectError::internal(format!("commit create_mandate: {e}")))?;
                (rec, false)
            }
        };

        Ok(Response::new(CreateMandateResponse {
            record: buffa::MessageField::some(record),
            deduplicated,
            ..Default::default()
        }))
    }

    async fn list_mandates<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ListMandatesRequest>,
    ) -> ServiceResult<ListMandatesResponse> {
        let req = request.to_owned_message();
        let limit = req.limit.unwrap_or(50).clamp(1, 100) as i64;
        let status_filter = req.status.map(|s| s.to_i32());

        let records = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let ids: Vec<String> = if let Some(st) = status_filter {
                let mut stmt = conn
                    .prepare(
                        "SELECT mandate_id FROM mandates WHERE status = ?1 \
                         ORDER BY created_at DESC LIMIT ?2",
                    )
                    .map_err(|e| ConnectError::internal(format!("prepare list_mandates: {e}")))?;
                let rows = stmt
                    .query_map(params![st, limit], |r| r.get(0))
                    .map_err(|e| ConnectError::internal(format!("query list_mandates: {e}")))?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| ConnectError::internal(format!("collect list_mandates: {e}")))?;
                rows
            } else {
                let mut stmt = conn
                    .prepare(
                        "SELECT mandate_id FROM mandates ORDER BY created_at DESC LIMIT ?1",
                    )
                    .map_err(|e| ConnectError::internal(format!("prepare list_mandates: {e}")))?;
                let rows = stmt
                    .query_map(params![limit], |r| r.get(0))
                    .map_err(|e| ConnectError::internal(format!("query list_mandates: {e}")))?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| ConnectError::internal(format!("collect list_mandates: {e}")))?;
                rows
            };

            let mut out = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(rec) = load_mandate_record(&conn, &id)? {
                    out.push(rec);
                }
            }
            out
        };

        Ok(Response::new(ListMandatesResponse {
            records,
            next_cursor: None,
            ..Default::default()
        }))
    }

    async fn get_mandate<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, GetMandateRequest>,
    ) -> ServiceResult<GetMandateResponse> {
        let mandate_id = request.view().mandate_id.to_string();
        let record = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            load_mandate_record(&conn, &mandate_id)?
        }
        .ok_or_else(|| ConnectError::not_found(format!("mandate '{mandate_id}' not found")))?;

        Ok(Response::new(GetMandateResponse {
            record: buffa::MessageField::some(record),
            ..Default::default()
        }))
    }

    async fn cancel_mandate<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, CancelMandateRequest>,
    ) -> ServiceResult<CancelMandateResponse> {
        let req = request.to_owned_message();
        let (now_iso, _) = now_iso_and_ts();

        let record = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            let updated = tx
                .execute(
                    "UPDATE mandates SET status = ?1, summary = COALESCE(?2, summary), \
                     updated_at = ?3, completed_at = COALESCE(completed_at, ?3) \
                     WHERE mandate_id = ?4",
                    params![
                        MandateStatus::Cancelled as i32,
                        &req.reason,
                        &now_iso,
                        &req.mandate_id
                    ],
                )
                .map_err(|e| ConnectError::internal(format!("cancel mandate: {e}")))?;
            if updated == 0 {
                return Err(ConnectError::not_found(format!(
                    "mandate '{}' not found",
                    req.mandate_id
                )));
            }

            // Signal any active lease to abort on next heartbeat/renew.
            tx.execute(
                "UPDATE leases SET aborted = 1 WHERE mandate_id = ?1 AND settled_at IS NULL",
                params![&req.mandate_id],
            )
            .map_err(|e| ConnectError::internal(format!("flag active lease aborted: {e}")))?;

            let rec = load_mandate_record(&tx, &req.mandate_id)?
                .ok_or_else(|| ConnectError::not_found("mandate missing after cancel"))?;
            tx.commit()
                .map_err(|e| ConnectError::internal(format!("commit cancel_mandate: {e}")))?;
            rec
        };

        Ok(Response::new(CancelMandateResponse {
            record: buffa::MessageField::some(record),
            ..Default::default()
        }))
    }

    async fn list_mandate_events<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ListMandateEventsRequest>,
    ) -> ServiceResult<ListMandateEventsResponse> {
        let req = request.to_owned_message();
        let limit = req.limit.unwrap_or(200).clamp(1, 500);

        let events = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            load_mandate_events(&conn, &req.mandate_id, req.after_seq, limit)?
        };
        let last_seq = events.last().map(|e| e.seq).unwrap_or(req.after_seq);

        Ok(Response::new(ListMandateEventsResponse {
            events,
            last_seq,
            ..Default::default()
        }))
    }

    async fn watch_mandate_events(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, WatchMandateEventsRequest>,
    ) -> ServiceResult<ServiceStream<WatchMandateEventsResponse>> {
        let req = request.to_owned_message();
        let mandate_id = req.mandate_id;

        // Subscribe BEFORE querying SQLite so zero live events are lost between replay and tail.
        let mut rx = self.state.event_tx.subscribe();

        let history = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let exists: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM mandates WHERE mandate_id = ?1",
                    params![&mandate_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("check mandate exists: {e}")))?;
            if exists.is_none() {
                return Err(ConnectError::not_found(format!(
                    "mandate '{mandate_id}' not found"
                )));
            }
            load_mandate_events(&conn, &mandate_id, req.after_seq, 500)?
        };

        let mut last_sent_seq = req.after_seq;
        let (tx, mut mpsc_rx) =
            tokio::sync::mpsc::channel::<Result<WatchMandateEventsResponse, ConnectError>>(64);

        tokio::spawn(async move {
            for ev in history {
                last_sent_seq = last_sent_seq.max(ev.seq);
                if tx
                    .send(Ok(WatchMandateEventsResponse {
                        event: buffa::MessageField::some(ev),
                        ..Default::default()
                    }))
                    .await
                    .is_err()
                {
                    return;
                }
            }

            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        if ev.mandate_id == mandate_id && ev.seq > last_sent_seq {
                            last_sent_seq = ev.seq;
                            if tx
                                .send(Ok(WatchMandateEventsResponse {
                                    event: buffa::MessageField::some(ev),
                                    ..Default::default()
                                }))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        });

        let stream = futures::stream::poll_fn(move |cx| mpsc_rx.poll_recv(cx));
        Ok(Response::new(Box::pin(stream)))
    }

    async fn list_runners<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ListRunnersRequest>,
    ) -> ServiceResult<ListRunnersResponse> {
        let online_only = request.view().online_only;
        let online_cutoff =
            Utc::now() - Duration::seconds((self.state.config.heartbeat_interval_seconds as i64) * 3);

        let runners = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let mut stmt = conn
                .prepare(
                    "SELECT node_id, boot_id, profile, capabilities_json, max_concurrency, \
                            available_slots, version, last_heartbeat_at \
                     FROM runners ORDER BY node_id ASC",
                )
                .map_err(|e| ConnectError::internal(format!("query runners: {e}")))?;

            let rows = stmt
                .query_map([], |r| {
                    let node_id: String = r.get(0)?;
                    let boot_id: String = r.get(1)?;
                    let profile: i32 = r.get(2)?;
                    let caps_json: String = r.get(3)?;
                    let max_concurrency: u32 = r.get(4)?;
                    let available_slots: u32 = r.get(5)?;
                    let version: String = r.get(6)?;
                    let last_hb_str: String = r.get(7)?;
                    Ok((
                        node_id,
                        boot_id,
                        profile,
                        caps_json,
                        max_concurrency,
                        available_slots,
                        version,
                        last_hb_str,
                    ))
                })
                .map_err(|e| ConnectError::internal(format!("map runners: {e}")))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| ConnectError::internal(format!("collect runners: {e}")))?;

            let mut out = Vec::new();
            for (
                node_id,
                boot_id,
                profile,
                caps_json,
                max_concurrency,
                available_slots,
                version,
                last_hb_str,
            ) in rows
            {
                let online = DateTime::parse_from_rfc3339(&last_hb_str)
                    .map(|dt| dt.with_timezone(&Utc) >= online_cutoff)
                    .unwrap_or(false);
                if online_only && !online {
                    continue;
                }
                let capabilities: Vec<String> = serde_json::from_str(&caps_json).unwrap_or_default();
                out.push(RunnerSummary {
                    node_id,
                    boot_id,
                    profile: buffa::EnumValue::from(profile),
                    capabilities,
                    max_concurrency,
                    available_slots,
                    version,
                    online,
                    last_heartbeat_at: buffa::MessageField::some(parse_iso_to_ts(&last_hb_str)),
                    ..Default::default()
                });
            }
            out
        };

        Ok(Response::new(ListRunnersResponse {
            runners,
            ..Default::default()
        }))
    }

    async fn download_mandate_artifact(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, DownloadMandateArtifactRequest>,
    ) -> ServiceResult<ServiceStream<DownloadMandateArtifactResponse>> {
        let spool_id = request.view().spool_id.to_string();

        // Enforce least privilege: giftia may ONLY download SPOOL_PURPOSE_MANDATE_ARTIFACT blobs.
        let (mandate_id, local_path, size_bytes, fp_algo, fp_val, mime_type) = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let row: Option<(i32, Option<String>, String, i64, i32, String, Option<String>)> = conn
                .query_row(
                    "SELECT purpose, source_mandate_id, local_path, size_bytes, \
                            fingerprint_algo, fingerprint_value, mime_type \
                     FROM spool_blobs WHERE spool_id = ?1 AND status = 'active'",
                    params![&spool_id],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                        ))
                    },
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("lookup mandate artifact: {e}")))?;

            let Some((purpose, source_mandate_id, local_path, size_bytes, fp_algo, fp_val, mime_type)) =
                row
            else {
                return Err(ConnectError::not_found("mandate artifact not found"));
            };

            if purpose != SpoolPurpose::MandateArtifact as i32 {
                return Err(ConnectError::permission_denied(
                    "spool blob is not a giftia-readable mandate artifact",
                ));
            }
            let mandate_id = source_mandate_id.unwrap_or_default();
            (mandate_id, local_path, size_bytes, fp_algo, fp_val, mime_type)
        };

        let mut file = std::fs::File::open(PathBuf::from(&local_path))
            .map_err(|e| ConnectError::not_found(format!("artifact file missing: {e}")))?;

        let mut frames = Vec::new();
        frames.push(Ok(DownloadMandateArtifactResponse {
            payload: Some(download_mandate_artifact_response::Payload::Header(
                Box::new(MandateArtifactHeader {
                    spool_id,
                    mandate_id,
                    total_bytes: size_bytes.max(0) as u64,
                    fingerprint: buffa::MessageField::some(ContentFingerprint {
                        algorithm: buffa::EnumValue::from(fp_algo),
                        value: fp_val,
                        ..Default::default()
                    }),
                    mime_type,
                    ..Default::default()
                }),
            )),
            ..Default::default()
        }));

        let mut buf = vec![0u8; ARTIFACT_CHUNK_SIZE];
        loop {
            let n = file
                .read(&mut buf)
                .map_err(|e| ConnectError::internal(format!("read artifact file: {e}")))?;
            if n == 0 {
                break;
            }
            frames.push(Ok(DownloadMandateArtifactResponse {
                payload: Some(download_mandate_artifact_response::Payload::Chunk(
                    buf[..n].to_vec(),
                )),
                ..Default::default()
            }));
        }

        Ok(Response::new(Box::pin(futures::stream::iter(frames))))
    }
}
