use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use connectrpc::{
    ConnectError, InboundStream, RequestContext, Response, ServiceRequest, ServiceResult,
    ServiceStream,
};
use futures::StreamExt;
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use yezelhlev::common::v1::{ContentFingerprint, HashAlgorithm};
use yezelhlev::connect::ordo::orgy::v1::SpoolService;
use yezelhlev::ordo::orgy::v1::{
    AcknowledgeSpoolIngestRequest, AcknowledgeSpoolIngestResponse, DownloadSpoolBlobRequest,
    DownloadSpoolBlobResponse, SpoolDownloadHeader, SpoolPurpose, UploadSpoolBlobRequest,
    UploadSpoolBlobResponse, download_spool_blob_response, upload_spool_blob_request,
};

use crate::auth::enforce_bound_node;
use crate::services::helpers::{now_iso_and_ts, ts_to_iso};
use crate::state::AppState;

const CHUNK_SIZE: usize = 64 * 1024;

pub struct SpoolServiceImpl {
    pub state: Arc<AppState>,
}

#[allow(refining_impl_trait)]
impl SpoolService for SpoolServiceImpl {
    async fn upload_spool_blob<'a>(
        &'a self,
        ctx: RequestContext,
        mut requests: InboundStream<UploadSpoolBlobRequest>,
    ) -> ServiceResult<UploadSpoolBlobResponse> {
        let first = requests
            .next()
            .await
            .ok_or_else(|| ConnectError::invalid_argument("empty upload stream"))??;
        let first_owned = first.to_owned_message();
        let header = match first_owned.payload {
            Some(upload_spool_blob_request::Payload::Header(h)) => *h,
            _ => {
                return Err(ConnectError::invalid_argument(
                    "first stream frame must be SpoolUploadHeader",
                ));
            }
        };
        enforce_bound_node(&ctx, &header.node_id)?;

        let purpose_i32 = header.purpose.to_i32();
        if header.idempotency_key.is_empty()
            || purpose_i32 == SpoolPurpose::Unspecified as i32
            || header.dedup_fingerprint.as_option().is_none()
        {
            return Err(ConnectError::invalid_argument(
                "idempotency_key, purpose, and dedup_fingerprint are required",
            ));
        }

        // Check idempotency and storage cap before writing to disk (release lock before any .await)
        let existing_hit: Option<(String, i64)> = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let existing: Option<(String, i64)> = conn
                .query_row(
                    "SELECT spool_id, size_bytes FROM spool_blobs WHERE idempotency_key = ?1",
                    params![&header.idempotency_key],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("check spool idempotency: {e}")))?;

            if existing.is_none() {
                let active_total: i64 = conn
                    .query_row(
                        "SELECT COALESCE(SUM(size_bytes), 0) FROM spool_blobs WHERE status = 'active'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                if active_total.max(0) as u64 >= self.state.config.max_spool_total_bytes {
                    return Err(ConnectError::resource_exhausted(
                        "VPS spool storage quota exceeded",
                    ));
                }
            }
            existing
        };

        if let Some((spool_id, size_bytes)) = existing_hit {
            while let Some(item) = requests.next().await {
                let _ = item?;
            }
            return Ok(Response::new(UploadSpoolBlobResponse {
                spool_id,
                accepted: true,
                duplicate_of_existing: true,
                stored_bytes: size_bytes.max(0) as u64,
                ..Default::default()
            }));
        }

        let spool_id = uuid::Uuid::new_v4().to_string();
        let tmp_path = self.state.config.spool_dir.join(format!("{spool_id}.tmp"));
        let final_path = self.state.config.spool_dir.join(format!("{spool_id}.bin"));

        let mut file = std::fs::File::create(&tmp_path)
            .map_err(|e| ConnectError::internal(format!("create temp spool file: {e}")))?;
        let mut hasher = Sha256::new();
        let mut total_bytes: u64 = 0;

        let write_result: Result<(), ConnectError> = async {
            while let Some(frame) = requests.next().await {
                let msg = frame?.to_owned_message();
                match msg.payload {
                    Some(upload_spool_blob_request::Payload::Chunk(bytes)) => {
                        if bytes.is_empty() || bytes.len() > 1024 * 1024 {
                            return Err(ConnectError::invalid_argument(
                                "chunk length must be between 1 and 1 MiB",
                            ));
                        }
                        total_bytes = total_bytes.saturating_add(bytes.len() as u64);
                        if total_bytes > self.state.config.max_spool_blob_bytes {
                            return Err(ConnectError::resource_exhausted(format!(
                                "spool blob exceeds max size of {} bytes",
                                self.state.config.max_spool_blob_bytes
                            )));
                        }
                        hasher.update(&bytes);
                        file.write_all(&bytes)
                            .map_err(|e| ConnectError::internal(format!("write spool chunk: {e}")))?;
                    }
                    _ => {
                        return Err(ConnectError::invalid_argument(
                            "subsequent frames after header must be Chunk",
                        ));
                    }
                }
            }
            file.flush()
                .map_err(|e| ConnectError::internal(format!("flush spool file: {e}")))?;
            Ok(())
        }
        .await;

        drop(file);
        if let Err(err) = write_result {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err);
        }

        let actual_sha256 = hex::encode(hasher.finalize());
        let expected_fp = header.dedup_fingerprint.as_option().unwrap();
        let expected_algo = expected_fp.algorithm.to_i32();
        if expected_algo == HashAlgorithm::Sha256 as i32
            && !expected_fp.value.eq_ignore_ascii_case(&actual_sha256)
        {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(ConnectError::invalid_argument(format!(
                "SHA-256 integrity mismatch: expected {}, got {}",
                expected_fp.value, actual_sha256
            )));
        }

        std::fs::rename(&tmp_path, &final_path)
            .map_err(|e| ConnectError::internal(format!("commit spool file: {e}")))?;

        let (now_iso, _) = now_iso_and_ts();
        let expires_iso = header.expires_at.as_option().map(ts_to_iso);
        let mime_type = header
            .artifact
            .as_option()
            .and_then(|a| a.mime_type.clone());

        {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            conn.execute(
                "INSERT INTO spool_blobs \
                 (spool_id, idempotency_key, purpose, source_mandate_id, source_watch_id, \
                  local_path, size_bytes, fingerprint_algo, fingerprint_value, mime_type, status, created_at, expires_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'active', ?11, ?12)",
                params![
                    &spool_id,
                    &header.idempotency_key,
                    purpose_i32,
                    &header.source_mandate_id,
                    &header.source_watch_id,
                    final_path.to_string_lossy().as_ref(),
                    total_bytes as i64,
                    HashAlgorithm::Sha256 as i32,
                    &actual_sha256,
                    &mime_type,
                    &now_iso,
                    &expires_iso
                ],
            )
            .map_err(|e| ConnectError::internal(format!("insert spool_blob: {e}")))?;
        }

        Ok(Response::new(UploadSpoolBlobResponse {
            spool_id,
            accepted: true,
            duplicate_of_existing: false,
            stored_bytes: total_bytes,
            ..Default::default()
        }))
    }

    async fn download_spool_blob(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, DownloadSpoolBlobRequest>,
    ) -> ServiceResult<ServiceStream<DownloadSpoolBlobResponse>> {
        let req = request.to_owned_message();
        let (local_path, size_bytes, fp_algo, fp_val, mime_type) = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let row: Option<(String, i64, i32, String, Option<String>)> = conn
                .query_row(
                    "SELECT local_path, size_bytes, fingerprint_algo, fingerprint_value, mime_type \
                     FROM spool_blobs WHERE spool_id = ?1 AND status = 'active'",
                    params![&req.spool_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("lookup spool_blob: {e}")))?;
            row.ok_or_else(|| ConnectError::not_found("active spool blob not found"))?
        };

        let mut file = tokio::fs::File::open(PathBuf::from(&local_path))
            .await
            .map_err(|e| ConnectError::not_found(format!("spool file missing: {e}")))?;
        if req.offset_bytes > 0 {
            file.seek(std::io::SeekFrom::Start(req.offset_bytes))
                .await
                .map_err(|e| ConnectError::invalid_argument(format!("invalid offset: {e}")))?;
        }

        let header_frame = DownloadSpoolBlobResponse {
            payload: Some(download_spool_blob_response::Payload::Header(Box::new(
                SpoolDownloadHeader {
                    spool_id: req.spool_id,
                    total_bytes: size_bytes.max(0) as u64,
                    dedup_fingerprint: buffa::MessageField::some(ContentFingerprint {
                        algorithm: buffa::EnumValue::from(fp_algo),
                        value: fp_val,
                        ..Default::default()
                    }),
                    mime_type,
                    ..Default::default()
                },
            ))),
            ..Default::default()
        };

        let (tx, mut rx) =
            tokio::sync::mpsc::channel::<Result<DownloadSpoolBlobResponse, ConnectError>>(8);
        tokio::spawn(async move {
            if tx.send(Ok(header_frame)).await.is_err() {
                return;
            }
            let mut buf = vec![0u8; CHUNK_SIZE];
            loop {
                match file.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        let frame = DownloadSpoolBlobResponse {
                            payload: Some(download_spool_blob_response::Payload::Chunk(
                                buf[..n].to_vec(),
                            )),
                            ..Default::default()
                        };
                        if tx.send(Ok(frame)).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(ConnectError::internal(format!("read spool file: {e}"))))
                            .await;
                        break;
                    }
                }
            }
        });

        let stream = futures::stream::poll_fn(move |cx| rx.poll_recv(cx));
        Ok(Response::new(Box::pin(stream)))
    }

    async fn acknowledge_spool_ingest<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, AcknowledgeSpoolIngestRequest>,
    ) -> ServiceResult<AcknowledgeSpoolIngestResponse> {
        let req = request.to_owned_message();
        enforce_bound_node(&ctx, &req.node_id)?;
        let local_path: Option<String> = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let path: Option<String> = conn
                .query_row(
                    "SELECT local_path FROM spool_blobs WHERE spool_id = ?1",
                    params![&req.spool_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("lookup spool_blob: {e}")))?;
            if path.is_some() {
                conn.execute(
                    "UPDATE spool_blobs SET status = 'released' WHERE spool_id = ?1",
                    params![&req.spool_id],
                )
                .map_err(|e| ConnectError::internal(format!("release spool_blob: {e}")))?;
            }
            path
        };

        if let Some(p) = local_path {
            let _ = std::fs::remove_file(p);
            Ok(Response::new(AcknowledgeSpoolIngestResponse {
                released: true,
                ..Default::default()
            }))
        } else {
            Ok(Response::new(AcknowledgeSpoolIngestResponse {
                released: false,
                ..Default::default()
            }))
        }
    }
}
