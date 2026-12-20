use std::sync::Arc;

use buffa_types::google::protobuf::Timestamp;
use chrono::Utc;
use connectrpc::{ConnectError, RequestContext, ServiceRequest, ServiceResult};
use rusqlite::params;
use yezelhlev::connect::ordo::orgy::v1::RunnerService;
use yezelhlev::ordo::orgy::v1::{
    HeartbeatRequest, HeartbeatResponse, RegisterRunnerRequest, RegisterRunnerResponse,
};

use crate::auth::enforce_bound_node;
use crate::state::AppState;

pub struct RunnerServiceImpl {
    pub state: Arc<AppState>,
}

fn now_timestamp() -> (String, Timestamp) {
    let now = Utc::now();
    let ts = Timestamp {
        seconds: now.timestamp(),
        nanos: now.timestamp_subsec_nanos() as i32,
        ..Default::default()
    };
    (now.to_rfc3339(), ts)
}

#[allow(refining_impl_trait)]
impl RunnerService for RunnerServiceImpl {
    async fn register_runner<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, RegisterRunnerRequest>,
    ) -> ServiceResult<RegisterRunnerResponse> {
        let req = request.view();
        let node_id = req.node_id.to_string();
        enforce_bound_node(&ctx, &node_id)?;
        let boot_id = req.boot_id.to_string();
        let profile = req.profile.to_i32();
        let max_concurrency = req.max_concurrency;
        let version = req.version.to_string();
        let capabilities: Vec<String> = req.capabilities.iter().map(|s| s.to_string()).collect();

        if node_id.len() < 3 || boot_id.is_empty() || capabilities.is_empty() || max_concurrency == 0 {
            return Err(ConnectError::invalid_argument(
                "node_id, boot_id, non-empty capabilities, and max_concurrency >= 1 are required",
            ));
        }

        let caps_json = serde_json::to_string(&capabilities)
            .map_err(|e| ConnectError::internal(format!("serialize capabilities: {e}")))?;
        let (now_iso, now_ts) = now_timestamp();

        let reclaimed_lease_ids = {
            let mut conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let tx = conn
                .transaction()
                .map_err(|e| ConnectError::internal(format!("begin tx: {e}")))?;

            // Reclaim any unsettled leases held by a previous boot_id of the same node_id.
            let mut stmt = tx
                .prepare(
                    "SELECT lease_id, mandate_id FROM leases \
                     WHERE node_id = ?1 AND boot_id != ?2 AND settled_at IS NULL",
                )
                .map_err(|e| ConnectError::internal(format!("query stale leases: {e}")))?;
            let stale: Vec<(String, String)> = stmt
                .query_map(params![&node_id, &boot_id], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(|e| ConnectError::internal(format!("read stale leases: {e}")))?
                .collect::<rusqlite::Result<_>>()
                .map_err(|e| ConnectError::internal(format!("collect stale leases: {e}")))?;
            drop(stmt);

            let mut reclaimed = Vec::with_capacity(stale.len());
            for (lease_id, mandate_id) in stale {
                tx.execute(
                    "UPDATE leases SET aborted = 1, settled_at = ?1 WHERE lease_id = ?2",
                    params![&now_iso, &lease_id],
                )
                .map_err(|e| ConnectError::internal(format!("settle stale lease: {e}")))?;
                tx.execute(
                    "UPDATE mandates SET status = 1, updated_at = ?1 WHERE mandate_id = ?2 AND status = 2",
                    params![&now_iso, &mandate_id],
                )
                .map_err(|e| ConnectError::internal(format!("requeue mandate: {e}")))?;
                reclaimed.push(lease_id);
            }

            tx.execute(
                "INSERT INTO runners (node_id, boot_id, profile, capabilities_json, max_concurrency, available_slots, version, registered_at, last_heartbeat_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6, ?7, ?7) \
                 ON CONFLICT(node_id) DO UPDATE SET \
                   boot_id = excluded.boot_id, \
                   profile = excluded.profile, \
                   capabilities_json = excluded.capabilities_json, \
                   max_concurrency = excluded.max_concurrency, \
                   available_slots = excluded.available_slots, \
                   version = excluded.version, \
                   registered_at = excluded.registered_at, \
                   last_heartbeat_at = excluded.last_heartbeat_at",
                params![&node_id, &boot_id, profile, &caps_json, max_concurrency, &version, &now_iso],
            )
            .map_err(|e| ConnectError::internal(format!("upsert runner: {e}")))?;

            tx.commit()
                .map_err(|e| ConnectError::internal(format!("commit register_runner: {e}")))?;
            reclaimed
        };

        Ok(connectrpc::Response::new(RegisterRunnerResponse {
            node_id,
            boot_id,
            heartbeat_interval_seconds: self.state.config.heartbeat_interval_seconds,
            reclaimed_lease_ids,
            registered_at: buffa::MessageField::some(now_ts),
            ..Default::default()
        }))
    }

    async fn heartbeat<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, HeartbeatRequest>,
    ) -> ServiceResult<HeartbeatResponse> {
        let req = request.view();
        let node_id = req.node_id.to_string();
        enforce_bound_node(&ctx, &node_id)?;
        let boot_id = req.boot_id.to_string();
        let available_slots = req.available_slots;
        let (now_iso, now_ts) = now_timestamp();

        let (cancel_lease_ids, pending_spool_count) = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;

            let updated = conn
                .execute(
                    "UPDATE runners SET available_slots = ?1, last_heartbeat_at = ?2 \
                     WHERE node_id = ?3 AND boot_id = ?4",
                    params![available_slots, &now_iso, &node_id, &boot_id],
                )
                .map_err(|e| ConnectError::internal(format!("update runner heartbeat: {e}")))?;
            if updated == 0 {
                return Err(ConnectError::not_found(format!(
                    "runner '{node_id}' with boot_id '{boot_id}' is not registered"
                )));
            }

            let mut stmt = conn
                .prepare(
                    "SELECT lease_id FROM leases \
                     WHERE node_id = ?1 AND boot_id = ?2 AND aborted = 1 AND settled_at IS NULL",
                )
                .map_err(|e| ConnectError::internal(format!("query aborted leases: {e}")))?;
            let cancels: Vec<String> = stmt
                .query_map(params![&node_id, &boot_id], |row| row.get(0))
                .map_err(|e| ConnectError::internal(format!("read aborted leases: {e}")))?
                .collect::<rusqlite::Result<_>>()
                .map_err(|e| ConnectError::internal(format!("collect aborted leases: {e}")))?;

            let pending_spool: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM spool_blobs WHERE purpose = 1 AND status = 'active'",
                    [],
                    |row| row.get(0),
                )
                .unwrap_or(0);

            (cancels, pending_spool.max(0) as u64)
        };

        Ok(connectrpc::Response::new(HeartbeatResponse {
            server_time: buffa::MessageField::some(now_ts),
            cancel_lease_ids,
            approval_decisions: Vec::new(),
            pending_spool_count,
            ..Default::default()
        }))
    }
}
