use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rusqlite::params;
use tracing::{info, warn};
use yezelhlev::ordo::giftia::v1::MandateStatus;

use crate::state::AppState;

/// Run one deterministic pass of expired-lease reclamation and expired-spool GC.
/// Exposed as a pure synchronous function for unit/integration testing as well as background ticking.
pub fn reap_once(state: &AppState) -> Result<(usize, usize), String> {
    let now_iso = Utc::now().to_rfc3339();
    let mut conn = state
        .db
        .lock()
        .map_err(|_| "db mutex poisoned".to_string())?;
    let tx = conn
        .transaction()
        .map_err(|e| format!("reaper begin tx: {e}"))?;

    // 1. Reclaim expired unsettled leases and re-queue mandates back to PENDING.
    let mut stmt = tx
        .prepare(
            "SELECT lease_id, mandate_id FROM leases \
             WHERE settled_at IS NULL AND expires_at < ?1",
        )
        .map_err(|e| format!("query expired leases: {e}"))?;
    let expired_leases: Vec<(String, String)> = stmt
        .query_map(params![&now_iso], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(|e| format!("map expired leases: {e}"))?
        .collect::<rusqlite::Result<_>>()
        .map_err(|e| format!("collect expired leases: {e}"))?;
    drop(stmt);

    for (lease_id, mandate_id) in &expired_leases {
        tx.execute(
            "UPDATE leases SET aborted = 1, settled_at = ?1 WHERE lease_id = ?2",
            params![&now_iso, lease_id],
        )
        .map_err(|e| format!("settle expired lease: {e}"))?;
        tx.execute(
            "UPDATE mandates SET status = ?1, updated_at = ?2 WHERE mandate_id = ?3 AND status = ?4",
            params![
                MandateStatus::Pending as i32,
                &now_iso,
                mandate_id,
                MandateStatus::Leased as i32
            ],
        )
        .map_err(|e| format!("requeue expired mandate: {e}"))?;
    }

    // 2. Garbage-collect expired active spool blobs.
    let mut spool_stmt = tx
        .prepare(
            "SELECT spool_id, local_path FROM spool_blobs \
             WHERE status = 'active' AND expires_at IS NOT NULL AND expires_at < ?1",
        )
        .map_err(|e| format!("query expired spools: {e}"))?;
    let expired_spools: Vec<(String, String)> = spool_stmt
        .query_map(params![&now_iso], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(|e| format!("map expired spools: {e}"))?
        .collect::<rusqlite::Result<_>>()
        .map_err(|e| format!("collect expired spools: {e}"))?;
    drop(spool_stmt);

    for (spool_id, _) in &expired_spools {
        tx.execute(
            "UPDATE spool_blobs SET status = 'released' WHERE spool_id = ?1",
            params![spool_id],
        )
        .map_err(|e| format!("mark expired spool released: {e}"))?;
    }

    tx.commit().map_err(|e| format!("reaper commit: {e}"))?;
    drop(conn);

    for (_, local_path) in &expired_spools {
        let _ = std::fs::remove_file(local_path);
    }

    Ok((expired_leases.len(), expired_spools.len()))
}

pub fn spawn_background_reaper(state: Arc<AppState>, interval: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            ticker.tick().await;
            match reap_once(&state) {
                Ok((reaped_leases, reaped_spools)) => {
                    if reaped_leases > 0 || reaped_spools > 0 {
                        info!(reaped_leases, reaped_spools, "reaper reclaimed stale state");
                    }
                }
                Err(err) => warn!(%err, "background reaper pass failed"),
            }
        }
    });
}
