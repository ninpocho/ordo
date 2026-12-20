use std::sync::Arc;

use buffa::{Message, MessageField};
use chrono::Utc;
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use rusqlite::{Connection, OptionalExtension, params};
use yezelhlev::common::v1::{BudgetUsage, QuotaUsage};
use yezelhlev::connect::ordo::giftia::v1::RadarService;
use yezelhlev::ordo::giftia::v1::{
    FocusState, GetFocusAndBudgetRequest, GetFocusAndBudgetResponse, OcoBudgetSnapshot,
    UpsertWatchRuleRequest, UpsertWatchRuleResponse, WatchRule,
};

use crate::services::helpers::now_iso_and_ts;
use crate::state::AppState;

pub struct RadarServiceImpl {
    pub state: Arc<AppState>,
}

fn today_utc() -> String {
    Utc::now().format("%Y-%m-%d").to_string()
}

pub fn ensure_today_budget_row(conn: &Connection) -> Result<String, ConnectError> {
    let day = today_utc();
    conn.execute(
        "INSERT OR IGNORE INTO oco_budget_daily \
         (window_date_utc, cost_cap_usd, cost_spent_usd, noise_cap_items, noise_emitted_items, \
          task_cap, tasks_started, wall_cap_seconds, wall_spent_seconds, quota_snapshots_json, circuit_breaker_tripped) \
         VALUES (?1, 10.0, 0.0, 50, 0, 20, 0, 7200, 0, '[]', 0)",
        params![&day],
    )
    .map_err(|e| ConnectError::internal(format!("ensure oco_budget_daily: {e}")))?;
    Ok(day)
}

/// Check whether today's OCO daily budget circuit breaker is currently tripped.
pub fn is_oco_tripped(conn: &Connection) -> Result<bool, ConnectError> {
    let day = ensure_today_budget_row(conn)?;
    let tripped: i32 = conn
        .query_row(
            "SELECT circuit_breaker_tripped FROM oco_budget_daily WHERE window_date_utc = ?1",
            params![&day],
            |r| r.get(0),
        )
        .unwrap_or(0);
    Ok(tripped != 0)
}

/// Reject new mandate intake if the daily OCO budget circuit breaker is tripped.
pub fn ensure_oco_not_tripped(conn: &Connection) -> Result<(), ConnectError> {
    if is_oco_tripped(conn)? {
        return Err(ConnectError::resource_exhausted(
            "OCO daily budget circuit breaker is tripped; refusing new mandates until reset",
        ));
    }
    Ok(())
}

/// Increment daily OCO task count on mandate submission.
pub fn record_oco_task_started(conn: &Connection) -> Result<(), ConnectError> {
    let day = ensure_today_budget_row(conn)?;
    conn.execute(
        "UPDATE oco_budget_daily \
         SET tasks_started = tasks_started + 1, \
             circuit_breaker_tripped = CASE \
                 WHEN task_cap IS NOT NULL AND (tasks_started + 1) >= task_cap THEN 1 \
                 ELSE circuit_breaker_tripped \
             END \
         WHERE window_date_utc = ?1",
        params![&day],
    )
    .map_err(|e| ConnectError::internal(format!("update oco tasks_started: {e}")))?;
    Ok(())
}

/// Accumulate daily OCO cost, wall-time, and subscription quota telemetry when a lease settles.
pub fn record_oco_usage(conn: &Connection, usage: &BudgetUsage) -> Result<(), ConnectError> {
    let day = ensure_today_budget_row(conn)?;
    let add_wall_secs = (usage.wall_ms / 1000) as i64;
    let add_cost = usage.estimated_cost_usd.max(0.0);

    let existing_quotas_json: String = conn
        .query_row(
            "SELECT quota_snapshots_json FROM oco_budget_daily WHERE window_date_utc = ?1",
            params![&day],
            |r| r.get(0),
        )
        .unwrap_or_else(|_| "[]".into());
    let mut quotas: Vec<QuotaUsage> = serde_json::from_str(&existing_quotas_json).unwrap_or_default();
    for q in &usage.quota_usages {
        if let Some(slot) = quotas.iter_mut().find(|existing| existing.provider == q.provider) {
            *slot = q.clone();
        } else {
            quotas.push(q.clone());
        }
    }
    let updated_quotas_json = serde_json::to_string(&quotas).unwrap_or_else(|_| "[]".into());

    conn.execute(
        "UPDATE oco_budget_daily \
         SET cost_spent_usd = cost_spent_usd + ?1, \
             wall_spent_seconds = wall_spent_seconds + ?2, \
             quota_snapshots_json = ?3, \
             circuit_breaker_tripped = CASE \
                 WHEN (cost_spent_usd + ?1) >= cost_cap_usd \
                   OR (wall_cap_seconds IS NOT NULL AND (wall_spent_seconds + ?2) >= wall_cap_seconds) \
                 THEN 1 ELSE circuit_breaker_tripped \
             END \
         WHERE window_date_utc = ?4",
        params![add_cost, add_wall_secs, &updated_quotas_json, &day],
    )
    .map_err(|e| ConnectError::internal(format!("update oco usage: {e}")))?;
    Ok(())
}

#[allow(refining_impl_trait)]
impl RadarService for RadarServiceImpl {
    async fn get_focus_and_budget<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, GetFocusAndBudgetRequest>,
    ) -> ServiceResult<GetFocusAndBudgetResponse> {
        let (_, now_ts) = now_iso_and_ts();

        let (budget, watches) = {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            let day = ensure_today_budget_row(&conn)?;

            let snapshot = conn
                .query_row(
                    "SELECT window_date_utc, cost_cap_usd, cost_spent_usd, \
                            noise_cap_items, noise_emitted_items, task_cap, tasks_started, \
                            wall_cap_seconds, wall_spent_seconds, quota_snapshots_json, \
                            circuit_breaker_tripped \
                     FROM oco_budget_daily WHERE window_date_utc = ?1",
                    params![&day],
                    |r| {
                        let quotas_json: String = r.get(9)?;
                        let quotas: Vec<QuotaUsage> =
                            serde_json::from_str(&quotas_json).unwrap_or_default();
                        Ok(OcoBudgetSnapshot {
                            window_date_utc: r.get(0)?,
                            daily_cost_cap_usd: r.get(1)?,
                            daily_cost_spent_usd: r.get(2)?,
                            daily_noise_cap_items: r.get::<_, i64>(3)?.max(0) as u32,
                            daily_noise_emitted_items: r.get::<_, i64>(4)?.max(0) as u32,
                            daily_task_cap: r.get::<_, Option<i64>>(5)?.map(|v| v.max(0) as u32),
                            daily_tasks_started: r.get::<_, i64>(6)?.max(0) as u32,
                            daily_wall_cap_seconds: r
                                .get::<_, Option<i64>>(7)?
                                .map(|v| v.max(0) as u64),
                            daily_wall_spent_seconds: r.get::<_, i64>(8)?.max(0) as u64,
                            quota_snapshots: quotas,
                            circuit_breaker_tripped: r.get::<_, i32>(10)? != 0,
                            ..Default::default()
                        })
                    },
                )
                .optional()
                .map_err(|e| ConnectError::internal(format!("query oco budget: {e}")))?
                .unwrap_or_default();

            let mut stmt = conn
                .prepare("SELECT rule_bytes FROM watch_rules ORDER BY watch_id ASC")
                .map_err(|e| ConnectError::internal(format!("query watch_rules: {e}")))?;
            let raw_rules: Vec<Vec<u8>> = stmt
                .query_map([], |r| r.get(0))
                .map_err(|e| ConnectError::internal(format!("map watch_rules: {e}")))?
                .collect::<rusqlite::Result<_>>()
                .map_err(|e| ConnectError::internal(format!("collect watch_rules: {e}")))?;
            let watches: Vec<WatchRule> = raw_rules
                .into_iter()
                .filter_map(|b| WatchRule::decode_from_slice(&b).ok())
                .collect();

            (snapshot, watches)
        };

        Ok(Response::new(GetFocusAndBudgetResponse {
            focus_state: MessageField::some(FocusState {
                active_focus_tags: vec!["phase1-code-collab".into()],
                paused: budget.circuit_breaker_tripped,
                watches,
                budget: MessageField::some(budget),
                updated_at: MessageField::some(now_ts),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn upsert_watch_rule<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, UpsertWatchRuleRequest>,
    ) -> ServiceResult<UpsertWatchRuleResponse> {
        let req = request.to_owned_message();
        let Some(rule) = req.rule.as_option().cloned() else {
            return Err(ConnectError::invalid_argument("rule is required"));
        };
        if rule.watch_id.is_empty() || rule.name.is_empty() {
            return Err(ConnectError::invalid_argument(
                "watch_id and name are required",
            ));
        }
        let (now_iso, _) = now_iso_and_ts();
        let bytes = rule.encode_to_vec();

        {
            let conn = self
                .state
                .db
                .lock()
                .map_err(|_| ConnectError::internal("db mutex poisoned"))?;
            conn.execute(
                "INSERT INTO watch_rules (watch_id, rule_bytes, updated_at) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(watch_id) DO UPDATE SET rule_bytes = excluded.rule_bytes, updated_at = excluded.updated_at",
                params![&rule.watch_id, &bytes, &now_iso],
            )
            .map_err(|e| ConnectError::internal(format!("upsert watch_rule: {e}")))?;
        }

        Ok(Response::new(UpsertWatchRuleResponse {
            rule: MessageField::some(rule),
            ..Default::default()
        }))
    }
}
