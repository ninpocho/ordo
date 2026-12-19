use buffa::Message;
use buffa_types::google::protobuf::Timestamp;
use chrono::{DateTime, Utc};
use connectrpc::ConnectError;
use rusqlite::{Connection, OptionalExtension, params};
use yezelhlev::common::v1::{ArtifactRef, BudgetUsage, ErrorDetail, EvidenceAnchor};
use yezelhlev::ordo::giftia::v1::{MandateEventRecord, MandateRecord, MandateStatus};
use yezelhlev::ordo::orgy::v1::{Mandate, MandateEventKind, MandateOutcome, mandate};

pub fn now_iso_and_ts() -> (String, Timestamp) {
    let now = Utc::now();
    (now.to_rfc3339(), dt_to_ts(now))
}

pub fn dt_to_ts(dt: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
        ..Default::default()
    }
}

pub fn parse_iso_to_ts(raw: &str) -> Timestamp {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt_to_ts(dt.with_timezone(&Utc)))
        .unwrap_or_default()
}

pub fn ts_to_iso(ts: &Timestamp) -> String {
    DateTime::from_timestamp(ts.seconds, ts.nanos.max(0) as u32)
        .unwrap_or_else(Utc::now)
        .to_rfc3339()
}

pub fn mandate_spec_type(m: &Mandate) -> &'static str {
    match &m.spec {
        Some(mandate::Spec::RadarScout(_)) => "radar_scout",
        Some(mandate::Spec::RadarDeepDive(_)) => "radar_deep_dive",
        Some(mandate::Spec::SpoolIngest(_)) => "spool_ingest",
        Some(mandate::Spec::CodeTask(_)) => "code_task",
        Some(mandate::Spec::GenericJob(_)) => "generic_job",
        Some(mandate::Spec::CodePublish(_)) => "code_publish",
        None => "unspecified",
    }
}

pub fn load_mandate_record(
    conn: &Connection,
    mandate_id: &str,
) -> Result<Option<MandateRecord>, ConnectError> {
    let row = conn
        .query_row(
            "SELECT m.mandate_bytes, m.status, m.outcome, m.summary, \
                    m.output_artifacts_json, m.evidence_anchors_json, \
                    m.usage_json, m.error_json, m.updated_at, m.completed_at, \
                    l.lease_id, l.node_id \
             FROM mandates m \
             LEFT JOIN leases l ON l.mandate_id = m.mandate_id AND l.settled_at IS NULL \
             WHERE m.mandate_id = ?1 \
             LIMIT 1",
            params![mandate_id],
            |r| {
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    r.get::<_, i32>(1)?,
                    r.get::<_, Option<i32>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, String>(8)?,
                    r.get::<_, Option<String>>(9)?,
                    r.get::<_, Option<String>>(10)?,
                    r.get::<_, Option<String>>(11)?,
                ))
            },
        )
        .optional()
        .map_err(|e| ConnectError::internal(format!("load mandate: {e}")))?;

    let Some((
        mandate_bytes,
        status_i32,
        outcome_i32,
        summary,
        artifacts_json,
        anchors_json,
        usage_json,
        error_json,
        updated_at,
        completed_at,
        active_lease_id,
        active_node_id,
    )) = row
    else {
        return Ok(None);
    };

    let mandate = Mandate::decode_from_slice(&mandate_bytes)
        .map_err(|e| ConnectError::internal(format!("decode mandate proto: {e}")))?;
    let output_artifacts: Vec<ArtifactRef> =
        serde_json::from_str(&artifacts_json).unwrap_or_default();
    let evidence_anchors: Vec<EvidenceAnchor> =
        serde_json::from_str(&anchors_json).unwrap_or_default();
    let usage: Option<BudgetUsage> = usage_json
        .as_deref()
        .and_then(|j| serde_json::from_str(j).ok());
    let error: Option<ErrorDetail> = error_json
        .as_deref()
        .and_then(|j| serde_json::from_str(j).ok());

    Ok(Some(MandateRecord {
        mandate: buffa::MessageField::some(mandate),
        status: buffa::EnumValue::from(status_i32),
        active_lease_id,
        active_node_id,
        outcome: outcome_i32.map(buffa::EnumValue::from),
        summary,
        output_artifacts,
        evidence_anchors,
        usage: usage
            .map(buffa::MessageField::some)
            .unwrap_or_default(),
        error: error
            .map(buffa::MessageField::some)
            .unwrap_or_default(),
        updated_at: buffa::MessageField::some(parse_iso_to_ts(&updated_at)),
        completed_at: completed_at
            .as_deref()
            .map(|s| buffa::MessageField::some(parse_iso_to_ts(s)))
            .unwrap_or_default(),
        ..Default::default()
    }))
}

pub fn load_mandate_events(
    conn: &Connection,
    mandate_id: &str,
    after_seq: u64,
    limit: u32,
) -> Result<Vec<MandateEventRecord>, ConnectError> {
    let mut stmt = conn
        .prepare(
            "SELECT seq, event_id, mandate_id, lease_id, kind, message, \
                    evidence_anchors_json, partial_usage_json, emitted_at \
             FROM mandate_events \
             WHERE mandate_id = ?1 AND seq > ?2 \
             ORDER BY seq ASC \
             LIMIT ?3",
        )
        .map_err(|e| ConnectError::internal(format!("query mandate_events: {e}")))?;

    let rows = stmt
        .query_map(params![mandate_id, after_seq as i64, limit as i64], |r| {
            let seq: i64 = r.get(0)?;
            let event_id: String = r.get(1)?;
            let mandate_id: String = r.get(2)?;
            let lease_id: String = r.get(3)?;
            let kind: i32 = r.get(4)?;
            let message: String = r.get(5)?;
            let anchors_json: String = r.get(6)?;
            let usage_json: Option<String> = r.get(7)?;
            let emitted_at: String = r.get(8)?;

            let evidence_anchors: Vec<EvidenceAnchor> =
                serde_json::from_str(&anchors_json).unwrap_or_default();
            let partial_usage: Option<BudgetUsage> = usage_json
                .as_deref()
                .and_then(|j| serde_json::from_str(j).ok());

            Ok(MandateEventRecord {
                seq: seq.max(1) as u64,
                event_id,
                mandate_id,
                lease_id,
                kind: buffa::EnumValue::from(kind),
                message,
                evidence_anchors,
                partial_usage: partial_usage
                    .map(buffa::MessageField::some)
                    .unwrap_or_default(),
                emitted_at: buffa::MessageField::some(parse_iso_to_ts(&emitted_at)),
                ..Default::default()
            })
        })
        .map_err(|e| ConnectError::internal(format!("map mandate_events: {e}")))?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|e| ConnectError::internal(format!("collect mandate_events: {e}")))?;

    Ok(rows)
}

pub fn outcome_to_mandate_status(outcome: i32, spec_type: &str) -> i32 {
    if outcome == MandateOutcome::Succeeded as i32 {
        if spec_type == "code_task" {
            MandateStatus::AwaitingApproval as i32
        } else {
            MandateStatus::Succeeded as i32
        }
    } else if outcome == MandateOutcome::AbortedCancelled as i32 {
        MandateStatus::Cancelled as i32
    } else {
        MandateStatus::Failed as i32
    }
}

pub fn validate_event_kind(kind: i32) -> bool {
    kind != MandateEventKind::Unspecified as i32
}
