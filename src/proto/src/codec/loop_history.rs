//! Deterministic bounds and cursor pagination for published Loop history.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::instance as ip;

pub const SNAPSHOT_TERMINAL_ACTIVATION_LIMIT: usize = 50;
pub const SNAPSHOT_RECORD_LIMIT: usize = 200;
pub const DEFAULT_PAGE_LIMIT: u32 = 50;
pub const MAX_PAGE_LIMIT: u32 = 200;

#[derive(Clone)]
enum HistoryRecord {
    Activation(ip::LoopActivationSummary),
    Turn(ip::LoopTurnRecord),
    Ignored(ip::IgnoredLoopExecutionEvent),
}

struct OrderedRecord {
    at: DateTime<Utc>,
    kind: u8,
    id: Uuid,
    record: HistoryRecord,
}

fn parse_at(value: &str, context: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .with_context(|| format!("parse {context} timestamp `{value}`"))
        .map(|value| value.with_timezone(&Utc))
}

fn parse_id(value: &str, context: &str) -> Result<Uuid> {
    Uuid::parse_str(value).with_context(|| format!("parse {context} UUID `{value}`"))
}

fn ordered_records(history: &ip::LoopHistory) -> Result<Vec<OrderedRecord>> {
    let mut records = Vec::with_capacity(
        history.activations.len() + history.turns.len() + history.ignored_events.len(),
    );
    for activation in &history.activations {
        records.push(OrderedRecord {
            at: parse_at(
                activation
                    .ended_at
                    .as_deref()
                    .unwrap_or(&activation.started_at),
                "Loop activation",
            )?,
            kind: 0,
            id: parse_id(&activation.activation_id, "Loop activation")?,
            record: HistoryRecord::Activation(activation.clone()),
        });
    }
    for turn in &history.turns {
        records.push(OrderedRecord {
            at: parse_at(&turn.ended_at, "Loop turn")?,
            kind: 1,
            id: parse_id(&turn.turn_id, "Loop turn")?,
            record: HistoryRecord::Turn(turn.clone()),
        });
    }
    for audit in &history.ignored_events {
        records.push(OrderedRecord {
            at: parse_at(&audit.received_at, "ignored Loop event")?,
            kind: 2,
            id: parse_id(&audit.audit_id, "ignored Loop event")?,
            record: HistoryRecord::Ignored(audit.clone()),
        });
    }
    records.sort_by(|left, right| {
        right
            .at
            .cmp(&left.at)
            .then_with(|| left.kind.cmp(&right.kind))
            .then_with(|| right.id.cmp(&left.id))
    });
    Ok(records)
}

fn append_record(history: &mut ip::LoopHistory, record: HistoryRecord) {
    match record {
        HistoryRecord::Activation(activation) => history.activations.push(activation),
        HistoryRecord::Turn(turn) => history.turns.push(turn),
        HistoryRecord::Ignored(audit) => history.ignored_events.push(audit),
    }
}

fn cursor_for(workflow_instance_id: Uuid, record: &OrderedRecord) -> Uuid {
    Uuid::new_v5(
        &workflow_instance_id,
        format!("loop-history/{}/{:032x}", record.kind, record.id.as_u128()).as_bytes(),
    )
}

/// Apply live/detail snapshot bounds while retaining definitions and command
/// outcomes. Running activations are always retained; only terminal activation
/// summaries and the combined turn/audit stream are bounded.
pub fn bounded(history: &ip::LoopHistory) -> Result<ip::LoopHistory> {
    let mut current = Vec::new();
    let mut terminal = Vec::new();
    for activation in &history.activations {
        if activation.state == "Running" {
            current.push(activation.clone());
        } else {
            terminal.push(activation.clone());
        }
    }
    current.sort_by(|left, right| {
        right
            .started_at
            .cmp(&left.started_at)
            .then_with(|| right.activation_id.cmp(&left.activation_id))
    });
    terminal.sort_by(|left, right| {
        right
            .ended_at
            .as_deref()
            .unwrap_or(&right.started_at)
            .cmp(left.ended_at.as_deref().unwrap_or(&left.started_at))
            .then_with(|| right.activation_id.cmp(&left.activation_id))
    });
    let activations_truncated = terminal.len() > SNAPSHOT_TERMINAL_ACTIVATION_LIMIT;
    terminal.truncate(SNAPSHOT_TERMINAL_ACTIVATION_LIMIT);
    current.extend(terminal);

    let mut ordered = ordered_records(history)?;
    ordered.retain(|record| !matches!(record.record, HistoryRecord::Activation(_)));
    let records_truncated = ordered.len() > SNAPSHOT_RECORD_LIMIT;
    ordered.truncate(SNAPSHOT_RECORD_LIMIT);

    let mut bounded = ip::LoopHistory {
        definitions: history.definitions.clone(),
        activations: current,
        turns: Vec::new(),
        ignored_events: Vec::new(),
        command_outcomes: history.command_outcomes.clone(),
        activations_truncated,
        records_truncated,
    };
    bounded
        .command_outcomes
        .sort_by(|left, right| left.idempotency_key.cmp(&right.idempotency_key));
    for record in ordered {
        append_record(&mut bounded, record.record);
    }
    Ok(bounded)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoopHistoryPageError {
    InvalidLimit,
    InvalidCursor,
    CorruptHistory(String),
}

impl std::fmt::Display for LoopHistoryPageError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidLimit => write!(
                formatter,
                "Loop history page limit must be between 1 and {MAX_PAGE_LIMIT}"
            ),
            Self::InvalidCursor => {
                formatter.write_str("Loop history cursor does not identify an archived record")
            }
            Self::CorruptHistory(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for LoopHistoryPageError {}

/// Return one immutable newest-first history page. The cursor is an opaque,
/// workflow-scoped UUID derived from the last returned record identity; a
/// cursor absent from the archived history fails closed.
pub fn page(
    history: &ip::LoopHistory,
    workflow_instance_id: Uuid,
    after: Option<Uuid>,
    limit: u32,
    storage: &str,
) -> std::result::Result<ip::LoopHistoryPage, LoopHistoryPageError> {
    if !(1..=MAX_PAGE_LIMIT).contains(&limit) {
        return Err(LoopHistoryPageError::InvalidLimit);
    }
    let ordered = ordered_records(history)
        .map_err(|error| LoopHistoryPageError::CorruptHistory(error.to_string()))?;
    let start = match after {
        None => 0,
        Some(cursor) => ordered
            .iter()
            .position(|record| cursor_for(workflow_instance_id, record) == cursor)
            .map(|index| index + 1)
            .ok_or(LoopHistoryPageError::InvalidCursor)?,
    };
    let end = (start + limit as usize).min(ordered.len());
    let mut page_history = ip::LoopHistory {
        definitions: history.definitions.clone(),
        activations: Vec::new(),
        turns: Vec::new(),
        ignored_events: Vec::new(),
        command_outcomes: history.command_outcomes.clone(),
        activations_truncated: false,
        records_truncated: false,
    };
    page_history
        .command_outcomes
        .sort_by(|left, right| left.idempotency_key.cmp(&right.idempotency_key));
    for record in &ordered[start..end] {
        append_record(&mut page_history, record.record.clone());
    }
    let next_cursor = (end < ordered.len() && end > start)
        .then(|| cursor_for(workflow_instance_id, &ordered[end - 1]).to_string());
    Ok(ip::LoopHistoryPage {
        history: Some(page_history),
        storage: storage.to_owned(),
        next_cursor,
    })
}
