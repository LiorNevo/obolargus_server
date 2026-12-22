//! Bitemporal fact MCP tools.

use chrono::{DateTime, NaiveDate, Utc};
use obolargus_core::temporal::facts::read::{
    fact_as_known_with_source, fact_at_with_source, fact_history,
};
use obolargus_core::temporal::{
    FactInput, FactSubject, FactValue, KnownAt, RetractionInput, TemporalError, ValidAt,
    retract_fact, write_fact,
};
use serde_json::{Value, json};

use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{
    Pagination, ToolContext, optional_str, require_object, require_str, require_uuid,
};

fn parse_instant(raw: &str) -> Result<DateTime<Utc>, TemporalError> {
    if let Ok(parsed) = raw.parse::<DateTime<Utc>>() {
        return Ok(parsed);
    }
    let date = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        .map_err(|error| TemporalError::invalid_time(format!("{raw:?}: {error}")))?;
    Ok(ValidAt::midnight_utc(date).as_datetime())
}

fn dedup_micros(now: DateTime<Utc>) -> DateTime<Utc> {
    now - chrono::Duration::nanoseconds(i64::from(now.timestamp_subsec_nanos() % 1_000))
}

fn parse_valid(raw: &str) -> Result<ValidAt, ToolError> {
    let instant = parse_instant(raw).map_err(error::temporal)?;
    ValidAt::new(instant).map_err(error::temporal)
}

fn parse_known(raw: &str) -> Result<KnownAt, ToolError> {
    let instant = parse_instant(raw).map_err(error::temporal)?;
    KnownAt::new(instant).map_err(error::temporal)
}

fn subject(args: &serde_json::Map<String, Value>) -> Result<FactSubject, ToolError> {
    let kind = require_str(args, "subject")?;
    let id = require_uuid(args, "subject_id")?;
    FactSubject::from_parts(kind, id).map_err(error::temporal)
}

fn valid_at_required(args: &serde_json::Map<String, Value>) -> Result<ValidAt, ToolError> {
    parse_valid(require_str(args, "valid_at")?)
}

fn valid_at_or_now(args: &serde_json::Map<String, Value>) -> Result<ValidAt, ToolError> {
    match optional_str(args, "valid_at")? {
        Some(raw) => parse_valid(raw),
        None => ValidAt::new(dedup_micros(Utc::now())).map_err(error::temporal),
    }
}

pub async fn temporal_fact_get(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let subject = subject(ctx.args)?;
    let fact_type = require_str(ctx.args, "fact_type")?;
    let valid_at = valid_at_or_now(ctx.args)?;
    let point = match optional_str(ctx.args, "known_at")? {
        Some(raw) => {
            let known_at = parse_known(raw)?;
            fact_as_known_with_source(pool, subject, fact_type, valid_at, known_at, None)
                .await
                .map_err(error::temporal)?
        }
        None => fact_at_with_source(pool, subject, fact_type, valid_at, None)
            .await
            .map_err(error::temporal)?,
    };
    let point = point.ok_or_else(|| ToolError::not_found("no value for the requested instant"))?;
    error::to_json("temporal fact", &point)
}

pub async fn temporal_fact_history(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let subject = subject(ctx.args)?;
    let fact_type = require_str(ctx.args, "fact_type")?;
    let valid_at = valid_at_or_now(ctx.args)?;
    let pagination = Pagination::from_args(ctx.args)?;
    let points = fact_history(pool, subject, fact_type, valid_at)
        .await
        .map_err(error::temporal)?;
    let (page, total) = pagination.slice(points);
    let items = error::to_json("temporal history", &page)?;
    Ok(json!({
        "items": items,
        "total": total,
        "limit": pagination.limit,
        "offset": pagination.offset,
    }))
}

pub async fn temporal_fact_append(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let subject = subject(ctx.args)?;
    let fact_type = require_str(ctx.args, "fact_type")?.to_string();
    let value_object = require_object(ctx.args, "value")?;
    let value: FactValue = serde_json::from_value(Value::Object(value_object.clone()))
        .map_err(|error| ToolError::invalid(format!("value has an invalid fact shape: {error}")))?;
    let valid_at = valid_at_required(ctx.args)?;
    let known_at = KnownAt::now();
    let source = require_str(ctx.args, "source")?.to_string();
    let point = write_fact(
        pool,
        FactInput {
            subject,
            fact_type,
            valid_at,
            known_at,
            source,
            value,
        },
    )
    .await
    .map_err(error::temporal)?;
    error::to_json("temporal append", &point)
}

pub async fn temporal_fact_retract(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let subject = subject(ctx.args)?;
    let fact_type = require_str(ctx.args, "fact_type")?.to_string();
    let valid_at = valid_at_required(ctx.args)?;
    let known_at = KnownAt::now();
    let source = require_str(ctx.args, "source")?.to_string();
    let reason = require_str(ctx.args, "reason")?.to_string();
    let point = retract_fact(
        pool,
        RetractionInput {
            subject,
            fact_type,
            valid_at,
            known_at,
            source,
            reason,
        },
    )
    .await
    .map_err(error::temporal)?;
    error::to_json("temporal retract", &point)
}
