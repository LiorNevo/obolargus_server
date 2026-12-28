//! Reference and domain-entity MCP tools.

use chrono::NaiveDate;
use obolargus_core::data_dictionary::export_system_schema;
use obolargus_core::domain::asset::entity::AssetSearchQuery;
use obolargus_core::domain::asset::read::get_asset;
use obolargus_core::domain::asset::search_asset_options;
use obolargus_core::domain::event::{EventType, NewEvent, create_event};
use obolargus_core::domain::id::{AssetId, DomainId, PortfolioId};
use obolargus_core::domain::issuer::read::list_issuers;
use obolargus_core::domain::portfolio::read::{get_portfolio, list_children};
use obolargus_core::domain::position::read::list_positions_for_portfolio;
use obolargus_core::domain::rule::entity::normalize_category_for_lookup;
use obolargus_core::domain::rule::read::{
    list_rules, list_rules_by_category, list_rules_for_portfolio,
};
use obolargus_core::temporal::catalog::fact_catalog;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::mcp::error::{self, ToolError};
use crate::mcp::tools::{
    Pagination, ToolContext, optional_str, optional_uuid, require_decimal, require_str,
    require_uuid,
};

pub async fn data_dictionary_schema_get(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let _ = (ctx.state, ctx.auth);
    let schema = export_system_schema().map_err(|error| {
        tracing::error!(error = %error, "mcp data dictionary export failed");
        ToolError::service_unavailable("the data dictionary could not be generated")
    })?;
    serde_json::from_str(schema.canonical_json()).map_err(|error| {
        tracing::error!(error = %error, "mcp data dictionary parse failed");
        ToolError::service_unavailable("the data dictionary could not be generated")
    })
}

pub async fn data_dictionary_fact_types_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT fact_type, source_id FROM data_source_fact_types ORDER BY fact_type, source_id",
    )
    .fetch_all(pool)
    .await
    .map_err(|error| error::database("fact_types sources", error))?;
    let mut supported: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    for (fact_type, source_id) in rows {
        supported.entry(fact_type).or_default().push(source_id);
    }
    let items: Vec<Value> = fact_catalog()
        .iter()
        .map(|def| {
            let fields: Vec<Value> = def
                .fields
                .iter()
                .map(|field| {
                    json!({
                        "name": field.name,
                        "data_type": field.data_type,
                        "nullable": field.nullable,
                        "unit": field.unit,
                        "precision": field.precision,
                        "scale": field.scale,
                        "allowed_values": field.allowed_values,
                        "description": field.description,
                    })
                })
                .collect();
            json!({
                "fact_type": def.fact_type,
                "display_name": def.display_name,
                "description": def.description,
                "storage_kind": def.storage_kind.as_str(),
                "aggregation": def.aggregation,
                "unit": def.unit,
                "observation_kind": def.observation_kind,
                "interval_seconds": def.interval_seconds,
                "schema_version": def.schema_version,
                "subjects": def.subjects.iter().map(|subject| subject.as_str()).collect::<Vec<_>>(),
                "fields": fields,
                "supported_by_sources": supported.get(def.fact_type).cloned().unwrap_or_default(),
            })
        })
        .collect();
    Ok(json!({ "fact_types": items }))
}

pub async fn asset_search(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let q = optional_str(ctx.args, "q")?.map(str::to_string);
    if q.as_ref().is_some_and(|value| value.chars().count() > 200) {
        return Err(ToolError::invalid("q must be at most 200 characters"));
    }
    let limit = ctx.args.get("limit").and_then(Value::as_u64).unwrap_or(20);
    if !(1..=50).contains(&limit) {
        return Err(ToolError::invalid("limit must be between 1 and 50"));
    }
    let options = search_asset_options(
        pool,
        AssetSearchQuery {
            q,
            limit: limit as u32,
        },
    )
    .await
    .map_err(error::domain)?;
    Ok(json!({ "items": error::to_json("asset search", &options)? }))
}

pub async fn asset_get(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let id = require_uuid(ctx.args, "asset_id")?;
    let asset = get_asset(pool, AssetId::from_uuid(id))
        .await
        .map_err(error::domain)?;
    error::to_json("asset get", &asset)
}

pub async fn portfolio_get(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let id = require_uuid(ctx.args, "portfolio_id")?;
    let portfolio_id = PortfolioId::from_uuid(id);
    let portfolio = get_portfolio(pool, portfolio_id)
        .await
        .map_err(error::domain)?;
    let children = list_children(pool, portfolio_id)
        .await
        .map_err(error::domain)?;
    Ok(json!({
        "portfolio": error::to_json("portfolio", &portfolio)?,
        "children": error::to_json("children", &children)?,
    }))
}

pub async fn position_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let id = require_uuid(ctx.args, "portfolio_id")?;
    let pagination = Pagination::from_args(ctx.args)?;
    let positions = list_positions_for_portfolio(pool, PortfolioId::from_uuid(id))
        .await
        .map_err(error::domain)?;
    let (page, total) = pagination.slice(positions);
    let items: Vec<Value> = page
        .into_iter()
        .map(|position| {
            json!({
                "portfolio_id": position.portfolio_id,
                "asset_id": position.asset_id,
                "quantity": position.quantity.to_string(),
                "as_of": position.as_of,
            })
        })
        .collect();
    pagination.envelope(items, total)
}

pub async fn portfolio_events_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let portfolio_id = optional_uuid(ctx.args, "portfolio_id")?;
    let pagination = Pagination::from_args(ctx.args)?;
    let (rows, total) = obolargus_core::domain::event::list_events(
        pool,
        portfolio_id.map(PortfolioId::from_uuid),
        pagination.limit,
        pagination.offset,
    )
    .await
    .map_err(error::domain)?;
    let items: Vec<Value> = rows
        .into_iter()
        .map(|event| {
            json!({
                "id": event.id,
                "event_type": event.event_type,
                "effective_date": event.effective_date,
                "quantity_delta": event.quantity_delta.to_string(),
                "recorded_at": event.recorded_at,
                "portfolio_id": event.portfolio_id,
                "asset_id": event.asset_id,
                "to_portfolio_id": event.to_portfolio_id,
            })
        })
        .collect();
    pagination.envelope(items, total)
}

pub async fn issuer_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let pagination = Pagination::from_args(ctx.args)?;
    let issuers = list_issuers(pool).await.map_err(error::domain)?;
    let (page, total) = pagination.slice(issuers);
    let items: Vec<Value> = page
        .into_iter()
        .map(|issuer| {
            json!({
                "id": issuer.id,
                "name": issuer.name,
                "issuer_type": issuer.issuer_type,
                "legal_jurisdiction": issuer.legal_jurisdiction,
                "created_at": issuer.created_at,
                "parent_id": issuer.parent_id,
            })
        })
        .collect();
    pagination.envelope(items, total)
}

pub async fn rule_list(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    let pool = ctx.pool()?;
    let portfolio_id = optional_uuid(ctx.args, "portfolio_id")?;
    let category = optional_str(ctx.args, "category")?.map(str::to_string);
    if category
        .as_ref()
        .is_some_and(|value| value.chars().count() > 100)
    {
        return Err(ToolError::invalid(
            "category must be at most 100 characters",
        ));
    }
    let pagination = Pagination::from_args(ctx.args)?;
    let rules = match (portfolio_id, category.as_deref()) {
        (Some(portfolio_id), Some(category)) => {
            list_rules_by_category(pool, PortfolioId::from_uuid(portfolio_id), category)
                .await
                .map_err(error::domain)?
        }
        (Some(portfolio_id), None) => {
            list_rules_for_portfolio(pool, PortfolioId::from_uuid(portfolio_id))
                .await
                .map_err(error::domain)?
        }
        (None, Some(category)) => {
            let normalized = normalize_category_for_lookup(category);
            let mut rules = list_rules(pool).await.map_err(error::domain)?;
            rules.retain(|rule| rule.category == normalized);
            rules
        }
        (None, None) => list_rules(pool).await.map_err(error::domain)?,
    };
    let (page, total) = pagination.slice(rules);
    let items: Vec<Value> = page
        .into_iter()
        .map(|rule| {
            json!({
                "id": rule.id,
                "name": rule.name,
                "category": rule.category,
                "expression": rule.expression,
                "description": rule.description,
                "created_at": rule.created_at,
                "created_by": rule.created_by,
            })
        })
        .collect();
    pagination.envelope(items, total)
}

pub async fn portfolio_transfer_create(ctx: &ToolContext<'_>) -> Result<Value, ToolError> {
    ctx.require_primary()?;
    let pool = ctx.pool()?;
    let portfolio_id = require_uuid(ctx.args, "portfolio_id")?;
    let asset_id = require_uuid(ctx.args, "asset_id")?;
    let to_portfolio_id = require_uuid(ctx.args, "to_portfolio_id")?;
    let quantity = require_decimal(ctx.args, "quantity")?;
    if quantity <= Decimal::ZERO {
        return Err(ToolError::validation("quantity must be positive"));
    }
    let effective_date =
        NaiveDate::parse_from_str(require_str(ctx.args, "effective_date")?, "%Y-%m-%d")
            .map_err(|_| ToolError::invalid("effective_date must be YYYY-MM-DD"))?;
    let event = create_event(
        pool,
        NewEvent {
            event_type: EventType::Transfer,
            effective_date,
            quantity_delta: -quantity,
            portfolio_id: PortfolioId::from_uuid(portfolio_id),
            asset_id: AssetId::from_uuid(asset_id),
            to_portfolio_id: Some(PortfolioId::from_uuid(to_portfolio_id)),
        },
    )
    .await
    .map_err(error::domain)?;
    Ok(json!({
        "event_id": event.id,
        "event_type": event.event_type,
        "portfolio_id": event.portfolio_id,
        "to_portfolio_id": event.to_portfolio_id,
        "asset_id": event.asset_id,
        "quantity": quantity.to_string(),
        "effective_date": event.effective_date,
    }))
}
