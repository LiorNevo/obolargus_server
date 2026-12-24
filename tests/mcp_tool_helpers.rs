//! Edge-case tests for MCP tool argument validation and configuration errors.

use std::net::{IpAddr, Ipv4Addr};

use obolargus_server::config::AppConfig;
use obolargus_server::mcp::config::{McpConfig, McpConfigError};
use obolargus_server::mcp::tools::{
    Pagination, optional_str, optional_string_array, optional_uuid, require_decimal,
    require_object, require_str, require_uuid,
};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use uuid::Uuid;

fn args(value: Value) -> Map<String, Value> {
    value.as_object().cloned().expect("object")
}

fn valid_app() -> AppConfig {
    AppConfig {
        auth_enabled: true,
        primary_owner_email: "alice@example.com".into(),
        database_url: "postgres://localhost/obolargus".into(),
        ..AppConfig::default()
    }
}

fn valid_mcp() -> McpConfig {
    McpConfig {
        local_token: obolargus_server::mcp::config::TEST_LOCAL_TOKEN.into(),
        ..McpConfig::default()
    }
}

#[test]
fn pagination_validates_bounds_and_slices_pages() {
    let default = Pagination::from_args(&args(json!({ "limit": 50 }))).expect("default pagination");
    assert_eq!((default.limit, default.offset), (50, 0));

    for bad in [
        json!({ "limit": "10" }),
        json!({ "limit": 0 }),
        json!({ "limit": 201 }),
        json!({ "offset": "1" }),
        json!({ "offset": -1 }),
    ] {
        let error = Pagination::from_args(&args(bad.clone())).unwrap_err();
        assert_eq!(error.code, "invalid_arguments", "{bad}");
    }

    let page = Pagination {
        limit: 2,
        offset: 1,
    };
    let (items, total) = page.slice(vec![1, 2, 3, 4]);
    assert_eq!(items, vec![2, 3]);
    assert_eq!(total, 4);
    let (empty, short_total) = page.slice(vec![1]);
    assert!(empty.is_empty());
    assert_eq!(short_total, 1);
    let envelope = page.envelope(items, total).expect("envelope");
    assert_eq!(envelope["items"], json!([2, 3]));
    assert_eq!(envelope["total"], 4);
    assert_eq!(envelope["limit"], 2);
    assert_eq!(envelope["offset"], 1);
}

#[test]
fn tool_argument_helpers_cover_success_and_type_errors() {
    let map = args(json!({
        "s": "text",
        "n": 7,
        "u": Uuid::nil(),
        "bad": "not-a-uuid",
        "d": " 12.5 ",
        "arr": ["a", "b"],
        "mixed": ["a", 1],
        "obj": { "k": "v" }
    }));
    assert_eq!(require_str(&map, "s").unwrap(), "text");
    assert!(require_str(&map, "missing").is_err());
    assert!(require_str(&map, "n").is_err());
    assert_eq!(optional_str(&map, "s").unwrap(), Some("text"));
    assert_eq!(optional_str(&map, "missing").unwrap(), None);
    assert_eq!(optional_str(&args(json!({"s": null})), "s").unwrap(), None);
    assert!(optional_str(&map, "n").is_err());

    assert_eq!(require_uuid(&map, "u").unwrap(), Uuid::nil());
    assert!(require_uuid(&map, "bad").is_err());
    assert!(require_uuid(&map, "missing").is_err());
    assert_eq!(optional_uuid(&map, "u").unwrap(), Some(Uuid::nil()));
    assert_eq!(optional_uuid(&args(json!({"u": null})), "u").unwrap(), None);
    assert_eq!(optional_uuid(&map, "missing").unwrap(), None);
    assert!(optional_uuid(&map, "bad").is_err());

    assert_eq!(require_decimal(&map, "d").unwrap(), Decimal::new(125, 1));
    assert!(require_decimal(&map, "missing").is_err());
    assert!(require_decimal(&map, "s").is_err());

    assert_eq!(
        optional_string_array(&map, "arr").unwrap(),
        vec!["a".to_string(), "b".to_string()]
    );
    assert_eq!(
        optional_string_array(&map, "missing").unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        optional_string_array(&args(json!({"arr": null})), "arr").unwrap(),
        Vec::<String>::new()
    );
    assert!(optional_string_array(&map, "mixed").is_err());
    assert!(optional_string_array(&map, "s").is_err());

    assert_eq!(require_object(&map, "obj").unwrap()["k"], "v");
    assert!(require_object(&map, "s").is_err());
    assert!(require_object(&map, "missing").is_err());
}

#[test]
fn mcp_config_validation_reports_every_rejection_and_displays_it() {
    assert_eq!(
        McpConfig::default(),
        McpConfig {
            host: "127.0.0.1".into(),
            port: 8090,
            local_token: String::new(),
            local_actor_email: String::new(),
            allow_public_bind: false,
        }
    );

    let mut app = valid_app();
    app.auth_enabled = false;
    assert_eq!(
        valid_mcp().validate(&app),
        Err(McpConfigError::AuthDisabled)
    );

    let mut weak = valid_mcp();
    weak.local_token = "short".into();
    assert_eq!(
        weak.validate(&valid_app()),
        Err(McpConfigError::MissingOrWeakToken)
    );

    let mut app = valid_app();
    app.primary_owner_email.clear();
    assert_eq!(
        valid_mcp().validate(&app),
        Err(McpConfigError::MissingActorEmail)
    );

    let mut app = valid_app();
    app.database_url.clear();
    assert_eq!(
        valid_mcp().validate(&app),
        Err(McpConfigError::MissingDatabaseUrl)
    );

    let mut config = valid_mcp();
    config.host = "0.0.0.0".into();
    assert_eq!(
        config.validate(&valid_app()),
        Err(McpConfigError::PublicBindNotAllowed)
    );
    config.allow_public_bind = true;
    assert!(config.validate(&valid_app()).is_ok());

    let mut config = valid_mcp();
    config.host = "not-an-ip".into();
    assert_eq!(
        config.validate(&valid_app()),
        Err(McpConfigError::InvalidHost)
    );
    assert_eq!(config.bind_ip(), Err(McpConfigError::InvalidHost));

    let localhost = McpConfig {
        host: "localhost".into(),
        ..valid_mcp()
    };
    assert_eq!(
        localhost.bind_ip().unwrap(),
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    );
    let actor = McpConfig {
        local_actor_email: " local@example.com ".into(),
        ..valid_mcp()
    };
    assert_eq!(
        actor.resolved_actor_email(&valid_app()),
        "local@example.com"
    );

    let errors = [
        McpConfigError::MissingOrWeakToken,
        McpConfigError::MissingActorEmail,
        McpConfigError::AuthDisabled,
        McpConfigError::MissingDatabaseUrl,
        McpConfigError::PublicBindNotAllowed,
        McpConfigError::InvalidHost,
        McpConfigError::SharedConfig("detail".into()),
    ];
    for error in errors {
        let message = error.to_string();
        assert!(!message.is_empty());
        let _: &dyn std::error::Error = &error;
    }
}
