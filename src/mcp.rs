//! MCP JSON-RPC 2.0 dispatch (Streamable HTTP, single POST endpoint).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::calendar::Market;
use crate::engine::{Engine, EngineError};
use crate::model::OrderRequest;

pub const PROTOCOL_VERSION: &str = "2025-06-18";
pub const SERVER_NAME: &str = "trading-guard-mcp";
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PauseArgs {
    paused: bool,
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RpcRequest {
    #[serde(default)]
    jsonrpc: Option<String>,
    #[serde(default)]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Option<Value>,
}

fn rpc_error(id: Value, code: i64, message: impl Into<String>, data: Option<Value>) -> Value {
    let mut err = json!({"code": code, "message": message.into()});
    if let Some(d) = data {
        err["data"] = d;
    }
    json!({"jsonrpc": "2.0", "id": id, "error": err})
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn schema(props: Value, required: &[&str]) -> Value {
    json!({
        "type": "object",
        "properties": props,
        "required": required,
        "additionalProperties": false
    })
}

fn order_properties(require_key_hint: bool) -> Value {
    let key_desc = if require_key_hint {
        "Client-generated idempotency key (required). Retrying with the same key and payload returns the original result."
    } else {
        "Optional idempotency key, recorded in the audit ledger."
    };
    json!({
        "idempotency_key": {"type": "string", "description": key_desc},
        "symbol": {"type": "string"},
        "side": {"type": "string", "enum": ["buy", "sell"]},
        "quantity": {"type": ["string", "number"], "description": "Positive quantity; decimal string preferred."},
        "order_type": {"type": "string", "enum": ["market", "limit"], "default": "market"},
        "limit_price": {"type": ["string", "number"]},
        "reference_price": {"type": ["string", "number"], "description": "Price used to estimate notional and simulate fills."},
        "market": {"type": "string", "enum": ["US", "KR"], "default": "US"}
    })
}

/// Tool definitions returned by tools/list.
pub fn tool_definitions() -> Value {
    let order_schema = |required_key: bool| {
        let mut props = order_properties(required_key);
        if required_key {
            schema(props, &["idempotency_key", "symbol", "side", "quantity"])
        } else {
            props["at"] =
                json!({"type": "string", "description": "Optional RFC 3339 evaluation time."});
            schema(props, &["symbol", "side", "quantity"])
        }
    };
    json!([
        {
            "name": "guard_status",
            "description": "Return kill-switch state, configured limits, and today's usage.",
            "inputSchema": schema(json!({"at": {"type": "string"}}), &[])
        },
        {
            "name": "market_session_check",
            "description": "Check whether the US or KR regular session is open at a given time, including holidays and early closes.",
            "inputSchema": schema(json!({
                "market": {"type": "string", "enum": ["US", "KR"], "default": "US"},
                "at": {"type": "string", "description": "Optional RFC 3339 time. Defaults to now."}
            }), &[])
        },
        {
            "name": "order_validate",
            "description": "Dry-run guard evaluation. Never creates an order or reserves daily limits.",
            "inputSchema": order_schema(false)
        },
        {
            "name": "order_submit",
            "description": "Validate and paper-execute an order idempotently.",
            "inputSchema": order_schema(true)
        },
        {
            "name": "order_cancel",
            "description": "Cancel a working (submitted, unfilled) paper order.",
            "inputSchema": schema(json!({
                "order_id": {"type": "string"},
                "idempotency_key": {"type": "string"},
                "at": {"type": "string"}
            }), &[])
        },
        {
            "name": "order_history",
            "description": "List recent orders, newest first.",
            "inputSchema": schema(json!({"limit": {"type": "integer", "minimum": 1, "maximum": 1000}}), &[])
        },
        {
            "name": "portfolio_snapshot",
            "description": "Return paper cash balance and positions.",
            "inputSchema": schema(json!({}), &[])
        },
        {
            "name": "guard_pause",
            "description": "Set the global PAUSED kill switch explicitly.",
            "inputSchema": schema(json!({
                "paused": {"type": "boolean"},
                "reason": {"type": "string"}
            }), &["paused"])
        }
    ])
}

fn parse_at(engine: &Engine, args: &Value) -> Result<DateTime<Utc>, String> {
    match args.get("at") {
        None | Some(Value::Null) => Ok(engine.now()),
        Some(Value::String(s)) => DateTime::parse_from_rfc3339(s)
            .map(|d| d.with_timezone(&Utc))
            .map_err(|_| format!("invalid 'at' timestamp: {s}")),
        Some(_) => Err("'at' must be an RFC 3339 string".into()),
    }
}

fn parse_market(args: &Value) -> Result<Market, String> {
    match args.get("market") {
        None | Some(Value::Null) => Ok(Market::Us),
        Some(v) => serde_json::from_value(v.clone()).map_err(|_| "market must be US or KR".into()),
    }
}

fn parse_order(args: &Value) -> Result<OrderRequest, String> {
    let mut obj = args.clone();
    if let Some(map) = obj.as_object_mut() {
        map.remove("at");
    } else {
        return Err("arguments must be an object".into());
    }
    serde_json::from_value(obj).map_err(|e| format!("invalid order arguments: {e}"))
}

fn tool_ok(value: Value) -> Value {
    json!({
        "content": [{"type": "text", "text": serde_json::to_string_pretty(&value).unwrap_or_default()}],
        "structuredContent": value,
        "isError": false
    })
}

fn tool_err(code: &str, message: impl Into<String>) -> Value {
    let value = json!({"error": {"code": code, "message": message.into()}});
    json!({
        "content": [{"type": "text", "text": serde_json::to_string(&value).unwrap_or_default()}],
        "structuredContent": value,
        "isError": true
    })
}

fn engine_err(err: EngineError) -> Value {
    tool_err(err.code(), err.to_string())
}

async fn call_tool(engine: &Engine, name: &str, args: Value) -> Result<Value, String> {
    let args = if args.is_null() { json!({}) } else { args };
    if !args.is_object() {
        return Err("arguments must be an object".into());
    }
    let out = match name {
        "guard_status" => {
            let at = parse_at(engine, &args)?;
            tool_ok(serde_json::to_value(engine.status(at).await).unwrap_or(Value::Null))
        }
        "market_session_check" => {
            let at = parse_at(engine, &args)?;
            let market = parse_market(&args)?;
            tool_ok(serde_json::to_value(engine.market_session(market, at)).unwrap_or(Value::Null))
        }
        "order_validate" => {
            let at = parse_at(engine, &args)?;
            let req = parse_order(&args)?;
            match engine.validate(req, at).await {
                Ok(r) => tool_ok(serde_json::to_value(r).unwrap_or(Value::Null)),
                Err(e) => engine_err(e),
            }
        }
        "order_submit" => {
            // Discard legacy client timestamps. The engine samples its clock.
            let req = parse_order(&args)?;
            match engine.submit(req).await {
                Ok(r) => tool_ok(serde_json::to_value(r).unwrap_or(Value::Null)),
                Err(e) => engine_err(e),
            }
        }
        "order_cancel" => {
            let at = parse_at(engine, &args)?;
            let order_id = args.get("order_id").and_then(Value::as_str);
            let key = args.get("idempotency_key").and_then(Value::as_str);
            match engine.cancel(order_id, key, at).await {
                Ok(r) => tool_ok(serde_json::to_value(r).unwrap_or(Value::Null)),
                Err(e) => engine_err(e),
            }
        }
        "order_history" => {
            let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
            let orders = engine.history(limit).await;
            tool_ok(json!({"count": orders.len(), "orders": orders}))
        }
        "portfolio_snapshot" => match engine.portfolio().await {
            Ok(p) => tool_ok(serde_json::to_value(p).unwrap_or(Value::Null)),
            Err(e) => engine_err(e),
        },
        "guard_pause" => {
            let PauseArgs { paused, reason } =
                serde_json::from_value(args).map_err(|e| e.to_string())?;
            match engine.set_paused(paused, reason).await {
                Ok(p) => tool_ok(json!({"paused": p})),
                Err(e) => engine_err(e),
            }
        }
        other => return Err(format!("unknown tool: {other}")),
    };
    Ok(out)
}

fn valid_initialize(params: &Value) -> bool {
    params["protocolVersion"]
        .as_str()
        .is_some_and(|s| !s.trim().is_empty())
        && params["capabilities"].is_object()
        && ["name", "version"].iter().all(|field| {
            params["clientInfo"][*field]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
        })
}

/// Handle one JSON-RPC message. Returns None for notifications.
pub async fn handle_message(engine: &Arc<Engine>, message: Value) -> Option<Value> {
    if !message.is_object()
        || message
            .get("id")
            .is_some_and(|id| !(id.is_string() || id.is_i64() || id.is_u64()))
    {
        return Some(rpc_error(
            Value::Null,
            -32600,
            "invalid request or id",
            None,
        ));
    }
    let req: RpcRequest = match serde_json::from_value(message) {
        Ok(r) => r,
        Err(e) => {
            return Some(rpc_error(
                Value::Null,
                -32600,
                format!("invalid request: {e}"),
                None,
            ))
        }
    };
    let is_notification = req.id.is_none();
    let id = req.id.clone().unwrap_or(Value::Null);
    if req.jsonrpc.as_deref() != Some("2.0") {
        return Some(rpc_error(id, -32600, "jsonrpc must be \"2.0\"", None));
    }
    if is_notification {
        // Notifications such as notifications/initialized get no response.
        return None;
    }

    let response = match req.method.as_str() {
        "initialize" if !req.params.as_ref().is_some_and(valid_initialize) => rpc_error(
            id, -32602, "initialize requires a non-empty protocolVersion string, capabilities and clientInfo with name and version", None,
        ),
        "initialize" => rpc_result(
            id,
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {"listChanged": false}},
                "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                "instructions": "Paper-trading guard runtime. No real broker is connected and no strategy logic is included."
            }),
        ),
        "ping" => rpc_result(id, json!({})),
        "tools/list" => rpc_result(id, json!({"tools": tool_definitions()})),
        "tools/call" => {
            let params = req.params.unwrap_or(Value::Null);
            let name = params.get("name").and_then(Value::as_str);
            match name {
                None => rpc_error(id, -32602, "tools/call requires params.name", None),
                Some(name) => {
                    let args = params.get("arguments").cloned().unwrap_or(json!({}));
                    match call_tool(engine, name, args).await {
                        Ok(result) => rpc_result(id, result),
                        Err(msg) if msg.starts_with("unknown tool") => {
                            rpc_error(id, -32602, msg, None)
                        }
                        Err(msg) => rpc_result(id, tool_err("invalid_arguments", msg)),
                    }
                }
            }
        }
        other => rpc_error(id, -32601, format!("method not found: {other}"), None),
    };
    Some(response)
}

/// MCP 2025-06-18 accepts one message per POST.
pub async fn handle_body(engine: &Arc<Engine>, body: &[u8]) -> Option<Value> {
    let parsed: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            return Some(rpc_error(
                Value::Null,
                -32700,
                format!("parse error: {e}"),
                None,
            ))
        }
    };
    handle_message(engine, parsed).await
}
