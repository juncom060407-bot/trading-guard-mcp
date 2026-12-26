//! Engine and MCP integration tests.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use chrono::{DateTime, Utc};
use http_body_util::BodyExt;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tower::ServiceExt;
use trading_guard_mcp::broker::PaperBrokerAdapter;
use trading_guard_mcp::calendar::{local_instant, Market, MarketCalendar};
use trading_guard_mcp::config::GuardConfig;
use trading_guard_mcp::engine::{Engine, EngineError};
use trading_guard_mcp::ledger::Ledger;
use trading_guard_mcp::model::{OrderRequest, OrderStatus, OrderType, Side};
use trading_guard_mcp::server::{router, AppState};

fn d(v: i64) -> Decimal {
    Decimal::from(v)
}

/// Tuesday 2026-06-02 11:00 New York, regular session.
fn open_us() -> DateTime<Utc> {
    local_instant(Market::Us, 2026, 6, 2, 11, 0).unwrap()
}

fn order(key: &str, symbol: &str, qty: i64, price: i64) -> OrderRequest {
    OrderRequest {
        idempotency_key: Some(key.into()),
        symbol: symbol.into(),
        side: Side::Buy,
        quantity: d(qty),
        order_type: OrderType::Market,
        limit_price: None,
        reference_price: Some(d(price)),
        market: Market::Us,
    }
}

async fn open_engine(
    dir: &std::path::Path,
    config: GuardConfig,
) -> (Arc<Engine>, Arc<PaperBrokerAdapter>) {
    let paper = Arc::new(PaperBrokerAdapter::new(
        config.paper_starting_cash,
        config.dry_run,
    ));
    let ledger = Ledger::new(dir, &config.ledger_file);
    let engine = Engine::open(
        config,
        MarketCalendar::new(),
        ledger,
        paper.clone(),
        Some(paper.as_ref()),
    )
    .await
    .unwrap();
    (Arc::new(engine), paper)
}

#[tokio::test]
async fn submit_fills_and_updates_portfolio() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let res = engine
        .submit(order("k-1", "ABC", 10, 100), open_us())
        .await
        .unwrap();
    assert!(!res.replayed);
    assert_eq!(res.order.status, OrderStatus::Filled);
    let states: Vec<_> = res.order.transitions.iter().map(|t| t.to).collect();
    assert_eq!(
        states,
        vec![
            OrderStatus::Approved,
            OrderStatus::Submitted,
            OrderStatus::Filled
        ]
    );
    let p = engine.portfolio().await.unwrap();
    assert_eq!(p.cash, d(99_000));
    assert_eq!(p.positions[0].quantity, d(10));
}

#[tokio::test]
async fn single_and_daily_limits_reject_orders() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig {
        max_order_notional: d(1_000),
        max_daily_notional: d(1_500),
        ..GuardConfig::default()
    };
    let (engine, _) = open_engine(dir.path(), cfg).await;

    let big = engine
        .submit(order("big", "ABC", 11, 100), open_us())
        .await
        .unwrap();
    assert_eq!(big.order.status, OrderStatus::Rejected);
    assert!(big
        .order
        .reasons
        .iter()
        .any(|r| r.code == "max_order_notional_exceeded"));

    let ok = engine
        .submit(order("ok", "ABC", 10, 100), open_us())
        .await
        .unwrap();
    assert_eq!(ok.order.status, OrderStatus::Filled);

    let daily = engine
        .submit(order("daily", "ABC", 6, 100), open_us())
        .await
        .unwrap();
    assert_eq!(daily.order.status, OrderStatus::Rejected);
    assert!(daily
        .order
        .reasons
        .iter()
        .any(|r| r.code == "max_daily_notional_exceeded"));

    let status = engine.status(open_us()).await;
    assert_eq!(status.usage.notional, d(1_000));
    assert_eq!(status.usage.orders, 1);
}

#[tokio::test]
async fn idempotent_retry_returns_original_and_conflict_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let first = engine
        .submit(order("same", "ABC", 2, 50), open_us())
        .await
        .unwrap();
    let retry = engine
        .submit(order("same", "ABC", 2, 50), open_us())
        .await
        .unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.order.order_id, first.order.order_id);
    assert_eq!(engine.history(10).await.len(), 1);
    assert_eq!(engine.portfolio().await.unwrap().cash, d(99_900));

    let err = engine
        .submit(order("same", "ABC", 3, 50), open_us())
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::IdempotencyConflict { .. }));
    assert_eq!(engine.history(10).await.len(), 1);

    let missing = engine
        .submit(
            OrderRequest {
                idempotency_key: None,
                ..order("x", "ABC", 1, 10)
            },
            open_us(),
        )
        .await
        .unwrap_err();
    assert_eq!(missing.code(), "missing_idempotency_key");
}

#[tokio::test]
async fn kill_switch_blocks_submissions_until_resumed() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    assert!(engine
        .set_paused(Some(true), Some("test".into()), open_us())
        .await
        .unwrap());
    let blocked = engine
        .submit(order("p1", "ABC", 1, 10), open_us())
        .await
        .unwrap();
    assert_eq!(blocked.order.status, OrderStatus::Rejected);
    assert!(blocked
        .order
        .reasons
        .iter()
        .any(|r| r.code == "kill_switch_paused"));

    // Validation is also blocked while paused, and does not create orders.
    let v = engine
        .validate(order("p2", "ABC", 1, 10), open_us())
        .await
        .unwrap();
    assert!(!v.decision.allowed);

    assert!(!engine.set_paused(None, None, open_us()).await.unwrap());
    let ok = engine
        .submit(order("p3", "ABC", 1, 10), open_us())
        .await
        .unwrap();
    assert_eq!(ok.order.status, OrderStatus::Filled);
}

#[tokio::test]
async fn closed_market_and_early_close_are_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let holiday = local_instant(Market::Us, 2026, 11, 26, 11, 0).unwrap();
    let r = engine
        .submit(order("h", "ABC", 1, 10), holiday)
        .await
        .unwrap();
    assert!(r.order.reasons.iter().any(|x| x.code == "market_closed"));

    let after_early = local_instant(Market::Us, 2026, 11, 27, 13, 30).unwrap();
    let r = engine
        .submit(order("e", "ABC", 1, 10), after_early)
        .await
        .unwrap();
    assert_eq!(r.order.status, OrderStatus::Rejected);

    let before_early = local_instant(Market::Us, 2026, 11, 27, 12, 30).unwrap();
    let r = engine
        .submit(order("e2", "ABC", 1, 10), before_early)
        .await
        .unwrap();
    assert_eq!(r.order.status, OrderStatus::Filled);

    let mut kr = order("kr", "ABC", 1, 10);
    kr.market = Market::Kr;
    let kr_closed = local_instant(Market::Kr, 2026, 12, 31, 11, 0).unwrap();
    let r = engine.submit(kr, kr_closed).await.unwrap();
    assert!(r.order.reasons.iter().any(|x| x.code == "market_closed"));
}

#[tokio::test]
async fn working_limit_order_can_be_cancelled_but_filled_cannot() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let mut limit = order("lim", "ABC", 5, 100);
    limit.order_type = OrderType::Limit;
    limit.limit_price = Some(d(90));
    let submitted = engine.submit(limit, open_us()).await.unwrap();
    assert_eq!(submitted.order.status, OrderStatus::Submitted);
    assert_eq!(engine.status(open_us()).await.usage.orders, 1);

    let cancelled = engine
        .cancel(Some(&submitted.order.order_id), None, open_us())
        .await
        .unwrap();
    assert_eq!(cancelled.status, OrderStatus::Cancelled);
    // Cancellation releases the daily reservation.
    assert_eq!(engine.status(open_us()).await.usage.orders, 0);

    let filled = engine
        .submit(order("f", "ABC", 1, 10), open_us())
        .await
        .unwrap();
    let err = engine.cancel(None, Some("f"), open_us()).await.unwrap_err();
    assert!(matches!(err, EngineError::NotCancellable { .. }));
    assert_eq!(filled.order.status, OrderStatus::Filled);
}

#[tokio::test]
async fn restart_recovers_limits_idempotency_kill_switch_and_portfolio() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig::default();
    {
        let (engine, _) = open_engine(dir.path(), cfg.clone()).await;
        engine
            .submit(order("r1", "ABC", 10, 100), open_us())
            .await
            .unwrap();
        engine
            .set_paused(Some(true), None, open_us())
            .await
            .unwrap();
    }
    let (engine, _) = open_engine(dir.path(), cfg.clone()).await;
    let status = engine.status(open_us()).await;
    assert!(status.paused, "kill switch must survive restart");
    assert_eq!(status.usage.notional, d(1_000));
    assert_eq!(status.usage.orders, 1);
    let p = engine.portfolio().await.unwrap();
    assert_eq!(p.cash, d(99_000));
    assert_eq!(p.positions[0].symbol, "ABC");

    engine
        .set_paused(Some(false), None, open_us())
        .await
        .unwrap();
    let replay = engine
        .submit(order("r1", "ABC", 10, 100), open_us())
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(engine.portfolio().await.unwrap().cash, d(99_000));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.path().join("audit-ledger.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[tokio::test]
async fn dry_run_execution_does_not_change_portfolio() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig {
        dry_run: true,
        ..GuardConfig::default()
    };
    let (engine, _) = open_engine(dir.path(), cfg).await;
    let r = engine
        .submit(order("d1", "ABC", 10, 100), open_us())
        .await
        .unwrap();
    assert_eq!(r.order.status, OrderStatus::Filled);
    assert!(r.order.dry_run);
    let p = engine.portfolio().await.unwrap();
    assert_eq!(p.cash, d(100_000));
    assert!(p.positions.is_empty());
}

async fn rpc(app: &axum::Router, body: Value, token: Option<&str>) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(t) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, value)
}

async fn call(app: &axum::Router, id: u64, name: &str, args: Value) -> Value {
    let (_, v) = rpc(
        app,
        json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": name, "arguments": args}}),
        None,
    )
    .await;
    v
}

#[tokio::test]
async fn mcp_json_rpc_flow() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let app = router(AppState::new(engine.clone(), None));

    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    let bytes = health.into_body().collect().await.unwrap().to_bytes();
    let h: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(h["status"], "ok");
    assert_eq!(h["service"], "trading-guard-mcp");

    let (_, init) = rpc(
        &app,
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
        None,
    )
    .await;
    assert_eq!(init["result"]["serverInfo"]["name"], "trading-guard-mcp");

    let (_, ping) = rpc(
        &app,
        json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
        None,
    )
    .await;
    assert_eq!(ping["result"], json!({}));

    let (_, list) = rpc(
        &app,
        json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
        None,
    )
    .await;
    let names: Vec<String> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    for expected in [
        "guard_status",
        "market_session_check",
        "order_validate",
        "order_submit",
        "order_cancel",
        "order_history",
        "portfolio_snapshot",
        "guard_pause",
    ] {
        assert!(names.contains(&expected.to_string()), "missing {expected}");
    }

    let at = open_us().to_rfc3339();
    let session = call(
        &app,
        4,
        "market_session_check",
        json!({"market": "US", "at": at}),
    )
    .await;
    assert_eq!(session["result"]["structuredContent"]["is_open"], true);

    let v = call(
        &app,
        5,
        "order_validate",
        json!({"symbol": "abc", "side": "buy", "quantity": "2", "reference_price": "25", "at": at}),
    )
    .await;
    assert_eq!(
        v["result"]["structuredContent"]["decision"]["allowed"],
        true
    );
    assert_eq!(engine.history(10).await.len(), 0);

    let s = call(
        &app,
        6,
        "order_submit",
        json!({"idempotency_key": "mcp-1", "symbol": "ABC", "side": "buy", "quantity": 2, "reference_price": 25, "at": at}),
    )
    .await;
    assert_eq!(
        s["result"]["structuredContent"]["order"]["status"],
        "filled"
    );
    let again = call(
        &app,
        7,
        "order_submit",
        json!({"idempotency_key": "mcp-1", "symbol": "ABC", "side": "buy", "quantity": "2.0", "reference_price": "25.00", "at": at}),
    )
    .await;
    assert_eq!(again["result"]["structuredContent"]["replayed"], true);

    let conflict = call(
        &app,
        8,
        "order_submit",
        json!({"idempotency_key": "mcp-1", "symbol": "ABC", "side": "buy", "quantity": 3, "reference_price": 25, "at": at}),
    )
    .await;
    assert_eq!(conflict["result"]["isError"], true);
    assert_eq!(
        conflict["result"]["structuredContent"]["error"]["code"],
        "idempotency_conflict"
    );

    let hist = call(&app, 9, "order_history", json!({"limit": 10})).await;
    assert_eq!(hist["result"]["structuredContent"]["count"], 1);

    let port = call(&app, 10, "portfolio_snapshot", json!({})).await;
    assert_eq!(port["result"]["structuredContent"]["cash"], "99950");

    let pause = call(&app, 11, "guard_pause", json!({"paused": true})).await;
    assert_eq!(pause["result"]["structuredContent"]["paused"], true);
    let st = call(&app, 12, "guard_status", json!({"at": at})).await;
    assert_eq!(st["result"]["structuredContent"]["paused"], true);

    let (_, unknown) = rpc(
        &app,
        json!({"jsonrpc": "2.0", "id": 13, "method": "nope"}),
        None,
    )
    .await;
    assert_eq!(unknown["error"]["code"], -32601);

    let bad = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .body(Body::from("{bad"))
                .unwrap(),
        )
        .await
        .unwrap();
    let bytes = bad.into_body().collect().await.unwrap().to_bytes();
    let v: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(v["error"]["code"], -32700);

    // Notification: no response body, 202.
    let (status, _) = rpc(
        &app,
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn bearer_auth_protects_mcp_but_not_health() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let app = router(AppState::new(engine, Some("test-token-value")));
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"});

    let (status, _) = rpc(&app, body.clone(), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = rpc(&app, body.clone(), Some("wrong")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, v) = rpc(&app, body, Some("test-token-value")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["result"], json!({}));

    let health = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
}
