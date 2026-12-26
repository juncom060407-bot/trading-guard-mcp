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
    (Arc::new(engine.with_clock(open_us)), paper)
}

#[tokio::test]
async fn submit_fills_and_updates_portfolio() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let res = engine.submit(order("k-1", "ABC", 10, 100)).await.unwrap();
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

    let big = engine.submit(order("big", "ABC", 11, 100)).await.unwrap();
    assert_eq!(big.order.status, OrderStatus::Rejected);
    assert!(big
        .order
        .reasons
        .iter()
        .any(|r| r.code == "max_order_notional_exceeded"));

    let ok = engine.submit(order("ok", "ABC", 10, 100)).await.unwrap();
    assert_eq!(ok.order.status, OrderStatus::Filled);

    let daily = engine.submit(order("daily", "ABC", 6, 100)).await.unwrap();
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
    let first = engine.submit(order("same", "ABC", 2, 50)).await.unwrap();
    let retry = engine.submit(order("same", "ABC", 2, 50)).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.order.order_id, first.order.order_id);
    assert_eq!(engine.history(10).await.len(), 1);
    assert_eq!(engine.portfolio().await.unwrap().cash, d(99_900));

    let err = engine
        .submit(order("same", "ABC", 3, 50))
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::IdempotencyConflict { .. }));
    assert_eq!(engine.history(10).await.len(), 1);

    let missing = engine
        .submit(OrderRequest {
            idempotency_key: None,
            ..order("x", "ABC", 1, 10)
        })
        .await
        .unwrap_err();
    assert_eq!(missing.code(), "missing_idempotency_key");
}

#[tokio::test]
async fn kill_switch_blocks_submissions_until_resumed() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    assert!(engine.set_paused(true, Some("test".into())).await.unwrap());
    let blocked = engine.submit(order("p1", "ABC", 1, 10)).await.unwrap();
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

    assert!(!engine.set_paused(false, None).await.unwrap());
    let ok = engine.submit(order("p3", "ABC", 1, 10)).await.unwrap();
    assert_eq!(ok.order.status, OrderStatus::Filled);
}

#[tokio::test]
async fn closed_market_and_early_close_are_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let holiday = local_instant(Market::Us, 2026, 11, 26, 11, 0).unwrap();
    let r = engine
        .as_ref()
        .clone()
        .with_clock(move || holiday)
        .submit(order("h", "ABC", 1, 10))
        .await
        .unwrap();
    assert!(r.order.reasons.iter().any(|x| x.code == "market_closed"));

    let after_early = local_instant(Market::Us, 2026, 11, 27, 13, 30).unwrap();
    let r = engine
        .as_ref()
        .clone()
        .with_clock(move || after_early)
        .submit(order("e", "ABC", 1, 10))
        .await
        .unwrap();
    assert_eq!(r.order.status, OrderStatus::Rejected);

    let before_early = local_instant(Market::Us, 2026, 11, 27, 12, 30).unwrap();
    let r = engine
        .as_ref()
        .clone()
        .with_clock(move || before_early)
        .submit(order("e2", "ABC", 1, 10))
        .await
        .unwrap();
    assert_eq!(r.order.status, OrderStatus::Filled);

    let mut kr = order("kr", "ABC", 1, 10);
    kr.market = Market::Kr;
    let kr_closed = local_instant(Market::Kr, 2026, 12, 31, 11, 0).unwrap();
    let r = engine
        .as_ref()
        .clone()
        .with_clock(move || kr_closed)
        .submit(kr)
        .await
        .unwrap();
    assert!(r.order.reasons.iter().any(|x| x.code == "market_closed"));
}

#[tokio::test]
async fn working_limit_order_can_be_cancelled_but_filled_cannot() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let mut limit = order("lim", "ABC", 5, 100);
    limit.order_type = OrderType::Limit;
    limit.limit_price = Some(d(90));
    let submitted = engine.submit(limit).await.unwrap();
    assert_eq!(submitted.order.status, OrderStatus::Submitted);
    assert_eq!(engine.status(open_us()).await.usage.orders, 1);

    let cancelled = engine
        .cancel(Some(&submitted.order.order_id), None, open_us())
        .await
        .unwrap();
    assert_eq!(cancelled.status, OrderStatus::Cancelled);
    // Cancellation releases the daily reservation.
    assert_eq!(engine.status(open_us()).await.usage.orders, 0);

    let filled = engine.submit(order("f", "ABC", 1, 10)).await.unwrap();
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
        engine.submit(order("r1", "ABC", 10, 100)).await.unwrap();
        engine.set_paused(true, None).await.unwrap();
    }
    let (engine, _) = open_engine(dir.path(), cfg.clone()).await;
    let status = engine.status(open_us()).await;
    assert!(status.paused, "kill switch must survive restart");
    assert_eq!(status.usage.notional, d(1_000));
    assert_eq!(status.usage.orders, 1);
    let p = engine.portfolio().await.unwrap();
    assert_eq!(p.cash, d(99_000));
    assert_eq!(p.positions[0].symbol, "ABC");

    engine.set_paused(false, None).await.unwrap();
    let replay = engine.submit(order("r1", "ABC", 10, 100)).await.unwrap();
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
    let r = engine.submit(order("d1", "ABC", 10, 100)).await.unwrap();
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

async fn initialize(app: &axum::Router) {
    let (_, init) = rpc(
        app,
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}
        }}),
        None,
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    let response = app
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .header("MCP-Protocol-Version", "2025-06-18")
                .body(Body::from(
                    json!({"jsonrpc":"2.0","method":"notifications/initialized"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .is_empty());
    assert_eq!(init["result"]["serverInfo"]["name"], "trading-guard-mcp");

    println!("MCP 2025-06-18 initialized (202, 0 bytes)");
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

    initialize(&app).await;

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
    println!("Paper fill OK (2 ABC at 25)");
    let again = call(
        &app,
        7,
        "order_submit",
        json!({"idempotency_key": "mcp-1", "symbol": "ABC", "side": "buy", "quantity": "2.0", "reference_price": "25.00", "at": at}),
    )
    .await;
    assert_eq!(again["result"]["structuredContent"]["replayed"], true);

    assert_eq!(
        again["result"]["structuredContent"]["order"],
        s["result"]["structuredContent"]["order"]
    );
    println!("Idempotent retry OK (same order)");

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

    let rejected = call(&app, 14, "order_submit", json!({
        "idempotency_key":"demo-limit", "symbol":"ABC", "side":"buy", "quantity":401, "reference_price":25
    })).await;
    let rejected = &rejected["result"]["structuredContent"]["order"];
    assert_eq!(rejected["status"], "rejected");
    assert_eq!(
        rejected["reasons"][0]["code"],
        "max_order_notional_exceeded"
    );
    println!("Limit rejection OK (max_order_notional_exceeded)");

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
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{bad"))
                .unwrap(),
        )
        .await
        .unwrap();
    let bytes = bad.into_body().collect().await.unwrap().to_bytes();
    let v: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(v["error"]["code"], -32700);

    drop(app);
    drop(engine);
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let app = router(AppState::new(engine, None));
    initialize(&app).await;
    let recovered = call(&app, 2, "portfolio_snapshot", json!({})).await;
    let snapshot = &recovered["result"]["structuredContent"];
    assert_eq!(*snapshot, port["result"]["structuredContent"]);
    assert_eq!(
        snapshot["positions"],
        json!([{"symbol":"ABC","quantity":"2","average_price":"25"}])
    );
    println!("Restart recovery OK (cash 99950, 2 ABC)");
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

struct CountingBroker {
    inner: PaperBrokerAdapter,
    submit_calls: std::sync::atomic::AtomicUsize,
}

impl CountingBroker {
    fn new(cash: Decimal) -> Self {
        Self {
            inner: PaperBrokerAdapter::new(cash, false),
            submit_calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.submit_calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl trading_guard_mcp::broker::BrokerAdapter for CountingBroker {
    fn name(&self) -> &'static str {
        "counting-paper"
    }

    fn submit_order<'a>(
        &'a self,
        order: &'a trading_guard_mcp::broker::BrokerOrder,
    ) -> trading_guard_mcp::broker::BoxFuture<
        'a,
        Result<trading_guard_mcp::broker::SubmitOutcome, trading_guard_mcp::broker::BrokerError>,
    > {
        self.submit_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.submit_order(order)
    }

    fn cancel_order<'a>(
        &'a self,
        order_id: &'a str,
    ) -> trading_guard_mcp::broker::BoxFuture<'a, Result<(), trading_guard_mcp::broker::BrokerError>>
    {
        self.inner.cancel_order(order_id)
    }

    fn get_positions(
        &self,
    ) -> trading_guard_mcp::broker::BoxFuture<
        '_,
        Result<Vec<trading_guard_mcp::broker::Position>, trading_guard_mcp::broker::BrokerError>,
    > {
        self.inner.get_positions()
    }

    fn get_cash_balance(
        &self,
    ) -> trading_guard_mcp::broker::BoxFuture<
        '_,
        Result<Decimal, trading_guard_mcp::broker::BrokerError>,
    > {
        self.inner.get_cash_balance()
    }
}

#[tokio::test]
async fn second_engine_open_on_same_dir_fails_due_to_exclusive_lock() {
    let dir = tempfile::tempdir().unwrap();
    let (first, _) = open_engine(dir.path(), GuardConfig::default()).await;

    let paper = Arc::new(PaperBrokerAdapter::new(d(100_000), false));
    let ledger = Ledger::new(dir.path(), "audit-ledger.json");
    let err = Engine::open(
        GuardConfig::default(),
        MarketCalendar::new(),
        ledger,
        paper,
        None,
    )
    .await
    .err()
    .expect("second Engine::open must fail while lock is held");
    assert_eq!(err.code(), "ledger_error");

    drop(first);
    let (_reopened, _) = open_engine(dir.path(), GuardConfig::default()).await;
}

#[tokio::test]
async fn concurrent_submit_with_same_idempotency_key_invokes_broker_once() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Arc::new(CountingBroker::new(d(100_000)));
    let ledger = Ledger::new(dir.path(), "audit-ledger.json");
    let engine = Arc::new(
        Engine::open(
            GuardConfig::default(),
            MarketCalendar::new(),
            ledger,
            broker.clone(),
            None,
        )
        .await
        .unwrap()
        .with_clock(open_us),
    );

    let mut handles = Vec::new();
    for _ in 0..12 {
        let eng = engine.clone();
        handles.push(tokio::spawn(async move {
            eng.submit(order("same-key-1", "ABC", 5, 100))
                .await
                .unwrap()
        }));
    }

    let mut fresh = 0usize;
    let mut replayed = 0usize;
    let mut ids = std::collections::BTreeSet::new();
    for h in handles {
        let res = h.await.unwrap();
        ids.insert(res.order.order_id.clone());
        if res.replayed {
            replayed += 1;
        } else {
            fresh += 1;
        }
    }
    assert_eq!(broker.calls(), 1);
    assert_eq!(fresh, 1);
    assert_eq!(replayed, 11);
    assert_eq!(ids.len(), 1);
}

#[tokio::test]
async fn concurrent_submits_at_daily_limit_never_exceed_budget() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig {
        max_order_notional: d(2_000),
        max_daily_notional: d(5_000),
        max_daily_orders: 20,
        ..GuardConfig::default()
    };
    let (engine, _) = open_engine(dir.path(), cfg).await;

    let mut handles = Vec::new();
    for i in 0..10 {
        let eng = engine.clone();
        handles.push(tokio::spawn(async move {
            eng.submit(order(&format!("budget-{i}"), "ABC", 15, 100))
                .await
                .unwrap()
        }));
    }

    let mut filled = 0usize;
    let mut rejected = 0usize;
    for h in handles {
        let res = h.await.unwrap();
        match res.order.status {
            OrderStatus::Filled => filled += 1,
            OrderStatus::Rejected => rejected += 1,
            other => panic!("unexpected status {other:?}"),
        }
    }
    // 3 * $1,500 = $4,500 <= $5,000; 4th would be $6,000 > $5,000.
    assert_eq!(filled, 3);
    assert_eq!(rejected, 7);
}

#[test]
fn overflow_notional_and_order_count_produce_distinct_guard_reasons() {
    let cfg = GuardConfig::default();
    let cal = MarketCalendar::new();

    let huge_req = OrderRequest {
        idempotency_key: Some("ovf-1".into()),
        symbol: "ABC".into(),
        side: Side::Buy,
        quantity: Decimal::MAX,
        order_type: OrderType::Market,
        limit_price: None,
        reference_price: Some(d(2)),
        market: Market::Us,
    };
    let dec = trading_guard_mcp::guard::evaluate(
        &cfg,
        false,
        &cal,
        &trading_guard_mcp::guard::DailyUsage::default(),
        &huge_req,
        huge_req.reference_price,
        open_us(),
    );
    assert!(!dec.allowed);
    let codes: Vec<&str> = dec.reasons.iter().map(|r| r.code.as_str()).collect();
    assert!(codes.contains(&"notional_overflow"), "{codes:?}");
    assert!(!codes.contains(&"price_unavailable"), "{codes:?}");

    let max_orders_usage = trading_guard_mcp::guard::DailyUsage {
        trading_day: "2026-06-02".into(),
        notional: Decimal::ZERO,
        orders: u32::MAX,
    };
    let normal_req = order("ovf-2", "ABC", 1, 100);
    let dec2 = trading_guard_mcp::guard::evaluate(
        &cfg,
        false,
        &cal,
        &max_orders_usage,
        &normal_req,
        normal_req.reference_price,
        open_us(),
    );
    assert!(!dec2.allowed);
    let codes2: Vec<&str> = dec2.reasons.iter().map(|r| r.code.as_str()).collect();
    assert!(codes2.contains(&"order_count_overflow"), "{codes2:?}");
}

#[tokio::test]
async fn market_local_trading_day_isolates_us_and_kr_usage_and_utc_midnight() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig {
        allow_closed_market: true,
        max_order_notional: d(5_000),
        max_daily_notional: d(5_000),
        ..GuardConfig::default()
    };
    let (engine, _) = open_engine(dir.path(), cfg).await;

    // 2026-06-02 15:00 EDT = 2026-06-02 19:00 UTC (US local date 2026-06-02)
    let us_afternoon = local_instant(Market::Us, 2026, 6, 2, 15, 0).unwrap();
    // 2026-06-02 21:00 EDT = 2026-06-03 01:00 UTC (STILL US local date 2026-06-02!)
    let us_evening = local_instant(Market::Us, 2026, 6, 2, 21, 0).unwrap();

    let r1 = engine
        .as_ref()
        .clone()
        .with_clock(move || us_afternoon)
        .submit(order("us-1", "ABC", 30, 100))
        .await
        .unwrap();
    assert_eq!(r1.order.status, OrderStatus::Filled);
    assert_eq!(r1.order.trading_day, "2026-06-02");

    // Second US order across UTC midnight still shares the 2026-06-02 US daily limit ($3,000 + $3,000 > $5,000).
    let r2 = engine
        .as_ref()
        .clone()
        .with_clock(move || us_evening)
        .submit(order("us-2", "ABC", 30, 100))
        .await
        .unwrap();
    assert_eq!(r2.order.status, OrderStatus::Rejected);
    assert!(r2
        .order
        .reasons
        .iter()
        .any(|r| r.code == "max_daily_notional_exceeded"));

    // KR order on the same instant uses KR's own market-local bucket (does not collide with US USD usage).
    let mut kr_req = order("kr-1", "005930", 30, 100);
    kr_req.market = Market::Kr;
    let r3 = engine
        .as_ref()
        .clone()
        .with_clock(move || us_evening)
        .submit(kr_req)
        .await
        .unwrap();
    assert_eq!(r3.order.status, OrderStatus::Filled);
    assert_eq!(r3.order.trading_day, "2026-06-03");

    let st = engine.status(us_evening).await;
    assert_eq!(st.usage_by_market["US"].notional, d(3_000));
    assert_eq!(st.usage_by_market["KR"].notional, d(3_000));
}

#[tokio::test]
async fn stage1_persist_failure_prevents_broker_call_and_preserves_state() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Arc::new(CountingBroker::new(d(100_000)));
    let ledger = Ledger::new(dir.path(), "audit-ledger.json");
    let engine = Engine::open(
        GuardConfig::default(),
        MarketCalendar::new(),
        ledger,
        broker.clone(),
        None,
    )
    .await
    .unwrap();

    let engine = engine.with_clock(open_us);
    // Sabotage ledger path by placing a directory where the ledger file must be renamed.
    std::fs::create_dir(dir.path().join("audit-ledger.json")).unwrap();

    let err = engine
        .submit(order("fail-stage1", "ABC", 5, 100))
        .await
        .unwrap_err();
    assert_eq!(err.code(), "ledger_error");
    // Broker must NEVER have been called, and in-memory history must remain empty.
    assert_eq!(broker.calls(), 0);
    assert!(engine.history(10).await.is_empty());
}

#[tokio::test]
async fn oversized_body_and_case_insensitive_bearer_with_jsonrpc_401() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let app = router(AppState::new(engine, Some("guard-secret")));

    // 1. Oversized body (> 1 MiB) -> 413 Payload Too Large
    let big = vec![b'x'; trading_guard_mcp::server::MAX_BODY_BYTES + 64];
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "BEARER guard-secret")
                .body(Body::from(big))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // 2. Case-insensitive BEARER succeeds
    let ping = json!({"jsonrpc": "2.0", "id": 7, "method": "ping"}).to_string();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "BEARER guard-secret")
                .body(Body::from(ping.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // 3. Invalid token -> 401 with WWW-Authenticate: Bearer and JSON-RPC 2.0 error
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer   ")
                .body(Body::from(ping))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        resp.headers()
            .get(header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok()),
        Some("Bearer")
    );
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["jsonrpc"], "2.0");
    assert_eq!(body["error"]["code"], -32001);
}

#[tokio::test]
async fn sell_limit_uses_higher_fill_price_for_both_limits_and_usage() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = GuardConfig {
        max_order_notional: d(1000),
        max_daily_notional: d(1500),
        ..Default::default()
    };
    cfg.reference_prices.insert("ABC".into(), d(200));
    let (engine, _) = open_engine(dir.path(), cfg).await;
    engine.submit(order("buy", "ABC", 10, 100)).await.unwrap();
    let sell = |key, qty| OrderRequest {
        side: Side::Sell,
        order_type: OrderType::Limit,
        limit_price: Some(d(50)),
        reference_price: None,
        ..order(key, "ABC", qty, 0)
    };
    let too_big = engine.submit(sell("big", 6)).await.unwrap().order;
    assert_eq!(too_big.status, OrderStatus::Rejected);
    assert!(too_big
        .reasons
        .iter()
        .any(|r| r.code == "max_order_notional_exceeded"));
    let mut daily = sell("daily", 3);
    daily.reference_price = Some(d(175));
    let rejected = engine.submit(daily).await.unwrap().order;
    assert_eq!(rejected.status, OrderStatus::Rejected);
    assert!(rejected
        .reasons
        .iter()
        .any(|r| r.code == "max_daily_notional_exceeded"));
    let filled = engine.submit(sell("ok", 2)).await.unwrap().order;
    assert_eq!(filled.fill_price, Some(d(200)));
    assert_eq!(filled.notional, d(400));
    assert_eq!(engine.status(open_us()).await.usage.notional, d(1400));
}

#[tokio::test]
async fn restart_counts_sell_limit_at_execution_price_for_legacy_fills() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig {
        max_order_notional: d(200),
        max_daily_notional: d(200),
        ..Default::default()
    };
    let (engine, _) = open_engine(dir.path(), cfg.clone()).await;
    // Acquire the share on the previous trading day so only the sale counts today.
    engine
        .as_ref()
        .clone()
        .with_clock(|| open_us() - chrono::Days::new(1))
        .submit(order("buy", "ABC", 1, 100))
        .await
        .unwrap();
    let sell = OrderRequest {
        side: Side::Sell,
        order_type: OrderType::Limit,
        limit_price: Some(d(50)),
        ..order("sell", "ABC", 1, 200)
    };
    let filled = engine.submit(sell).await.unwrap().order;
    assert_eq!(filled.fill_price, Some(d(200)));
    assert_eq!(engine.status(open_us()).await.usage.notional, d(200));
    drop(engine);

    let ledger = Ledger::new(dir.path(), &cfg.ledger_file);
    let mut events = ledger.load().unwrap();
    for stored in [Some(d(50)), None] {
        let snapshot = events.last_mut().unwrap().order.as_mut().unwrap();
        if let Some(notional) = stored {
            snapshot["notional"] = json!(notional);
        } else {
            snapshot.as_object_mut().unwrap().remove("notional");
        }
        ledger.save_blocking(&events).unwrap();
        let (recovered, _) = open_engine(dir.path(), cfg.clone()).await;
        let status = recovered.status(open_us()).await;
        assert_eq!(status.usage.notional, d(200));
        assert_eq!(status.remaining_daily_notional, Decimal::ZERO);
        let next = recovered.submit(order("next", "ABC", 1, 1)).await.unwrap();
        assert!(next
            .order
            .reasons
            .iter()
            .any(|r| r.code == "max_daily_notional_exceeded"));
    }
}

#[tokio::test]
async fn same_timestamp_restart_replays_fills_by_seq_and_restores_working_orders() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig::default();
    let (engine, _) = open_engine(dir.path(), cfg.clone()).await;
    let buy = engine
        .submit(order("buy", "ABC", 2, 25))
        .await
        .unwrap()
        .order;
    let sell = engine
        .submit(OrderRequest {
            side: Side::Sell,
            ..order("sell", "ABC", 2, 30)
        })
        .await
        .unwrap()
        .order;
    assert_eq!(buy.created_at, sell.created_at);
    engine
        .submit(OrderRequest {
            order_type: OrderType::Limit,
            limit_price: Some(d(10)),
            ..order("resting", "ABC", 1, 20)
        })
        .await
        .unwrap();
    drop(engine);

    // Force the opposite lexical and physical order to eliminate UUID luck.
    let ledger = Ledger::new(dir.path(), &cfg.ledger_file);
    let mut events = ledger.load().unwrap();
    for event in &mut events {
        let id = match event.idempotency_key.as_deref() {
            Some("buy") => "z",
            Some("sell") => "a",
            _ => continue,
        };
        event.order_id = Some(id.into());
        event.order.as_mut().unwrap()["order_id"] = json!(id);
    }
    events.reverse();
    ledger.save_blocking(&events).unwrap();
    let (recovered, _) = open_engine(dir.path(), cfg).await;
    let portfolio = recovered.portfolio().await.unwrap();
    assert_eq!(portfolio.cash, d(100_010));
    assert!(portfolio.positions.is_empty());
    assert!(!recovered.status(open_us()).await.paused);
    recovered
        .cancel(None, Some("resting"), open_us())
        .await
        .unwrap();
}

#[tokio::test]
async fn impossible_fill_stops_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig::default();
    let (engine, _) = open_engine(dir.path(), cfg.clone()).await;
    engine.submit(order("buy", "ABC", 2, 25)).await.unwrap();
    drop(engine);
    let ledger = Ledger::new(dir.path(), &cfg.ledger_file);
    let paper = Arc::new(PaperBrokerAdapter::new(d(1), false));
    let result = Engine::open(
        cfg,
        MarketCalendar::new(),
        ledger,
        paper.clone(),
        Some(paper.as_ref()),
    )
    .await;
    assert!(matches!(result, Err(EngineError::CorruptLedger(_))));
    assert_eq!(paper.snapshot(), (d(1), vec![]));
}

#[tokio::test]
async fn submit_ignores_client_time_and_pause_requires_an_explicit_boolean() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let weekend = local_instant(Market::Us, 2026, 6, 6, 11, 0).unwrap();
    let engine = Arc::new(engine.as_ref().clone().with_clock(move || weekend));
    let app = router(AppState::new(engine.clone(), None));
    let response = call(
        &app,
        1,
        "order_submit",
        json!({
            "idempotency_key":"clock", "symbol":"ABC", "quantity":1, "side":"buy",
            "reference_price":25, "at":open_us()
        }),
    )
    .await;
    let record = &response["result"]["structuredContent"]["order"];
    assert_eq!(record["created_at"], json!(weekend));
    assert_eq!(record["status"], "rejected");
    assert_eq!(record["reasons"][0]["code"], "market_closed");
    for args in [
        json!({}),
        json!({"paused":null}),
        json!({"paused":1}),
        json!({"paused":true,"typo":1}),
    ] {
        let res = call(&app, 2, "guard_pause", args).await;
        assert_eq!(
            res["result"]["structuredContent"]["error"]["code"],
            "invalid_arguments"
        );
        assert!(!engine.status(weekend).await.paused);
    }
    for paused in [true, true, false, false] {
        let res = call(&app, 3, "guard_pause", json!({"paused":paused})).await;
        assert_eq!(res["result"]["structuredContent"]["paused"], paused);
        assert_eq!(engine.status(weekend).await.paused, paused);
    }
}

#[tokio::test]
async fn mcp_http_header_contract() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig {
        allowed_origins: vec!["https://client.example".into()],
        ..Default::default()
    };
    let (engine, _) = open_engine(dir.path(), cfg).await;
    let app = router(AppState::new(engine, None));
    let json_type = Some("application/json; charset=utf-8");
    for (origin, content, version, expected) in [
        (None, None, None, 415),
        (None, Some("text/plain"), None, 415),
        (None, json_type, Some("2025-03-26"), 400),
        (None, json_type, None, 200),
        (Some("https://client.example"), json_type, None, 200),
        (
            Some("http://localhost:8000"),
            json_type,
            Some("2025-06-18"),
            200,
        ),
        (Some("http://127.0.0.1"), json_type, None, 200),
        (Some("http://[::1]:8000"), json_type, None, 200),
        (Some("null"), json_type, None, 403),
        (Some("http://localhost.example"), json_type, None, 403),
        (Some("http://localhost@other.example"), json_type, None, 403),
        (Some("http://other.example"), json_type, None, 403),
    ] {
        let mut req = Request::post("/mcp");
        if let Some(v) = origin {
            req = req.header(header::ORIGIN, v);
        }
        if let Some(v) = content {
            req = req.header(header::CONTENT_TYPE, v);
        }
        if let Some(v) = version {
            req = req.header("MCP-Protocol-Version", v);
        }
        let resp = app
            .clone()
            .oneshot(
                req.body(Body::from(r#"{"jsonrpc":"2.0","id":"x","method":"ping"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), expected, "origin {origin:?}");
    }
}

#[tokio::test]
async fn mcp_initialize_negotiates_the_server_version() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let app = router(AppState::new(engine, None));
    let (status, body) = rpc(
        &app,
        json!({"jsonrpc":"2.0","method":"initialize","id":"init","params":{
            "protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1"}
        }}),
        None,
    ).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["protocolVersion"], "2025-06-18");
}

#[tokio::test]
async fn mcp_rejects_batches_invalid_ids_and_invalid_initialize() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = open_engine(dir.path(), GuardConfig::default()).await;
    let app = router(AppState::new(engine, None));
    for id in [Value::Null, json!(true), json!(1.5), json!([]), json!({})] {
        let (_, body) = rpc(&app, json!({"jsonrpc":"2.0","method":"ping","id":id}), None).await;
        assert_eq!(body["error"]["code"], -32600);
    }
    for batch in [json!([]), json!([{"jsonrpc":"2.0","method":"ping","id":1}])] {
        let (_, body) = rpc(&app, batch, None).await;
        assert_eq!(body["error"]["code"], -32600);
    }
    for params in [
        json!({}),
        json!({"protocolVersion":"2025-06-18","capabilities":{}}),
        json!({"protocolVersion":"2025-06-18","clientInfo":{"name":"test","version":"1"}}),
        json!({"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test"}}),
        json!({"capabilities":{},"clientInfo":{"name":"test","version":"1"}}),
        json!({"protocolVersion":"","capabilities":{},"clientInfo":{"name":"test","version":"1"}}),
        json!({"protocolVersion":"  ","capabilities":{},"clientInfo":{"name":"test","version":"1"}}),
        json!({"protocolVersion":42,"capabilities":{},"clientInfo":{"name":"test","version":"1"}}),
    ] {
        let (_, body) = rpc(
            &app,
            json!({"jsonrpc":"2.0","method":"initialize","id":"init","params":params}),
            None,
        )
        .await;
        assert_eq!(body["error"]["code"], -32602);
    }
}

#[tokio::test]
async fn default_clock_stamps_mcp_submission_with_current_utc() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = GuardConfig::default();
    let ledger = Ledger::new(dir.path(), &cfg.ledger_file);
    let paper = Arc::new(PaperBrokerAdapter::new(cfg.paper_starting_cash, false));
    let engine = Engine::open(cfg, MarketCalendar::new(), ledger, paper, None)
        .await
        .unwrap();
    let app = router(AppState::new(Arc::new(engine), None));
    let before = Utc::now();
    let response = call(
        &app,
        1,
        "order_submit",
        json!({
            "idempotency_key":"time", "symbol":"ABC", "quantity":1, "side":"buy",
            "reference_price":25, "at":"2000-01-01T00:00:00Z"
        }),
    )
    .await;
    let at: DateTime<Utc> = serde_json::from_value(
        response["result"]["structuredContent"]["order"]["created_at"].clone(),
    )
    .unwrap();
    assert!((before..=Utc::now()).contains(&at));
}
