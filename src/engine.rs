//! Order engine: ties the guard, state machine, idempotency index, audit
//! ledger and broker adapter together.

use std::collections::BTreeMap;
use std::fs::File;
use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::broker::{BrokerAdapter, BrokerError, BrokerOrder, Position, SubmitOutcome};
use crate::calendar::{Market, MarketCalendar, SessionInfo};
use crate::config::GuardConfig;
use crate::guard::{self, DailyUsage, GuardDecision};
use crate::ledger::{AuditEvent, AuditKind, Ledger, LedgerError};
use crate::model::{sha256_hex, OrderRecord, OrderRequest, OrderStatus, Reason};

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("{message}")]
    InvalidRequest { code: &'static str, message: String },
    #[error("idempotency key {key} was already used with a different payload")]
    IdempotencyConflict { key: String },
    #[error("order not found: {0}")]
    NotFound(String),
    #[error("order {order_id} cannot be cancelled from state {status}")]
    NotCancellable { order_id: String, status: String },
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error(
        "guard paused after broker submission for {order_id}, final audit persist failed: {source}"
    )]
    AuditPersistFailedAfterSubmit {
        order_id: String,
        #[source]
        source: LedgerError,
    },
    #[error("broker error: {0}")]
    Broker(String),
    #[error("invalid ledger state: {0}")]
    CorruptLedger(String),
}

impl EngineError {
    pub fn code(&self) -> &'static str {
        match self {
            EngineError::InvalidRequest { code, .. } => code,
            EngineError::IdempotencyConflict { .. } => "idempotency_conflict",
            EngineError::NotFound(_) => "order_not_found",
            EngineError::NotCancellable { .. } => "order_not_cancellable",
            EngineError::Ledger(LedgerError::DurabilityUncertain(_))
            | EngineError::AuditPersistFailedAfterSubmit {
                source: LedgerError::DurabilityUncertain(_),
                ..
            } => "durability_uncertain",
            EngineError::Ledger(_) => "ledger_error",
            EngineError::AuditPersistFailedAfterSubmit { .. } => {
                "audit_persist_failed_after_broker_submit"
            }
            EngineError::Broker(_) => "broker_error",
            EngineError::CorruptLedger(_) => "corrupt_ledger",
        }
    }
}

#[derive(Debug, Default)]
struct EngineState {
    paused: bool,
    events: Vec<AuditEvent>,
    orders: BTreeMap<String, OrderRecord>,
    /// idempotency key -> order id
    idempotency: BTreeMap<String, String>,
}

impl EngineState {
    fn index(&mut self, mut record: OrderRecord, kind: AuditKind) {
        if kind == AuditKind::OrderIntent {
            record.status = OrderStatus::Uncertain;
        }
        self.idempotency
            .insert(record.idempotency_key.clone(), record.order_id.clone());
        self.orders.insert(record.order_id.clone(), record);
    }

    fn has_uncertain(&self) -> bool {
        self.orders
            .values()
            .any(|r| r.status == OrderStatus::Uncertain)
    }

    fn append(&mut self, mut event: AuditEvent) {
        event.seq = self.events.len() as u64 + 1;
        self.events.push(event);
    }

    // Include the pause in the next successful full snapshot.
    fn auto_pause(&mut self, at: DateTime<Utc>) {
        self.append(pause_event(
            at,
            true,
            self.paused,
            Some("audit outcome uncertain".into()),
        ));
        self.paused = true;
    }
}

/// Result of order_submit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitResult {
    pub replayed: bool,
    pub order: OrderRecord,
}

/// Result of order_validate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidateResult {
    pub dry_run: bool,
    pub decision: GuardDecision,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GuardStatus {
    pub paused: bool,
    pub dry_run: bool,
    pub broker: String,
    pub allow_closed_market: bool,
    pub max_order_notional: Decimal,
    pub max_daily_notional: Decimal,
    pub max_daily_orders: u32,
    pub allowed_symbols: Vec<String>,
    pub blocked_symbols: Vec<String>,
    pub usage: DailyUsage,
    pub usage_by_market: BTreeMap<String, DailyUsage>,
    pub remaining_daily_notional: Decimal,
    pub order_count: usize,
    pub audit_events: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioSnapshot {
    pub broker: String,
    pub dry_run: bool,
    pub cash: Decimal,
    pub positions: Vec<Position>,
}

pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

impl<F: Fn() -> DateTime<Utc> + Send + Sync> Clock for F {
    fn now(&self) -> DateTime<Utc> {
        self()
    }
}

#[derive(Clone)]
pub struct Engine {
    config: Arc<GuardConfig>,
    calendar: Arc<MarketCalendar>,
    clock: Arc<dyn Clock>,
    ledger: Ledger,
    broker: Arc<dyn BrokerAdapter>,
    state: Arc<Mutex<EngineState>>,
    _lock: Arc<File>,
}

fn new_order_id() -> String {
    format!("ord-{}", uuid::Uuid::new_v4().simple())
}

fn recovered_fill_notional(snapshot: &Value) -> Result<Decimal, EngineError> {
    #[derive(Deserialize)]
    struct Fill {
        filled_quantity: Decimal,
        fill_price: Decimal,
    }

    let fill =
        Fill::deserialize(snapshot).map_err(|e| EngineError::CorruptLedger(e.to_string()))?;
    if fill.filled_quantity <= Decimal::ZERO || fill.fill_price <= Decimal::ZERO {
        return Err(EngineError::CorruptLedger(
            "invalid fill quantity or price".into(),
        ));
    }
    fill.filled_quantity
        .checked_mul(fill.fill_price)
        .ok_or_else(|| EngineError::CorruptLedger("fill notional overflow".into()))
}

impl Engine {
    /// Build an engine, acquire an exclusive process lock on the ledger directory,
    /// and recover state from the ledger.
    pub async fn open(
        config: GuardConfig,
        calendar: MarketCalendar,
        ledger: Ledger,
        broker: Arc<dyn BrokerAdapter>,
        restore: Option<&dyn RestoreHook>,
    ) -> Result<Self, EngineError> {
        ledger.prepare_dir()?;
        let lock = ledger.acquire_lock()?;
        let events = ledger.load_async().await?;
        let mut state = EngineState {
            paused: config.paused,
            ..EngineState::default()
        };
        let mut last_seq = BTreeMap::new();
        for event in &events {
            let expected = match event.kind {
                AuditKind::KillSwitchChanged => {
                    state.paused = event
                        .detail
                        .as_ref()
                        .and_then(|d| d.get("paused"))
                        .and_then(Value::as_bool)
                        .ok_or_else(|| EngineError::CorruptLedger("missing pause flag".into()))?;
                    continue;
                }
                AuditKind::OrderIntent | AuditKind::OrderWorking => OrderStatus::Submitted,
                AuditKind::OrderFilled => OrderStatus::Filled,
                AuditKind::OrderRejected => OrderStatus::Rejected,
                AuditKind::OrderCancelled => OrderStatus::Cancelled,
                _ => continue,
            };
            let mut snapshot = event
                .order
                .clone()
                .filter(Value::is_object)
                .ok_or_else(|| {
                    EngineError::CorruptLedger("missing or invalid order snapshot".into())
                })?;
            // Legacy fills may omit notional or store the limit-price estimate.
            // Correct only the recovery copy, keeping the audit event intact.
            if expected == OrderStatus::Filled {
                snapshot["notional"] = json!(recovered_fill_notional(&snapshot)?);
            }
            let record: OrderRecord = serde_json::from_value(snapshot)
                .map_err(|e| EngineError::CorruptLedger(e.to_string()))?;
            if record.status != expected
                || event.order_id.as_ref() != Some(&record.order_id)
                || event.idempotency_key.as_ref() != Some(&record.idempotency_key)
            {
                return Err(EngineError::CorruptLedger(
                    "inconsistent order snapshot".into(),
                ));
            }
            last_seq.insert(record.order_id.clone(), event.seq);
            state.index(record, event.kind);
        }
        state.events = events;
        state.paused |= state.has_uncertain();
        if let Some(hook) = restore {
            let mut orders: Vec<_> = state.orders.values().cloned().collect();
            orders.sort_by_key(|r| last_seq[&r.order_id]);
            hook.restore(&orders)
                .map_err(|e| EngineError::CorruptLedger(e.to_string()))?;
        }
        Ok(Self {
            config: Arc::new(config),
            calendar: Arc::new(calendar),
            clock: Arc::new(Utc::now),
            ledger,
            broker,
            state: Arc::new(Mutex::new(state)),
            _lock: Arc::new(lock),
        })
    }

    /// Override the UTC clock for an explicitly configured simulation.
    pub fn with_clock(mut self, clock: impl Clock + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    /// Once admitted, the entire transaction owns both locks independently
    /// of the HTTP future, including the interval between intent and outcome.
    async fn write<T, F>(
        &self,
        run: impl FnOnce(Self, OwnedMutexGuard<EngineState>) -> F,
    ) -> Result<T, EngineError>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, EngineError>> + Send + 'static,
    {
        let state = self.state.clone().lock_owned().await;
        tokio::spawn(run(self.clone(), state))
            .await
            .map_err(|e| LedgerError::Join(e.to_string()))?
    }

    pub fn config(&self) -> &GuardConfig {
        &self.config
    }

    pub fn calendar(&self) -> &MarketCalendar {
        &self.calendar
    }

    /// Per-market daily usage computed in that market's local calendar day so
    /// US (USD) and KR (KRW) notionals are never mixed and session boundaries
    /// match local exchange dates. Includes in-flight/submitted orders (fail-closed).
    fn usage_for(state: &EngineState, market: Market, day: &str) -> DailyUsage {
        let mut usage = DailyUsage {
            trading_day: day.to_string(),
            notional: Decimal::ZERO,
            orders: 0,
        };
        for order in state.orders.values() {
            if order.counted && order.request.market == market && order.trading_day == day {
                usage.notional = usage
                    .notional
                    .checked_add(order.notional)
                    .unwrap_or(Decimal::MAX);
                usage.orders = usage.orders.saturating_add(1);
            }
        }
        usage
    }

    fn resolve_price(&self, request: &OrderRequest) -> Option<Decimal> {
        request
            .reference_price
            .or_else(|| self.config.reference_prices.get(&request.symbol).copied())
            .or_else(|| self.broker.reference_price(&request.symbol))
    }

    async fn persist_event(
        &self,
        state: &mut EngineState,
        event: AuditEvent,
    ) -> Result<(), LedgerError> {
        let at = event.at;
        state.append(event);
        let result = self.ledger.save(state.events.clone()).await;
        match &result {
            Ok(()) => {}
            Err(LedgerError::DurabilityUncertain(_)) => state.auto_pause(at),
            Err(_) => {
                state.events.pop();
            }
        }
        result
    }

    async fn persist_order(
        &self,
        state: &mut EngineState,
        record: &OrderRecord,
        kind: AuditKind,
        label: &str,
    ) -> Result<(), LedgerError> {
        let at = record.updated_at;
        let after_broker = state.orders.contains_key(&record.order_id);
        let event = order_event(at, kind, record, label);
        let result = self.persist_event(state, event).await;
        // A completed broker action cannot be rolled back. Keep its event
        // for the next save even if this rename never took effect.
        if let Err(e) = &result {
            if !matches!(e, LedgerError::DurabilityUncertain(_)) {
                if !after_broker {
                    return result;
                }
                state.append(order_event(at, kind, record, label));
                state.auto_pause(at);
            }
        }
        state.index(record.clone(), kind);
        result
    }

    pub async fn status(&self, at: DateTime<Utc>) -> GuardStatus {
        let state = self.state.lock().await;
        let us_day = guard::trading_day(Market::Us, at);
        let kr_day = guard::trading_day(Market::Kr, at);
        let us_usage = Self::usage_for(&state, Market::Us, &us_day);
        let kr_usage = Self::usage_for(&state, Market::Kr, &kr_day);
        let mut usage_by_market = BTreeMap::new();
        usage_by_market.insert("US".to_string(), us_usage.clone());
        usage_by_market.insert("KR".to_string(), kr_usage);
        GuardStatus {
            paused: state.paused,
            dry_run: self.config.dry_run,
            broker: self.broker.name().to_string(),
            allow_closed_market: self.config.allow_closed_market,
            max_order_notional: self.config.max_order_notional,
            max_daily_notional: self.config.max_daily_notional,
            max_daily_orders: self.config.max_daily_orders,
            allowed_symbols: self.config.allowed_symbols.clone(),
            blocked_symbols: self.config.blocked_symbols.clone(),
            remaining_daily_notional: (self.config.max_daily_notional - us_usage.notional)
                .max(Decimal::ZERO),
            usage: us_usage,
            usage_by_market,
            order_count: state.orders.len(),
            audit_events: state.events.len() as u64,
        }
    }

    pub fn market_session(&self, market: Market, at: DateTime<Utc>) -> SessionInfo {
        self.calendar.session_at(market, at)
    }

    /// Dry-run evaluation. Does not create an order or reserve limits, but the
    /// evaluation is written to the audit ledger.
    pub async fn validate(
        &self,
        request: OrderRequest,
        at: DateTime<Utc>,
    ) -> Result<ValidateResult, EngineError> {
        self.write(move |engine, mut state| async move {
            let request = request.normalized();
            let day = guard::trading_day(request.market, at);
            let usage = Self::usage_for(&state, request.market, &day);
            let price = engine.resolve_price(&request);
            let decision = guard::evaluate(
                &engine.config,
                state.paused,
                &engine.calendar,
                &usage,
                &request,
                price,
                at,
            );
            let event = AuditEvent {
                seq: 0,
                at,
                kind: AuditKind::ValidationEvaluated,
                order_id: None,
                idempotency_key: request.idempotency_key.clone(),
                request_hash: request.payload_hash(),
                decision: if decision.allowed {
                    "allowed"
                } else {
                    "rejected"
                }
                .to_string(),
                reasons: decision.reasons.iter().map(|r| r.code.clone()).collect(),
                order: None,
                detail: None,
            };
            engine.persist_event(&mut state, event).await?;
            Ok(ValidateResult {
                dry_run: true,
                decision,
            })
        })
        .await
    }

    /// The server clock is sampled under the write lock, after queueing.
    pub async fn submit(&self, request: OrderRequest) -> Result<SubmitResult, EngineError> {
        self.write(move |engine, state| async move { engine.submit_locked(state, request).await })
            .await
    }

    async fn submit_locked(
        &self,
        mut state: OwnedMutexGuard<EngineState>,
        request: OrderRequest,
    ) -> Result<SubmitResult, EngineError> {
        let at = self.now();
        let request = request.normalized();
        let Some(key) = request.idempotency_key.clone() else {
            return Err(EngineError::InvalidRequest {
                code: "missing_idempotency_key",
                message: "order_submit requires a non-empty idempotency_key".into(),
            });
        };
        if key.chars().count() > self.config.max_idempotency_key_len {
            return Err(EngineError::InvalidRequest {
                code: "invalid_idempotency_key",
                message: format!(
                    "idempotency_key must be at most {} characters",
                    self.config.max_idempotency_key_len
                ),
            });
        }
        if key.chars().any(char::is_control) {
            return Err(EngineError::InvalidRequest {
                code: "invalid_idempotency_key",
                message: "idempotency_key must not contain control characters".into(),
            });
        }
        let hash = request.payload_hash();

        if let Some(existing_id) = state.idempotency.get(&key).cloned() {
            let existing = state
                .orders
                .get(&existing_id)
                .cloned()
                .ok_or_else(|| EngineError::CorruptLedger(existing_id.clone()))?;
            if existing.request_hash == hash {
                self.persist_event(
                    &mut state,
                    AuditEvent {
                        seq: 0,
                        at,
                        kind: AuditKind::IdempotentReplay,
                        order_id: Some(existing.order_id.clone()),
                        idempotency_key: Some(key),
                        request_hash: hash,
                        decision: "replayed".into(),
                        reasons: vec![],
                        order: None,
                        detail: None,
                    },
                )
                .await?;
                return Ok(SubmitResult {
                    replayed: true,
                    order: existing,
                });
            }
            self.persist_event(
                &mut state,
                AuditEvent {
                    seq: 0,
                    at,
                    kind: AuditKind::IdempotencyConflict,
                    order_id: Some(existing.order_id.clone()),
                    idempotency_key: Some(key.clone()),
                    request_hash: hash,
                    decision: "conflict".into(),
                    reasons: vec!["idempotency_conflict".into()],
                    order: None,
                    detail: Some(json!({"existing_request_hash": existing.request_hash})),
                },
            )
            .await?;
            return Err(EngineError::IdempotencyConflict { key });
        }

        let day = guard::trading_day(request.market, at);
        let usage = Self::usage_for(&state, request.market, &day);
        let price = self.resolve_price(&request);
        let decision = guard::evaluate(
            &self.config,
            state.paused,
            &self.calendar,
            &usage,
            &request,
            price,
            at,
        );

        let mut record = OrderRecord::new(
            new_order_id(),
            key.clone(),
            request.clone(),
            decision.estimated_notional.unwrap_or(Decimal::ZERO),
            day,
            at,
            self.config.dry_run,
        );

        if !decision.allowed {
            record.reasons = decision.reasons.clone();
            record
                .transition(OrderStatus::Rejected, at, "guard rejected")
                .map_err(|e| EngineError::Broker(e.to_string()))?;
            self.persist_order(&mut state, &record, AuditKind::OrderRejected, "rejected")
                .await?;
            return Ok(SubmitResult {
                replayed: false,
                order: record,
            });
        }

        record
            .transition(OrderStatus::Approved, at, "guard approved")
            .map_err(|e| EngineError::Broker(e.to_string()))?;
        record.counted = true;
        record
            .transition(OrderStatus::Submitted, at, "sent to paper broker")
            .map_err(|e| EngineError::Broker(e.to_string()))?;

        // Pin the same reference used for the guard, including limit-only orders.
        self.persist_order(&mut state, &record, AuditKind::OrderIntent, "intent")
            .await?;
        let broker_order = BrokerOrder::from_record(&record, price.or(request.limit_price));
        let outcome = self.broker.submit_order(&broker_order).await.map_err(|e| {
            state.auto_pause(at);
            EngineError::Broker(e.to_string())
        })?;

        let final_kind = match outcome {
            SubmitOutcome::Working => AuditKind::OrderWorking,
            SubmitOutcome::Filled { price, quantity } => {
                record.fill_price = Some(price);
                record.filled_quantity = Some(quantity);
                record
                    .transition(OrderStatus::Filled, at, "paper fill")
                    .map_err(|e| EngineError::Broker(e.to_string()))?;
                AuditKind::OrderFilled
            }
            SubmitOutcome::Rejected { reason } => {
                record.counted = false;
                record.reasons.push(Reason::new("broker_rejected", reason));
                record
                    .transition(OrderStatus::Rejected, at, "broker rejected")
                    .map_err(|e| EngineError::Broker(e.to_string()))?;
                AuditKind::OrderRejected
            }
        };

        let label = if final_kind == AuditKind::OrderWorking {
            "working"
        } else {
            record.status.as_str()
        };
        if let Err(source) = self
            .persist_order(&mut state, &record, final_kind, label)
            .await
        {
            return Err(EngineError::AuditPersistFailedAfterSubmit {
                order_id: record.order_id,
                source,
            });
        }
        Ok(SubmitResult {
            replayed: false,
            order: record,
        })
    }

    /// Cancel a working (Submitted) order by order id or idempotency key.
    pub async fn cancel(
        &self,
        order_id: Option<&str>,
        idempotency_key: Option<&str>,
        at: DateTime<Utc>,
    ) -> Result<OrderRecord, EngineError> {
        let order_id = order_id.map(str::to_owned);
        let idempotency_key = idempotency_key.map(str::to_owned);
        self.write(move |engine, mut state| async move {
            let id = match (order_id.as_deref(), idempotency_key.as_deref()) {
                (Some(id), _) if !id.trim().is_empty() => id.trim().to_string(),
                (_, Some(k)) if !k.trim().is_empty() => state
                    .idempotency
                    .get(k.trim())
                    .cloned()
                    .ok_or_else(|| EngineError::NotFound(k.trim().to_string()))?,
                _ => {
                    return Err(EngineError::InvalidRequest {
                        code: "missing_order_reference",
                        message: "order_cancel requires order_id or idempotency_key".into(),
                    })
                }
            };
            let mut record = state
                .orders
                .get(&id)
                .cloned()
                .ok_or_else(|| EngineError::NotFound(id.clone()))?;

            if record.status != OrderStatus::Submitted {
                let status = record.status.as_str().to_string();
                engine
                    .persist_event(
                        &mut state,
                        AuditEvent {
                            seq: 0,
                            at,
                            kind: AuditKind::CancelRejected,
                            order_id: Some(record.order_id.clone()),
                            idempotency_key: Some(record.idempotency_key.clone()),
                            request_hash: record.request_hash.clone(),
                            decision: "cancel_rejected".into(),
                            reasons: vec![format!("illegal transition {status} -> cancelled")],
                            order: None,
                            detail: None,
                        },
                    )
                    .await?;
                return Err(EngineError::NotCancellable {
                    order_id: record.order_id.clone(),
                    status,
                });
            }

            if !record.dry_run {
                engine
                    .broker
                    .cancel_order(&record.order_id)
                    .await
                    .map_err(|e| EngineError::Broker(e.to_string()))?;
            }
            record
                .transition(OrderStatus::Cancelled, at, "cancelled by client")
                .map_err(|e| EngineError::NotCancellable {
                    order_id: record.order_id.clone(),
                    status: e.from.to_string(),
                })?;
            record.counted = false;
            engine
                .persist_order(&mut state, &record, AuditKind::OrderCancelled, "cancelled")
                .await?;
            Ok(record)
        })
        .await
    }

    pub async fn history(&self, limit: usize) -> Vec<OrderRecord> {
        let state = self.state.lock().await;
        let mut orders: Vec<OrderRecord> = state.orders.values().cloned().collect();
        orders.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then(b.order_id.cmp(&a.order_id))
        });
        orders.truncate(limit.clamp(1, 1000));
        orders
    }

    pub async fn audit_events(&self, limit: usize) -> Vec<AuditEvent> {
        let state = self.state.lock().await;
        let len = state.events.len();
        let start = len.saturating_sub(limit.clamp(1, 1000));
        state.events[start..].to_vec()
    }

    pub async fn portfolio(&self) -> Result<PortfolioSnapshot, EngineError> {
        let _state = self.state.lock().await;
        let cash = self
            .broker
            .get_cash_balance()
            .await
            .map_err(|e| EngineError::Broker(e.to_string()))?;
        let positions = self
            .broker
            .get_positions()
            .await
            .map_err(|e| EngineError::Broker(e.to_string()))?;
        Ok(PortfolioSnapshot {
            broker: self.broker.name().to_string(),
            dry_run: self.config.dry_run,
            cash,
            positions,
        })
    }

    pub async fn set_paused(
        &self,
        next: bool,
        reason: Option<String>,
    ) -> Result<bool, EngineError> {
        self.write(move |engine, mut state| async move {
            if !next && state.has_uncertain() {
                return Err(EngineError::InvalidRequest {
                    code: "uncertain_order",
                    message: "reconcile unresolved intents before resuming".into(),
                });
            }
            let event = pause_event(engine.now(), next, state.paused, reason);
            engine.persist_event(&mut state, event).await?;
            state.paused = next;
            Ok(next)
        })
        .await
    }
}

fn pause_event(
    at: DateTime<Utc>,
    next: bool,
    previous: bool,
    reason: Option<String>,
) -> AuditEvent {
    AuditEvent {
        seq: 0,
        at,
        kind: AuditKind::KillSwitchChanged,
        order_id: None,
        idempotency_key: None,
        request_hash: sha256_hex(format!("kill_switch:{next}").as_bytes()),
        decision: if next { "paused" } else { "resumed" }.into(),
        reasons: reason.into_iter().collect(),
        order: None,
        detail: Some(json!({"paused": next, "previous": previous})),
    }
}

/// Hook used to rebuild broker state from recovered orders.
pub trait RestoreHook: Send + Sync {
    fn restore(&self, orders: &[OrderRecord]) -> Result<(), BrokerError>;
}

impl RestoreHook for crate::broker::PaperBrokerAdapter {
    fn restore(&self, orders: &[OrderRecord]) -> Result<(), BrokerError> {
        self.restore_from_orders(orders)
    }
}

fn order_event(
    at: DateTime<Utc>,
    kind: AuditKind,
    record: &OrderRecord,
    decision: &str,
) -> AuditEvent {
    AuditEvent {
        seq: 0,
        at,
        kind,
        order_id: Some(record.order_id.clone()),
        idempotency_key: Some(record.idempotency_key.clone()),
        request_hash: record.request_hash.clone(),
        decision: decision.to_string(),
        reasons: record.reasons.iter().map(|r| r.code.clone()).collect(),
        order: serde_json::to_value(record).ok(),
        detail: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::PaperBrokerAdapter;
    use std::sync::{atomic::Ordering, Barrier};

    #[test]
    fn fill_notional_overflow_stops_recovery() {
        let snapshot = json!({"filled_quantity": 2, "fill_price": Decimal::MAX, "notional": 50});
        assert!(matches!(
            recovered_fill_notional(&snapshot),
            Err(EngineError::CorruptLedger(_))
        ));
    }

    async fn open(ledger: &Ledger) -> Engine {
        let cfg = GuardConfig::default();
        let paper = Arc::new(PaperBrokerAdapter::new(cfg.paper_starting_cash, false));
        Engine::open(
            cfg,
            MarketCalendar::new(),
            ledger.clone(),
            paper.clone(),
            Some(paper.as_ref()),
        )
        .await
        .unwrap()
        .with_clock(|| "2026-06-02T15:00:00Z".parse().unwrap())
    }

    fn request() -> OrderRequest {
        serde_json::from_value(json!({
            "idempotency_key": "test", "symbol": "ABC", "quantity": "2",
            "side": "buy", "reference_price": "25"
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn cancelled_request_keeps_both_locks_until_outcome_is_saved() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path(), "audit-ledger.json");
        let engine = open(&ledger).await;
        let state = engine.state.clone();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        *ledger.faults.barriers.lock().unwrap() = Some((entered.clone(), release.clone()));
        let request_task = tokio::spawn(async move { engine.submit(request()).await });
        tokio::task::spawn_blocking(move || entered.wait())
            .await
            .unwrap();
        request_task.abort();
        let cancelled = request_task.await.unwrap_err().is_cancelled();
        let serialized = state.try_lock().is_err();
        let locked = matches!(ledger.acquire_lock(), Err(LedgerError::Locked(_)));
        release.wait();
        let state = state.lock().await;
        assert!(cancelled && serialized && locked);
        let saved = ledger.load().unwrap();
        assert_eq!(saved, state.events);
        assert_eq!(saved[0].kind, AuditKind::OrderIntent);
        assert_eq!(saved[1].kind, AuditKind::OrderFilled);
    }

    #[tokio::test]
    async fn directory_sync_failure_retains_renamed_snapshot_and_pauses() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path(), "audit-ledger.json");
        let engine = open(&ledger).await;
        ledger.faults.fail_sync.store(1, Ordering::SeqCst);
        let err = engine.submit(request()).await.unwrap_err();
        assert_eq!(err.code(), "durability_uncertain");
        assert_eq!(ledger.load().unwrap()[0].kind, AuditKind::OrderIntent);
        let status = engine.status(engine.now()).await;
        assert!(status.paused);
        assert_eq!(status.usage.orders, 1);
        let retry = engine.submit(request()).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.order.status, OrderStatus::Uncertain);
        assert!(engine.portfolio().await.unwrap().positions.is_empty());
        assert_eq!(ledger.load().unwrap()[0].kind, AuditKind::OrderIntent);
    }

    #[tokio::test]
    async fn stage3_sync_failure_keeps_the_committed_fill() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path(), "audit-ledger.json");
        let engine = open(&ledger).await;
        ledger.faults.fail_sync.store(2, Ordering::SeqCst);
        let err = engine.submit(request()).await.unwrap_err();
        assert_eq!(err.code(), "durability_uncertain");
        assert!(engine.status(engine.now()).await.paused);
        let order = engine.history(1).await.pop().unwrap();
        assert_eq!(order.status, OrderStatus::Filled);
        let saved = ledger.load().unwrap();
        assert_eq!(saved.len(), 2);
        assert_eq!(saved[1].order, Some(json!(order)));
        drop(engine);
        let recovered = open(&ledger).await;
        assert_eq!(
            recovered.portfolio().await.unwrap().cash,
            Decimal::from(99_950)
        );
        assert!(recovered.submit(request()).await.unwrap().replayed);
    }

    #[tokio::test]
    async fn stage3_failure_retains_fill_and_recovers_unresolved_intent_safely() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(dir.path(), "audit-ledger.json");
        let engine = open(&ledger).await;
        ledger.faults.fail_before_rename.store(2, Ordering::SeqCst);
        let err = engine.submit(request()).await.unwrap_err();
        assert_eq!(err.code(), "audit_persist_failed_after_broker_submit");
        assert!(engine.status(engine.now()).await.paused);
        let order = engine.history(1).await.pop().unwrap();
        assert_eq!(order.status, OrderStatus::Filled);
        assert_eq!(
            engine.portfolio().await.unwrap().cash,
            Decimal::from(99_950)
        );
        let intent = ledger.load().unwrap();
        ledger.faults.fail_before_rename.store(0, Ordering::SeqCst);
        assert_eq!(intent.len(), 1);

        // A successful retry flushes the retained outcome and pause, without another fill.
        let retry = engine.submit(request()).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.order, order);
        assert_eq!(
            engine.portfolio().await.unwrap().cash,
            Decimal::from(99_950)
        );
        drop(engine);
        let recovered = open(&ledger).await;
        assert!(recovered.status(recovered.now()).await.paused);
        assert_eq!(
            recovered.portfolio().await.unwrap().cash,
            Decimal::from(99_950)
        );
        drop(recovered);

        // Simulate restart before any subsequent write could flush the outcome.
        ledger.save_blocking(&intent).unwrap();
        let recovered = open(&ledger).await;
        assert!(recovered.status(recovered.now()).await.paused);
        let retry = recovered.submit(request()).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.order.status, OrderStatus::Uncertain);
        assert_eq!(retry.order.order_id, order.order_id);
        assert!(recovered.portfolio().await.unwrap().positions.is_empty());
        assert!(recovered
            .cancel(None, Some("test"), recovered.now())
            .await
            .is_err());
        assert!(recovered.set_paused(false, None).await.is_err());
    }
}
