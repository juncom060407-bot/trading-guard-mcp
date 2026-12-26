//! Order engine: ties the guard, state machine, idempotency index, audit
//! ledger and broker adapter together.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::broker::{BrokerAdapter, BrokerOrder, Position, SubmitOutcome};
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
    #[error("broker error: {0}")]
    Broker(String),
    #[error("ledger contains an unreadable order snapshot: {0}")]
    CorruptLedger(String),
}

impl EngineError {
    pub fn code(&self) -> &'static str {
        match self {
            EngineError::InvalidRequest { code, .. } => code,
            EngineError::IdempotencyConflict { .. } => "idempotency_conflict",
            EngineError::NotFound(_) => "order_not_found",
            EngineError::NotCancellable { .. } => "order_not_cancellable",
            EngineError::Ledger(_) => "ledger_error",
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
    next_seq: u64,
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

pub struct Engine {
    config: GuardConfig,
    calendar: MarketCalendar,
    ledger: Ledger,
    broker: Arc<dyn BrokerAdapter>,
    state: Mutex<EngineState>,
}

fn new_order_id() -> String {
    format!("ord-{}", uuid::Uuid::new_v4().simple())
}

impl Engine {
    /// Build an engine and recover state from the ledger.
    pub async fn open(
        config: GuardConfig,
        calendar: MarketCalendar,
        ledger: Ledger,
        broker: Arc<dyn BrokerAdapter>,
        restore: Option<&dyn RestoreHook>,
    ) -> Result<Self, EngineError> {
        ledger.prepare_dir()?;
        let events = ledger.load_async().await?;
        let mut state = EngineState {
            paused: config.paused,
            next_seq: 1,
            ..EngineState::default()
        };
        for event in &events {
            state.next_seq = state.next_seq.max(event.seq + 1);
            if event.kind == AuditKind::KillSwitchChanged {
                if let Some(p) = event
                    .detail
                    .as_ref()
                    .and_then(|d| d.get("paused"))
                    .and_then(Value::as_bool)
                {
                    state.paused = p;
                }
            }
            if let Some(snapshot) = &event.order {
                let record: OrderRecord = serde_json::from_value(snapshot.clone())
                    .map_err(|e| EngineError::CorruptLedger(e.to_string()))?;
                if !record.idempotency_key.is_empty() {
                    state
                        .idempotency
                        .insert(record.idempotency_key.clone(), record.order_id.clone());
                }
                state.orders.insert(record.order_id.clone(), record);
            }
        }
        state.events = events;
        if let Some(hook) = restore {
            let orders: Vec<OrderRecord> = state.orders.values().cloned().collect();
            hook.restore(&orders);
        }
        Ok(Self {
            config,
            calendar,
            ledger,
            broker,
            state: Mutex::new(state),
        })
    }

    pub fn config(&self) -> &GuardConfig {
        &self.config
    }

    pub fn calendar(&self) -> &MarketCalendar {
        &self.calendar
    }

    fn usage_for(state: &EngineState, day: &str) -> DailyUsage {
        let mut usage = DailyUsage {
            trading_day: day.to_string(),
            notional: Decimal::ZERO,
            orders: 0,
        };
        for order in state.orders.values() {
            if order.counted && order.trading_day == day {
                usage.notional += order.notional;
                usage.orders += 1;
            }
        }
        usage
    }

    fn resolve_price(&self, request: &OrderRequest) -> Option<Decimal> {
        request
            .pricing_hint()
            .or_else(|| self.config.reference_prices.get(&request.symbol).copied())
    }

    async fn persist(&self, state: &EngineState) -> Result<(), EngineError> {
        self.ledger.save(state.events.clone()).await?;
        Ok(())
    }

    pub async fn status(&self, at: DateTime<Utc>) -> GuardStatus {
        let state = self.state.lock().await;
        let usage = Self::usage_for(&state, &guard::trading_day(at));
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
            remaining_daily_notional: (self.config.max_daily_notional - usage.notional)
                .max(Decimal::ZERO),
            usage,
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
        let request = request.normalized();
        let mut state = self.state.lock().await;
        let day = guard::trading_day(at);
        let usage = Self::usage_for(&state, &day);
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
        let event = AuditEvent {
            seq: state.next_seq,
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
        state.next_seq += 1;
        state.events.push(event);
        self.persist(&state).await?;
        Ok(ValidateResult {
            dry_run: true,
            decision,
        })
    }

    /// Idempotent paper submission.
    pub async fn submit(
        &self,
        request: OrderRequest,
        at: DateTime<Utc>,
    ) -> Result<SubmitResult, EngineError> {
        let request = request.normalized();
        let Some(key) = request.idempotency_key.clone() else {
            return Err(EngineError::InvalidRequest {
                code: "missing_idempotency_key",
                message: "order_submit requires a non-empty idempotency_key".into(),
            });
        };
        if self.config.enforce_idempotency_key && key.len() > 200 {
            return Err(EngineError::InvalidRequest {
                code: "invalid_idempotency_key",
                message: "idempotency_key must be at most 200 characters".into(),
            });
        }
        let hash = request.payload_hash();
        let mut state = self.state.lock().await;

        if let Some(existing_id) = state.idempotency.get(&key).cloned() {
            let existing = state
                .orders
                .get(&existing_id)
                .cloned()
                .ok_or_else(|| EngineError::CorruptLedger(existing_id.clone()))?;
            if existing.request_hash == hash {
                push_event(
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
                );
                self.persist(&state).await?;
                return Ok(SubmitResult {
                    replayed: true,
                    order: existing,
                });
            }
            push_event(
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
            );
            self.persist(&state).await?;
            return Err(EngineError::IdempotencyConflict { key });
        }

        let day = guard::trading_day(at);
        let usage = Self::usage_for(&state, &day);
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
            state
                .idempotency
                .insert(key.clone(), record.order_id.clone());
            state.orders.insert(record.order_id.clone(), record.clone());
            push_event(
                &mut state,
                order_event(at, AuditKind::OrderRejected, &record, "rejected"),
            );
            self.persist(&state).await?;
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

        // Marketability uses the market reference price, not the limit price.
        let market_reference = request
            .reference_price
            .or_else(|| self.config.reference_prices.get(&request.symbol).copied());
        let broker_order = BrokerOrder::from_record(&record, market_reference);
        let outcome = self
            .broker
            .submit_order(&broker_order)
            .await
            .map_err(|e| EngineError::Broker(e.to_string()))?;

        let kind = match outcome {
            SubmitOutcome::Filled { price, quantity } => {
                record.fill_price = Some(price);
                record.filled_quantity = Some(quantity);
                record
                    .transition(OrderStatus::Filled, at, "paper fill")
                    .map_err(|e| EngineError::Broker(e.to_string()))?;
                AuditKind::OrderFilled
            }
            SubmitOutcome::Working => AuditKind::OrderSubmitted,
            SubmitOutcome::Rejected { reason } => {
                record.counted = false;
                record.reasons.push(Reason::new("broker_rejected", reason));
                record
                    .transition(OrderStatus::Rejected, at, "broker rejected")
                    .map_err(|e| EngineError::Broker(e.to_string()))?;
                AuditKind::OrderRejected
            }
        };

        state.idempotency.insert(key, record.order_id.clone());
        state.orders.insert(record.order_id.clone(), record.clone());
        let decision_label = record.status.as_str().to_string();
        push_event(&mut state, order_event(at, kind, &record, &decision_label));
        self.persist(&state).await?;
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
        let mut state = self.state.lock().await;
        let id = match (order_id, idempotency_key) {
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
            push_event(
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
            );
            self.persist(&state).await?;
            return Err(EngineError::NotCancellable {
                order_id: record.order_id.clone(),
                status,
            });
        }

        if !record.dry_run {
            self.broker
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
        state.orders.insert(record.order_id.clone(), record.clone());
        push_event(
            &mut state,
            order_event(at, AuditKind::OrderCancelled, &record, "cancelled"),
        );
        self.persist(&state).await?;
        Ok(record)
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

    /// Toggle or set the global kill switch. The change is persisted.
    pub async fn set_paused(
        &self,
        paused: Option<bool>,
        reason: Option<String>,
        at: DateTime<Utc>,
    ) -> Result<bool, EngineError> {
        let mut state = self.state.lock().await;
        let next = paused.unwrap_or(!state.paused);
        let previous = state.paused;
        state.paused = next;
        push_event(
            &mut state,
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
            },
        );
        self.persist(&state).await?;
        Ok(next)
    }
}

/// Hook used to rebuild broker state from recovered orders.
pub trait RestoreHook: Send + Sync {
    fn restore(&self, orders: &[OrderRecord]);
}

impl RestoreHook for crate::broker::PaperBrokerAdapter {
    fn restore(&self, orders: &[OrderRecord]) {
        self.restore_from_orders(orders);
    }
}

fn push_event(state: &mut EngineState, mut event: AuditEvent) {
    event.seq = state.next_seq;
    state.next_seq += 1;
    state.events.push(event);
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
