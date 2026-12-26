//! Order domain model and the explicit order state machine.

use std::fmt;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::calendar::Market;

/// Buy or sell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Buy => "buy",
            Side::Sell => "sell",
        }
    }
}

/// Supported order types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    #[default]
    Market,
    Limit,
}

impl OrderType {
    pub fn as_str(self) -> &'static str {
        match self {
            OrderType::Market => "market",
            OrderType::Limit => "limit",
        }
    }
}

/// Lifecycle state of an order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    PendingValidation,
    Approved,
    Submitted,
    Filled,
    Rejected,
    Cancelled,
}

impl OrderStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            OrderStatus::PendingValidation => "pending_validation",
            OrderStatus::Approved => "approved",
            OrderStatus::Submitted => "submitted",
            OrderStatus::Filled => "filled",
            OrderStatus::Rejected => "rejected",
            OrderStatus::Cancelled => "cancelled",
        }
    }

    /// Terminal states accept no further transitions.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            OrderStatus::Filled | OrderStatus::Rejected | OrderStatus::Cancelled
        )
    }

    /// Allowed transitions:
    /// PendingValidation -> Approved | Rejected,
    /// Approved -> Submitted | Rejected,
    /// Submitted -> Filled | Rejected | Cancelled.
    pub fn can_transition_to(self, next: OrderStatus) -> bool {
        use OrderStatus::*;
        matches!(
            (self, next),
            (PendingValidation, Approved)
                | (PendingValidation, Rejected)
                | (Approved, Submitted)
                | (Approved, Rejected)
                | (Submitted, Filled)
                | (Submitted, Rejected)
                | (Submitted, Cancelled)
        )
    }
}

impl fmt::Display for OrderStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned when a state transition is not allowed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("illegal order state transition: {from} -> {to}")]
pub struct TransitionError {
    pub from: OrderStatus,
    pub to: OrderStatus,
}

/// One recorded state change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transition {
    pub from: OrderStatus,
    pub to: OrderStatus,
    pub at: DateTime<Utc>,
    pub reason: String,
}

/// Client-supplied order request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderRequest {
    /// Required for order_submit; optional for order_validate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub symbol: String,
    pub side: Side,
    pub quantity: Decimal,
    #[serde(default)]
    pub order_type: OrderType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_price: Option<Decimal>,
    /// Price used to estimate notional and to simulate market fills.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_price: Option<Decimal>,
    #[serde(default)]
    pub market: Market,
}

impl OrderRequest {
    /// Normalized copy: trimmed upper-case symbol, trimmed idempotency key.
    pub fn normalized(&self) -> Self {
        let mut out = self.clone();
        out.symbol = self.symbol.trim().to_ascii_uppercase();
        out.idempotency_key = self
            .idempotency_key
            .as_ref()
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty());
        out
    }

    /// Price used for notional estimation: the limit price for limit orders,
    /// otherwise the reference price.
    pub fn pricing_hint(&self) -> Option<Decimal> {
        match self.order_type {
            OrderType::Limit => self.limit_price.or(self.reference_price),
            OrderType::Market => self.reference_price,
        }
    }

    /// SHA-256 over the canonical payload (idempotency key excluded).
    pub fn payload_hash(&self) -> String {
        let canonical = serde_json::json!({
            "symbol": self.symbol,
            "side": self.side,
            "quantity": self.quantity.normalize().to_string(),
            "order_type": self.order_type,
            "limit_price": self.limit_price.map(|p| p.normalize().to_string()),
            "reference_price": self.reference_price.map(|p| p.normalize().to_string()),
            "market": self.market,
        });
        sha256_hex(canonical.to_string().as_bytes())
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Machine-readable reason attached to guard decisions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reason {
    pub code: String,
    pub message: String,
}

impl Reason {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: message.into(),
        }
    }
}

/// Stored order with its full transition history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRecord {
    pub order_id: String,
    pub idempotency_key: String,
    pub request_hash: String,
    pub request: OrderRequest,
    pub status: OrderStatus,
    pub notional: Decimal,
    /// Trading day (UTC) the order's notional is counted against.
    pub trading_day: String,
    /// Notional and count are currently reserved against daily limits.
    pub counted: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill_price: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled_quantity: Option<Decimal>,
    #[serde(default)]
    pub reasons: Vec<Reason>,
    #[serde(default)]
    pub transitions: Vec<Transition>,
    /// True when the order was executed in dry-run mode (portfolio untouched).
    #[serde(default)]
    pub dry_run: bool,
}

impl OrderRecord {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        order_id: String,
        idempotency_key: String,
        request: OrderRequest,
        notional: Decimal,
        trading_day: String,
        now: DateTime<Utc>,
        dry_run: bool,
    ) -> Self {
        let request_hash = request.payload_hash();
        Self {
            order_id,
            idempotency_key,
            request_hash,
            request,
            status: OrderStatus::PendingValidation,
            notional,
            trading_day,
            counted: false,
            created_at: now,
            updated_at: now,
            fill_price: None,
            filled_quantity: None,
            reasons: Vec::new(),
            transitions: Vec::new(),
            dry_run,
        }
    }

    /// Apply a state transition, rejecting transitions outside the state machine.
    pub fn transition(
        &mut self,
        next: OrderStatus,
        at: DateTime<Utc>,
        reason: impl Into<String>,
    ) -> Result<(), TransitionError> {
        if !self.status.can_transition_to(next) {
            return Err(TransitionError {
                from: self.status,
                to: next,
            });
        }
        self.transitions.push(Transition {
            from: self.status,
            to: next,
            at,
            reason: reason.into(),
        });
        self.status = next;
        self.updated_at = at;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    const ALL: [OrderStatus; 6] = [
        OrderStatus::PendingValidation,
        OrderStatus::Approved,
        OrderStatus::Submitted,
        OrderStatus::Filled,
        OrderStatus::Rejected,
        OrderStatus::Cancelled,
    ];

    #[test]
    fn state_machine_allows_only_documented_transitions() {
        let allowed = [
            (OrderStatus::PendingValidation, OrderStatus::Approved),
            (OrderStatus::PendingValidation, OrderStatus::Rejected),
            (OrderStatus::Approved, OrderStatus::Submitted),
            (OrderStatus::Approved, OrderStatus::Rejected),
            (OrderStatus::Submitted, OrderStatus::Filled),
            (OrderStatus::Submitted, OrderStatus::Rejected),
            (OrderStatus::Submitted, OrderStatus::Cancelled),
        ];
        for from in ALL {
            for to in ALL {
                let expect = allowed.contains(&(from, to));
                assert_eq!(from.can_transition_to(to), expect, "{from} -> {to}");
            }
        }
    }

    fn sample_request() -> OrderRequest {
        OrderRequest {
            idempotency_key: Some("k1".into()),
            symbol: "ABC".into(),
            side: Side::Buy,
            quantity: d("1"),
            order_type: OrderType::Market,
            limit_price: None,
            reference_price: Some(d("10")),
            market: Market::Us,
        }
    }

    fn sample_record() -> OrderRecord {
        OrderRecord::new(
            "o1".into(),
            "k1".into(),
            sample_request(),
            d("10"),
            "2026-06-01".into(),
            Utc::now(),
            false,
        )
    }

    #[test]
    fn illegal_transition_is_rejected_and_state_unchanged() {
        let mut rec = sample_record();
        let err = rec
            .transition(OrderStatus::Filled, Utc::now(), "skip")
            .unwrap_err();
        assert_eq!(err.from, OrderStatus::PendingValidation);
        assert_eq!(rec.status, OrderStatus::PendingValidation);
        assert!(rec.transitions.is_empty());

        rec.transition(OrderStatus::Approved, Utc::now(), "ok")
            .unwrap();
        rec.transition(OrderStatus::Submitted, Utc::now(), "ok")
            .unwrap();
        rec.transition(OrderStatus::Filled, Utc::now(), "ok")
            .unwrap();
        // Terminal state: nothing may follow, including cancellation.
        assert!(rec
            .transition(OrderStatus::Cancelled, Utc::now(), "late")
            .is_err());
        assert_eq!(rec.status, OrderStatus::Filled);
        assert_eq!(rec.transitions.len(), 3);
    }

    #[test]
    fn payload_hash_ignores_idempotency_key_and_decimal_scale() {
        let a = sample_request();
        let mut b = a.clone();
        b.idempotency_key = Some("other".into());
        b.quantity = d("1.00");
        b.reference_price = Some(d("10.000"));
        assert_eq!(a.payload_hash(), b.payload_hash());
        b.quantity = d("2");
        assert_ne!(a.payload_hash(), b.payload_hash());
    }

    #[test]
    fn normalization_uppercases_symbol_and_drops_blank_key() {
        let mut r = sample_request();
        r.symbol = "  abc ".into();
        r.idempotency_key = Some("   ".into());
        let n = r.normalized();
        assert_eq!(n.symbol, "ABC");
        assert_eq!(n.idempotency_key, None);
    }
}
