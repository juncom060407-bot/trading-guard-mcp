//! Pre-trade risk guard: kill switch, notional limits, order-count limits,
//! symbol lists and market-session checks. The guard contains no strategy logic;
//! it only decides whether a requested order is permitted.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::broker::estimated_fill;
use crate::calendar::{Market, MarketCalendar, SessionInfo};
use crate::config::GuardConfig;
use crate::model::{OrderRequest, OrderType, Reason};

/// Daily usage counted against the configured limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DailyUsage {
    pub trading_day: String,
    pub notional: Decimal,
    pub orders: u32,
}

/// Outcome of a guard evaluation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardDecision {
    pub allowed: bool,
    pub reasons: Vec<Reason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_notional: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_used: Option<Decimal>,
    pub session: SessionInfo,
    pub usage_before: DailyUsage,
}

/// Market-local calendar day (America/New_York for US, Asia/Seoul for KR)
/// used as the per-market daily-limit window.
pub fn trading_day(market: Market, at: DateTime<Utc>) -> String {
    at.with_timezone(&market.timezone())
        .format("%Y-%m-%d")
        .to_string()
}

fn valid_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol.len() <= 20
        && symbol
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
}

/// Evaluate an order request against the guard rules. All violated rules are
/// reported, not just the first one.
pub fn evaluate(
    cfg: &GuardConfig,
    paused: bool,
    calendar: &MarketCalendar,
    usage: &DailyUsage,
    request: &OrderRequest,
    resolved_price: Option<Decimal>,
    at: DateTime<Utc>,
) -> GuardDecision {
    let mut reasons = Vec::new();

    if paused {
        reasons.push(Reason::new(
            "kill_switch_paused",
            "global kill switch is PAUSED; new orders are blocked",
        ));
    }

    if !valid_symbol(&request.symbol) {
        reasons.push(Reason::new(
            "invalid_symbol",
            "symbol must be 1-20 characters of letters, digits, '.', '-' or '_'",
        ));
    }
    if cfg.blocked_symbols.contains(&request.symbol) {
        reasons.push(Reason::new(
            "symbol_blocked",
            format!("{} is on the blocked list", request.symbol),
        ));
    }
    if !cfg.allowed_symbols.is_empty() && !cfg.allowed_symbols.contains(&request.symbol) {
        reasons.push(Reason::new(
            "symbol_not_allowed",
            format!("{} is not on the allowed list", request.symbol),
        ));
    }

    if request.quantity <= Decimal::ZERO {
        reasons.push(Reason::new("invalid_quantity", "quantity must be positive"));
    }
    if request.order_type == OrderType::Limit && request.limit_price.is_none() {
        reasons.push(Reason::new(
            "missing_limit_price",
            "limit orders require limit_price",
        ));
    }
    for (label, price) in [
        ("limit_price", request.limit_price),
        ("reference_price", request.reference_price),
    ] {
        if price.is_some_and(|p| p <= Decimal::ZERO) {
            reasons.push(Reason::new(
                "invalid_price",
                format!("{label} must be positive"),
            ));
        }
    }

    let price_used = estimated_fill(
        request.order_type,
        request.side,
        request.limit_price,
        request.reference_price.or(resolved_price),
    )
    .map(|(price, _)| price);
    let mut notional_overflow = false;
    let estimated_notional = match price_used {
        Some(p) if p > Decimal::ZERO && request.quantity > Decimal::ZERO => {
            match request.quantity.checked_mul(p) {
                Some(n) => Some(n),
                None => {
                    notional_overflow = true;
                    None
                }
            }
        }
        _ => None,
    };
    if notional_overflow {
        reasons.push(Reason::new(
            "notional_overflow",
            "order quantity * price exceeds representable decimal range",
        ));
    } else if let Some(n) = estimated_notional {
        if n > cfg.max_order_notional {
            reasons.push(Reason::new(
                "max_order_notional_exceeded",
                format!(
                    "order notional {n} exceeds max_order_notional {}",
                    cfg.max_order_notional
                ),
            ));
        }
        match usage.notional.checked_add(n) {
            None => reasons.push(Reason::new(
                "notional_overflow",
                "cumulative daily notional exceeds representable decimal range",
            )),
            Some(total) if total > cfg.max_daily_notional => reasons.push(Reason::new(
                "max_daily_notional_exceeded",
                format!(
                    "daily notional {} + {n} exceeds max_daily_notional {}",
                    usage.notional, cfg.max_daily_notional
                ),
            )),
            Some(_) => {}
        }
    } else if request.quantity > Decimal::ZERO && price_used.is_none() {
        reasons.push(Reason::new(
            "price_unavailable",
            "cannot estimate notional: supply reference_price or configure a reference price",
        ));
    }
    match usage.orders.checked_add(1) {
        None => reasons.push(Reason::new(
            "order_count_overflow",
            "daily order count exceeds u32::MAX",
        )),
        Some(next) if next > cfg.max_daily_orders => reasons.push(Reason::new(
            "max_daily_orders_exceeded",
            format!(
                "daily order count {} reached max_daily_orders {}",
                usage.orders, cfg.max_daily_orders
            ),
        )),
        Some(_) => {}
    }

    let session = calendar.session_at(request.market, at);
    if !session.is_open && !cfg.allow_closed_market {
        reasons.push(Reason::new(
            "market_closed",
            format!(
                "{} market session is {:?} at {}",
                request.market.as_str(),
                session.phase,
                session.local_time
            ),
        ));
    }

    GuardDecision {
        allowed: reasons.is_empty(),
        reasons,
        estimated_notional,
        price_used,
        session,
        usage_before: usage.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calendar::{local_instant, Market};
    use crate::model::Side;
    use std::str::FromStr;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn req(qty: &str, price: &str) -> OrderRequest {
        OrderRequest {
            idempotency_key: Some("key-1".into()),
            symbol: "ABC".into(),
            side: Side::Buy,
            quantity: d(qty),
            order_type: OrderType::Market,
            limit_price: None,
            reference_price: Some(d(price)),
            market: Market::Us,
        }
    }

    fn open_time() -> DateTime<Utc> {
        local_instant(Market::Us, 2026, 6, 2, 11, 0).unwrap()
    }

    fn run(cfg: &GuardConfig, paused: bool, usage: DailyUsage, r: &OrderRequest) -> GuardDecision {
        evaluate(
            cfg,
            paused,
            &MarketCalendar::new(),
            &usage,
            r,
            r.reference_price,
            open_time(),
        )
    }

    fn codes(dec: &GuardDecision) -> Vec<&str> {
        dec.reasons.iter().map(|r| r.code.as_str()).collect()
    }

    #[test]
    fn allows_order_within_limits_during_session() {
        let dec = run(
            &GuardConfig::default(),
            false,
            DailyUsage::default(),
            &req("10", "100"),
        );
        assert!(dec.allowed, "{:?}", dec.reasons);
        assert_eq!(dec.estimated_notional, Some(d("1000")));
    }

    #[test]
    fn rejects_single_order_above_max_notional() {
        let dec = run(
            &GuardConfig::default(),
            false,
            DailyUsage::default(),
            &req("101", "100"),
        );
        assert!(!dec.allowed);
        assert!(codes(&dec).contains(&"max_order_notional_exceeded"));
    }

    #[test]
    fn rejects_when_daily_notional_would_be_exceeded() {
        let usage = DailyUsage {
            trading_day: "2026-06-02".into(),
            notional: d("49500"),
            orders: 3,
        };
        let dec = run(&GuardConfig::default(), false, usage, &req("6", "100"));
        assert!(codes(&dec).contains(&"max_daily_notional_exceeded"));
    }

    #[test]
    fn rejects_when_daily_order_count_reached() {
        let usage = DailyUsage {
            trading_day: "2026-06-02".into(),
            notional: d("0"),
            orders: 50,
        };
        let dec = run(&GuardConfig::default(), false, usage, &req("1", "100"));
        assert!(codes(&dec).contains(&"max_daily_orders_exceeded"));
    }

    #[test]
    fn kill_switch_blocks_new_orders() {
        let dec = run(
            &GuardConfig::default(),
            true,
            DailyUsage::default(),
            &req("1", "100"),
        );
        assert!(codes(&dec).contains(&"kill_switch_paused"));
    }

    #[test]
    fn symbol_lists_are_enforced() {
        let mut cfg = GuardConfig {
            blocked_symbols: vec!["ABC".into()],
            ..GuardConfig::default()
        };
        let dec = run(&cfg, false, DailyUsage::default(), &req("1", "100"));
        assert!(codes(&dec).contains(&"symbol_blocked"));
        cfg.blocked_symbols.clear();
        cfg.allowed_symbols = vec!["XYZ".into()];
        let dec = run(&cfg, false, DailyUsage::default(), &req("1", "100"));
        assert!(codes(&dec).contains(&"symbol_not_allowed"));
    }

    #[test]
    fn closed_market_blocks_unless_allowed() {
        let mut cfg = GuardConfig::default();
        let weekend = local_instant(Market::Us, 2026, 6, 6, 11, 0).unwrap();
        let r = req("1", "100");
        let dec = evaluate(
            &cfg,
            false,
            &MarketCalendar::new(),
            &DailyUsage::default(),
            &r,
            r.reference_price,
            weekend,
        );
        assert!(codes(&dec).contains(&"market_closed"));
        cfg.allow_closed_market = true;
        let dec = evaluate(
            &cfg,
            false,
            &MarketCalendar::new(),
            &DailyUsage::default(),
            &r,
            r.reference_price,
            weekend,
        );
        assert!(dec.allowed, "{:?}", dec.reasons);
    }

    #[test]
    fn missing_price_and_invalid_quantity_are_rejected() {
        let mut r = req("1", "100");
        r.reference_price = None;
        let dec = run(&GuardConfig::default(), false, DailyUsage::default(), &r);
        assert!(codes(&dec).contains(&"price_unavailable"));
        let r = req("0", "100");
        let dec = run(&GuardConfig::default(), false, DailyUsage::default(), &r);
        assert!(codes(&dec).contains(&"invalid_quantity"));
    }
}
