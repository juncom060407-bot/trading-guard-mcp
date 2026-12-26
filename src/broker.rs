//! Broker abstraction and an in-memory paper-trading adapter.
//!
//! No adapter in this crate connects to a real brokerage.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::model::{OrderRecord, OrderStatus, OrderType, Side};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Order handed to a broker adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerOrder {
    pub order_id: String,
    pub symbol: String,
    pub side: Side,
    pub quantity: Decimal,
    pub order_type: OrderType,
    pub limit_price: Option<Decimal>,
    pub reference_price: Option<Decimal>,
}

impl BrokerOrder {
    pub fn from_record(record: &OrderRecord, reference_price: Option<Decimal>) -> Self {
        Self {
            order_id: record.order_id.clone(),
            symbol: record.request.symbol.clone(),
            side: record.request.side,
            quantity: record.request.quantity,
            order_type: record.request.order_type,
            limit_price: record.request.limit_price,
            reference_price,
        }
    }
}

/// Broker response to a submission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum SubmitOutcome {
    /// Fully filled at the given price.
    Filled { price: Decimal, quantity: Decimal },
    /// Accepted and working (e.g. a non-marketable limit order).
    Working,
    /// Refused by the broker.
    Rejected { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub symbol: String,
    pub quantity: Decimal,
    pub average_price: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrokerError {
    #[error("unknown broker order {0}")]
    UnknownOrder(String),
    #[error("broker order {0} is not cancellable")]
    NotCancellable(String),
    #[error("broker failure: {0}")]
    Other(String),
}

/// Minimal async broker interface.
pub trait BrokerAdapter: Send + Sync {
    fn name(&self) -> &'static str;
    fn submit_order<'a>(
        &'a self,
        order: &'a BrokerOrder,
    ) -> BoxFuture<'a, Result<SubmitOutcome, BrokerError>>;
    fn cancel_order<'a>(&'a self, order_id: &'a str) -> BoxFuture<'a, Result<(), BrokerError>>;
    fn get_positions(&self) -> BoxFuture<'_, Result<Vec<Position>, BrokerError>>;
    fn get_cash_balance(&self) -> BoxFuture<'_, Result<Decimal, BrokerError>>;
}

#[derive(Debug, Clone)]
struct PaperState {
    cash: Decimal,
    positions: BTreeMap<String, Position>,
    prices: BTreeMap<String, Decimal>,
    working: BTreeMap<String, BrokerOrder>,
}

/// In-memory cash / position simulator with configurable reference prices.
///
/// In dry-run mode fills are reported but cash and positions are not changed.
#[derive(Debug)]
pub struct PaperBrokerAdapter {
    state: Mutex<PaperState>,
    dry_run: bool,
}

impl PaperBrokerAdapter {
    pub fn new(starting_cash: Decimal, dry_run: bool) -> Self {
        Self {
            state: Mutex::new(PaperState {
                cash: starting_cash,
                positions: BTreeMap::new(),
                prices: BTreeMap::new(),
                working: BTreeMap::new(),
            }),
            dry_run,
        }
    }

    pub fn is_dry_run(&self) -> bool {
        self.dry_run
    }

    pub fn set_reference_price(&self, symbol: &str, price: Decimal) {
        let mut st = self.state.lock().expect("paper state lock");
        st.prices.insert(symbol.trim().to_ascii_uppercase(), price);
    }

    pub fn reference_price(&self, symbol: &str) -> Option<Decimal> {
        let st = self.state.lock().expect("paper state lock");
        st.prices.get(symbol).copied()
    }

    /// Fill price for a marketable order: buys pay the ask-side reference,
    /// sells receive it. Limit orders never fill worse than their limit.
    fn fill_price(order: &BrokerOrder, reference: Option<Decimal>) -> Option<(Decimal, bool)> {
        match order.order_type {
            OrderType::Market => reference.map(|p| (p, true)),
            OrderType::Limit => {
                let limit = order.limit_price?;
                match (reference, order.side) {
                    (Some(r), Side::Buy) if r <= limit => Some((r, true)),
                    (Some(r), Side::Sell) if r >= limit => Some((r, true)),
                    (Some(_), _) => Some((limit, false)),
                    (None, _) => Some((limit, true)),
                }
            }
        }
    }

    fn apply_fill(st: &mut PaperState, order: &BrokerOrder, price: Decimal) -> Result<(), String> {
        let value = order.quantity * price;
        match order.side {
            Side::Buy => {
                if st.cash < value {
                    return Err(format!(
                        "insufficient paper cash: need {value}, available {}",
                        st.cash
                    ));
                }
                st.cash -= value;
                let pos = st
                    .positions
                    .entry(order.symbol.clone())
                    .or_insert(Position {
                        symbol: order.symbol.clone(),
                        quantity: Decimal::ZERO,
                        average_price: Decimal::ZERO,
                    });
                let new_qty = pos.quantity + order.quantity;
                pos.average_price = (pos.average_price * pos.quantity + value) / new_qty;
                pos.quantity = new_qty;
            }
            Side::Sell => {
                let held = st
                    .positions
                    .get(&order.symbol)
                    .map(|p| p.quantity)
                    .unwrap_or(Decimal::ZERO);
                if held < order.quantity {
                    return Err(format!(
                        "insufficient paper position in {}: need {}, held {held}",
                        order.symbol, order.quantity
                    ));
                }
                st.cash += value;
                if let Some(pos) = st.positions.get_mut(&order.symbol) {
                    pos.quantity -= order.quantity;
                    if pos.quantity.is_zero() {
                        st.positions.remove(&order.symbol);
                    }
                }
            }
        }
        Ok(())
    }

    /// Check affordability without mutating state (used for dry-run and working orders).
    fn check_fill(st: &PaperState, order: &BrokerOrder, price: Decimal) -> Result<(), String> {
        let value = order.quantity * price;
        match order.side {
            Side::Buy if st.cash < value => Err(format!(
                "insufficient paper cash: need {value}, available {}",
                st.cash
            )),
            Side::Sell => {
                let held = st
                    .positions
                    .get(&order.symbol)
                    .map(|p| p.quantity)
                    .unwrap_or(Decimal::ZERO);
                if held < order.quantity {
                    Err(format!(
                        "insufficient paper position in {}: need {}, held {held}",
                        order.symbol, order.quantity
                    ))
                } else {
                    Ok(())
                }
            }
            Side::Buy => Ok(()),
        }
    }

    /// Rebuild cash and positions from previously filled orders after restart.
    pub fn restore_from_orders(&self, orders: &[OrderRecord]) {
        let mut st = self.state.lock().expect("paper state lock");
        let mut ordered: Vec<&OrderRecord> = orders.iter().collect();
        ordered.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then(a.order_id.cmp(&b.order_id))
        });
        for record in ordered {
            if record.dry_run {
                continue;
            }
            let filled = record.status == OrderStatus::Filled
                || (record.status == OrderStatus::Cancelled && record.fill_price.is_some());
            if record.status == OrderStatus::Submitted {
                let order = BrokerOrder::from_record(record, record.request.reference_price);
                st.working.insert(order.order_id.clone(), order);
            }
            if !filled || record.status == OrderStatus::Cancelled {
                continue;
            }
            let Some(price) = record.fill_price else {
                continue;
            };
            let order = BrokerOrder::from_record(record, Some(price));
            let _ = Self::apply_fill(&mut st, &order, price);
        }
    }

    pub fn snapshot(&self) -> (Decimal, Vec<Position>) {
        let st = self.state.lock().expect("paper state lock");
        (st.cash, st.positions.values().cloned().collect())
    }
}

impl BrokerAdapter for PaperBrokerAdapter {
    fn name(&self) -> &'static str {
        if self.dry_run {
            "paper-dry-run"
        } else {
            "paper"
        }
    }

    fn submit_order<'a>(
        &'a self,
        order: &'a BrokerOrder,
    ) -> BoxFuture<'a, Result<SubmitOutcome, BrokerError>> {
        Box::pin(async move {
            let mut st = self.state.lock().expect("paper state lock");
            let reference = order
                .reference_price
                .or_else(|| st.prices.get(&order.symbol).copied());
            let Some((price, marketable)) = Self::fill_price(order, reference) else {
                return Ok(SubmitOutcome::Rejected {
                    reason: "no reference price available for market order".into(),
                });
            };
            if !marketable {
                if let Err(reason) = Self::check_fill(&st, order, price) {
                    return Ok(SubmitOutcome::Rejected { reason });
                }
                if !self.dry_run {
                    st.working.insert(order.order_id.clone(), order.clone());
                }
                return Ok(SubmitOutcome::Working);
            }
            if self.dry_run {
                return Ok(match Self::check_fill(&st, order, price) {
                    Ok(()) => SubmitOutcome::Filled {
                        price,
                        quantity: order.quantity,
                    },
                    Err(reason) => SubmitOutcome::Rejected { reason },
                });
            }
            Ok(match Self::apply_fill(&mut st, order, price) {
                Ok(()) => SubmitOutcome::Filled {
                    price,
                    quantity: order.quantity,
                },
                Err(reason) => SubmitOutcome::Rejected { reason },
            })
        })
    }

    fn cancel_order<'a>(&'a self, order_id: &'a str) -> BoxFuture<'a, Result<(), BrokerError>> {
        Box::pin(async move {
            let mut st = self.state.lock().expect("paper state lock");
            if self.dry_run {
                return Ok(());
            }
            if st.working.remove(order_id).is_some() {
                Ok(())
            } else {
                Err(BrokerError::NotCancellable(order_id.to_string()))
            }
        })
    }

    fn get_positions(&self) -> BoxFuture<'_, Result<Vec<Position>, BrokerError>> {
        Box::pin(async move {
            let st = self.state.lock().expect("paper state lock");
            Ok(st.positions.values().cloned().collect())
        })
    }

    fn get_cash_balance(&self) -> BoxFuture<'_, Result<Decimal, BrokerError>> {
        Box::pin(async move {
            let st = self.state.lock().expect("paper state lock");
            Ok(st.cash)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn order(id: &str, side: Side, qty: &str, kind: OrderType, limit: Option<&str>) -> BrokerOrder {
        BrokerOrder {
            order_id: id.into(),
            symbol: "ABC".into(),
            side,
            quantity: d(qty),
            order_type: kind,
            limit_price: limit.map(d),
            reference_price: Some(d("100")),
        }
    }

    #[tokio::test]
    async fn market_buy_and_sell_update_cash_and_positions() {
        let b = PaperBrokerAdapter::new(d("10000"), false);
        let out = b
            .submit_order(&order("1", Side::Buy, "10", OrderType::Market, None))
            .await
            .unwrap();
        assert_eq!(
            out,
            SubmitOutcome::Filled {
                price: d("100"),
                quantity: d("10")
            }
        );
        assert_eq!(b.get_cash_balance().await.unwrap(), d("9000"));
        b.submit_order(&order("2", Side::Sell, "4", OrderType::Market, None))
            .await
            .unwrap();
        assert_eq!(b.get_cash_balance().await.unwrap(), d("9400"));
        let pos = b.get_positions().await.unwrap();
        assert_eq!(pos.len(), 1);
        assert_eq!(pos[0].quantity, d("6"));
    }

    #[tokio::test]
    async fn dry_run_reports_fill_without_changing_portfolio() {
        let b = PaperBrokerAdapter::new(d("10000"), true);
        let out = b
            .submit_order(&order("1", Side::Buy, "10", OrderType::Market, None))
            .await
            .unwrap();
        assert!(matches!(out, SubmitOutcome::Filled { .. }));
        assert_eq!(b.get_cash_balance().await.unwrap(), d("10000"));
        assert!(b.get_positions().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn insufficient_cash_or_position_is_rejected() {
        let b = PaperBrokerAdapter::new(d("500"), false);
        let out = b
            .submit_order(&order("1", Side::Buy, "10", OrderType::Market, None))
            .await
            .unwrap();
        assert!(matches!(out, SubmitOutcome::Rejected { .. }));
        let out = b
            .submit_order(&order("2", Side::Sell, "1", OrderType::Market, None))
            .await
            .unwrap();
        assert!(matches!(out, SubmitOutcome::Rejected { .. }));
        assert_eq!(b.get_cash_balance().await.unwrap(), d("500"));
    }

    #[tokio::test]
    async fn non_marketable_limit_order_rests_and_can_be_cancelled() {
        let b = PaperBrokerAdapter::new(d("10000"), false);
        let out = b
            .submit_order(&order("1", Side::Buy, "10", OrderType::Limit, Some("90")))
            .await
            .unwrap();
        assert_eq!(out, SubmitOutcome::Working);
        b.cancel_order("1").await.unwrap();
        assert!(b.cancel_order("1").await.is_err());
    }
}
