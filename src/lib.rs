#![forbid(unsafe_code)]

//! trading-guard-mcp: generic pre-trade guard and paper-execution MCP runtime.
//!
//! The crate deliberately contains no trading strategy logic and no connector
//! to any real brokerage. Orders are validated against configurable limits and
//! simulated by an in-memory paper broker.

pub mod broker;
pub mod calendar;
pub mod config;
pub mod engine;
pub mod guard;
pub mod ledger;
pub mod mcp;
pub mod model;
pub mod server;
