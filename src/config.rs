//! Runtime configuration loaded from an optional JSON file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

fn default_max_idempotency_key_len() -> usize {
    200
}

fn d(v: i64) -> Decimal {
    Decimal::from(v)
}

/// Guard and paper-execution settings. Unknown fields are rejected so typos
/// cannot silently disable a limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct GuardConfig {
    /// Global kill switch. When true, new orders are rejected.
    pub paused: bool,
    /// Maximum notional value of a single order.
    pub max_order_notional: Decimal,
    /// Maximum cumulative notional per market-local trading day.
    pub max_daily_notional: Decimal,
    /// Maximum number of accepted orders per market-local trading day.
    pub max_daily_orders: u32,
    /// If non-empty, only these symbols may be traded.
    pub allowed_symbols: Vec<String>,
    /// Symbols that may never be traded.
    pub blocked_symbols: Vec<String>,
    /// Permit orders while the target market session is closed.
    pub allow_closed_market: bool,
    /// Simulate decisions without changing paper cash or positions.
    pub dry_run: bool,
    /// Starting cash of the paper account.
    pub paper_starting_cash: Decimal,
    /// Reference prices used when a request omits reference_price.
    pub reference_prices: BTreeMap<String, Decimal>,
    /// Optional calendar override file (relative paths resolve against the config directory).
    pub calendar_override_path: Option<PathBuf>,
    /// Additional exact HTTP(S) origins accepted on the MCP endpoint.
    pub allowed_origins: Vec<String>,
    /// Ledger file name inside the data directory.
    pub ledger_file: String,
    /// Maximum accepted length (in characters) of an idempotency key.
    #[serde(default = "default_max_idempotency_key_len")]
    pub max_idempotency_key_len: usize,
}

impl Default for GuardConfig {
    fn default() -> Self {
        Self {
            paused: false,
            max_order_notional: d(10_000),
            max_daily_notional: d(50_000),
            max_daily_orders: 50,
            allowed_symbols: Vec::new(),
            blocked_symbols: Vec::new(),
            allow_closed_market: false,
            dry_run: false,
            paper_starting_cash: d(100_000),
            reference_prices: BTreeMap::new(),
            calendar_override_path: None,
            allowed_origins: Vec::new(),
            ledger_file: "audit-ledger.json".to_string(),
            max_idempotency_key_len: default_max_idempotency_key_len(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read config file {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
    #[error("invalid config JSON in {path}: {source}")]
    Json {
        path: String,
        source: serde_json::Error,
    },
    #[error("invalid config: {0}")]
    Invalid(String),
}

impl GuardConfig {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.display().to_string(),
            source,
        })?;
        let mut cfg: GuardConfig =
            serde_json::from_str(&text).map_err(|source| ConfigError::Json {
                path: path.display().to_string(),
                source,
            })?;
        if let Some(cal) = cfg.calendar_override_path.as_mut() {
            if cal.is_relative() {
                if let Some(parent) = path.parent() {
                    *cal = parent.join(&*cal);
                }
            }
        }
        cfg.normalize();
        cfg.validate()?;
        if path
            .file_name()
            .is_some_and(|n| n.eq_ignore_ascii_case(&cfg.ledger_file))
        {
            return Err(ConfigError::Invalid(
                "ledger_file conflicts with the config file".into(),
            ));
        }
        Ok(cfg)
    }

    pub fn normalize(&mut self) {
        for s in self
            .allowed_symbols
            .iter_mut()
            .chain(self.blocked_symbols.iter_mut())
        {
            *s = s.trim().to_ascii_uppercase();
        }
        let prices = std::mem::take(&mut self.reference_prices);
        self.reference_prices = prices
            .into_iter()
            .map(|(k, v)| (k.trim().to_ascii_uppercase(), v))
            .collect();
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |m: &str| ConfigError::Invalid(m.to_string());
        if self.max_order_notional <= Decimal::ZERO {
            return Err(invalid("max_order_notional must be positive"));
        }
        if self.max_daily_notional <= Decimal::ZERO {
            return Err(invalid("max_daily_notional must be positive"));
        }
        if self.max_order_notional > self.max_daily_notional {
            return Err(invalid(
                "max_order_notional cannot exceed max_daily_notional",
            ));
        }
        if self.max_daily_orders == 0 {
            return Err(invalid("max_daily_orders must be at least 1"));
        }
        if !(1..=1024).contains(&self.max_idempotency_key_len) {
            return Err(invalid(
                "max_idempotency_key_len must be between 1 and 1024",
            ));
        }
        if self.paper_starting_cash < Decimal::ZERO {
            return Err(invalid("paper_starting_cash cannot be negative"));
        }
        if self.reference_prices.values().any(|p| *p <= Decimal::ZERO) {
            return Err(invalid("reference_prices must be positive"));
        }
        let name = Path::new(&self.ledger_file);
        if name.file_name() != Some(name.as_os_str()) {
            return Err(invalid("ledger_file must be a plain file name"));
        }
        if [crate::ledger::LOCK_FILE, "config.json"]
            .iter()
            .any(|reserved| self.ledger_file.eq_ignore_ascii_case(reserved))
        {
            return Err(invalid("ledger_file conflicts with a reserved filename"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_safe_and_valid() {
        let cfg = GuardConfig::default();
        assert!(!cfg.paused);
        assert!(!cfg.allow_closed_market);
        cfg.validate().unwrap();
    }

    #[test]
    fn unknown_fields_and_bad_limits_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("config.json");
        std::fs::write(&p, r#"{"max_ordr_notional": 5}"#).unwrap();
        assert!(GuardConfig::load(&p).is_err());
        std::fs::write(
            &p,
            r#"{"max_order_notional": "100", "max_daily_notional": "50"}"#,
        )
        .unwrap();
        assert!(GuardConfig::load(&p).is_err());
        std::fs::write(&p, r#"{"ledger_file": "../x.json"}"#).unwrap();
        assert!(GuardConfig::load(&p).is_err());
    }

    #[test]
    fn reserved_ledger_filenames_are_rejected() {
        for name in [".ledger.lock", "config.json", ".ledger.lock/"] {
            let cfg = GuardConfig {
                ledger_file: name.into(),
                ..Default::default()
            };
            assert!(cfg.validate().is_err());
        }
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("custom.json");
        std::fs::write(&p, r#"{"ledger_file":"custom.json"}"#).unwrap();
        assert!(GuardConfig::load(&p).is_err());
    }

    #[test]
    fn symbols_are_normalized_and_calendar_path_resolves() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("config.json");
        std::fs::write(
            &p,
            r#"{"allowed_symbols": [" abc "], "calendar_override_path": "cal.json"}"#,
        )
        .unwrap();
        let cfg = GuardConfig::load(&p).unwrap();
        assert_eq!(cfg.allowed_symbols, vec!["ABC"]);
        assert_eq!(
            cfg.calendar_override_path.unwrap(),
            dir.path().join("cal.json")
        );
    }
}
