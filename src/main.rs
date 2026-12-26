//! Command-line entry point.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use trading_guard_mcp::broker::PaperBrokerAdapter;
use trading_guard_mcp::calendar::MarketCalendar;
use trading_guard_mcp::config::GuardConfig;
use trading_guard_mcp::engine::Engine;
use trading_guard_mcp::ledger::Ledger;
use trading_guard_mcp::server::{router, AppState};

/// Generic pre-trade guard and paper-execution MCP runtime.
#[derive(Debug, Parser)]
#[command(name = "trading-guard-mcp", version, about)]
struct Cli {
    /// Address to bind the HTTP server to.
    #[arg(long, env = "TRADING_GUARD_BIND", default_value = "127.0.0.1:8788")]
    bind: SocketAddr,

    /// Directory for the audit ledger (created with mode 0700).
    #[arg(long, env = "TRADING_GUARD_DATA_DIR", default_value = "./data")]
    data_dir: PathBuf,

    /// Optional JSON configuration file. Defaults to <data-dir>/config.json when present.
    #[arg(long, env = "TRADING_GUARD_CONFIG")]
    config: Option<PathBuf>,

    /// Optional JSON calendar override file (overrides calendar_override_path in config).
    #[arg(long, env = "TRADING_GUARD_CALENDAR")]
    calendar: Option<PathBuf>,

    /// Freeze the server clock at an RFC 3339 instant for paper simulation.
    #[arg(long, value_name = "RFC3339")]
    sim_time: Option<chrono::DateTime<chrono::Utc>>,

    /// Simulate fills without changing paper cash or positions.
    #[arg(long)]
    paper_dry_run: bool,

    /// Validate configuration, calendar and data-directory permissions, then exit.
    #[arg(long)]
    dry_run: bool,
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    let config_path = cli.config.clone().or_else(|| {
        let p = cli.data_dir.join("config.json");
        p.exists().then_some(p)
    });
    let mut config = match &config_path {
        Some(p) => GuardConfig::load(p)?,
        None => GuardConfig::default(),
    };
    if cli.paper_dry_run {
        config.dry_run = true;
    }

    let calendar_path = cli
        .calendar
        .clone()
        .or_else(|| config.calendar_override_path.clone());
    let calendar = match &calendar_path {
        Some(p) => MarketCalendar::load_overrides(p)?,
        None => MarketCalendar::new(),
    };

    let ledger = Ledger::new(&cli.data_dir, &config.ledger_file);
    ledger.prepare_dir()?;

    if cli.dry_run {
        let events = ledger.load()?;
        println!(
            "dry-run ok: config={}, calendar_overrides={}, ledger_events={}, data_dir_writable=true, paused={}, execution={}",
            config_path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "defaults".into()),
            calendar.override_count(),
            events.len(),
            config.paused,
            if config.dry_run { "dry-run" } else { "paper" },
        );
        return Ok(());
    }

    let paper = Arc::new(PaperBrokerAdapter::new(
        config.paper_starting_cash,
        config.dry_run,
    ));
    for (symbol, price) in &config.reference_prices {
        paper.set_reference_price(symbol, *price);
    }
    let engine = Engine::open(
        config,
        calendar,
        ledger,
        paper.clone(),
        Some(paper.as_ref()),
    )
    .await?;

    let engine = match cli.sim_time {
        Some(at) => {
            eprintln!("simulation clock fixed at {at}");
            engine.with_clock(move || at)
        }
        None => engine,
    };

    let token = std::env::var("TRADING_GUARD_TOKEN").ok();
    let auth = token.as_deref().is_some_and(|t| !t.trim().is_empty());
    if !auth && !cli.bind.ip().is_loopback() {
        return Err(format!(
            "refusing to bind non-loopback address {} without authentication; set TRADING_GUARD_TOKEN",
            cli.bind
        )
        .into());
    }
    let app = router(AppState::new(Arc::new(engine), token.as_deref()));

    let listener = tokio::net::TcpListener::bind(cli.bind)
        .await
        .map_err(|e| format!("cannot bind HTTP listener: {e}"))?;
    eprintln!(
        "trading-guard-mcp {} listening on http://{} (auth: {})",
        env!("CARGO_PKG_VERSION"),
        listener.local_addr()?,
        if auth { "bearer" } else { "disabled" }
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
