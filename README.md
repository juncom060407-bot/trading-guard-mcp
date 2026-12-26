# trading-guard-mcp

A generic Rust MCP runtime that lets AI agents and automation clients validate and paper-execute orders behind pre-trade safety guards.

It contains **no trading strategy logic**, no signals, and no connector to any real brokerage. Every execution goes to an in-memory paper broker.

## Design principles

- **Guards before execution.** Notional limits, daily limits, symbol lists, the kill switch and the session calendar are checked before an order reaches the broker.
- **Idempotent submission.** A retry with the same idempotency key and payload returns the original result instead of creating a second order.
- **Explicit state machine.** Orders move only along documented transitions.
- **Durable audit trail.** Every evaluation, rejection, submission, fill, cancellation and kill-switch change is recorded in an atomically written ledger.
- **Paper only.** The broker layer is a trait; the shipped adapter simulates cash and positions in memory.
- **Safe defaults.** The server binds to loopback, closed-market orders are blocked, and unknown configuration fields are rejected.

## Architecture

```mermaid
flowchart LR
    Client[MCP client / agent] -->|POST /mcp JSON-RPC 2.0| Server[HTTP server]
    Probe[Health probe] -->|GET /health| Server
    Server -->|optional Bearer check| Dispatch[MCP dispatch]
    Dispatch --> Engine[Order engine]
    Engine --> Guard[Pre-trade guard]
    Guard --> Calendar[US / KR session calendar]
    Engine --> Machine[Order state machine]
    Engine --> Ledger[(Audit ledger)]
    Engine --> Broker[BrokerAdapter]
    Broker --> Paper[PaperBrokerAdapter]
```

## Order state machine

```mermaid
stateDiagram-v2
    [*] --> PendingValidation
    PendingValidation --> Approved: guard allows
    PendingValidation --> Rejected: guard rejects
    Approved --> Submitted: sent to paper broker
    Approved --> Rejected: broker refuses before submit
    Submitted --> Filled: marketable
    Submitted --> Rejected: insufficient cash or position
    Submitted --> Cancelled: order_cancel
    Filled --> [*]
    Rejected --> [*]
    Cancelled --> [*]
```

Any other transition is rejected and leaves the order unchanged.

## Features

| Area | Behavior |
| --- | --- |
| Order limits | max_order_notional, max_daily_notional, max_daily_orders (UTC day) |
| Symbol lists | allowed_symbols (if non-empty, acts as an allowlist) and blocked_symbols |
| Kill switch | PAUSED blocks new orders; toggled with guard_pause and persisted |
| Idempotency | Same key + same payload replays the stored result; same key + different payload returns idempotency_conflict |
| Sessions | US regular session 09:30-16:00 America/New_York; KR regular session 09:00-15:30 Asia/Seoul |
| Holidays | US recurring holidays and observed dates; KR built-in weekday closures for 2025-2028 |
| Early close / delayed open | US 13:00 early closes; KR first trading day of the year opens at 10:00; JSON overrides for any date |
| Closed market | Blocked unless allow_closed_market is true |
| Audit ledger | BufWriter serialization, temp-file fsync, atomic rename, directory fsync, spawn_blocking I/O, file mode 0600, directory mode 0700 |
| Recovery | Restart rebuilds orders, the idempotency index, daily usage, the kill switch and paper cash/positions from the ledger |
| Paper broker | Market orders fill at the reference price; non-marketable limit orders rest as submitted and can be cancelled |
| Dry-run execution | dry_run simulates fills without changing paper cash or positions |

Daily limits count accepted orders. A cancelled working order releases its reservation. Guard rejections and broker rejections do not count.

## Quick start

```bash
cargo build --release

# Validate configuration, calendar overrides and data-directory permissions, then exit.
./target/release/trading-guard-mcp --dry-run --data-dir ./data

./target/release/trading-guard-mcp --bind 127.0.0.1:8788 --data-dir ./data
```

```bash
curl -s http://127.0.0.1:8788/health

curl -s http://127.0.0.1:8788/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'

curl -s http://127.0.0.1:8788/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"order_submit","arguments":{"idempotency_key":"demo-001","symbol":"EXAMPLE","side":"buy","quantity":"2","reference_price":"25.00","market":"US"}}}'
```

With authentication enabled, add the header Authorization: Bearer YOUR_TOKEN_HERE.

## Configuration

CLI flags:

| Flag | Default | Purpose |
| --- | --- | --- |
| --bind | 127.0.0.1:8788 | Listen address (TRADING_GUARD_BIND) |
| --data-dir | ./data | Ledger directory (TRADING_GUARD_DATA_DIR) |
| --config | <data-dir>/config.json if present | JSON configuration (TRADING_GUARD_CONFIG) |
| --calendar | calendar_override_path | JSON calendar override file (TRADING_GUARD_CALENDAR) |
| --paper-dry-run | off | Simulate without changing paper cash or positions |
| --dry-run | off | Check configuration and exit without serving |
| --version | | Print version |

Environment variables:

| Variable | Purpose |
| --- | --- |
| TRADING_GUARD_TOKEN | When set and non-empty, POST /mcp requires Authorization: Bearer. Compared as SHA-256 digests in constant time. GET /health stays open. |

Example config.json:

```json
{
  "paused": false,
  "max_order_notional": "10000",
  "max_daily_notional": "50000",
  "max_daily_orders": 50,
  "allowed_symbols": [],
  "blocked_symbols": ["EXAMPLE-BLOCKED"],
  "allow_closed_market": false,
  "dry_run": false,
  "paper_starting_cash": "100000",
  "reference_prices": {"EXAMPLE": "25.00"},
  "calendar_override_path": "calendar-overrides.json",
  "ledger_file": "audit-ledger.json"
}
```

Example calendar override file:

```json
{
  "US": {
    "2026-06-06": {"open": true, "note": "special session"}
  },
  "KR": {
    "2026-11-19": {"session_open": "10:00", "session_close": "16:30", "note": "delayed open"},
    "2026-06-02": {"closed": true, "note": "special closure"}
  }
}
```

Override entries can set closed, open, session_open and session_close (HH:MM, local market time). Dates are YYYY-MM-DD.

## MCP client configuration

```json
{
  "mcpServers": {
    "trading-guard": {
      "url": "http://127.0.0.1:8788/mcp",
      "headers": {
        "Authorization": "Bearer YOUR_TOKEN_HERE"
      }
    }
  }
}
```

Clients that only speak stdio can bridge with a generic HTTP MCP proxy.

## Tools

| Tool | Purpose |
| --- | --- |
| guard_status | Kill-switch state, limits and current daily usage |
| market_session_check | Session phase for US or KR at a given time |
| order_validate | Dry-run guard evaluation; creates no order and reserves no limits |
| order_submit | Idempotent guarded paper execution; requires idempotency_key |
| order_cancel | Cancel a working submitted order by order_id or idempotency_key |
| order_history | Recent orders, newest first |
| portfolio_snapshot | Paper cash and positions |
| guard_pause | Set or toggle the PAUSED kill switch |

Order arguments: symbol, side (buy or sell), quantity, order_type (market or limit), limit_price, reference_price, market (US or KR), idempotency_key. An optional at (RFC 3339) evaluates the order at a specific time, which is useful for tests and replays.

Market orders need a reference price, either on the request or in reference_prices. Limit orders estimate notional from the limit price and rest unfilled when the reference price is not marketable.

## Security and audit notes

- No real broker, account or credential is used. The runtime is a safety and simulation layer.
- Keep the listener on loopback unless a trusted reverse proxy terminates access control. Set TRADING_GUARD_TOKEN when other local processes should not be able to submit orders.
- The ledger stores order requests and decisions, not secrets. It is written with mode 0600 inside a 0700 directory.
- A corrupt or unsupported ledger stops startup instead of being treated as empty, so limits cannot silently reset.
- Built-in KR holiday dates cover 2025-2028. Outside that range, and for unscheduled closures, supply a calendar override file.
- Cancellation is allowed while the kill switch is paused, so working paper orders can still be withdrawn.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## License

MIT
