# trading-guard-mcp

A generic Rust MCP runtime (`#![forbid(unsafe_code)]`) that lets AI agents and automation clients validate and paper-execute orders behind pre-trade safety guards, two-stage audit persistence, and per-market session calendars.

It contains **no trading strategy logic**, no signals, and no connector to any real brokerage. Every execution goes to an in-memory paper broker.

## Design principles

- **Guards before execution.** Notional limits, per-market daily limits, symbol lists, the kill switch and the session calendar are evaluated with checked arithmetic before an order reaches the broker.
- **Two-stage audit persistence.** On `order_submit`, an `OrderSubmitted` intent is durably `fsync`ed to the audit ledger *before* calling the broker adapter, and the final broker outcome (`Filled` / `Rejected`) is persisted after. If Stage 1 persistence fails, the broker is never called; if Stage 3 fails after a broker fill, in-memory state and the idempotency index retain the broker outcome to prevent duplicate submission and return `audit_persist_failed_after_broker_submit`.
- **Idempotent submission.** A retry with the same idempotency key and payload returns the original result instead of creating a second order; concurrent submissions with the same key invoke the broker exactly once.
- **Market-local daily limits.** Daily notional and order-count windows are tracked in each market's local calendar day (`America/New_York` for US, `Asia/Seoul` for KR), preventing UTC-midnight mid-session resets and avoiding mixing USD and KRW notionals.
- **Explicit state machine.** Orders move only along documented transitions.
- **Safe defaults.** Exclusive OS lock (`.ledger.lock` via `std::fs::File::try_lock()`), 1 MiB HTTP body cap, fail-closed startup on non-loopback bind without `TRADING_GUARD_TOKEN`, closed-market orders blocked, and unknown configuration fields rejected.

## Architecture

```mermaid
flowchart LR
    Client[MCP client / agent] -->|POST /mcp JSON-RPC 2.0 1 MiB cap| Server[HTTP server]
    Probe[Health probe] -->|GET /health| Server
    Server -->|RFC 9110 Bearer constant-time| Dispatch[MCP dispatch]
    Dispatch --> Engine[Order engine + .ledger.lock]
    Engine --> Guard[Pre-trade guard<br/>checked arithmetic]
    Guard --> Calendar[US / KR session calendar]
    Engine --> Machine[Order state machine]
    Engine -->|Stage 1 intent + Stage 3 outcome| Ledger[(Audit ledger)]
    Engine -->|Stage 2 execute| Broker[BrokerAdapter]
    Broker --> Paper[PaperBrokerAdapter]
```

## Order state machine

```mermaid
stateDiagram-v2
    [*] --> PendingValidation
    PendingValidation --> Approved: guard allows
    PendingValidation --> Rejected: guard rejects
    Approved --> Submitted: Stage 1 ledger intent persisted
    Submitted --> Filled: broker marketable fill
    Submitted --> Rejected: broker rejects (cash/position)
    Submitted --> Cancelled: order_cancel
    Filled --> [*]
    Rejected --> [*]
    Cancelled --> [*]
```

Any other transition is rejected and leaves the order unchanged.

## Features

| Area | Behavior |
| --- | --- |
| Order limits | `max_order_notional`, `max_daily_notional`, `max_daily_orders` (per-market local calendar day, checked arithmetic with `notional_overflow` / `order_count_overflow`) |
| Symbol lists | `allowed_symbols` (if non-empty, acts as an allowlist) and `blocked_symbols` |
| Kill switch | `PAUSED` blocks new orders; toggled with `guard_pause` and persisted before mutating memory |
| Idempotency | Required key (length capped by `max_idempotency_key_len`, control chars rejected); same key + same payload replays; same key + different payload returns `idempotency_conflict` |
| Sessions | US regular session 09:30–16:00 `America/New_York`; KR regular session 09:00–15:30 `Asia/Seoul` |
| Holidays | US recurring holidays and observed dates; KR built-in weekday closures for 2025–2028 |
| Early close / delayed open | US 13:00 early closes; KR first trading day of the year opens at 10:00; JSON overrides for any date |
| Closed market | Blocked unless `allow_closed_market` is `true` |
| Audit ledger | Borrowed zero-clone `BufWriter` serialization, unique temp-file `fsync` + error cleanup, atomic rename, directory `fsync`, `spawn_blocking` I/O, `.ledger.lock`, mode `0600`/`0700` |
| Recovery | Restart rebuilds orders, the idempotency index, per-market daily usage, the kill switch and paper cash/positions from the ledger |
| Paper broker | Market orders fill at the reference price; non-marketable limit orders rest as `submitted` and can be cancelled |
| Dry-run execution | `dry_run` simulates fills without changing paper cash or positions |

Daily limits count accepted and in-flight submitted orders (fail-closed). A cancelled working order releases its reservation. Guard rejections and broker rejections do not count.

## Quick start

Requirements: Rust 1.89+ (uses `std::fs::File::try_lock()` with zero extra locking crates).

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

With authentication enabled, add `Authorization: Bearer YOUR_TOKEN_HERE`.

## Configuration

CLI flags:

| Flag | Default | Purpose |
| --- | --- | --- |
| `--bind` | `127.0.0.1:8788` | Listen address (`TRADING_GUARD_BIND`; non-loopback requires `TRADING_GUARD_TOKEN`) |
| `--data-dir` | `./data` | Ledger directory (`TRADING_GUARD_DATA_DIR`) |
| `--config` | `<data-dir>/config.json` if present | JSON configuration (`TRADING_GUARD_CONFIG`) |
| `--calendar` | `calendar_override_path` | JSON calendar override file (`TRADING_GUARD_CALENDAR`) |
| `--paper-dry-run` | off | Simulate without changing paper cash or positions |
| `--dry-run` | off | Check configuration and exit without serving |
| `--version` | — | Print version |

Environment variables:

| Variable | Purpose |
| --- | --- |
| `TRADING_GUARD_TOKEN` | When set and non-empty, `POST /mcp` requires `Authorization: Bearer` (RFC 9110 case-insensitive scheme, compared as SHA-256 digests in constant time; returns JSON-RPC `-32001` on `401`). `GET /health` stays open. |

Example `config.json`:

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
  "ledger_file": "audit-ledger.json",
  "max_idempotency_key_len": 200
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

Override entries can set `closed`, `open`, `session_open` and `session_close` (`HH:MM`, local market time). Dates are `YYYY-MM-DD`.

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
| `guard_status` | Kill-switch state, limits, and per-market daily usage (`usage_by_market`) |
| `market_session_check` | Session phase for US or KR at a given time |
| `order_validate` | Dry-run guard evaluation; creates no order and reserves no limits |
| `order_submit` | Idempotent guarded paper execution; requires `idempotency_key` |
| `order_cancel` | Cancel a working submitted order by `order_id` or `idempotency_key` |
| `order_history` | Recent orders, newest first |
| `portfolio_snapshot` | Paper cash and positions |
| `guard_pause` | Set or toggle the `PAUSED` kill switch |

Order arguments: `symbol`, `side` (`buy` or `sell`), `quantity`, `order_type` (`market` or `limit`), `limit_price`, `reference_price`, `market` (`US` or `KR`), `idempotency_key`. An optional `at` (RFC 3339) evaluates the order at a specific time, which is useful for tests and replays.

Market orders need a reference price, either on the request or in `reference_prices`. Limit orders estimate notional from the limit price and rest unfilled when the reference price is not marketable.

## Failure modes & verified invariants

| Failure mode / threat | Guaranteed behavior | Verifying test |
| --- | --- | --- |
| Dual-process startup on same `--data-dir` | Second `Engine::open` fails immediately with `ledger_error` (`.ledger.lock`) | `second_engine_open_on_same_dir_fails_due_to_exclusive_lock` |
| 12 concurrent `order_submit` calls with same idempotency key | Broker is called **exactly once**; 11 calls replay the original order | `concurrent_submit_with_same_idempotency_key_invokes_broker_once` |
| 10 concurrent orders racing at daily notional budget | Budget is never exceeded (3 fill, 7 rejected) | `concurrent_submits_at_daily_limit_never_exceed_budget` |
| Stage 1 ledger persistence fails before broker call | Broker receives **0** calls; in-memory state stays empty | `stage1_persist_failure_prevents_broker_call_and_preserves_state` |
| Extreme `Decimal::MAX` notional or `u32::MAX` order count | Zero panics; distinct `notional_overflow` / `order_count_overflow` codes | `overflow_notional_and_order_count_produce_distinct_guard_reasons` |
| US order crosses UTC midnight / concurrent KR order | US daily window stays on `America/New_York` date; KR uses isolated `Asia/Seoul` bucket | `market_local_trading_day_isolates_us_and_kr_usage_and_utc_midnight` |
| Oversized body (> 1 MiB) or case-variant / blank Bearer | `413` on > 1 MiB; `BEARER` accepted; blank token returns JSON-RPC `-32001` | `oversized_body_and_case_insensitive_bearer_with_jsonrpc_401` |
| Corrupt ledger file on restart | Startup fails fast instead of resetting limits | `ledger::tests::corrupt_ledger_is_an_error_not_silently_empty` |

## Security and audit notes

- No real broker, account or credential is used. The runtime is a safety and simulation layer.
- Binding a non-loopback address without `TRADING_GUARD_TOKEN` is refused at startup (fail-closed). Put TLS termination in front of the server on untrusted networks.
- The ledger stores order requests and decisions, not secrets. Files use mode `0600` inside a `0700` directory.
- A corrupt or unsupported ledger stops startup instead of being treated as empty, so limits cannot silently reset.
- Built-in KR holiday dates cover 2025–2028. Outside that range, and for unscheduled closures, supply a calendar override file.
- Cancellation is allowed while the kill switch is paused, so working paper orders can still be withdrawn.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
```

## License

MIT
