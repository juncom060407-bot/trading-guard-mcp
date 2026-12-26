# trading-guard-mcp

A generic Rust MCP runtime (`#![forbid(unsafe_code)]`) that lets AI agents and automation clients validate and paper-execute orders behind pre-trade safety guards, two-stage audit persistence, and per-market session calendars.

It contains **no trading strategy logic**, no signals, and no connector to any real brokerage. Every execution goes to an in-memory paper broker.

## Quick start

Run the paper demo from the repository root with Rust 1.89+, Bash and Python 3.

```bash
./scripts/demo.sh
```

The script builds the release binary and starts it on an ephemeral loopback port. It initializes MCP, submits a paper order, checks that a retry returns the same order, and verifies a notional-limit rejection. It then restarts the server and checks cash and positions against the same temporary ledger. The script removes the temporary directory on exit.

The demo freezes the server clock at 11:00 New York time on a regular trading day with `--sim-time 2026-06-02T15:00:00Z`. It works on weekends and holidays. If the sandbox denies loopback binding with `EPERM`, the script runs the same sequence through the in-process HTTP router and reopens the engine from disk.

To run the service with the real UTC clock after the build, use a dedicated data directory.

```bash
./target/release/trading-guard-mcp --dry-run --data-dir ./data
./target/release/trading-guard-mcp --bind 127.0.0.1:8788 --data-dir ./data
```

## Design principles

- **Guards before execution.** Notional limits, per-market daily limits, symbol lists, the kill switch and the session calendar are evaluated with checked arithmetic before an order reaches the broker.
- **Two audit writes.** The engine saves an intent before calling the paper adapter, then saves its working, filled or rejected outcome. An admitted write retains both the engine mutex and the directory lock even if the HTTP client disconnects.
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
| Kill switch | `PAUSED` blocks new orders; set explicitly with `guard_pause` |
| Idempotency | Required key (length capped by `max_idempotency_key_len`, control chars rejected); same key + same payload replays; same key + different payload returns `idempotency_conflict` |
| Sessions | US regular session 09:30–16:00 `America/New_York`; KR regular session 09:00–15:30 `Asia/Seoul` |
| Holidays | US recurring holidays and observed dates; KR built-in weekday closures for 2025–2028 |
| Early close / delayed open | US 13:00 early closes; KR first trading day of the year opens at 10:00; JSON overrides for any date |
| Closed market | Blocked unless `allow_closed_market` is `true` |
| Audit ledger | Full JSON snapshot via `BufWriter`, unique temp-file `fsync` + error cleanup, atomic rename, directory `fsync`, `spawn_blocking` I/O, `.ledger.lock`, mode `0600`/`0700` |
| Recovery | Restart rebuilds orders, the idempotency index, per-market daily usage, the kill switch and paper cash/positions in ledger sequence order |
| Paper broker | Market orders fill at the reference price; non-marketable limit orders rest as `submitted` and can be cancelled |
| Dry-run execution | `dry_run` simulates fills without changing paper cash or positions |

Daily limits count accepted and in-flight submitted orders (fail-closed). A cancelled working order releases its reservation. Guard rejections and broker rejections do not count.

## Configuration

CLI flags:

| Flag | Default | Purpose |
| --- | --- | --- |
| `--bind` | `127.0.0.1:8788` | Listen address (`TRADING_GUARD_BIND`; non-loopback requires `TRADING_GUARD_TOKEN`) |
| `--data-dir` | `./data` | Ledger directory (`TRADING_GUARD_DATA_DIR`) |
| `--config` | `<data-dir>/config.json` if present | JSON configuration (`TRADING_GUARD_CONFIG`) |
| `--calendar` | `calendar_override_path` | JSON calendar override file (`TRADING_GUARD_CALENDAR`) |
| `--sim-time <RFC3339>` | off | Freeze server time for an isolated simulation |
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
  "allowed_origins": [],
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

## MCP over HTTP

Send one JSON-RPC 2.0 message per `POST /mcp`. The only supported protocol version is **2025-06-18**. Start with these two requests.

```bash
curl -sS http://127.0.0.1:8788/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"demo","version":"1"}}}'

curl -i http://127.0.0.1:8788/mcp \
  -H 'Content-Type: application/json' \
  -H 'MCP-Protocol-Version: 2025-06-18' \
  -d '{"jsonrpc":"2.0","method":"notifications/initialized"}'
```

- `Content-Type` must be `application/json` (415 otherwise). An optional `MCP-Protocol-Version` header must match the supported version (400 otherwise).
- An optional `Origin` must be an HTTP(S) loopback origin or an exact entry in `allowed_origins` (403 otherwise).
- Request IDs must be strings or integers. Batches, null IDs and invalid ID types return `-32600`. Invalid initialization parameters return `-32602`.
- Notifications omit the ID and receive HTTP 202 with a zero-byte body. The transport is stateless.

## MCP client configuration

```json
{
  "mcpServers": {
    "trading-guard": {
      "url": "http://127.0.0.1:8788/mcp"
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
| `guard_pause` | Set `paused` to `true` or `false`, with an optional `reason`. Missing flags and unknown fields are rejected |

Order arguments: `symbol`, `side` (`buy` or `sell`), `quantity`, `order_type` (`market` or `limit`), `limit_price`, `reference_price`, `market` (`US` or `KR`), `idempotency_key`. `order_submit` samples the server clock under the order lock for session checks, trading-day limits and timestamps. Legacy client `at` values are ignored on submission. Use `at` on `order_validate`, `market_session_check` or `guard_status` to inspect a specific instant.

Market orders require a reference price on the request or in `reference_prices`. Marketable limits use the reference price for both risk checks and fills, including sells above their limit. A non-marketable limit reserves its limit value while working. Without a reference, a limit fills at its limit price.

## Persistence and recovery

Stage 1 records `order_intent`. If the write fails, the engine skips the broker call. Stage 2 asks the paper adapter to execute. Stage 3 records `order_working`, `order_filled` or `order_rejected`.

- A Stage 3 failure before rename returns `audit_persist_failed_after_broker_submit`. The engine pauses and keeps the outcome and idempotency key in memory. A subsequent successful snapshot includes both the outcome and pause.
- If the directory sync fails after rename, the engine applies the renamed snapshot, pauses and returns `durability_uncertain`. The pause takes effect immediately in memory. Its persistence requires a later successful write.

On restart the engine replays fills by `seq` and stops if a fill cannot be applied. Only confirmed working orders can be cancelled. An intent without an outcome, including a legacy `order_submitted` without a later outcome, recovers as `uncertain`. Its key and daily reservation remain in place. The engine blocks resumption until the ledger is reconciled offline. It never infers a fill from an intent.

## Failure modes & verified invariants

| Failure mode / threat | Guaranteed behavior | Verifying test |
| --- | --- | --- |
| Dual-process startup on same `--data-dir` | Second `Engine::open` fails immediately with `ledger_error` (`.ledger.lock`) | `second_engine_open_on_same_dir_fails_due_to_exclusive_lock` |
| 12 concurrent `order_submit` calls with same idempotency key | Broker is called **exactly once**; 11 calls replay the original order | `concurrent_submit_with_same_idempotency_key_invokes_broker_once` |
| 10 concurrent orders racing at daily notional budget | Budget is never exceeded (3 fill, 7 rejected) | `concurrent_submits_at_daily_limit_never_exceed_budget` |
| Stage 1 fails before rename | Broker receives **0** calls; in-memory state stays empty | `stage1_persist_failure_prevents_broker_call_and_preserves_state` |
| Request cancelled during save | Both locks remain held through the final write | `cancelled_request_keeps_both_locks_until_outcome_is_saved` |
| Stage 3 fails before rename | Preserve the fill in memory and pause | `stage3_failure_retains_fill_and_recovers_unresolved_intent_safely` |
| Directory sync fails after rename | Preserve the committed fill and report uncertain durability | `stage3_sync_failure_keeps_the_committed_fill` |
| Extreme `Decimal::MAX` notional or `u32::MAX` order count | Zero panics; distinct `notional_overflow` / `order_count_overflow` codes | `overflow_notional_and_order_count_produce_distinct_guard_reasons` |
| US order crosses UTC midnight / concurrent KR order | US daily window stays on `America/New_York` date; KR uses isolated `Asia/Seoul` bucket | `market_local_trading_day_isolates_us_and_kr_usage_and_utc_midnight` |
| Oversized body (> 1 MiB) or case-variant / blank Bearer | `413` on > 1 MiB; `BEARER` accepted; blank token returns JSON-RPC `-32001` | `oversized_body_and_case_insensitive_bearer_with_jsonrpc_401` |
| Corrupt ledger file on restart | Startup fails fast instead of resetting limits | `ledger::tests::corrupt_ledger_is_an_error_not_silently_empty` |

## Security and audit notes

- No real broker, account or credential is used. The runtime is a safety and simulation layer.
- Binding a non-loopback address without `TRADING_GUARD_TOKEN` is refused at startup (fail-closed). Put TLS termination in front of the server on untrusted networks.
- The ledger stores order requests and decisions, not secrets. Files use mode `0600` inside a `0700` directory.
- Only a missing ledger starts fresh. Empty, whitespace-only, malformed and unsupported ledgers stop startup. The lock and configuration file names are reserved.
- Built-in KR holiday dates cover 2025–2028. Outside that range, and for unscheduled closures, supply a calendar override file.
- Cancellation is allowed while the kill switch is paused, so working paper orders can still be withdrawn.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
./scripts/demo.sh
```

## License

MIT
