#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:$PATH"
cargo build --release --quiet
binary="${CARGO_TARGET_DIR:-target}/release/trading-guard-mcp"
work=$(mktemp -d)
pid=
stop_server() {
    if [[ -n "$pid" ]]; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" || true
        pid=
    fi
}
cleanup() {
    stop_server
    rm -rf -- "$work"
}
trap cleanup EXIT

# Isolate the loopback demo from any existing runtime configuration.
unset TRADING_GUARD_CONFIG TRADING_GUARD_CALENDAR TRADING_GUARD_TOKEN
for phase in submit recover; do
    : > "$work/$phase.log"
    "$binary" --data-dir "$work/data" --bind 127.0.0.1:0 \
        --sim-time 2026-06-02T15:00:00Z 2>"$work/$phase.log" &
    pid=$!
    port=
    for ((i=0; i<100; i++)); do
        port=$(sed -nE 's/.*listening on http:\/\/127[.]0[.]0[.]1:([0-9]+).*/\1/p' "$work/$phase.log")
        [[ -n "$port" ]] && break
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.05
    done
    if [[ -z "$port" ]]; then
        if [[ "$phase" == submit ]] && grep -q 'cannot bind HTTP listener: Operation not permitted' "$work/$phase.log"; then
            stop_server
            echo "Loopback bind denied. Running the MCP demo through the in-process HTTP router."
            TMPDIR="$work" cargo test --quiet --test integration mcp_json_rpc_flow -- --exact --nocapture
            exit 0
        fi
        cat "$work/$phase.log" >&2
        exit 1
    fi

    python3 -I - "$port" "$phase" <<'PY'
import http.client
import itertools
import json
import sys

conn = http.client.HTTPConnection("127.0.0.1", int(sys.argv[1]), timeout=5)
version = "2025-06-18"
headers = {"Content-Type": "application/json"}
ids = itertools.count(1)

def rpc(method, params, notify=False):
    message = dict(jsonrpc="2.0", method=method, params=params)
    if not notify:
        message["id"] = next(ids)
    conn.request("POST", "/mcp", json.dumps(message), headers)
    response = conn.getresponse()
    body = response.read()
    if notify:
        assert response.status == 202 and body == b""
        return
    assert response.status == 200
    result = json.loads(body)
    assert result["id"] == message["id"]
    return result["result"]

def tool(name, **args):
    result = rpc("tools/call", dict(name=name, arguments=args))
    assert not result["isError"]
    return result["structuredContent"]

init = rpc("initialize", dict(protocolVersion=version, capabilities={},
                              clientInfo=dict(name="demo", version="1")))
assert init["protocolVersion"] == version
headers["MCP-Protocol-Version"] = version
rpc("notifications/initialized", {}, notify=True)
print("MCP 2025-06-18 initialized (202, 0 bytes)")

if sys.argv[2] == "submit":
    order = dict(idempotency_key="demo-fill", symbol="ABC", side="buy",
                 quantity="2", reference_price="25")
    first = tool("order_submit", **order)
    assert first["order"]["status"] == "filled" and not first["replayed"]
    print("Paper fill OK (2 ABC at 25)")
    retry = tool("order_submit", **order)
    assert retry["replayed"] and retry["order"] == first["order"]
    print("Idempotent retry OK (same order)")
    order.update(idempotency_key="demo-limit", quantity="401")
    rejected = tool("order_submit", **order)["order"]
    assert rejected["status"] == "rejected"
    assert rejected["reasons"][0]["code"] == "max_order_notional_exceeded"
    print("Limit rejection OK (max_order_notional_exceeded)")

portfolio = tool("portfolio_snapshot")
assert portfolio["cash"] == "99950"
assert portfolio["positions"] == [dict(symbol="ABC", quantity="2", average_price="25")]
conn.close()
if sys.argv[2] == "recover":
    print("Restart recovery OK (cash 99950, 2 ABC)")
PY
    stop_server
done
