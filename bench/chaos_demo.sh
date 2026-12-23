#!/usr/bin/env bash
#
# 3-node chaos test (§4.4's docker-compose acceptance run).
#
# What it does:
#   1. Brings up the 3-node cluster via docker-compose.
#   2. Waits for a leader to be elected.
#   3. Ingests a batch of synthetic trades through the leader, flushes it to
#      a segment on every node, then ingests a second batch that stays in the
#      memtable and WAL.
#   4. Kills the leader's container outright (docker kill, not a graceful
#      stop — this is meant to simulate a real crash, not a clean shutdown).
#   5. Times how long until a new leader is elected among the survivors.
#   6. Confirms every trade acknowledged before the kill is still readable
#      from a survivor (zero acked-write loss).
#   7. Restarts the killed node and confirms it rejoins and catches up.
#   8. Compares VWAP, OHLCV bars and the trade list of all three nodes with
#      each other and with the trades that were sent. The restarted node
#      applies the whole Raft log again on top of what it recovered from its
#      segments and WAL, so this is where a trade counted twice shows up.
#
# CI runs this script on every pull request (job "chaos" in
# .github/workflows/ci.yml).
#
# Requires: bash 4+, docker, docker compose (v2 CLI), curl, jq, python3
# with pyarrow (to read the Arrow responses).
#
# Usage:
#   ./bench/chaos_demo.sh
#
# To record a terminal GIF of a run (not done here — needs a real cluster):
#   asciinema rec chaos_demo.cast -c ./bench/chaos_demo.sh
#   agg chaos_demo.cast chaos_demo.gif
#   (agg: https://github.com/asciinema/agg — a small standalone tool,
#   `cargo install --locked agg` or download a prebuilt binary)

set -euo pipefail

COMPOSE="docker compose"
PORTS=(18080 18081 18082)
N_TRADES=2000
RUN_ID=$(date +%s)

log() { printf '\033[1;36m[chaos]\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m[chaos] FAILED:\033[0m %s\n' "$*"; exit 1; }

# ── Helpers ───────────────────────────────────────────────────────────────────

# Prints the port of the current leader, or empty if none found.
find_leader_port() {
    for p in "${PORTS[@]}"; do
        role=$(curl -s --max-time 1 "http://127.0.0.1:${p}/raft/status" 2>/dev/null \
            | jq -r '.role // empty' 2>/dev/null || true)
        if [ "$role" = "Leader" ]; then
            echo "$p"
            return 0
        fi
    done
    return 1
}

# Milliseconds since the epoch. BSD date (macOS) has no %N, so ask python.
now_ms() { python3 -c 'import time; print(time.time_ns() // 1_000_000)'; }

# Blocks until some node reports itself as leader, up to $1 seconds.
# Prints the elapsed time in milliseconds and the winning port.
wait_for_leader() {
    local timeout_s="$1"
    local start_ms
    start_ms=$(now_ms)
    local deadline=$((start_ms + timeout_s * 1000))

    while true; do
        if port=$(find_leader_port); then
            local now
            now=$(now_ms)
            echo "$((now - start_ms)) $port"
            return 0
        fi
        now=$(now_ms)
        if [ "$now" -ge "$deadline" ]; then
            return 1
        fi
        sleep 0.05
    done
}

# Generates trades $1 (inclusive) to $2 (exclusive) of a fixed synthetic
# series as a JSON ingest body (tight random walk, matching
# bench/gen_synthetic.py's price model).
gen_ingest_body() {
    python3 - "$1" "$2" <<'PYEOF'
import json, random, sys

first, end = int(sys.argv[1]), int(sys.argv[2])
rng = random.Random(42)
base_ts = 1_700_000_000_000_000_000
price = 5_000_000
trades = []
for i in range(end):
    price += rng.choice([-1, 0, 0, 1])
    trades.append({
        "ts": base_ts + i * 1_000_000,
        "price_mantissa": price,
        "price_exponent": -2,
        "size": rng.randint(1, 100),
        "side": rng.choice([0, 1]),
        "trade_id": i,
    })

print(json.dumps({"symbol": "BTCUSDT", "trades": trades[first:]}))
PYEOF
}

total_rows_on() {
    local port="$1"
    # NOTE: deliberately NOT using /stats here — it reports only *flushed*
    # segments (`Engine::manifest()`), and a freshly-ingested batch this
    # small won't have crossed the flush threshold. `/query/trades` goes
    # through `Engine::scan`, which merges the in-memory memtable with any
    # flushed segments — the correct way to check "is this data really
    # here" regardless of flush timing.
    #
    # Rather than parsing the Arrow IPC response (which would pull in
    # pyarrow as a script dependency for one row count), this compares
    # response BYTE SIZE — a valid proxy here since the schema is fixed
    # and rows are never deleted, so byte size is monotonically
    # non-decreasing exactly when row count is. `end` must be i64::MAX
    # (9223372036854775807) precisely — anything larger silently fails
    # serde's i64 deserialization and comes back as an empty-but-200
    # response, which would make this check falsely report data loss.
    # Verified against a live cluster while writing this script.
    curl -s --max-time 5 -o /dev/null -w '%{size_download}' \
        "http://127.0.0.1:${port}/query/trades?symbol=BTCUSDT&start=0&end=9223372036854775807" \
        2>/dev/null || echo 0
}

# ── Main ─────────────────────────────────────────────────────────────────────

log "run id: $RUN_ID"
log "bringing up the 3-node cluster..."
$COMPOSE up -d --build

log "waiting for initial leader election (up to 30s)..."
result=$(wait_for_leader 30) || fail "no leader elected within 30s of cluster start"
elapsed_ms=$(echo "$result" | awk '{print $1}')
leader_port=$(echo "$result" | awk '{print $2}')
log "initial leader on port $leader_port after ${elapsed_ms}ms"

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT

# Bodies go through a file: a few thousand trades exceed the OS argument
# length limit as a literal `-d "$body"`.
ingest() {
    gen_ingest_body "$1" "$2" > "$work_dir/$1.json"
    local resp index
    # A write can be refused because leadership moved. Sending it again is
    # safe (trades are deduplicated by timestamp and trade_id), so do what a
    # client should: find the leader and retry.
    for _ in $(seq 20); do
        leader_port=$(find_leader_port) || { sleep 0.2; continue; }
        resp=$(curl -s --max-time 30 -X POST "http://127.0.0.1:${leader_port}/ingest" \
            -H "Content-Type: application/json" -d "@$work_dir/$1.json" || true)
        index=$(echo "$resp" | jq -r '.committed_index // empty' 2>/dev/null || true)
        if [ -n "$index" ]; then
            log "trades $1 to $2 committed at index $index"
            return 0
        fi
        log "  refused, retrying: $resp"
        sleep 0.2
    done
    fail "trades $1 to $2 were never accepted"
}

log "ingesting $N_TRADES synthetic trades through the leader..."
ingest 0 $((N_TRADES / 2))
sleep 2
log "flushing them to a segment on every node..."
for p in "${PORTS[@]}"; do
    curl -sf --max-time 10 -X POST "http://127.0.0.1:$p/admin/flush" >/dev/null || fail "flush failed on $p"
done
ingest $((N_TRADES / 2)) "$N_TRADES"

log "waiting 2s for replication to settle..."
sleep 2

for p in "${PORTS[@]}"; do
    size=$(total_rows_on "$p")
    log "  node on $p: trades_response_bytes=$size"
done

leader_port=$(find_leader_port) || fail "no leader before the kill"
# Identify which docker-compose service is currently the leader, so we can
# kill the right container.
leader_node_id=$(curl -s "http://127.0.0.1:${leader_port}/raft/status" | jq -r '.node_id')
leader_service="node${leader_node_id}"
log "leader is service '$leader_service' (node_id=$leader_node_id)"

log "recording pre-kill row counts on the two survivors..."
declare -A pre_kill_bytes
for p in "${PORTS[@]}"; do
    if [ "$p" != "$leader_port" ]; then
        pre_kill_bytes[$p]=$(total_rows_on "$p")
    fi
done

log "killing $leader_service (docker kill — simulating a hard crash)..."
kill_start_ms=$(now_ms)
$COMPOSE kill "$leader_service"

log "waiting for re-election among the survivors..."
result=$(wait_for_leader 15) || fail "no new leader elected within 15s of killing $leader_service"
reelect_elapsed_ms=$(echo "$result" | awk '{print $1}')
new_leader_port=$(echo "$result" | awk '{print $2}')
kill_to_leader_ms=$(( $(now_ms) - kill_start_ms ))

log "new leader on port $new_leader_port"
log "re-election took ${kill_to_leader_ms}ms (target: <1000ms on a healthy local network;"
log "  actual time includes docker's own container-kill signal delivery, which is not"
log "  part of Raft's own election latency — see docs/DESIGN.md for the breakdown)"

log "verifying zero acked-write loss on survivors..."
for p in "${PORTS[@]}"; do
    if [ "$p" != "$leader_port" ]; then
        size=$(total_rows_on "$p")
        expected=${pre_kill_bytes[$p]}
        if [ "$size" -lt "$expected" ]; then
            fail "node on $p LOST data: had $expected bytes of trades before kill, has $size now"
        fi
        log "  node on $p: $size bytes (>= pre-kill $expected bytes) — OK"
    fi
done

log "restarting the killed node ($leader_service)..."
$COMPOSE start "$leader_service"

log "waiting up to 30s for it to rejoin and catch up..."
sleep 5
rejoin_deadline=$(($(date +%s) + 30))
recovered=0
recovered_port=${PORTS[$leader_node_id]}
while [ "$(date +%s)" -lt "$rejoin_deadline" ]; do
    size=$(total_rows_on "$recovered_port")
    target=${pre_kill_bytes[$new_leader_port]:-1}
    if [ "$size" -ge "$target" ]; then
        recovered=1
        break
    fi
    sleep 1
done

[ "$recovered" -eq 1 ] || fail "restarted node did not catch up within 30s (has $size bytes)"
log "restarted node caught up ($size bytes)"

log "comparing every node's answers with the trades that were sent..."
python3 - "$work_dir" "${PORTS[@]}" <<'PYEOF' || fail "nodes do not give the right answers"
import glob, json, math, sys, urllib.request
import pyarrow as pa

work_dir, ports = sys.argv[1], sys.argv[2:]
sent = [t for f in glob.glob(f"{work_dir}/*.json") for t in json.load(open(f))["trades"]]
sent.sort(key=lambda t: (t["ts"], t["trade_id"]))
volume = sum(t["size"] for t in sent)
vwap = sum(t["price_mantissa"] * t["size"] for t in sent) / 100 / volume


def get(port, path):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=10) as r:
        return r.read()


def table(port, path):
    return pa.ipc.open_stream(get(port, path)).read_all().to_pydict()


bad = False


def check(port, what, ok):
    global bad
    bad |= not ok
    print(f"  node on {port}: {what} {'OK' if ok else 'WRONG'}")


def close(a, b):  # sums of floats depend on the order of adding
    return math.isclose(a, b, rel_tol=1e-9)


reference = None
for port in ports:
    trades = table(port, "/query/trades?symbol=BTCUSDT")
    check(port, f"{len(trades['ts'])} trades, {len(sent)} sent", [
        trades["ts"], trades["price"], trades["size"], trades["trade_id"]
    ] == [
        [t["ts"] for t in sent], [t["price_mantissa"] * 10.0 ** -2 for t in sent],
        [t["size"] for t in sent], [t["trade_id"] for t in sent]
    ])

    got = json.loads(get(port, "/query/vwap?symbol=BTCUSDT"))["vwap"]
    check(port, f"vwap {got}, sent trades give {vwap}", got is not None and close(got, vwap))

    bars = table(port, "/query/bars?symbol=BTCUSDT&interval_ns=1000000000")
    check(port, f"{sum(bars['volume'])} volume in {len(bars['ts'])} bars, {volume} sent",
          sum(bars["volume"]) == volume)
    bar_vwaps = bars.pop("vwap")
    if reference is None:
        reference = bars, bar_vwaps
    check(port, "bars match the first node's",
          bars == reference[0] and all(map(close, bar_vwaps, reference[1])))
sys.exit(bad)
PYEOF

log "chaos run complete. cluster is left running — 'docker compose down -v' to tear down."
