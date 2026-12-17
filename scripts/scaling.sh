#!/usr/bin/env bash
# Measures how insert and find throughput scale with the number of clusters
# behind shardshim.
#
# For N = 1..(number of endpoints) it starts shardshim in front of the first
# N clusters, then runs an insert workload followed by a point-find workload
# (over the keys just inserted) with shimbench. As a baseline it also runs
# both workloads directly against the first cluster without the shim.
#
# Usage:
#   export MONGO_3S_USERNAME=... MONGO_3S_PASSWORD=...
#   export SHARDSHIM_BENCH_ENDPOINTS="mongodb://c1:27017/?replicaSet=rs0&retryWrites=false,mongodb://c2:27017/..."
#   scripts/scaling.sh [results-dir]
#
# Tunables (environment): DURATION (default 60s), WORKERS (128), BATCH (100),
# DOCSIZE (1000), FIND_WORKERS (128).
set -euo pipefail

cd "$(dirname "$0")/.."
: "${SHARDSHIM_BENCH_ENDPOINTS:?set SHARDSHIM_BENCH_ENDPOINTS to a comma-separated list of cluster URIs}"
DURATION=${DURATION:-60s}
WORKERS=${WORKERS:-128}
FIND_WORKERS=${FIND_WORKERS:-128}
BATCH=${BATCH:-100}
DOCSIZE=${DOCSIZE:-1000}
OUT=${1:-bench-results/$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$OUT" bin

go build -o bin/ ./cmd/...

IFS=',' read -r -a ENDPOINTS <<<"$SHARDSHIM_BENCH_ENDPOINTS"
ALL=$SHARDSHIM_BENCH_ENDPOINTS
BENCH=(./bin/shimbench -workers "$WORKERS" -batch "$BATCH" -docsize "$DOCSIZE" -duration "$DURATION" -json)

nextkey() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["nextKey"])' "$1"; }

echo "== baseline: direct to cluster 1 (no shim)"
"${BENCH[@]}" -uri "${ENDPOINTS[0]}" -auth -op insert -drop "$ALL" -index -label "direct-1" >"$OUT/direct-insert.json"
keys=$(nextkey "$OUT/direct-insert.json")
./bin/shimbench -uri "${ENDPOINTS[0]}" -auth -op find -workers "$FIND_WORKERS" -duration "$DURATION" -json \
  -keyspace "$keys" -label "direct-1" >"$OUT/direct-find.json"

for n in $(seq 1 "${#ENDPOINTS[@]}"); do
  echo "== shardshim with $n cluster(s)"
  port=$((27100 + n))
  python3 - "$n" "$port" "$OUT/shardshim-$n.json" "${ENDPOINTS[@]}" <<'EOF'
import json, sys
n, port, path, eps = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4:]
json.dump({
    "clusterEndpoints": [{"shardName": f"shard{i + 1}", "shardUri": uri} for i, uri in enumerate(eps[:n])],
    "minConnections": 0,
    "maxConnections": 100,
    "sharded-collections": [{"collectionNamespace": "shimbench.users", "shardKey": "userId"}],
    "listen": f"127.0.0.1:{port}",
    "verifyTopology": False,  # the same clusters are reused with different shard counts
    "logLevel": "warn",
}, open(path, "w"), indent=2)
EOF
  ./bin/shardshim -config "$OUT/shardshim-$n.json" 2>"$OUT/shardshim-$n.log" &
  shim=$!
  for _ in $(seq 100); do (echo >/dev/tcp/127.0.0.1/$port) 2>/dev/null && break; sleep 0.1; done
  "${BENCH[@]}" -uri "mongodb://127.0.0.1:$port" -op insert -drop "$ALL" -index -label "shim-$n" >"$OUT/shim-$n-insert.json"
  keys=$(nextkey "$OUT/shim-$n-insert.json")
  ./bin/shimbench -uri "mongodb://127.0.0.1:$port" -op find -workers "$FIND_WORKERS" -duration "$DURATION" -json \
    -keyspace "$keys" -label "shim-$n" >"$OUT/shim-$n-find.json"
  kill "$shim"
  wait "$shim" || true
done

python3 - "$OUT" <<'EOF'
import glob, json, os, sys
out = sys.argv[1]
def load(name):
    return json.load(open(os.path.join(out, name)))
rows = [("direct, 1 cluster", load("direct-insert.json"), load("direct-find.json"))]
n = 1
while os.path.exists(os.path.join(out, f"shim-{n}-insert.json")):
    rows.append((f"shardshim, {n} cluster(s)", load(f"shim-{n}-insert.json"), load(f"shim-{n}-find.json")))
    n += 1
base_i, base_f = rows[1][1]["docsPerSec"], rows[1][2]["opsPerSec"]
lines = ["| Setup | Insert docs/s | Insert scaling | Insert p50 / p99 ms | Find ops/s | Find scaling | Find p50 / p99 ms | Errors |",
         "|---|---:|---:|---:|---:|---:|---:|---:|"]
for name, i, f in rows:
    lines.append(f"| {name} | {i['docsPerSec']:,.0f} | {i['docsPerSec']/base_i:.2f}x | {i['p50ms']:.1f} / {i['p99ms']:.1f} | "
                 f"{f['opsPerSec']:,.0f} | {f['opsPerSec']/base_f:.2f}x | {f['p50ms']:.2f} / {f['p99ms']:.2f} | {i['errors']+f['errors']} |")
table = "\n".join(lines)
open(os.path.join(out, "summary.md"), "w").write(table + "\n")
print(table)
EOF
