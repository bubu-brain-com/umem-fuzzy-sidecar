#!/usr/bin/env bash
# Readiness test for an existing local instance, independent of corpus vocabulary.
set -euo pipefail
base="${SIDECAR_URL:-http://127.0.0.1:28792}"
curl -fsS --max-time 10 "$base/health" | python3 -c 'import json,sys; h=json.load(sys.stdin);sys.exit(0 if h["indexReady"] and h["status"]=="ok" else 1)'
curl -fsS --max-time 10 "$base/stats" | python3 -c 'import json,sys;sys.exit(0 if json.load(sys.stdin)["docs"]>=0 else 1)'
curl -fsS --max-time 10 "$base/fuzzy?q=sample&k=1" | python3 -c 'import json,sys; d=json.load(sys.stdin);sys.exit(0 if d["k"]==1 and isinstance(d["results"],list) else 1)'
echo "PASS health, index stats and query response"
