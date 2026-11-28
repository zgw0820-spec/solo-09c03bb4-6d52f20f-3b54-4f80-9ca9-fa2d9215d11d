#!/usr/bin/env bash
# End-to-end self-check in the same topology as docker-compose:
#   api (:8080) -> primary simulator (:8201) / replica simulator (:8202)
# all sharing one data directory.
#
# Usage: bash scripts/selfcheck.sh            (starts/stops its own stack)
#        API=http://localhost:8080 bash scripts/selfcheck.sh external
#
# Requires python3 with fastapi/uvicorn/httpx installed (see requirements.txt).
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ "${1:-}" == "external" ]]; then
  PYTHONPATH=".:${PYTHONPATH:-}" python3 scripts/selfcheck.py --api "${API:-http://localhost:8080}" \
    --primary "${PRIMARY:-http://localhost:8201}" --replica "${REPLICA:-http://localhost:8202}"
  exit 0
fi

DATA_ROOT="$(mktemp -d)"
export DATA_ROOT PRIMARY_URL=http://127.0.0.1:18201 REPLICA_URL=http://127.0.0.1:18202
export PRIMARY_TIMEOUT_MS=1000 REPLICA_TIMEOUT_MS=1000
export PYTHONPATH=".:${PYTHONPATH:-}"

NODE_NAME=primary  python3 -m uvicorn app.simulator:app --host 127.0.0.1 --port 18201 --log-level warning &
PID1=$!
NODE_NAME=replica  python3 -m uvicorn app.simulator:app --host 127.0.0.1 --port 18202 --log-level warning &
PID2=$!
python3 -m uvicorn app.api:app --host 127.0.0.1 --port 18080 --log-level warning &
PID3=$!
trap 'kill $PID1 $PID2 $PID3 2>/dev/null || true; wait 2>/dev/null || true' EXIT

python3 - <<'EOF'
import time, httpx
for _ in range(100):
    try:
        if all(httpx.get(f"http://127.0.0.1:{p}/health", timeout=0.2).status_code == 200
               for p in (18080, 18201, 18202)):
            break
    except Exception:
        pass
    time.sleep(0.05)
else:
    raise SystemExit("services did not start")
EOF

python3 scripts/selfcheck.py --api http://127.0.0.1:18080 \
  --primary http://127.0.0.1:18201 --replica http://127.0.0.1:18202
