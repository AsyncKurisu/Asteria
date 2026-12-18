#!/usr/bin/env bash
set -euo pipefail

api="${ASTERIA_DEMO_URL:-http://127.0.0.1:8081}/api/v1"
request() { curl -fsS --max-time 10 -H 'Content-Type: application/json' "$@"; }
field() { python3 -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }

# HTTP 就绪后，示例 Broker 可能仍在恢复分桶。
python3 - "$api" <<'PY'
import json, sys, time, urllib.request
def get(path):
    with urllib.request.urlopen(sys.argv[1] + path, timeout=5) as response:
        return json.load(response)
deadline = time.monotonic() + 150
while time.monotonic() < deadline:
    owners = {b["instanceId"] for b in get("/brokers") if b["id"] == "demo" and b["status"] == "ONLINE"}
    buckets = get("/buckets")
    if len(buckets) == 64 and all(b["state"] == "ACTIVE" and b["ownerBrokerId"] == "demo"
                                  and b.get("ownerInstanceId") in owners for b in buckets):
        break
    time.sleep(1)
else:
    sys.exit("分桶尚未就绪，请检查 /brokers 和 /buckets")
PY

id=$(request -d '{"name":"demo-echo"}' "$api/triggers" | field id)
trigger="$api/triggers/$id"
request -X PUT "$trigger/draft" -d '{"applicationName":"asteria-demo","executorName":"echo","parameters":{"message":"hello"}}' >/dev/null
request -X POST "$trigger/publish" >/dev/null
request -X POST "$trigger/enable" >/dev/null
key=$(python3 -c 'import uuid; print(uuid.uuid4())')
echo "Trigger $id   Idempotency-Key $key" >&2
run=$(request -X POST -H "Idempotency-Key: $key" "$trigger/fire" | field id)
echo "Run $api/runs/$run" >&2
for _ in {1..30}; do
    result=$(request "$api/runs/$run")
    if [[ $(field finishedTime <<<"$result") != None ]]; then
        python3 -m json.tool <<<"$result"
        [[ $(field status <<<"$result") == SUCCESS ]]
        exit
    fi
    sleep 1
done
echo "仍未完成，请用上面的 Run 地址继续查询。" >&2
exit 1
