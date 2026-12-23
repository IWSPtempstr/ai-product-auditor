#!/usr/bin/env bash
# Public standalone full-stack smoke. Uses an isolated Compose project and
# isolated volumes; only this project is removed with `down -v`.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
TMP="$(mktemp -d)"
PROJECT="auditor-public-smoke-$$"

free_port() {
    python3 - <<'PY'
import socket
s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()
PY
}
API_PORT="$(free_port)"
API2_PORT="$(free_port)"
RABBIT_PORT="$(free_port)"
MINIO_PORT="$(free_port)"
PG_PASS="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
MQ_PASS="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
REDIS_PASS="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
MINIO_PASS="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
ADMIN_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"

cat > "$TMP/smoke.env" <<ENV
POSTGRES_USER=auditor
POSTGRES_PASSWORD=$PG_PASS
POSTGRES_DB=auditor
RABBITMQ_USER=auditor
RABBITMQ_PASSWORD=$MQ_PASS
REDIS_PASSWORD=$REDIS_PASS
MINIO_ROOT_USER=smoke_minio
MINIO_ROOT_PASSWORD=$MINIO_PASS
AUDIT_MINIO_BUCKET=auditor-materials
AUDIT_ADMIN_TOKEN=$ADMIN_TOKEN
AUDIT_ALLOW_INSECURE_ADMIN=false
AUDIT_ENGINE_BACKEND=standalone
AUDIT_MODE=standalone
AUDIT_ARTIFACTS_DIR=/app/local-runs/standalone-engine
AUDIT_API_BIND=127.0.0.1
AUDIT_API_PORT=$API_PORT
AUDIT_API_REPLICAS=1
AUDIT_WORKER_REPLICAS=2
AUDIT_RELAY_REPLICAS=1
AUDIT_WORKER_MIN_READY=1
AUDIT_JOB_LEASE_SECONDS=20
AUDIT_MQ_MAX_RETRIES=3
AUDIT_MQ_PREFETCH=1
AUDIT_OUTBOX_POLL_INTERVAL_MS=100
AUDIT_OUTBOX_LEASE_SECONDS=10
AUDIT_RABBITMQ_MANAGEMENT_PORT=$RABBIT_PORT
AUDIT_MINIO_CONSOLE_PORT=$MINIO_PORT
AUDIT_API2_PORT=$API2_PORT
ENV
chmod 0600 "$TMP/smoke.env"

cat > "$TMP/override.yml" <<YAML
services:
  minio:
    image: bitnamilegacy/minio:latest
    entrypoint: ["/opt/bitnami/minio/bin/minio"]
    command: ["server", "/data", "--console-address", ":9001"]
    user: "0:0"
YAML

compose() {
    docker compose --env-file "$TMP/smoke.env" -f docker-compose.prod.yml \
        -f "$TMP/override.yml" -p "$PROJECT" "$@"
}
cleanup() {
    compose down -v --remove-orphans >/dev/null 2>&1 || true
    rm -rf "$TMP"
}
trap cleanup EXIT

echo "== building and starting public standalone distributed topology =="
compose up -d --build

BOOT="$(compose ps -aq bootstrap-release)"
for _ in $(seq 1 120); do
    state="$(docker inspect -f '{{.State.Status}}' "$BOOT" 2>/dev/null || true)"
    if [ "$state" = "exited" ]; then
        code="$(docker inspect -f '{{.State.ExitCode}}' "$BOOT")"
        if [ "$code" != "0" ]; then
            compose logs --no-color bootstrap-release >&2 || true
            exit 1
        fi
        break
    fi
    sleep 1
done
state="$(docker inspect -f '{{.State.Status}}' "$BOOT" 2>/dev/null || true)"
if [ "$state" != "exited" ]; then
    echo "bootstrap-release did not finish" >&2
    exit 1
fi
echo "public_bootstrap_release_ok"

python3 - "$API_PORT" <<'PY'
import json, sys, time, urllib.request, urllib.error
port = sys.argv[1]
base = f"http://127.0.0.1:{port}"
def request(method, path, body=None):
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            return int(response.status), json.loads(response.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        return int(exc.code), json.loads(exc.read().decode() or "{}")
deadline = time.monotonic() + 120
while True:
    try:
        status, health = request("GET", "/api/v1/health")
    except Exception:
        status, health = 0, {}
    if status == 200 and health.get("ready") is True and health.get("status") == "ok":
        break
    if time.monotonic() > deadline:
        raise SystemExit(f"api not ready: {status} {health}")
    time.sleep(0.5)
print("public_api_ready_ok")
PY

for _ in $(seq 1 90); do
    cids="$(compose ps -q worker)"
    count="$(printf '%s\n' "$cids" | grep -c . || true)"
    ready="$(for cid in $cids; do docker inspect -f '{{.State.Health.Status}}' "$cid" 2>/dev/null || true; done | grep -c '^healthy$' || true)"
    if [ "$count" = "2" ] && [ "$ready" = "2" ]; then
        break
    fi
    sleep 1
done
if [ "${ready:-0}" != "2" ]; then
    echo "workers did not become healthy" >&2
    compose logs --no-color worker >&2 || true
    exit 1
fi
echo "public_workers_healthy_ok"

python3 - "$API_PORT" "$TMP/batch_id" <<'PY'
import json, sys, time, urllib.request, urllib.error
port, batch_file = sys.argv[1], sys.argv[2]
base = f"http://127.0.0.1:{port}"
def request(method, path, body=None):
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            return int(response.status), json.loads(response.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        return int(exc.code), json.loads(exc.read().decode() or "{}")
status, created = request("POST", "/api/v1/batches/preset", {"preset": "standalone-demo"})
if status != 202:
    raise SystemExit(f"preset failed: {status} {created}")
batch_id = created["batch_id"]
open(batch_file, "w").write(batch_id)
deadline = time.monotonic() + 60
detail = {}
while time.monotonic() < deadline:
    status, detail = request("GET", f"/api/v1/batches/{batch_id}")
    counts = detail.get("counts", {})
    if counts.get("total") == 16 and counts.get("completed") == 16 and counts.get("failed") == 0:
        break
    time.sleep(0.3)
else:
    raise SystemExit(f"batch did not complete: {detail}")
job = detail["jobs"][0]
status, job_detail = request("GET", f"/api/v1/jobs/{job['job_id']}")
if status != 200 or not job_detail.get("materials"):
    raise SystemExit(f"job material missing: {status} {job_detail}")
material = job_detail["materials"][0]
req = urllib.request.Request(base + material["url"])
with urllib.request.urlopen(req, timeout=15) as response:
    raw = response.read()
    content_type = response.headers.get("Content-Type", "")
if not raw.startswith(b"\x89PNG\r\n\x1a\n"):
    raise SystemExit(f"material is not a PNG: {content_type}")
status, evaluated = request("POST", "/api/v1/evals", {"batch_id": batch_id})
if status != 200 or not all(p.get("status") == "completed" for p in evaluated.get("plugins", [])):
    raise SystemExit(f"eval failed: {status} {evaluated}")
status, releases = request("GET", "/api/v1/releases")
if status != 200 or not releases.get("active", {}).get("sha256"):
    raise SystemExit(f"release state failed: {status} {releases}")
print(f"public_batch_eval_material_ok batch={batch_id} jobs=16")
PY

BATCH_ID="$(cat "$TMP/batch_id")"
compose exec -T -e PYTHONPATH=/app -e SMOKE_BATCH_ID="$BATCH_ID" api python - <<'PY'
import hashlib, os
from service.config import get_settings
from service.backends.protocols import build_material_store, build_repository
settings = get_settings()
repository = build_repository(settings)
store = build_material_store(settings)
batch_id = os.environ["SMOKE_BATCH_ID"]
jobs = repository.list_jobs(batch_id=batch_id, limit=1000)
checked = 0
for job in jobs:
    for material in job.materials_json or []:
        data = store.get_bytes(material["object_key"])
        digest = hashlib.sha256(data).hexdigest()
        if digest != str(material["sha256"]).lower():
            raise SystemExit("material object digest mismatch")
        checked += 1
if checked == 0:
    raise SystemExit("no material objects checked")
print(f"public_minio_sha_ok objects={checked}")
PY

echo "public_distributed_smoke_ok"
