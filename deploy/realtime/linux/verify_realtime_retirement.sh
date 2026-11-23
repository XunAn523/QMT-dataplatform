#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: verify_realtime_retirement.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" ]]; then
  echo "retirement verification requires the clean exact immutable release" >&2
  exit 1
fi

for unit in m1-qmt-poller.service m1-l2-fitted.service quant-qmt-cold-archive.service; do
  if systemctl is-active --quiet "${unit}"; then
    echo "retired realtime unit is still active: ${unit}" >&2
    exit 1
  fi
done
for unit in \
  qmt-trade-records-api.service \
  qmt-kline-api.service \
  data-platform-realtime-qmt-source.service \
  data-platform-realtime-ws-gateway.service \
  data-platform-realtime-ws-gateway-replica.service; do
  systemctl is-active --quiet "${unit}"
done

owner_unit() {
  local port=$1 pid cgroup
  pid=$(ss -ltnp "sport = :${port}" \
    | sed -n 's/.*pid=\([0-9][0-9]*\).*/\1/p' | head -n 1)
  [[ ${pid} =~ ^[1-9][0-9]*$ ]]
  cgroup=$(sed -n 's#^[^:]*:[^:]*:.*/\([^/]*\.service\)$#\1#p' "/proc/${pid}/cgroup" | head -n 1)
  [[ -n ${cgroup} ]]
  printf '%s\n' "${cgroup}"
}
[[ $(owner_unit 26001) == nginx.service ]]
[[ $(owner_unit 8086) == qmt-trade-records-api.service ]]
[[ $(owner_unit 8087) == qmt-kline-api.service ]]
curl -fsS --max-time 3 http://127.0.0.1:26001/health >/dev/null

output=/var/lib/data-platform/realtime/deployment/realtime-retirement-${expected_commit}.json
if [[ -e ${output} || -e ${output}.sha256 ]]; then
  echo "refusing to overwrite retirement evidence" >&2
  exit 1
fi
EXPECTED_COMMIT="${expected_commit}" OUTPUT="${output}" \
  "${release_root}/venv/bin/python" - <<'PY'
import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

output = Path(os.environ["OUTPUT"])
document = {
    "version": "realtime_legacy_retirement.v1",
    "observed_at_utc": datetime.now(timezone.utc).isoformat(),
    "release_commit": os.environ["EXPECTED_COMMIT"],
    "passed": True,
    "retired_realtime_units": [
        "m1-qmt-poller.service",
        "m1-l2-fitted.service",
        "quant-qmt-cold-archive.service",
    ],
    "preserved_historical_ports": {
        "8086": "qmt-trade-records-api.service",
        "8087": "qmt-kline-api.service",
    },
    "stable_realtime_front": {"port": 26001, "owner": "nginx.service"},
}
payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
output.parent.mkdir(parents=True, exist_ok=True)
with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as handle:
    handle.write(payload)
    handle.flush()
    os.fsync(handle.fileno())
    temporary = Path(handle.name)
os.chmod(temporary, 0o640)
os.replace(temporary, output)
digest = hashlib.sha256(payload).hexdigest()
output.with_suffix(output.suffix + ".sha256").write_text(
    f"{digest}  {output.name}\n", encoding="ascii"
)
PY
echo "REALTIME_LEGACY_RETIREMENT=PASS"
echo "COMMIT=${expected_commit}"
echo "HISTORICAL_8086_8087_PRESERVED=TRUE"
echo "OLD_REALTIME_UNITS_INACTIVE=TRUE"
