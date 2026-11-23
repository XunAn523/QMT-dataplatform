#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 1 ]]; then
  echo "usage: start_legacy_factor_ws_backend_26012.sh BASELINE_MANIFEST (as root)" >&2
  exit 1
fi
manifest=$(realpath "$1")
field() {
  python3 -c 'import json,sys; value=json.load(open(sys.argv[1], encoding="utf-8"));
for key in sys.argv[2].split("."): value=value[key]
print(value)' "${manifest}" "$1"
}
old_release=$(field data_api.release)
old_commit=$(field data_api.commit)
if [[ ${old_release} != /opt/projects/quant/releases/* || ! ${old_commit} =~ ^[0-9a-f]{40}$ \
  || $(git -c "safe.directory=${old_release}" -C "${old_release}" rev-parse HEAD) != "${old_commit}" ]]; then
  echo "legacy release identity differs from the approved baseline" >&2
  exit 1
fi
if ss -H -lnt '( sport = :26012 )' | grep -q .; then
  echo "legacy factor WebSocket backend port 26012 is already occupied" >&2
  exit 1
fi
systemd-run --unit=data-platform-legacy-factor-ws-26012 \
  --property=User=xuanling --property=Group=xuanling \
  --property="WorkingDirectory=${old_release}" \
  --property=Restart=on-failure \
  --property=TimeoutStopSec=10s --property=KillMode=mixed \
  "${old_release}/.venv/bin/python" -m uvicorn quant.api.app:app \
  --host 127.0.0.1 --port 26012 --workers 1
for _ in {1..100}; do
  curl --fail --silent --max-time 1 http://127.0.0.1:26012/health >/dev/null && break
  sleep 0.1
done
curl --fail --silent --show-error --max-time 3 http://127.0.0.1:26012/health >/dev/null
echo "LEGACY_FACTOR_WS_BACKEND_26012=READY"
echo "OLD_26001_CHANGED=FALSE"
