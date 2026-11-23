#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: refresh_legacy_guard_after_fitted_ha.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) ]]; then
  echo "source repository must be clean and match the expected commit" >&2
  exit 1
fi
stable_socket=/run/m1-l2-fitted/m1-l2-fitted-ws.sock
if [[ ! -f /etc/nginx/conf.d/data-platform-fitted-uds.conf ]] \
  || ! ss -H -xlpn | grep -F -- "${stable_socket}" | grep -q nginx \
  || systemctl is-active --quiet m1-l2-fitted.service; then
  echo "fitted HA ownership is not ready for guard refresh" >&2
  exit 1
fi

qmt_env=/etc/data-platform/realtime/qmt.env
previous_source=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT=//p' "${qmt_env}" | tail -n 1)
previous_companion=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT=//p' "${qmt_env}" | tail -n 1)
inactive=(m1-l2-fitted.service)
for unit in "${previous_source}" "${previous_companion}"; do
  [[ -n ${unit} ]] && inactive+=("${unit}")
done
if ! systemctl is-active --quiet quant-qmt-cold-archive.service; then
  inactive+=(quant-qmt-cold-archive.service)
fi
for unit in "${inactive[@]}"; do
  if systemctl is-active --quiet "${unit}"; then
    echo "guard refresh found an active retired owner: ${unit}" >&2
    exit 1
  fi
done

baseline=/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json
backup_root=/var/lib/data-platform/realtime/deployment/legacy-guard-baseline-history
install -d -m 0750 -o root -g dp-realtime "${backup_root}"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
cp --preserve=mode,ownership,timestamps "${baseline}" "${backup_root}/${stamp}.json"
cp --preserve=mode,ownership,timestamps "${baseline}.sha256" "${backup_root}/${stamp}.json.sha256"

inactive_csv=$(IFS=,; echo "${inactive[*]}")
PYTHONPATH="${source_root}" INACTIVE_UNITS="${inactive_csv}" \
  /opt/data-platform/venv-realtime-core/bin/python - "${baseline}" <<'PY'
import os
import sys
from pathlib import Path
from scripts.verify.verify_legacy_platform_guard import capture, _write_evidence

allowed = frozenset(filter(None, os.environ["INACTIVE_UNITS"].split(",")))
document = capture(
    Path("/etc/data-platform/realtime/legacy-platform.json"),
    allowed_inactive_units=allowed,
)
_write_evidence(Path(sys.argv[1]), document)
PY
chown root:dp-realtime "${baseline}" "${baseline}.sha256"
chmod 0640 "${baseline}" "${baseline}.sha256"

guard_args=(
  --spec /etc/data-platform/realtime/legacy-platform.json
  --baseline "${baseline}"
  --output /var/lib/data-platform/realtime/qmt/legacy-platform-prestart.json
)
for unit in "${inactive[@]}"; do
  guard_args+=(--allow-inactive-unit "${unit}")
done
/opt/data-platform/venv-realtime-qmt/bin/python \
  /usr/local/libexec/data-platform-realtime-legacy-guard.py \
  "${guard_args[@]}" >/dev/null
echo "LEGACY_GUARD_FITTED_HA_REFRESH=PASS"
echo "COMMIT=${expected_commit}"
echo "PREVIOUS_BASELINE=${backup_root}/${stamp}.json"
