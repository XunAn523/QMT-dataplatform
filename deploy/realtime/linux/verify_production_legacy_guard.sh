#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "verify_production_legacy_guard.sh must run with host privileges" >&2
  exit 1
fi
qmt_env=/etc/data-platform/realtime/qmt.env
python_bin=/opt/data-platform/venv-realtime-qmt/bin/python
guard_program=/usr/local/libexec/data-platform-realtime-legacy-guard.py
previous_source=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT=//p' "${qmt_env}" | tail -n 1)
previous_companion=$(sed -n 's/^DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT=//p' "${qmt_env}" | tail -n 1)
for retired_ingress in \
  /tmp/xuanling-qmt-l2quote-dev.sock \
  /tmp/xuanling-qmt-l2order-dev.sock \
  /tmp/xuanling-qmt-l2transaction-dev.sock \
  /tmp/xuanling-qmt-latest-dev.sock \
  /tmp/xuanling-qmt-cold-handoff-dev.sock; do
  if [[ -e ${retired_ingress} || -L ${retired_ingress} ]]; then
    echo "retired legacy QMT ingress still exists: ${retired_ingress}" >&2
    exit 1
  fi
done
args=(
  --spec /etc/data-platform/realtime/legacy-platform.json
  --baseline /var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json
  --output /var/lib/data-platform/realtime/qmt/legacy-platform-prestart.json
)
for unit in "${previous_source}" "${previous_companion}"; do
  [[ -n ${unit} ]] && args+=(--allow-inactive-unit "${unit}")
done
stable_socket=/run/m1-l2-fitted/m1-l2-fitted-ws.sock
if [[ -f /etc/nginx/conf.d/data-platform-fitted-uds.conf ]] \
  && ss -H -xlpn | grep -F -- "${stable_socket}" | grep -q nginx; then
  args+=(--allow-inactive-unit m1-l2-fitted.service)
fi
if systemctl is-active --quiet data-platform-realtime-legacy-parquet-writer.service \
  && ! systemctl is-active --quiet quant-qmt-cold-archive.service; then
  args+=(--allow-inactive-unit quant-qmt-cold-archive.service)
fi
exec "${python_bin}" "${guard_program}" "${args[@]}"
