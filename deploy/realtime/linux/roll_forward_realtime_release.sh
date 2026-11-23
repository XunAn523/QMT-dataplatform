#!/usr/bin/env bash
set -euo pipefail
trap 'printf "ROLL_FORWARD_FAILED line=%s command=%s\n" "${LINENO}" "${BASH_COMMAND}" >&2' ERR

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: roll_forward_realtime_release.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" \
  || $(readlink -f /opt/data-platform/venv-realtime-qmt) != "${release_root}/venv-qmt" ]]; then
  echo "source and immutable runtime must match the expected commit" >&2
  exit 1
fi
core_env=/etc/data-platform/realtime/core.env
credential_root=/etc/data-platform/realtime/credentials
if [[ ! -f ${core_env} ]] \
  || ! grep -Fx 'DATA_PLATFORM_REALTIME_ACCESS_MODE=trusted-intranet' "${core_env}" >/dev/null \
  || ! grep -Fx 'DATA_PLATFORM_REALTIME_WS_MAX_CONNECTIONS=0' "${core_env}" >/dev/null; then
  echo "trusted-intranet access mode and uncapped gateway connections require explicit core.env approval" >&2
  exit 1
fi
if [[ ! -s ${credential_root}/resume-hmac-secret ]]; then
  if [[ -s ${credential_root}/jwt-hmac-secret ]]; then
    install -m 0640 -o root -g dp-realtime \
      "${credential_root}/jwt-hmac-secret" \
      "${credential_root}/resume-hmac-secret"
  else
    umask 0077
    openssl rand -hex 32 >"${credential_root}/resume-hmac-secret"
    chown root:dp-realtime "${credential_root}/resume-hmac-secret"
    chmod 0640 "${credential_root}/resume-hmac-secret"
  fi
fi

inventory_python=${release_root}/venv/bin/python
PYTHONPATH="${release_root}" "${inventory_python}" \
  -m scripts.release.migrate_transient_legacy_guard
"${release_root}/deploy/realtime/linux/apply_qmt_reserved_ports.sh" \
  "${source_root}" "${expected_commit}"

# Unit definitions are part of the immutable release. Publish the exact
# definitions before any restart, but never enable the target or a service.
for unit in \
  data-platform-realtime-archive-worker.service \
  data-platform-realtime-cold-query.service \
  data-platform-realtime-checkpoint-worker.service \
  data-platform-realtime-compat-writer.service \
  data-platform-realtime-metrics-worker.service \
  data-platform-realtime-l2-worker-replica.service \
  data-platform-realtime-l2-worker.service \
  data-platform-realtime-bar-worker-replica.service \
  data-platform-realtime-bar-worker.service \
  data-platform-realtime-raw-worker.service \
  data-platform-realtime-ws-gateway-replica.service \
  data-platform-realtime-ws-gateway.service \
  data-platform-realtime-legacy-gateway-replica.service \
  data-platform-realtime-legacy-gateway.service \
  data-platform-realtime-legacy-api-replica.service \
  data-platform-realtime-legacy-api.service \
  data-platform-realtime-legacy-factor-api-replica.service \
  data-platform-realtime-legacy-factor-api.service \
  data-platform-realtime-legacy-parquet-writer.service \
  data-platform-realtime-fitted-gateway-replica.service \
  data-platform-realtime-fitted-gateway.service \
  data-platform-realtime-qmt-datacenter.service \
  data-platform-realtime-qmt-source.service \
  data-platform-realtime-qmt-recovery.service \
  data-platform-realtime-credential-monitor.service \
  data-platform-realtime-credential-monitor.timer; do
  install -m 0644 -o root -g root \
    "${release_root}/deployment/systemd/${unit}" "/etc/systemd/system/${unit}"
done

# Retire only the narrowly validated emergency release pins used by an older
# local hotfix.  Their resource limits now live in the versioned units above;
# leaving their ExecStart overrides behind would silently run mixed commits.
retire_release_pin_dropin() {
  local unit=$1 role=$2
  local dropin="/etc/systemd/system/${unit}.d/90-hotfix-release.conf"
  [[ -e ${dropin} ]] || return 0
  if [[ ! -f ${dropin} || -L ${dropin} ]]; then
    echo "release-pin drop-in is not a regular file: ${dropin}" >&2
    exit 1
  fi
  local pinned
  pinned=$(sed -n \
    's/^Environment=DATA_PLATFORM_REALTIME_RELEASE_COMMIT=\([0-9a-f]\{40\}\)$/\1/p' \
    "${dropin}")
  if [[ ! ${pinned} =~ ^[0-9a-f]{40}$ ]] \
    || ! grep -F "/opt/data-platform/releases/${pinned}/venv/bin/python -m realtime.runtime.role_service --role ${role}" "${dropin}" >/dev/null \
    || grep -Ev '^\[Service\]$|^Environment=DATA_PLATFORM_REALTIME_RELEASE_COMMIT=[0-9a-f]{40}$|^MemoryMax=[0-9]+[MG]$|^ExecStart=$|^ExecStart=.*realtime\.runtime\.role_service --role [a-z0-9-]+$|^[[:space:]]*$' "${dropin}" | grep -q .; then
    echo "refusing to remove an unrecognized release-pin drop-in: ${dropin}" >&2
    exit 1
  fi
  rm -f -- "${dropin}"
  rmdir --ignore-fail-on-non-empty "${dropin%/*}" 2>/dev/null || true
  echo "RETIRED_RELEASE_PIN=${unit}:${pinned}"
}
retire_release_pin_dropin data-platform-realtime-checkpoint-worker.service checkpoint-worker
retire_release_pin_dropin data-platform-realtime-l2-worker-replica.service l2-worker
retire_release_pin_dropin data-platform-realtime-l2-worker.service l2-worker
retire_release_pin_dropin data-platform-realtime-archive-worker.service archive-worker
systemctl daemon-reload
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/verify_production_legacy_guard.sh" \
  /usr/local/libexec/data-platform-realtime-production-legacy-guard
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/verify_legacy_platform_guard.py" \
  /usr/local/libexec/data-platform-realtime-legacy-guard.py
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/recover_qmt_source_stack.sh" \
  /usr/local/libexec/data-platform-realtime-qmt-recovery
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/install_secure_realtime_ingress.sh" \
  /usr/local/libexec/data-platform-realtime-secure-ingress
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/provision_realtime_internal_pki.sh" \
  /usr/local/libexec/data-platform-realtime-internal-pki
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/verify_realtime_retirement.sh" \
  /usr/local/libexec/data-platform-realtime-retirement-verify
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/manage_realtime_consumer.sh" \
  /usr/local/libexec/data-platform-realtime-consumer
install -m 0755 -o root -g root \
  "${release_root}/scripts/security/issue_realtime_consumer_token.py" \
  /usr/local/libexec/data-platform-realtime-consumer-token.py

connection_count() {
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
}
before_connections=$(connection_count)
core_env=/etc/data-platform/realtime/core.env
qmt_env=/etc/data-platform/realtime/qmt.env
marker=/etc/data-platform/realtime/qmt-production-enabled
source_profile=$(sed -n 's/^DATA_PLATFORM_QMT_PROFILE_ID=//p' "${qmt_env}" | tail -n 1)
manifest_sha=$(sed -n 's/^DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256=//p' "${qmt_env}" | tail -n 1)
[[ -n ${source_profile} && ${manifest_sha} =~ ^[0-9a-f]{64}$ ]]

EXPECTED_COMMIT="${expected_commit}" CORE_ENV="${core_env}" \
  "${inventory_python}" - <<'PY'
import os
import tempfile
from pathlib import Path

path = Path(os.environ["CORE_ENV"])
expected = os.environ["EXPECTED_COMMIT"]
lines = path.read_text(encoding="utf-8").splitlines()
matches = [i for i, line in enumerate(lines) if line.startswith("DATA_PLATFORM_REALTIME_RELEASE_COMMIT=")]
if len(matches) != 1:
    raise SystemExit("release commit must occur exactly once in core.env")
lines[matches[0]] = f"DATA_PLATFORM_REALTIME_RELEASE_COMMIT={expected}"
payload = ("\n".join(lines) + "\n").encode()
with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
    handle.write(payload)
    temporary = Path(handle.name)
os.chown(temporary, 0, path.stat().st_gid)
os.chmod(temporary, 0o640)
os.replace(temporary, path)
PY
printf '%s\n' "ENABLE_LINUX_L2_SOURCE_V1 ${expected_commit} ${source_profile} ${manifest_sha}" \
  >"${marker}.tmp"
chown root:dp-realtime "${marker}.tmp"
chmod 0640 "${marker}.tmp"
mv -T "${marker}.tmp" "${marker}"

restart_exact() {
  local unit=$1
  # A repaired unit may still be fenced by systemd's persisted start-limit
  # state. Clear only that unit's failure/restart counters immediately before
  # its controlled restart; all post-start PID and release checks still apply.
  # A newly installed unit is not loaded until its first start.  In that
  # state reset-failed returns non-zero even though the following restart is
  # valid, so tolerate only this preparatory cleanup failure.
  systemctl reset-failed "${unit}" 2>/dev/null || true
  systemctl restart "${unit}"
  local pid attempt
  for attempt in $(seq 1 150); do
    pid=$(systemctl show "${unit}" -p MainPID --value)
    if systemctl is-active --quiet "${unit}" \
      && [[ ${pid} =~ ^[1-9][0-9]*$ ]] \
      && grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
        "/proc/${pid}/environ" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "unit did not expose the expected active release: ${unit}" >&2
  return 1
}

# A server upgraded from an older release can have a large exact reclamation
# ledger that predates periodic compaction.  Compact it once, under the WAL's
# process-shared guard, before archive startup.  This cold-path command keeps
# the current derived offset exact and never modifies live WAL records.
env_value() {
  local key=$1 default=${2-}
  local value
  value=$(sed -n "s/^${key}=//p" "${core_env}" | tail -n 1)
  printf '%s' "${value:-${default}}"
}
wal_root=$(env_value DATA_PLATFORM_REALTIME_RAW_WAL_ROOT)
[[ -n ${wal_root} ]]
offset_root=$(env_value DATA_PLATFORM_REALTIME_CHECKPOINT_OFFSET_ROOT \
  "$(dirname "${wal_root}")/checkpoint-offset")
records_per_segment=$(env_value DATA_PLATFORM_REALTIME_WAL_SEGMENT_RECORDS 50000)
max_segments_per_partition=$(env_value DATA_PLATFORM_REALTIME_WAL_MAX_SEGMENTS 128)
runuser -u dp-realtime-archive -- nice -n 10 ionice -c 2 -n 7 \
  "${inventory_python}" -m scripts.maintenance.compact_raw_wal_reclamation \
  --wal-root "${wal_root}" \
  --offset-root "${offset_root}" \
  --records-per-segment "${records_per_segment}" \
  --max-segments-per-partition "${max_segments_per_partition}" \
  --keep-recent-segments 8

# Persistence and compute first; replicas precede primaries. The public front
# remains Nginx throughout, so each gateway family always has a ready backend.
for unit in \
  data-platform-realtime-archive-worker.service \
  data-platform-realtime-cold-query.service \
  data-platform-realtime-checkpoint-worker.service \
  data-platform-realtime-compat-writer.service \
  data-platform-realtime-metrics-worker.service \
  data-platform-realtime-l2-worker-replica.service \
  data-platform-realtime-l2-worker.service \
  data-platform-realtime-bar-worker-replica.service \
  data-platform-realtime-bar-worker.service \
  data-platform-realtime-raw-worker.service \
  data-platform-realtime-ws-gateway-replica.service \
  data-platform-realtime-ws-gateway.service \
  data-platform-realtime-legacy-gateway-replica.service \
  data-platform-realtime-legacy-gateway.service \
  data-platform-realtime-fitted-gateway-replica.service \
  data-platform-realtime-fitted-gateway.service; do
  restart_exact "${unit}"
done

# This is the only source owner transition. It restarts the datacenter, obtains
# a fresh fenced lease, subscribes the exact manifest and records readiness.
systemctl reset-failed data-platform-realtime-qmt-recovery.service
systemctl start data-platform-realtime-qmt-recovery.service
for unit in \
  data-platform-realtime-qmt-datacenter.service \
  data-platform-realtime-qmt-source.service; do
  systemctl is-active --quiet "${unit}"
  pid=$(systemctl show "${unit}" -p MainPID --value)
  grep -zFx "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
    "/proc/${pid}/environ" >/dev/null
done

for url in \
  http://127.0.0.1:28765/healthz \
  http://127.0.0.1:28766/healthz \
  http://127.0.0.1:28767/healthz \
  http://127.0.0.1:28768/healthz \
  http://127.0.0.1:28769/health \
  http://127.0.0.1:26001/health; do
  curl --fail --silent --show-error --max-time 3 "${url}" >/dev/null
done
ss -Hltn 'sport = :28769' | grep -q .
active_subscriptions=$(
  curl --fail --silent --show-error --max-time 3 http://127.0.0.1:9108/metrics \
    | awk '/^data_platform_realtime_active_subscription_count\{.*role="qmt-source"/ {print $2}'
)
[[ ${active_subscriptions} =~ ^[1-9][0-9]*$ ]]

# Existing upgraded sockets cannot migrate between processes. Give reconnecting
# consumers a bounded window and fail visibly if the prior live count does not return.
after_connections=$(connection_count)
for _ in {1..60}; do
  [[ ${after_connections} -ge ${before_connections} ]] && break
  sleep 1
  after_connections=$(connection_count)
done
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable WebSocket consumers did not reconnect within the bounded window" >&2
  exit 1
fi
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]

# The compatibility API backends and the legacy-format Parquet writer are part
# of the production realtime surface.  Roll them only after the source and hot
# gateways are healthy.  Each helper preserves the source PID, drains its own
# boundary and verifies the exact release before returning.
bash "${release_root}/deploy/realtime/linux/roll_full_legacy_api_release.sh" \
  "${source_root}" "${expected_commit}"
bash "${release_root}/deploy/realtime/linux/roll_legacy_parquet_release.sh" \
  "${source_root}" "${expected_commit}"

# A long-lived server may need to rebuild the cold archive's WAL view after a
# release restart.  This is a bounded cold-path wait, not a relaxed acceptance
# gate: the same production monitor must pass before its systemd timer starts.
monitor_ready=false
for _ in {1..180}; do
  if "${inventory_python}" -m scripts.verify.monitor_realtime_production \
    --expected-commit "${expected_commit}"; then
    monitor_ready=true
    break
  fi
  sleep 10
done
if [[ ${monitor_ready} != true ]]; then
  echo "production monitor did not pass within the bounded catch-up window" >&2
  exit 1
fi
bash "${release_root}/deploy/realtime/linux/install_realtime_long_run_monitor.sh" \
  "${source_root}" "${expected_commit}"

echo "REALTIME_RELEASE_ROLL_FORWARD=PASS"
echo "COMMIT=${expected_commit}"
echo "ACTIVE_SUBSCRIPTIONS=${active_subscriptions}"
echo "CONNECTIONS_BEFORE=${before_connections}"
echo "CONNECTIONS_AFTER=${after_connections}"
echo "AUTO_START_CHANGED=FALSE"
