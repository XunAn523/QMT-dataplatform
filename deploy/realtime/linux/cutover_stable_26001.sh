#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 ]]; then
  echo "usage: cutover_stable_26001.sh EXPECTED_COMMIT BASELINE_MANIFEST (as root)" >&2
  exit 1
fi
expected_commit=$1
manifest=$(realpath "$2")
if [[ ! ${expected_commit} =~ ^[0-9a-f]{40}$ || ! -f ${manifest} ]]; then
  echo "full expected commit and baseline manifest are required" >&2
  exit 1
fi
release_root="/opt/data-platform/releases/${expected_commit}"
python_bin="${release_root}/venv/bin/python"
if [[ ! -x ${python_bin} || ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "immutable candidate release does not match" >&2
  exit 1
fi
bash "${release_root}/deploy/realtime/linux/reconcile_fitted_allowlist.sh" \
  check "${expected_commit}"
approval=/etc/data-platform/realtime/stable-26001-approved
if [[ ! -f ${approval} || $(<"${approval}") != "APPROVE_STABLE_26001_V1 ${expected_commit}" ]]; then
  echo "exact stable-port approval is missing" >&2
  exit 1
fi

connection_inventory=$("${python_bin}" -m scripts.verify.inventory_stable_26001_connections)
established_connections=$("${python_bin}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])' <<<"${connection_inventory}")
if [[ ! ${established_connections} =~ ^[0-9]+$ ]]; then
  echo "stable-port connection inventory is invalid" >&2
  exit 1
fi
reconnect_approval=/etc/data-platform/realtime/stable-26001-bounded-reconnect-approved
if [[ ${established_connections} -gt 0 ]] \
  && { [[ ! -f ${reconnect_approval} ]] \
    || [[ $(<"${reconnect_approval}") != "ALLOW_BOUNDED_RECONNECT ${expected_commit}" ]]; }; then
  echo "existing stable-port connections require exact bounded-reconnect approval" >&2
  exit 1
fi

field() {
  "${python_bin}" -c 'import json,sys; value=json.load(open(sys.argv[1], encoding="utf-8"));
for key in sys.argv[2].split("."): value=value[key]
print(value)' "${manifest}" "$1"
}
old_pid=$(field data_api.pid)
old_release=$(field data_api.release)
old_commit=$(field data_api.commit)
old_cmdline_sha=$(field data_api.cmdline_sha256)
old_socket_inode=$(field fitted_socket.inode)
old_socket_uid=$(field fitted_socket.uid)
old_socket_gid=$(field fitted_socket.gid)
old_socket_mode=$(field fitted_socket.mode)
old_socket_parent=$(field fitted_socket.parent.path)
old_socket_parent_uid=$(field fitted_socket.parent.uid)
old_socket_parent_gid=$(field fitted_socket.parent.gid)
old_socket_parent_mode=$(field fitted_socket.parent.mode)
if [[ ! ${old_pid} =~ ^[0-9]+$ || ! ${old_commit} =~ ^[0-9a-f]{40}$ \
  || ! ${old_cmdline_sha} =~ ^[0-9a-f]{64}$ || ! ${old_socket_inode} =~ ^[0-9]+$ \
  || ! ${old_socket_uid} =~ ^[0-9]+$ || ! ${old_socket_gid} =~ ^[0-9]+$ \
  || ! ${old_socket_mode} =~ ^[0-9]+$ || ${old_socket_mode} -gt 511 \
  || ${old_socket_parent} != /run/m1-l2-fitted \
  || ! ${old_socket_parent_uid} =~ ^[0-9]+$ || ! ${old_socket_parent_gid} =~ ^[0-9]+$ \
  || ! ${old_socket_parent_mode} =~ ^[0-9]+$ || ${old_socket_parent_mode} -gt 511 \
  || ${old_release} != /opt/projects/quant/releases/* ]]; then
  echo "baseline manifest contains invalid legacy identity" >&2
  exit 1
fi
if [[ ! -d /proc/${old_pid} || $(readlink -f "/proc/${old_pid}/cwd") != "${old_release}" \
  || $(tr '\0' ' ' <"/proc/${old_pid}/cmdline" | sha256sum | awk '{print $1}') != "${old_cmdline_sha}" ]]; then
  echo "legacy Data API PID/cwd/cmdline changed since baseline" >&2
  exit 1
fi
if [[ $(git -c "safe.directory=${old_release}" -C "${old_release}" rev-parse HEAD) != "${old_commit}" ]]; then
  echo "legacy Data API release commit changed since baseline" >&2
  exit 1
fi
old_socket=/run/m1-l2-fitted/m1-l2-fitted-ws.sock
candidate_socket=/run/data-platform-realtime/fitted-gateway/fitted-candidate.sock
legacy_fitted_env=/etc/xuanling/m1-l2-fitted.env
candidate_fitted_token=/etc/data-platform/realtime/credentials/fitted-ws-token
if [[ ! -S ${old_socket} || $(stat -Lc %i "${old_socket}") != "${old_socket_inode}" \
  || ! -S ${candidate_socket} || ! -f ${legacy_fitted_env} \
  || ! -f ${candidate_fitted_token} ]]; then
  echo "legacy or candidate fitted socket identity is not ready" >&2
  exit 1
fi
if ! "${python_bin}" - "${legacy_fitted_env}" "${candidate_fitted_token}" <<'PY'
import hmac
import sys
from pathlib import Path

legacy = None
for line in Path(sys.argv[1]).read_text(encoding="utf-8").splitlines():
    if line.startswith("M1_L2_FITTED_WS_TOKEN="):
        legacy = line.split("=", 1)[1].strip()
        break
candidate = Path(sys.argv[2]).read_text(encoding="utf-8").strip()
if not legacy or not candidate or not hmac.compare_digest(legacy, candidate):
    raise SystemExit(1)
PY
then
  echo "candidate fitted credential differs from the retained contract" >&2
  exit 1
fi
for url in http://127.0.0.1:28765/healthz http://127.0.0.1:28766/healthz \
  http://127.0.0.1:28767/healthz http://127.0.0.1:26011/health \
  http://127.0.0.1:26012/health; do
  curl --fail --silent --show-error --max-time 3 "${url}" >/dev/null
done

exec 9>/run/data-platform-realtime/stable-26001.lock
flock -n 9 || { echo "another stable-port operation is active" >&2; exit 1; }
state_root=/var/lib/data-platform/realtime/deployment/stable-26001
install -d -m 0750 -o root -g dp-realtime "${state_root}"
operation_id="$(date -u +%Y%m%dT%H%M%SZ)-${expected_commit:0:12}"
state="${state_root}/${operation_id}.state"
printf '%s\n' \
  'version=stable-26001-cutover.v1' \
  "commit=${expected_commit}" \
  "old_pid=${old_pid}" \
  "old_release=${old_release}" \
  "old_commit=${old_commit}" \
  "old_cmdline_sha256=${old_cmdline_sha}" \
  "existing_connection_count=${established_connections}" \
  "bounded_reconnect_approved=$([[ ${established_connections} -eq 0 ]] && echo false || echo true)" \
  "old_socket_inode=${old_socket_inode}" \
  'status=prepared' >"${state}.tmp"
chmod 0640 "${state}.tmp"
chown root:dp-realtime "${state}.tmp"
mv -T "${state}.tmp" "${state}"

rollback_failed_cutover() {
  if [[ ${nginx_installed} -eq 1 ]]; then
    rm -f /etc/nginx/conf.d/data-platform-stable-26001.conf
    nginx -t && systemctl reload nginx || true
  fi
  if [[ ${candidate_socket_moved} -eq 1 ]]; then
    systemctl stop data-platform-realtime-fitted-gateway.service || true
    rm -f -- "${old_socket}"
  fi
  if [[ ${fitted_stop_started} -eq 1 ]]; then
    systemctl start m1-l2-fitted.service || true
  fi
  if [[ ${data_api_stop_started} -eq 1 ]] \
    && ! ss -H -lnt '( sport = :26001 )' | grep -q .; then
    systemd-run --unit="data-platform-legacy-data-api-recovery-${operation_id}" \
      --property=User=xuanling --property=Group=xuanling \
      --property="WorkingDirectory=${old_release}" \
      "${old_release}/.venv/bin/python" -m uvicorn quant.api.app:app \
      --host 0.0.0.0 --port 26001 --workers 1 || true
  fi
}
nginx_installed=0
candidate_socket_moved=0
fitted_stop_started=0
data_api_stop_started=0
trap rollback_failed_cutover ERR

# A WebSocket accepted before the nginx route changes remains attached to its
# original upstream across reload.  The retained /ws/factor handler performs a
# synchronous callback through stable port 26001, so a connection still bound
# to 26011 would self-call after cutover and stall the general compatibility
# backend.  Drain the two candidate-only backends before touching the retained
# 26001 process; new factor connections will subsequently land on 26012.
cycle_compat_backend() {
  local unit=$1
  local health_url=$2
  local previous_pid
  local current_pid
  previous_pid=$(systemctl show -p MainPID --value "${unit}")
  [[ ${previous_pid} =~ ^[1-9][0-9]*$ ]]
  systemctl is-active --quiet "${unit}"
  # Both candidate-only transient units use Restart=on-failure.  Killing only
  # their owned MainPID drops stale upgraded connections without unloading the
  # transient unit, and systemd immediately creates a clean worker.
  systemctl kill --kill-who=main --signal=KILL "${unit}"
  current_pid=0
  for _ in {1..100}; do
    current_pid=$(systemctl show -p MainPID --value "${unit}")
    if [[ ${current_pid} =~ ^[1-9][0-9]*$ && ${current_pid} != "${previous_pid}" ]] \
      && systemctl is-active --quiet "${unit}"; then
      break
    fi
    sleep 0.1
  done
  [[ ${current_pid} =~ ^[1-9][0-9]*$ && ${current_pid} != "${previous_pid}" ]]
  systemctl is-active --quiet "${unit}"
  for _ in {1..100}; do
    curl --fail --silent --max-time 1 "${health_url}" >/dev/null && break
    sleep 0.1
  done
  curl --fail --silent --show-error --max-time 3 "${health_url}" >/dev/null
}
cycle_compat_backend \
  data-platform-legacy-data-api-26011.service http://127.0.0.1:26011/health
cycle_compat_backend \
  data-platform-legacy-factor-ws-26012.service http://127.0.0.1:26012/health

# The retained fitted process may spend minutes draining a very large in-memory
# state during graceful shutdown. Bound the first insertion outage and fence any
# escalation to the exact approved systemd unit.
systemctl stop --no-block m1-l2-fitted.service
fitted_stop_started=1
for _ in {1..100}; do
  [[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]] && break
  sleep 0.1
done
if [[ $(systemctl show -p MainPID --value m1-l2-fitted.service) != 0 ]]; then
  # This retained unit is a single multi-threaded Python MainPID. Some systemd
  # versions return EINVAL while signalling its transient auxiliary processes;
  # fence the escalation to the unit-owned MainPID instead.
  systemctl kill --kill-who=main --signal=KILL m1-l2-fitted.service
fi
for _ in {1..100}; do
  [[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]] && break
  sleep 0.1
done
[[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]]
if [[ $(systemctl is-failed m1-l2-fitted.service || true) == failed ]]; then
  systemctl reset-failed m1-l2-fitted.service
fi
if [[ -S ${old_socket} ]]; then
  if ss -H -lxnp | grep -F -- "${old_socket}" >/dev/null; then
    echo "legacy fitted socket is still listening after its unit stopped" >&2
    false
  fi
  # SIGKILL cannot run the application's unlink cleanup. Remove only the
  # verified, non-listening socket node before atomically moving the candidate.
  rm -f -- "${old_socket}"
fi
[[ ! -S ${old_socket} ]]
printf -v old_socket_mode_octal '%04o' "${old_socket_mode}"
printf -v old_socket_parent_mode_octal '%04o' "${old_socket_parent_mode}"
install -d -m "${old_socket_parent_mode_octal}" \
  -o "${old_socket_parent_uid}" -g "${old_socket_parent_gid}" \
  "${old_socket_parent}"

kill -TERM "${old_pid}"
data_api_stop_started=1
for _ in {1..100}; do
  ! ss -H -lnt '( sport = :26001 )' | grep -q . && break
  sleep 0.1
done
if ss -H -lnt '( sport = :26001 )' | grep -q .; then
  if [[ ! -d /proc/${old_pid} \
    || $(tr '\0' ' ' <"/proc/${old_pid}/cmdline" | sha256sum | awk '{print $1}') != "${old_cmdline_sha}" ]]; then
    echo "legacy Data API identity changed while stopping" >&2
    false
  fi
  kill -KILL "${old_pid}"
fi
for _ in {1..50}; do
  ! ss -H -lnt '( sport = :26001 )' | grep -q . && break
  sleep 0.1
done
! ss -H -lnt '( sport = :26001 )' | grep -q .

mv -T "${candidate_socket}" "${old_socket}"
candidate_socket_moved=1
chown "${old_socket_uid}:${old_socket_gid}" "${old_socket}"
chmod "${old_socket_mode_octal}" "${old_socket}"
install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf" \
  /etc/nginx/conf.d/data-platform-stable-26001.conf
nginx_installed=1
nginx -t
systemctl reload nginx
for url in http://127.0.0.1:26001/health http://127.0.0.1:26001/ready; do
  curl --fail --silent --show-error --max-time 3 "${url}" >/dev/null
done
[[ $(ss -H -lntp '( sport = :26001 )' | grep -c nginx) -ge 1 ]]
sed 's/^status=prepared$/status=active/' "${state}" >"${state}.tmp"
printf 'activated_at_utc=%s\nnew_socket_inode=%s\n' \
  "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$(stat -Lc %i "${old_socket}")" >>"${state}.tmp"
chmod 0640 "${state}.tmp"
chown root:dp-realtime "${state}.tmp"
mv -T "${state}.tmp" "${state}"
trap - ERR
echo "STABLE_26001_CUTOVER=PASS"
echo "ROLLBACK_STATE=${state}"
echo "QMT_SOURCE_CHANGED=FALSE"
echo "HISTORICAL_SERVICES_CHANGED=FALSE"
