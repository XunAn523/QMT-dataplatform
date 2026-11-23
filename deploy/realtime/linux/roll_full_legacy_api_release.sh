#!/usr/bin/env bash
set -Eeuo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: roll_full_legacy_api_release.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
template=${release_root}/deployment/nginx/data-platform-stable-26001.conf
destination=/etc/nginx/conf.d/data-platform-stable-26001.conf
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" ]]; then
  echo "rolling source and immutable runtime must match the expected commit" >&2
  exit 1
fi
source_pid=$(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value)
qmt_recovery_state=$(
  systemctl show data-platform-realtime-qmt-recovery.service -p ActiveState --value \
    2>/dev/null || true
)
qmt_recovery_owns_source=false
if [[ ${qmt_recovery_state} == active || ${qmt_recovery_state} == activating ]]; then
  qmt_recovery_owns_source=true
fi
restore_nginx() {
  install -m 0644 -o root -g root "${template}" "${destination}"
  nginx -t >/dev/null 2>&1 && systemctl reload nginx || true
}
trap restore_nginx ERR

nginx_worker_pids() {
  local master
  master=$(cat /run/nginx.pid)
  cat "/proc/${master}/task/${master}/children"
}

wait_for_new_worker_generation() {
  local old_workers=$1 pid
  for _ in {1..300}; do
    for pid in $(nginx_worker_pids); do
      if [[ " ${old_workers} " != *" ${pid} "* ]]; then
        return 0
      fi
    done
    sleep 0.1
  done
  echo "new Nginx worker generation did not become ready" >&2
  return 1
}

wait_for_zero_backend_connections() {
  local port=$1
  for _ in {1..300}; do
    [[ $(ss -H -nt state established "( sport = :${port} )" | wc -l) == 0 ]] && return 0
    sleep 0.1
  done
  echo "backend ${port} still has established connections; refusing a disruptive restart" >&2
  return 1
}

verify_stable_streak() {
  for _ in {1..100}; do
    curl -fsS --max-time 1 http://127.0.0.1:26001/live >/dev/null
  done
}

roll_one() {
  local unit=$1 port=$2 temporary old_workers
  temporary=$(mktemp /run/data-platform-legacy-roll.XXXXXX)
  PORT="${port}" SOURCE="${template}" DESTINATION="${temporary}" python3 - <<'PY'
import os
from pathlib import Path
source=Path(os.environ["SOURCE"]).read_text(encoding="utf-8")
port=os.environ["PORT"]
needle=f"server 127.0.0.1:{port} max_fails=1 fail_timeout=1s;"
if source.count(needle) != 1:
    raise SystemExit(f"backend {port} is not unique in Nginx template")
Path(os.environ["DESTINATION"]).write_text(source.replace(needle, needle[:-1]+" down;"), encoding="utf-8")
PY
  install -m 0644 -o root -g root "${temporary}" "${destination}"
  rm -f "${temporary}"
  nginx -t >/dev/null
  old_workers=$(nginx_worker_pids)
  systemctl reload nginx
  wait_for_new_worker_generation "${old_workers}"
  verify_stable_streak
  wait_for_zero_backend_connections "${port}"
  systemctl restart "${unit}"
  for _ in {1..100}; do
    curl -fsS --max-time 1 "http://127.0.0.1:${port}/live" >/dev/null && break
    sleep 0.1
  done
  curl -fsS --max-time 3 "http://127.0.0.1:${port}/live" >/dev/null
  old_workers=$(nginx_worker_pids)
  restore_nginx
  wait_for_new_worker_generation "${old_workers}"
  verify_stable_streak
}

roll_one data-platform-realtime-legacy-api-replica.service 26013
roll_one data-platform-realtime-legacy-api.service 26011
roll_one data-platform-realtime-legacy-factor-api-replica.service 26014
roll_one data-platform-realtime-legacy-factor-api.service 26012
systemctl stop data-platform-realtime-legacy-api-candidate.service \
  data-platform-realtime-legacy-factor-api-candidate.service 2>/dev/null || true
systemctl reset-failed data-platform-realtime-legacy-api-candidate.service \
  data-platform-realtime-legacy-factor-api-candidate.service 2>/dev/null || true
source_pid_after=$(
  systemctl show data-platform-realtime-qmt-source.service -p MainPID --value
)
if [[ ${qmt_recovery_owns_source} != true && ${source_pid_after} != "${source_pid}" ]]; then
  echo "QMT source PID changed while no controlled recovery owned it" >&2
  exit 1
fi
trap - ERR
echo "FULL_LEGACY_API_RELEASE_ROLL=PASS"
echo "COMMIT=${expected_commit}"
echo "DRAINED_BEFORE_RESTART=TRUE"
if [[ ${qmt_recovery_owns_source} == true ]]; then
  echo "SOURCE_PID_GUARD=CONTROLLED_RECOVERY_ACTIVE"
else
  echo "SOURCE_PID_CHANGED=FALSE"
fi
