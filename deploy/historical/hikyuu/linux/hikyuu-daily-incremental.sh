#!/usr/bin/env bash
set -euo pipefail

repository_root="/data/projects/test_home/data-platform"
marker="/etc/data-platform/hikyuu/daily-incremental-enabled"
lock_file="/run/lock/data-platform/hikyuu-daily-incremental.lock"
python_path="${repository_root}/artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python"
runner="${repository_root}/historical/hikyuu/migration/run_hikyuu_reference_daily.py"

stop() {
  printf '{"status":"HIKYUU_DAILY_SERVICE_STOPPED_NO_WRITES","production_writes":false,"error":"%s"}\n' "$1"
  exit 1
}

[[ ${EUID} -eq 0 ]] || stop "service must run as root"
[[ -d "$repository_root/.git" ]] || stop "reviewed repository is missing"
[[ -x "$python_path" && -f "$runner" ]] || stop "pinned runtime or runner is missing"
[[ -f "$marker" ]] || stop "reviewed activation marker is missing"

expected_commit="$(tr -d '[:space:]' < "$marker")"
[[ "$expected_commit" =~ ^[0-9a-f]{40}$ ]] || stop "activation marker is invalid"
actual_commit="$(git -c safe.directory="$repository_root" -C "$repository_root" rev-parse HEAD)"
git -c safe.directory="$repository_root" -C "$repository_root" merge-base \
  --is-ancestor "$expected_commit" "$actual_commit" \
  || stop "reviewed commit is not an ancestor of repository HEAD"
git -c safe.directory="$repository_root" -C "$repository_root" diff --quiet \
  "$expected_commit" -- historical/hikyuu/migration deploy/historical/hikyuu/linux \
  || stop "reviewed Hikyuu code or deployment files changed"

install -d -o root -g root -m 0755 "$(dirname "$lock_file")"
exec 9>"$lock_file"
flock -n 9 || stop "another Hikyuu daily run holds the lock"

cd "$repository_root"
weekday="$(TZ=Asia/Shanghai date +%u)"
if (( weekday > 5 )); then
  printf '{"status":"HIKYUU_DAILY_SERVICE_WEEKEND_NOOP","production_writes":false}\n'
  exit 0
fi

# Reference data has no dependency on TDX K-line readiness.
exec "$python_path" -u "$runner" --execute
