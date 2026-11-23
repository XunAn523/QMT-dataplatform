#!/usr/bin/env bash
# Only retry journaled no-write reference failures. No K-line stages run here.
set -euo pipefail
repo=/data/projects/test_home/data-platform
marker=/etc/data-platform/hikyuu/daily-incremental-enabled
python="$repo/artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python"
review=/etc/data-platform/hikyuu/reference-reviewed-config.json
sdk_root="${1:?content-addressed SDK overlay required}"
lock_file=/run/lock/data-platform/hikyuu-daily-incremental.lock

[[ ${EUID} -eq 0 && -x "$python" && -f "$review" && -f "$marker" ]] || exit 2
[[ "$sdk_root" =~ ^/opt/data-platform/hikyuu/reference_sdks/round2-[0-9a-f]{64}$ ]] || exit 2
[[ -d "$sdk_root" && ! -L "$sdk_root" && ! -L "$marker" && ! -L "$review" ]] || exit 2
expected="$(tr -d '[:space:]' < "$marker")"
[[ "$expected" =~ ^[0-9a-f]{40}$ ]] || exit 2
launcher="/opt/data-platform/hikyuu/daily_releases/$expected/run.py"
[[ -f "$launcher" && ! -L "$launcher" ]] || exit 2
configured_sdk="$("$python" -c 'import json,sys; print(json.load(open(sys.argv[1]))["sdk_root"])' "$review")"
[[ "$configured_sdk" == "$sdk_root" ]] || exit 2

hour="$(TZ=Asia/Shanghai date +%H)"
if (( 10#$hour < 18 )); then
  echo '{"status":"REFERENCE_COMPENSATION_DEFERRED_FOR_DAILY","production_writes":false}'
  exit 0
fi
market_idle() {
  local load active
  load="$(systemctl show hikyuu-market-daily-auto.service --property=LoadState --value)" || return 1
  active="$(systemctl show hikyuu-market-daily-auto.service --property=ActiveState --value)" || return 1
  [[ "$load" == loaded && ( "$active" == inactive || "$active" == failed ) ]]
}
if ! market_idle; then
  echo '{"status":"REFERENCE_COMPENSATION_DEFERRED_FOR_DAILY","production_writes":false}'
  exit 0
fi
install -d -o root -g root -m 0755 "$(dirname "$lock_file")"
exec 9>"$lock_file"
if ! flock -n 9; then
  echo '{"status":"REFERENCE_COMPENSATION_DEFERRED_FOR_REFERENCE","production_writes":false}'
  exit 0
fi
export PYTHONDONTWRITEBYTECODE=1
cd "$repo"
"$python" -u "$launcher" run_daily_automatic_server --launcher "$launcher" --check-reference-only
directory_status=0
reference_status=0
weight_status=0
finance_status=0
"$python" -u "$launcher" run_hikyuu_reference_daily --execute --recover-directory --directory-round2 \
  --directory-round2-sdk-root "$sdk_root" || directory_status=$?
if market_idle; then
  "$python" -u "$launcher" run_hikyuu_reference_daily --execute --recover-reference || reference_status=$?
else
  reference_status=75
fi
if market_idle; then
  "$python" -u "$launcher" run_hikyuu_reference_daily --execute --recover-reference-scope weight || weight_status=$?
else
  weight_status=75
fi
if market_idle; then
  "$python" -u "$launcher" run_hikyuu_reference_daily --execute --recover-reference-scope finance || finance_status=$?
else
  finance_status=75
fi
printf '{"status":"REFERENCE_COMPENSATION_PASS_FINISHED","directory_exit":%d,"reference_exit":%d,"weight_exit":%d,"finance_exit":%d}\n' \
  "$directory_status" "$reference_status" "$weight_status" "$finance_status"
(( directory_status == 0 && reference_status == 0 && weight_status == 0 && finance_status == 0 ))
