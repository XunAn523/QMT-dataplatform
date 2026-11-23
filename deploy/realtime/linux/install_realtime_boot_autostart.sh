#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: install_realtime_boot_autostart.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 2
fi

source_root=$(realpath "$1")
expected_commit=$2
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n "$("${git_source[@]}" status --short)" ]]; then
  echo "source repository must be clean and match the expected commit" >&2
  exit 1
fi

config_root=/etc/data-platform/realtime
state_root=/var/lib/data-platform/realtime
unit_root=/etc/systemd/system
tmpfiles_target=/etc/tmpfiles.d/data-platform-realtime.conf
legacy_spec=${config_root}/legacy-platform.json
runtime_commit=$(sed -n 's/^DATA_PLATFORM_REALTIME_RELEASE_COMMIT=//p' "${config_root}/core.env" | tail -n 1)
if [[ ! ${runtime_commit} =~ ^[0-9a-f]{40}$ \
  || ! -f /opt/data-platform/releases/${runtime_commit}/.data-platform-release-commit \
  || $(</opt/data-platform/releases/${runtime_commit}/.data-platform-release-commit) != "${runtime_commit}" \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "/opt/data-platform/releases/${runtime_commit}/venv" \
  || $(readlink -f /opt/data-platform/venv-realtime-qmt) != "/opt/data-platform/releases/${runtime_commit}/venv-qmt" ]]; then
  echo "active immutable runtime release is invalid" >&2
  exit 1
fi
id -u xuanling >/dev/null
getent group dp-realtime >/dev/null
[[ -f ${legacy_spec} ]]

backup_root=${state_root}/deployment/boot-autostart-backup-$(date -u +%Y%m%dT%H%M%SZ)
install -d -m 0750 -o root -g dp-realtime "${backup_root}"
backup_and_install() {
  local source=$1 destination=$2 mode=${3:-0644}
  if [[ -e ${destination} ]] && ! cmp -s "${source}" "${destination}"; then
    cp --preserve=mode,ownership,timestamps "${destination}" "${backup_root}/$(basename "${destination}")"
  fi
  install -D -m "${mode}" -o root -g root "${source}" "${destination}"
}

backup_and_install \
  "${source_root}/deployment/tmpfiles.d/data-platform-realtime.conf" \
  "${tmpfiles_target}"
for unit in \
  data-platform-realtime.target \
  data-platform-realtime-qmt-datacenter.service \
  data-platform-realtime-qmt-source.service \
  data-platform-realtime-cold-query.service \
  data-platform-realtime-long-run-monitor.timer \
  data-platform-realtime-credential-monitor.timer \
  data-platform-realtime-real-market-acceptance-20260921.service \
  data-platform-realtime-real-market-acceptance-20260921.timer; do
  backup_and_install \
    "${source_root}/deployment/systemd/${unit}" \
    "${unit_root}/${unit}"
done
backup_and_install \
  "${source_root}/scripts/verify/verify_legacy_platform_guard.py" \
  /usr/local/libexec/data-platform-realtime-legacy-guard.py 0755
backup_and_install \
  "${source_root}/deploy/realtime/linux/verify_production_legacy_guard.sh" \
  /usr/local/libexec/data-platform-realtime-production-legacy-guard 0755
backup_and_install \
  "${source_root}/deploy/realtime/linux/refresh_legacy_guard_after_fitted_ha.sh" \
  /usr/local/libexec/data-platform-realtime-fitted-guard-refresh 0755
backup_and_install \
  "${source_root}/scripts/verify/accept_realtime_market_session.py" \
  /usr/local/libexec/data-platform-realtime-real-market-acceptance.py 0755

baseline_refresh=false
spec_status=0
LEGACY_SPEC="${legacy_spec}" python3 - <<'PY' || spec_status=$?
import json
import os
from pathlib import Path

path = Path(os.environ["LEGACY_SPEC"])
document = json.loads(path.read_text(encoding="utf-8"))
required = {
    "/run/m1-l2-fitted": "directory",
    "/run/m1-l2-fitted/m1-l2-fitted-ws.sock": "socket",
}
persistent_units = {
    "qmt-trade-records-api.service",
    "qmt-kline-api.service",
}
entries = {
    entry.get("path"): entry
    for entry in document.get("protected_paths", [])
    if isinstance(entry, dict)
}
for name, kind in required.items():
    entry = entries.get(name)
    if (
        not isinstance(entry, dict)
        or entry.get("kind") != kind
        or entry.get("sha256", False) is not False
        or entry.get("git", False) is not False
    ):
        raise SystemExit(1)
    if entry.get("identity") != "volatile":
        raise SystemExit(2)
unit_entries = {
    entry if isinstance(entry, str) else entry.get("name"): entry
    for entry in document.get("units", [])
    if isinstance(entry, (str, dict))
}
for name in persistent_units:
    entry = unit_entries.get(name)
    if entry is None:
        raise SystemExit(1)
    if not isinstance(entry, dict) or entry.get("comparison") != "active-state":
        raise SystemExit(2)
PY
if [[ ${spec_status} -ne 0 ]]; then
  if [[ ${spec_status} -ne 2 ]]; then
    echo "legacy guard runtime path contract is invalid" >&2
    exit 1
  fi
  cp --preserve=mode,ownership,timestamps "${legacy_spec}" "${backup_root}/legacy-platform.json"
  LEGACY_SPEC="${legacy_spec}" python3 - <<'PY'
import json
import os
import tempfile
from pathlib import Path

path = Path(os.environ["LEGACY_SPEC"])
document = json.loads(path.read_text(encoding="utf-8"))
required = {
    "/run/m1-l2-fitted": "directory",
    "/run/m1-l2-fitted/m1-l2-fitted-ws.sock": "socket",
}
persistent_units = {
    "qmt-trade-records-api.service",
    "qmt-kline-api.service",
}
seen = set()
for entry in document["protected_paths"]:
    name = entry.get("path") if isinstance(entry, dict) else None
    if name not in required:
        continue
    if entry.get("kind") != required[name] or entry.get("sha256", False) is not False:
        raise SystemExit("runtime path contract changed unexpectedly")
    entry["identity"] = "volatile"
    seen.add(name)
if seen != set(required):
    raise SystemExit("runtime path contract is incomplete")
seen_units = set()
for index, entry in enumerate(document["units"]):
    name = entry if isinstance(entry, str) else entry.get("name")
    if name not in persistent_units:
        continue
    if isinstance(entry, dict) and entry.get("comparison") not in {"exact", "active-state"}:
        raise SystemExit("persistent unit comparison changed unexpectedly")
    document["units"][index] = {"name": name, "comparison": "active-state"}
    seen_units.add(name)
if seen_units != persistent_units:
    raise SystemExit("persistent unit contract is incomplete")
payload = (json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
    handle.write(payload)
    temporary = Path(handle.name)
temporary.chmod(0o640)
temporary.replace(path)
PY
  chown root:dp-realtime "${legacy_spec}"
  baseline_refresh=true
fi

baseline=${state_root}/deployment/legacy-platform-baseline.json
baseline_status=0
LEGACY_BASELINE="${baseline}" python3 - <<'PY' || baseline_status=$?
import json
import os
from pathlib import Path

document = json.loads(Path(os.environ["LEGACY_BASELINE"]).read_text(encoding="utf-8"))
socket_path = "/run/m1-l2-fitted/m1-l2-fitted-ws.sock"
listeners = document.get("listeners", {}).get(socket_path)
if not isinstance(listeners, list) or not listeners:
    raise SystemExit(1)
if any(" inode=* " not in line for line in listeners):
    raise SystemExit(2)
PY
if [[ ${baseline_status} -eq 2 ]]; then
  baseline_refresh=true
elif [[ ${baseline_status} -ne 0 ]]; then
  echo "legacy guard baseline listener contract is invalid" >&2
  exit 1
fi

systemd-tmpfiles --create "${tmpfiles_target}"
systemctl daemon-reload
systemd-analyze verify \
  "${unit_root}/data-platform-realtime.target" \
  "${unit_root}/data-platform-realtime-qmt-datacenter.service" \
  "${unit_root}/data-platform-realtime-qmt-source.service" \
  "${unit_root}/data-platform-realtime-cold-query.service" \
  "${unit_root}/data-platform-realtime-long-run-monitor.timer" \
  "${unit_root}/data-platform-realtime-credential-monitor.timer" \
  "${unit_root}/data-platform-realtime-real-market-acceptance-20260921.service" \
  "${unit_root}/data-platform-realtime-real-market-acceptance-20260921.timer"

required_units=(
  data-platform-realtime-archive-worker.service \
  data-platform-realtime-cold-query.service \
  data-platform-realtime-bar-worker-replica.service \
  data-platform-realtime-bar-worker.service \
  data-platform-realtime-checkpoint-worker.service \
  data-platform-realtime-compat-writer.service \
  data-platform-realtime-fitted-gateway-replica.service \
  data-platform-realtime-fitted-gateway.service \
  data-platform-realtime-l2-worker-replica.service \
  data-platform-realtime-l2-worker.service \
  data-platform-realtime-legacy-api-replica.service \
  data-platform-realtime-legacy-api.service \
  data-platform-realtime-legacy-factor-api-replica.service \
  data-platform-realtime-legacy-factor-api.service \
  data-platform-realtime-legacy-gateway-replica.service \
  data-platform-realtime-legacy-gateway.service \
  data-platform-realtime-legacy-parquet-writer.service \
  data-platform-realtime-metrics-worker.service \
  data-platform-realtime-qmt-datacenter.service \
  data-platform-realtime-qmt-source.service \
  data-platform-realtime-raw-worker.service \
  data-platform-realtime-ws-gateway-replica.service \
  data-platform-realtime-ws-gateway.service
)
for unit in "${required_units[@]}"; do
  systemctl cat "${unit}" >/dev/null
done
required_units_active() {
  local unit
  for unit in "${required_units[@]}"; do
    systemctl is-active --quiet "${unit}" || return 1
  done
}

systemctl enable data-platform-realtime.target
systemctl enable data-platform-realtime-long-run-monitor.timer
systemctl enable data-platform-realtime-credential-monitor.timer
systemctl enable data-platform-realtime-real-market-acceptance-20260921.timer

legacy_fitted_was_active=false
legacy_fitted_was_enabled=$(systemctl is-enabled m1-l2-fitted.service 2>/dev/null || true)
legacy_fitted_handoff_started=false
rollback_legacy_fitted_handoff() {
  if [[ ${legacy_fitted_handoff_started} != true ]]; then
    return
  fi
  trap - ERR
  systemctl stop data-platform-realtime.target >/dev/null 2>&1 || true
  systemctl stop nginx.service >/dev/null 2>&1 || true
  if [[ -S /run/m1-l2-fitted/m1-l2-fitted-ws.sock ]] \
    && ! ss -H -lxnp | grep -F -- /run/m1-l2-fitted/m1-l2-fitted-ws.sock >/dev/null; then
    rm -f -- /run/m1-l2-fitted/m1-l2-fitted-ws.sock
  fi
  if [[ ${legacy_fitted_was_enabled} == enabled ]]; then
    systemctl enable m1-l2-fitted.service >/dev/null 2>&1 || true
  fi
  if [[ ${legacy_fitted_was_active} == true ]]; then
    systemctl start m1-l2-fitted.service >/dev/null 2>&1 || true
  fi
}
trap rollback_legacy_fitted_handoff ERR

if systemctl is-active --quiet m1-l2-fitted.service; then
  legacy_fitted_was_active=true
  legacy_fitted_handoff_started=true
  systemctl stop --no-block m1-l2-fitted.service
  for _attempt in $(seq 1 100); do
    [[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]] && break
    sleep 0.1
  done
  if [[ $(systemctl show -p MainPID --value m1-l2-fitted.service) != 0 ]]; then
    systemctl kill --kill-who=main --signal=KILL m1-l2-fitted.service
  fi
  for _attempt in $(seq 1 100); do
    [[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]] && break
    sleep 0.1
  done
  [[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]]
  systemctl reset-failed m1-l2-fitted.service || true
fi
if [[ -S /run/m1-l2-fitted/m1-l2-fitted-ws.sock ]]; then
  stable_fitted_owner=$(
    ss -H -lxnp | grep -F -- /run/m1-l2-fitted/m1-l2-fitted-ws.sock || true
  )
  if [[ -n ${stable_fitted_owner} ]]; then
    # An idempotent install after cutover finds the stable socket already
    # owned by Nginx.  Preserve that live handoff, but fail closed for every
    # other owner (including a revived legacy fitted process).
    if ! grep -F 'users:(("nginx",' <<<"${stable_fitted_owner}" >/dev/null; then
      echo "stable fitted socket is owned by an unexpected process" >&2
      false
    fi
  else
    rm -f -- /run/m1-l2-fitted/m1-l2-fitted-ws.sock
  fi
fi
# The retained unit owns this RuntimeDirectory and systemd removes it when the
# unit stops. Recreate the stable parent after handoff, not only at install time.
systemd-tmpfiles --create "${tmpfiles_target}"
[[ -d /run/m1-l2-fitted ]]

systemctl reset-failed nginx.service || true
systemctl start nginx.service
systemctl is-active --quiet nginx.service
[[ -S /run/m1-l2-fitted/m1-l2-fitted-ws.sock ]]

systemctl reset-failed 'data-platform-realtime-*' || true
systemctl start data-platform-realtime.target
if [[ ${baseline_refresh} == true ]]; then
  for _attempt in $(seq 1 60); do
    if systemctl is-active --quiet data-platform-realtime-legacy-parquet-writer.service \
      && curl --fail --silent --max-time 2 http://127.0.0.1:26001/health >/dev/null; then
      break
    fi
    sleep 1
  done
  systemctl is-active --quiet data-platform-realtime-legacy-parquet-writer.service
  curl --fail --silent --show-error --max-time 3 http://127.0.0.1:26001/health >/dev/null
  /usr/local/libexec/data-platform-realtime-fitted-guard-refresh \
    "${source_root}" "${expected_commit}"
  systemctl stop data-platform-realtime-qmt-source.service || true
  systemctl reset-failed data-platform-realtime-qmt-source.service
  systemctl start data-platform-realtime-qmt-source.service
fi
for _attempt in $(seq 1 180); do
  active=$(systemctl list-units --type=service --state=active --plain --no-legend 'data-platform-realtime-*' | wc -l)
  if required_units_active \
    && curl --fail --silent --max-time 2 http://127.0.0.1:26001/health >/dev/null; then
    break
  fi
  sleep 1
done
active=$(systemctl list-units --type=service --state=active --plain --no-legend 'data-platform-realtime-*' | wc -l)
if ! required_units_active \
  || ! curl --fail --silent --max-time 2 http://127.0.0.1:26001/health >/dev/null; then
  echo "realtime stack failed to activate every required service" >&2
  systemctl list-units --type=service --all --plain --no-legend 'data-platform-realtime-*' >&2 || true
  false
fi

systemctl start data-platform-realtime-credential-monitor.service
systemctl start data-platform-realtime-long-run-monitor.timer
systemctl start data-platform-realtime-credential-monitor.timer
systemctl start data-platform-realtime-real-market-acceptance-20260921.timer

for unit in \
  data-platform-realtime.target \
  data-platform-realtime-long-run-monitor.timer \
  data-platform-realtime-credential-monitor.timer \
  data-platform-realtime-real-market-acceptance-20260921.timer; do
  systemctl is-enabled --quiet "${unit}"
  systemctl is-active --quiet "${unit}"
done
required_units_active
[[ $(systemctl list-units --type=service --state=failed --plain --no-legend 'data-platform-realtime-*' | wc -l) -eq 0 ]]
[[ $(systemctl show 'data-platform-realtime-*' -p NRestarts --value | awk '{sum += $1} END {print sum + 0}') -eq 0 ]]
systemctl is-active --quiet nginx.service
curl --fail --silent --max-time 3 http://127.0.0.1:26001/health >/dev/null
metrics=$(curl --fail --silent --max-time 3 http://127.0.0.1:9108/metrics)
active_subscriptions=$(awk '/^data_platform_realtime_active_subscription_count/{print $NF; exit}' <<<"${metrics}")
sdk_handles=$(awk '/^data_platform_realtime_sdk_subscription_handle_count/{print $NF; exit}' <<<"${metrics}")
[[ ${active_subscriptions} == 46 && ${sdk_handles} == 31 ]]
for port in 26001 28765 28766 28767 28768 28769 9108; do
  ss -Hltn "sport = :${port}" | grep -q .
done
if [[ -f /etc/data-platform/realtime/ingress-26001-tls-active ]]; then
  [[ -z $(ss -Hltn 'sport = :443') ]]
  ss -Hltn 'sport = :26001' | grep -F '192.168.251.1:26001' >/dev/null
  curl --fail --silent --show-error --max-time 5 --noproxy '*' \
    --tlsv1.3 --tls-max 1.3 \
    --cacert /etc/data-platform/realtime/tls/server-chain.pem \
    https://192.168.251.1:26001/health >/dev/null
elif [[ -f /etc/data-platform/realtime/ingress-26001-plain-active ]]; then
  [[ -z $(ss -Hltn 'sport = :443') ]]
  ss -Hltn 'sport = :26001' | grep -F '192.168.251.1:26001' >/dev/null
  curl --fail --silent --show-error --max-time 5 --noproxy '*' \
    http://192.168.251.1:26001/health >/dev/null
else
  ss -Hltn 'sport = :443' | grep -q .
fi
systemctl disable m1-l2-fitted.service >/dev/null
[[ $(systemctl is-enabled m1-l2-fitted.service 2>/dev/null || true) != enabled ]]
[[ $(systemctl show -p MainPID --value m1-l2-fitted.service) == 0 ]]
trap - ERR

evidence=${state_root}/deployment/boot-autostart-${expected_commit}.json
EVIDENCE="${evidence}" EXPECTED_COMMIT="${expected_commit}" RUNTIME_COMMIT="${runtime_commit}" \
  ACTIVE_UNITS="${active}" ACTIVE_SUBSCRIPTIONS="${active_subscriptions}" \
  SDK_HANDLES="${sdk_handles}" python3 - <<'PY'
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path

path = Path(os.environ["EVIDENCE"])
document = {
    "version": "realtime_boot_autostart.v1",
    "deployment_commit": os.environ["EXPECTED_COMMIT"],
    "runtime_commit": os.environ["RUNTIME_COMMIT"],
    "installed_at_utc_ns": time.time_ns(),
    "enabled": True,
    "online_validation_passed": True,
    "long_run_monitor_deferred_to_timer": True,
    "reboot_tested": False,
    "next_reboot_validation_required": True,
    "active_units": int(os.environ["ACTIVE_UNITS"]),
    "active_subscriptions": int(float(os.environ["ACTIVE_SUBSCRIPTIONS"])),
    "sdk_subscription_handles": int(float(os.environ["SDK_HANDLES"])),
}
payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode()
path.parent.mkdir(parents=True, exist_ok=True)
with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
    handle.write(payload)
    temporary = Path(handle.name)
temporary.replace(path)
digest = hashlib.sha256(payload).hexdigest()
path.with_suffix(path.suffix + ".sha256").write_text(
    f"{digest}  {path.name}\n", encoding="ascii"
)
PY
chown root:dp-realtime "${evidence}" "${evidence}.sha256"
chmod 0640 "${evidence}" "${evidence}.sha256"

echo "REALTIME_BOOT_AUTOSTART=PASS"
echo "DEPLOYMENT_COMMIT=${expected_commit}"
echo "RUNTIME_COMMIT=${runtime_commit}"
echo "ACTIVE_UNITS=${active}"
echo "ACTIVE_SUBSCRIPTIONS=${active_subscriptions}"
echo "SDK_SUBSCRIPTION_HANDLES=${sdk_handles}"
echo "REBOOT_TESTED=FALSE"
echo "NEXT_REBOOT_VALIDATION_REQUIRED=TRUE"
