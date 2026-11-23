#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "install_stage7.sh must run as root" >&2
  exit 1
fi
if [[ $# -ne 2 ]]; then
  echo "usage: install_stage7.sh SOURCE_REPOSITORY QMT_PYTHON" >&2
  exit 1
fi

source_root=$(realpath "$1")
qmt_python_host=$(realpath "$2")
if [[ ! -d "${source_root}/.git" ]]; then
  echo "source repository is not a Git checkout" >&2
  exit 1
fi
if [[ ! -x ${qmt_python_host} ]] \
  || ! "${qmt_python_host}" -c 'import ensurepip, sysconfig; assert sysconfig.get_config_var("SOABI")' >/dev/null 2>&1; then
  echo "approved QMT Python must be executable and provide venv/SOABI support" >&2
  exit 1
fi
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if ! "${git_source[@]}" diff --quiet --ignore-space-at-eol \
  || ! "${git_source[@]}" diff --cached --quiet \
  || [[ -n $("${git_source[@]}" ls-files --others --exclude-standard) ]]; then
  echo "source repository must be clean before a frozen Stage 7 install" >&2
  exit 1
fi
if [[ -e /etc/data-platform/realtime/qmt-production-enabled ]]; then
  echo "production marker must not exist during Stage 7" >&2
  exit 1
fi

commit=$("${git_source[@]}" rev-parse HEAD)
release_root="/opt/data-platform/releases/${commit}"
core_link=/opt/data-platform/venv-realtime-core
qmt_link=/opt/data-platform/venv-realtime-qmt
qmt_runtime="${release_root}/venv-qmt"
unit_source="${release_root}/deployment/systemd"
config_root=/etc/data-platform/realtime
state_root=/var/lib/data-platform/realtime

if [[ ! -d /cold/thinktrader || -L /cold/thinktrader ]]; then
  echo "approved cold root is absent or is a symbolic link" >&2
  exit 1
fi

for link in "${core_link}" "${qmt_link}"; do
  if [[ -e "${link}" && ! -L "${link}" ]]; then
    echo "refusing to replace non-symlink runtime: ${link}" >&2
    exit 1
  fi
done

if ! python3 -c 'import ensurepip' >/dev/null 2>&1; then
  echo "python3 venv support is required; package installation needs separate approval" >&2
  exit 1
fi

install -d -m 0755 /opt/data-platform/releases
if [[ ! -d "${release_root}" ]]; then
  install -d -m 0755 "${release_root}"
  "${git_source[@]}" archive --format=tar HEAD | tar -xf - -C "${release_root}"
  printf '%s\n' "${commit}" >"${release_root}/.data-platform-release-commit"
elif [[ ! -f "${release_root}/.data-platform-release-commit" ]] \
  || [[ $(<"${release_root}/.data-platform-release-commit") != "${commit}" ]]; then
  echo "existing immutable release lacks the exact commit marker" >&2
  exit 1
fi
runtime_marker="${release_root}/venv/.data-platform-runtime-ready"
if [[ ! -x "${release_root}/venv/bin/python" ]]; then
  python3 -m venv "${release_root}/venv"
fi
if [[ ! -e "${runtime_marker}" ]]; then
  "${release_root}/venv/bin/python" -m pip install --disable-pip-version-check "${release_root}"
  "${release_root}/venv/bin/python" -c 'import blake3, jsonschema, pyarrow'
  touch "${runtime_marker}"
fi
ln -sfn "${release_root}/venv" "${core_link}"
qmt_runtime_marker="${qmt_runtime}/.data-platform-qmt-runtime-ready"
qmt_abi_marker="${qmt_runtime}/.data-platform-qmt-python-abi"
if [[ ! -x "${qmt_runtime}/bin/python" ]]; then
  "${qmt_python_host}" -m venv "${qmt_runtime}"
fi
if [[ ! -e "${qmt_runtime_marker}" ]]; then
  "${qmt_runtime}/bin/python" -m pip install --disable-pip-version-check \
    "${release_root}[realtime-control-plane]"
  "${qmt_runtime}/bin/python" -c 'import psycopg, zmq'
  "${qmt_runtime}/bin/python" -c 'import sysconfig; print(sysconfig.get_config_var("SOABI"))' \
    >"${qmt_abi_marker}"
  touch "${qmt_runtime_marker}"
fi
actual_qmt_abi=$("${qmt_runtime}/bin/python" -c 'import sysconfig; print(sysconfig.get_config_var("SOABI"))')
if [[ ! -f ${qmt_abi_marker} || $(<"${qmt_abi_marker}") != "${actual_qmt_abi}" ]]; then
  echo "QMT runtime ABI marker differs from its interpreter" >&2
  exit 1
fi
# The Linux L2 source has an isolated runtime. The vendor package remains in
# its approved installation and is exposed only after the owner lease passes.
ln -sfn "${qmt_runtime}" "${qmt_link}"

groupadd -f --system dp-realtime
for account in \
  dp-realtime-raw \
  dp-realtime-l2 \
  dp-realtime-bar \
  dp-realtime-checkpoint \
  dp-realtime-gateway \
  dp-realtime-legacy \
  dp-realtime-fitted \
  dp-realtime-compat \
  dp-realtime-archive \
  dp-realtime-metrics \
  dp-realtime-qmt \
  dp-realtime-test; do
  if ! id -u "${account}" >/dev/null 2>&1; then
    useradd --system --no-create-home --shell /usr/sbin/nologin \
      --gid dp-realtime "${account}"
  fi
done

install -d -m 0750 -o root -g dp-realtime "${config_root}"
install -d -m 0750 -o root -g dp-realtime "${config_root}/credentials"
if [[ ! -e "${config_root}/core.env" ]]; then
  install -m 0640 -o root -g dp-realtime \
    "${release_root}/deploy/realtime/env/core.env.example" \
    "${config_root}/core.env"
fi
if [[ ! -e "${config_root}/qmt.env" ]]; then
  install -m 0640 -o root -g dp-realtime \
    "${release_root}/deploy/realtime/env/qmt.env.example" \
    "${config_root}/qmt.env"
fi
install -m 0644 -o root -g root \
  "${release_root}/deploy/realtime/calendar/cn_a_2026.json" \
  "${config_root}/cn_a_2026.json"
install -d -m 0755 /etc/tmpfiles.d
install -m 0644 -o root -g root \
  "${release_root}/deployment/tmpfiles.d/data-platform-realtime.conf" \
  /etc/tmpfiles.d/data-platform-realtime.conf
systemd-tmpfiles --create --prefix=/run/data-platform-realtime
systemd-tmpfiles --create --prefix=/run/m1-l2-fitted
install -d -m 0755 /usr/local/libexec
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/run_stage7_24h.sh" \
  /usr/local/libexec/data-platform-realtime-stage7-24h
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/run_stage7_gray_day.sh" \
  /usr/local/libexec/data-platform-realtime-stage7-gray-day
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/start_linux_l2_candidate.sh" \
  /usr/local/libexec/data-platform-realtime-linux-l2-candidate-start
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/activate_linux_l2_production.sh" \
  /usr/local/libexec/data-platform-realtime-linux-l2-activate
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/rollback_linux_l2_production.sh" \
  /usr/local/libexec/data-platform-realtime-linux-l2-rollback
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/start_legacy_backend_26011.sh" \
  /usr/local/libexec/data-platform-legacy-backend-26011-start
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/start_legacy_factor_ws_backend_26012.sh" \
  /usr/local/libexec/data-platform-legacy-factor-ws-backend-26012-start
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/cutover_stable_26001.sh" \
  /usr/local/libexec/data-platform-stable-26001-cutover
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/rollback_stable_26001.sh" \
  /usr/local/libexec/data-platform-stable-26001-rollback
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/reconcile_fitted_allowlist.sh" \
  /usr/local/libexec/data-platform-realtime-fitted-allowlist
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/apply_ws_resource_resilience.sh" \
  /usr/local/libexec/data-platform-realtime-ws-resource-resilience
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/apply_legacy_gateway_replica.sh" \
  /usr/local/libexec/data-platform-realtime-legacy-gateway-replica
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/apply_fitted_gateway_ha.sh" \
  /usr/local/libexec/data-platform-realtime-fitted-gateway-ha
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/recover_qmt_source_stack.sh" \
  /usr/local/libexec/data-platform-realtime-qmt-recovery
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/apply_qmt_controlled_recovery.sh" \
  /usr/local/libexec/data-platform-realtime-qmt-recovery-deploy
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/install_realtime_boot_autostart.sh" \
  /usr/local/libexec/data-platform-realtime-boot-autostart-install
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/verify_production_legacy_guard.sh" \
  /usr/local/libexec/data-platform-realtime-production-legacy-guard
install -m 0755 -o root -g root \
  "${release_root}/scripts/verify/verify_legacy_platform_guard.py" \
  /usr/local/libexec/data-platform-realtime-legacy-guard.py
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/refresh_legacy_guard_after_fitted_ha.sh" \
  /usr/local/libexec/data-platform-realtime-fitted-guard-refresh
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/apply_gateway_shared_zones.sh" \
  /usr/local/libexec/data-platform-realtime-gateway-shared-zones
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/roll_forward_realtime_release.sh" \
  /usr/local/libexec/data-platform-realtime-release-roll-forward
install -d -m 0755 -o root -g root /etc/systemd/system/nginx.service.d
install -m 0644 -o root -g root \
  "${release_root}/deployment/systemd/nginx.service.d/50-data-platform-realtime-resilience.conf" \
  /etc/systemd/system/nginx.service.d/50-data-platform-realtime-resilience.conf
if [[ ! -s "${config_root}/credentials/ws-test-source-token" ]]; then
  umask 0077
  openssl rand -hex 32 >"${config_root}/credentials/ws-test-source-token"
fi
if [[ ! -s "${config_root}/credentials/resume-hmac-secret" ]]; then
  umask 0077
  if [[ -s "${config_root}/credentials/jwt-hmac-secret" ]]; then
    cp "${config_root}/credentials/jwt-hmac-secret" \
      "${config_root}/credentials/resume-hmac-secret"
  else
    openssl rand -hex 32 >"${config_root}/credentials/resume-hmac-secret"
  fi
fi
if [[ ! -s "${config_root}/credentials/fitted-ws-token" ]]; then
  umask 0077
  openssl rand -hex 32 >"${config_root}/credentials/fitted-ws-token"
fi
if [[ ! -s "${config_root}/credentials/redis-url" ]]; then
  echo "redis-url systemd credential must be provisioned before candidate install" >&2
  exit 1
fi
chown root:dp-realtime "${config_root}/credentials/"*
chmod 0640 "${config_root}/credentials/"*

state_directories=(
  raw-wal archive l2 bars derived-offset checkpoint-offset
  gateway-audit gateway-audit-replica legacy-gateway-audit
  legacy-gateway-audit-replica compat-writer acceptance
  acceptance/daily acceptance/gray deployment
)
for relative in "${state_directories[@]}"; do
  install -d -m 2770 -o root -g dp-realtime "${state_root}/${relative}"
done
install -d -m 2770 -o dp-realtime-archive -g dp-realtime \
  /cold/thinktrader/realtime-v2

backup_root="${state_root}/deployment/unit-backup-$(date -u +%Y%m%dT%H%M%SZ)"
units=("${unit_source}"/data-platform-realtime-*.service)
units+=("${unit_source}/data-platform-realtime-ws-test-source.service.example")
units+=("${unit_source}/data-platform-realtime.slice")
units+=("${unit_source}/data-platform-realtime-cold.slice")
units+=("${unit_source}/data-platform-realtime.target")
units+=("${unit_source}"/data-platform-realtime-*.timer)
for source in "${units[@]}"; do
  name=$(basename "${source}")
  if [[ ${name} == *-green*.service ]]; then
    # The inactive production color has a separate installer and runtime.
    continue
  fi
  if [[ "${name}" == *.example ]]; then
    name=${name%.example}
  fi
  destination="/etc/systemd/system/${name}"
  if [[ -e "${destination}" ]] && ! cmp -s "${source}" "${destination}"; then
    install -d -m 0750 -o root -g dp-realtime "${backup_root}"
    cp --preserve=mode,timestamps "${destination}" "${backup_root}/${name}"
  fi
  install -m 0644 -o root -g root "${source}" "${destination}"
done

systemctl daemon-reload
mapfile -t installed_units < <(
  find /etc/systemd/system -maxdepth 1 -type f \
    -name 'data-platform-realtime*' -printf '%p\n' | sort
)
systemd-analyze verify "${installed_units[@]}"

manifest="${state_root}/deployment/stage7-install-${commit}.json"
MANIFEST_PATH="${manifest}" COMMIT="${commit}" SOURCE_ROOT="${source_root}" \
  "${release_root}/venv/bin/python" - <<'PY'
import hashlib
import json
import os
import platform
import tempfile
import time
from pathlib import Path

path = Path(os.environ["MANIFEST_PATH"])
document = {
    "version": "qmt-stage7-install.v1",
    "commit": os.environ["COMMIT"],
    "installed_at_utc_ns": time.time_ns(),
    "platform": platform.platform(),
    "source_repository": os.environ["SOURCE_ROOT"],
    "production_enabled": False,
    "sdk_invoked": False,
    "retained_realtime_required": True,
    "public_ws_paths": ["/ws/raw", "/ws/l2-book", "/ws/bars"],
    "data_preservation": {
        "qmt_installation_modified": False,
        "existing_state_deleted": False,
        "unrelated_services_modified": False,
    },
}
encoded = (json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
path.parent.mkdir(parents=True, exist_ok=True)
with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
    handle.write(encoded)
    temporary = Path(handle.name)
os.replace(temporary, path)
digest = hashlib.sha256(encoded).hexdigest()
path.with_suffix(path.suffix + ".sha256").write_text(
    f"{digest}  {path.name}\n", encoding="ascii"
)
PY
chown root:dp-realtime "${manifest}" "${manifest}.sha256"
chmod 0640 "${manifest}" "${manifest}.sha256"

echo "STAGE7_INSTALL=READY"
echo "COMMIT=${commit}"
echo "RELEASE=${release_root}"
echo "PRODUCTION_ENABLED=false"
