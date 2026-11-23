#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "install_blue_green_gateway.sh must run as root" >&2
  exit 1
fi
if [[ $# -ne 2 ]]; then
  echo "usage: install_blue_green_gateway.sh SOURCE_REPOSITORY EXPECTED_COMMIT" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
if [[ ! ${expected_commit} =~ ^[0-9a-f]{40}$ || ! -d ${source_root}/.git ]]; then
  echo "a Git checkout and full expected commit are required" >&2
  exit 1
fi
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" ]] \
  || ! "${git_source[@]}" diff --quiet --ignore-space-at-eol \
  || ! "${git_source[@]}" diff --cached --quiet \
  || [[ -n $("${git_source[@]}" ls-files --others --exclude-standard) ]]; then
  echo "source repository must be clean and match the expected commit" >&2
  exit 1
fi

config_root=/etc/data-platform/realtime
upstream_root=${config_root}/nginx/upstreams
active=${upstream_root}/active.conf
if [[ -L ${active} && $(basename "$(readlink -f "${active}")") == green.conf ]]; then
  echo "green is active; refuse to replace the active release" >&2
  exit 1
fi

release_root="/opt/data-platform/releases/${expected_commit}"
if [[ -e /opt/data-platform/venv-realtime-green && ! -L /opt/data-platform/venv-realtime-green ]]; then
  echo "refusing to replace a non-symlink green runtime" >&2
  exit 1
fi
install -d -m 0755 /opt/data-platform/releases
if [[ ! -d ${release_root} ]]; then
  temporary=$(mktemp -d "/opt/data-platform/releases/.green-${expected_commit}.XXXXXX")
  trap 'rm -rf -- "${temporary}"' EXIT
  "${git_source[@]}" archive --format=tar HEAD | tar --warning=no-timestamp -xf - -C "${temporary}"
  printf '%s\n' "${expected_commit}" >"${temporary}/.data-platform-release-commit"
  chmod 0755 "${temporary}"
  mv -T "${temporary}" "${release_root}"
  trap - EXIT
elif [[ ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "existing immutable release does not have the expected commit marker" >&2
  exit 1
fi
if [[ ! -x ${release_root}/venv/bin/python ]]; then
  python3 -m venv "${release_root}/venv"
  "${release_root}/venv/bin/python" -m pip install --disable-pip-version-check "${release_root}[realtime-control-plane]"
fi
ln -sfn "${release_root}/venv" /opt/data-platform/venv-realtime-green

install -d -m 0750 -o root -g dp-realtime "${config_root}" "${upstream_root}"
install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/realtime-upstreams/blue.conf" \
  "${upstream_root}/blue.conf"
install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/realtime-upstreams/green.conf" \
  "${upstream_root}/green.conf"
if [[ ! -e ${active} ]]; then
  ln -s "${upstream_root}/blue.conf" "${active}"
fi

green_env=${config_root}/green.env
temporary_env="${green_env}.tmp.$$"
printf '%s\n' \
  'DATA_PLATFORM_REALTIME_DEPLOY_COLOR=green' \
  "DATA_PLATFORM_REALTIME_RELEASE_COMMIT=${expected_commit}" \
  'DATA_PLATFORM_REALTIME_LIVE_L2_ENDPOINT=ipc:///run/data-platform-realtime/l2-green-{shard}-{replica}.ipc' \
  'DATA_PLATFORM_REALTIME_LIVE_BAR_ENDPOINT=ipc:///run/data-platform-realtime/bars-green-{shard}-{replica}.ipc' >"${temporary_env}"
chmod 0640 "${temporary_env}"
chown root:dp-realtime "${temporary_env}"
mv -T "${temporary_env}" "${green_env}"

for unit in \
  data-platform-realtime-l2-worker-green.service \
  data-platform-realtime-l2-worker-green-replica.service \
  data-platform-realtime-bar-worker-green.service \
  data-platform-realtime-bar-worker-green-replica.service \
  data-platform-realtime-ws-gateway-green.service \
  data-platform-realtime-ws-gateway-green-replica.service; do
  install -m 0644 -o root -g root \
    "${release_root}/deployment/systemd/${unit}" "/etc/systemd/system/${unit}"
done
install -d -m 2770 -o root -g dp-realtime \
  /var/lib/data-platform/realtime/gateway-audit-green \
  /var/lib/data-platform/realtime/gateway-audit-green-replica \
  /var/lib/data-platform/realtime/deployment/blue-green
install -d -m 0755 /usr/local/libexec
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/switch_realtime_upstream.sh" \
  /usr/local/libexec/data-platform-realtime-switch
install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/rollback_realtime_upstream.sh" \
  /usr/local/libexec/data-platform-realtime-rollback

if [[ -f /etc/data-platform/realtime/ingress-26001-tls-active \
  || -f /etc/data-platform/realtime/ingress-26001-plain-active ]]; then
  # The stable :26001 upstream already follows active.conf. Never
  # resurrect the retired :443 listener during a green candidate install.
  systemctl daemon-reload
  systemd-analyze verify \
    /etc/systemd/system/data-platform-realtime-l2-worker-green.service \
    /etc/systemd/system/data-platform-realtime-l2-worker-green-replica.service \
    /etc/systemd/system/data-platform-realtime-bar-worker-green.service \
    /etc/systemd/system/data-platform-realtime-bar-worker-green-replica.service \
    /etc/systemd/system/data-platform-realtime-ws-gateway-green.service \
    /etc/systemd/system/data-platform-realtime-ws-gateway-green-replica.service
  nginx -t
  echo "QMT_BLUE_GREEN_INSTALL=READY"
  echo "INACTIVE_COLOR=green"
  echo "COMMIT=${expected_commit}"
  echo "CONSOLIDATED_26001=TRUE"
  echo "GREEN_GATEWAYS_STARTED=FALSE"
  echo "OLD_SERVICES_STOPPED=FALSE"
  exit 0
fi
nginx_config=/etc/nginx/conf.d/data-platform-realtime.conf
backup="${nginx_config}.pre-blue-green.$(date -u +%Y%m%dT%H%M%SZ)"
had_nginx_config=false
server_name=$(python3 - <<'PY'
import json
from pathlib import Path

value = json.loads(
    Path("/etc/data-platform/realtime/pki-private/provisioned.json").read_text()
).get("server_name")
if not isinstance(value, str) or not value:
    raise SystemExit("provisioned realtime server name is missing")
print(value)
PY
)
if [[ ! ${server_name} =~ ^[A-Za-z0-9.-]+$ ]]; then
  echo "provisioned realtime server name is invalid" >&2
  exit 1
fi
if [[ -e ${nginx_config} ]]; then
  had_nginx_config=true
  cp --preserve=mode,timestamps "${nginx_config}" "${backup}"
fi
candidate=$(mktemp /etc/nginx/conf.d/.data-platform-realtime.XXXXXX)
trap 'rm -f -- "${candidate}"' EXIT
sed "s/__REALTIME_SERVER_NAME__/${server_name}/g" \
  "${release_root}/deployment/nginx/data-platform-realtime.conf" >"${candidate}"
if grep -F '__REALTIME_SERVER_NAME__' "${candidate}" >/dev/null; then
  echo "blue/green nginx rendering is incomplete" >&2
  exit 1
fi
install -m 0644 -o root -g root "${candidate}" "${nginx_config}"
if ! nginx -t; then
  if [[ -e ${backup} ]]; then
    mv -T "${backup}" "${nginx_config}"
  elif [[ ${had_nginx_config} == false ]]; then
    rm -f -- "${nginx_config}"
  fi
  echo "blue/green nginx installation failed validation; old config restored" >&2
  exit 1
fi
systemctl daemon-reload
systemd-analyze verify \
  /etc/systemd/system/data-platform-realtime-l2-worker-green.service \
  /etc/systemd/system/data-platform-realtime-l2-worker-green-replica.service \
  /etc/systemd/system/data-platform-realtime-bar-worker-green.service \
  /etc/systemd/system/data-platform-realtime-bar-worker-green-replica.service \
  /etc/systemd/system/data-platform-realtime-ws-gateway-green.service \
  /etc/systemd/system/data-platform-realtime-ws-gateway-green-replica.service
if ! systemctl reload nginx; then
  if [[ -e ${backup} ]]; then
    mv -T "${backup}" "${nginx_config}"
  elif [[ ${had_nginx_config} == false ]]; then
    rm -f -- "${nginx_config}"
  fi
  nginx -t && systemctl reload nginx
  echo "blue/green nginx reload failed; old config restored" >&2
  exit 1
fi
rm -f -- "${candidate}"
trap - EXIT

echo "QMT_BLUE_GREEN_INSTALL=READY"
echo "INACTIVE_COLOR=green"
echo "COMMIT=${expected_commit}"
echo "GREEN_GATEWAYS_STARTED=FALSE"
echo "OLD_SERVICES_STOPPED=FALSE"
