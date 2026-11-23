#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: apply_gateway_shared_zones.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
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

inventory_python=/opt/data-platform/venv-realtime-core/bin/python
connection_count() {
  "${inventory_python}" -m scripts.verify.inventory_stable_26001_connections \
    | "${inventory_python}" -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
}
before_connections=$(connection_count)
stable_conf=/etc/nginx/conf.d/data-platform-stable-26001.conf
fitted_conf=/etc/nginx/conf.d/data-platform-fitted-uds.conf
work_root=$(mktemp -d /run/data-platform-nginx-zones.XXXXXX)
cp -a "${stable_conf}" "${work_root}/stable.conf"
cp -a "${fitted_conf}" "${work_root}/fitted.conf"
restore() {
  rc=$?
  cp -a "${work_root}/stable.conf" "${stable_conf}"
  cp -a "${work_root}/fitted.conf" "${fitted_conf}"
  nginx -t >/dev/null && systemctl reload nginx.service || true
  rm -rf -- "${work_root}"
  exit "${rc}"
}
trap restore ERR INT TERM

install -m 0644 -o root -g root \
  "${source_root}/deployment/nginx/data-platform-stable-26001.conf" "${stable_conf}"
install -m 0644 -o root -g root \
  "${source_root}/deployment/nginx/data-platform-fitted-uds.conf" "${fitted_conf}"
nginx -t
systemctl reload nginx.service
curl --fail --silent --show-error --max-time 3 http://127.0.0.1:26001/health >/dev/null
after_connections=$(connection_count)
if [[ ${after_connections} -lt ${before_connections} ]]; then
  echo "stable WebSocket connection count fell during shared-zone reload" >&2
  false
fi
[[ $(systemctl is-enabled data-platform-realtime.target 2>/dev/null || true) == enabled ]]

rm -rf -- "${work_root}"
trap - ERR INT TERM
echo "GATEWAY_SHARED_ZONES=PASS"
echo "COMMIT=${expected_commit}"
echo "CONNECTIONS_BEFORE=${before_connections}"
echo "CONNECTIONS_AFTER=${after_connections}"
echo "NGINX_RELOADED=TRUE"
echo "WEBSOCKETS_RESTARTED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
