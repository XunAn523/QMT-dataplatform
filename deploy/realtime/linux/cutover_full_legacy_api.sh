#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 3 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: cutover_full_legacy_api.sh SOURCE_REPOSITORY EXPECTED_COMMIT BASELINE_MANIFEST (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
baseline=$(realpath "$3")
release_root=/opt/data-platform/releases/${expected_commit}
python=${release_root}/venv/bin/python
nginx_conf=/etc/nginx/conf.d/data-platform-stable-26001.conf
state_root=/var/lib/data-platform/realtime/deployment/full-legacy-api
backup=${state_root}/nginx.before.conf
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || $(readlink -f /opt/data-platform/venv-realtime-core) != "${release_root}/venv" ]]; then
  echo "cutover source and immutable runtime must match the expected commit" >&2
  exit 1
fi
for unit in data-platform-legacy-data-api-26011.service data-platform-legacy-factor-ws-26012.service; do
  systemctl is-active --quiet "${unit}"
done
for port in 26013 26014; do
  ! ss -H -lnt "( sport = :${port} )" | grep -q .
done
source_pid=$(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value)
old_archive_pid=$(systemctl show quant-qmt-cold-archive.service -p MainPID --value)
install -d -m 0750 -o root -g dp-realtime "${state_root}"
install -m 0640 -o root -g dp-realtime "${nginx_conf}" "${backup}"
printf '%s\n' "version=full-legacy-api-cutover.v1" "commit=${expected_commit}" \
  "baseline=${baseline}" "status=prepared" >"${state_root}/state"
chmod 0640 "${state_root}/state"; chown root:dp-realtime "${state_root}/state"

rollback() {
  systemctl stop data-platform-realtime-legacy-api.service \
    data-platform-realtime-legacy-factor-api.service \
    data-platform-realtime-legacy-api-replica.service \
    data-platform-realtime-legacy-factor-api-replica.service >/dev/null 2>&1 || true
  systemctl stop data-platform-legacy-data-api-26011.service \
    data-platform-legacy-factor-ws-26012.service >/dev/null 2>&1 || true
  /usr/local/libexec/data-platform-legacy-backend-26011-start "${baseline}" >/dev/null 2>&1 || true
  /usr/local/libexec/data-platform-legacy-factor-ws-backend-26012-start "${baseline}" >/dev/null 2>&1 || true
  install -m 0644 -o root -g root "${backup}" "${nginx_conf}"
  nginx -t >/dev/null 2>&1 && systemctl reload nginx || true
}
trap rollback ERR

systemctl start data-platform-realtime-legacy-api-replica.service \
  data-platform-realtime-legacy-factor-api-replica.service
for port in 26013 26014; do
  for _ in {1..100}; do
    curl -fsS --max-time 1 "http://127.0.0.1:${port}/live" >/dev/null && break
    sleep 0.1
  done
  curl -fsS --max-time 3 "http://127.0.0.1:${port}/openapi.json" >/dev/null
done
"${python}" - <<'PY'
import json, urllib.request
def methods(port):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/openapi.json", timeout=3) as response:
        document=json.load(response)
    return {(method.upper(), path) for path, item in document["paths"].items() for method in item if method in {"get","post","put","patch","delete"}}
old=methods(26011)
for port in (26013,26014):
    assert methods(port) == old and len(old) == 51
PY

install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/data-platform-stable-26001.conf" "${nginx_conf}"
nginx -t
systemctl reload nginx
curl -fsS --max-time 3 http://127.0.0.1:26001/live >/dev/null

systemctl stop data-platform-legacy-data-api-26011.service \
  data-platform-legacy-factor-ws-26012.service
systemctl start data-platform-realtime-legacy-api.service \
  data-platform-realtime-legacy-factor-api.service
for port in 26011 26012; do
  for _ in {1..100}; do
    curl -fsS --max-time 1 "http://127.0.0.1:${port}/live" >/dev/null && break
    sleep 0.1
  done
  curl -fsS --max-time 3 "http://127.0.0.1:${port}/openapi.json" >/dev/null
done
for url in http://127.0.0.1:26001/live http://127.0.0.1:26001/ready; do
  curl -fsS --max-time 3 "${url}" >/dev/null
done
[[ $(systemctl show data-platform-realtime-qmt-source.service -p MainPID --value) == "${source_pid}" ]]
[[ $(systemctl show quant-qmt-cold-archive.service -p MainPID --value) == "${old_archive_pid}" ]]
sed -i 's/^status=prepared$/status=active/' "${state_root}/state"
trap - ERR
echo "FULL_LEGACY_API_CUTOVER=PASS"
echo "COMMIT=${expected_commit}"
echo "HTTP_METHOD_PATHS=51"
echo "SOURCE_PID_CHANGED=FALSE"
echo "OLD_ARCHIVE_PID_CHANGED=FALSE"
echo "AUTO_START_CHANGED=FALSE"

