#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 3 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: install_secure_realtime_ingress.sh SOURCE_REPOSITORY EXPECTED_COMMIT SERVER_NAME (as root)" >&2
  exit 1
fi
if [[ -f /etc/data-platform/realtime/ingress-26001-tls-active \
  || -f /etc/data-platform/realtime/ingress-26001-plain-active ]]; then
  echo "the :443 installer is retired while consolidated :26001 is active" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
server_name=$3
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
config_root=/etc/data-platform/realtime
tls_root=${config_root}/tls
upstream_root=${config_root}/nginx/upstreams
active_upstream=${upstream_root}/active.conf
server_chain=${tls_root}/server-chain.pem
server_key=${tls_root}/server-key.pem
nginx_config=/etc/nginx/conf.d/data-platform-realtime.conf

if [[ ! ${server_name} =~ ^[A-Za-z0-9.-]+$ \
  || ${server_name} == realtime.example.invalid \
  || ${server_name} == _ \
  || ${server_name} == .* \
  || ${server_name} == *. ]]; then
  echo "a non-placeholder DNS name or IP address is required" >&2
  exit 1
fi
if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n "$("${git_source[@]}" status --short)" \
  || ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "source and immutable release must be clean and match the expected commit" >&2
  exit 1
fi
for path in "${server_chain}" "${server_key}"; do
  if [[ ! -f ${path} ]]; then
    echo "required TLS material is missing: ${path}" >&2
    exit 1
  fi
done
if [[ $(stat -c '%U' "${server_key}") != root \
  || -n $(find "${server_key}" -maxdepth 0 -perm /037 -print -quit) ]]; then
  echo "server private key must be root-owned and inaccessible to other users" >&2
  exit 1
fi

openssl x509 -in "${server_chain}" -noout >/dev/null
openssl x509 -in "${server_chain}" -checkend 604800 -noout >/dev/null
openssl pkey -in "${server_key}" -noout >/dev/null
certificate_key=$(
  openssl x509 -in "${server_chain}" -pubkey -noout \
    | openssl pkey -pubin -outform DER 2>/dev/null \
    | sha256sum | cut -d' ' -f1
)
private_key=$(
  openssl pkey -in "${server_key}" -pubout -outform DER 2>/dev/null \
    | sha256sum | cut -d' ' -f1
)
if [[ ${certificate_key} != "${private_key}" ]]; then
  echo "server certificate and private key do not match" >&2
  exit 1
fi
if [[ ${server_name} =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ || ${server_name} == *:* ]]; then
  openssl x509 -in "${server_chain}" -checkip "${server_name}" -noout >/dev/null
else
  openssl x509 -in "${server_chain}" -checkhost "${server_name}" -noout >/dev/null
fi

install -d -m 0750 -o root -g dp-realtime \
  "${config_root}" "${tls_root}" "${upstream_root}"
if [[ -e ${active_upstream} || -L ${active_upstream} ]]; then
  active_target=$(readlink -f "${active_upstream}" || true)
  if [[ ! -L ${active_upstream} \
    || ( ${active_target} != "${upstream_root}/blue.conf" \
      && ${active_target} != "${upstream_root}/green.conf" ) ]]; then
    echo "active realtime upstream is not a controlled blue/green symlink" >&2
    exit 1
  fi
fi
install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/realtime-upstreams/blue.conf" \
  "${upstream_root}/blue.conf"
install -m 0644 -o root -g root \
  "${release_root}/deployment/nginx/realtime-upstreams/green.conf" \
  "${upstream_root}/green.conf"
if [[ ! -e ${active_upstream} && ! -L ${active_upstream} ]]; then
  ln -s "${upstream_root}/blue.conf" "${active_upstream}"
fi
candidate=$(mktemp /etc/nginx/conf.d/.data-platform-realtime.XXXXXX)
backup=
had_config=false
trap 'rm -f -- "${candidate}"' EXIT
sed "s/__REALTIME_SERVER_NAME__/${server_name}/g" \
  "${release_root}/deployment/nginx/data-platform-realtime.conf" >"${candidate}"
if grep -F '__REALTIME_SERVER_NAME__' "${candidate}" >/dev/null; then
  echo "secure ingress template rendering is incomplete" >&2
  exit 1
fi
chmod 0644 "${candidate}"
chown root:root "${candidate}"

if [[ -e ${nginx_config} ]]; then
  had_config=true
  backup="${nginx_config}.pre-secure.$(date -u +%Y%m%dT%H%M%SZ)"
  cp --preserve=mode,timestamps "${nginx_config}" "${backup}"
fi
before_connections=$(
  "${release_root}/venv/bin/python" \
    -m scripts.verify.inventory_stable_26001_connections \
    | "${release_root}/venv/bin/python" \
      -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
install -m 0644 -o root -g root "${candidate}" "${nginx_config}"
if ! nginx -t; then
  if [[ ${had_config} == true ]]; then
    mv -T "${backup}" "${nginx_config}"
  else
    rm -f -- "${nginx_config}"
  fi
  echo "secure ingress failed Nginx validation; previous configuration restored" >&2
  exit 1
fi
if ! systemctl reload nginx.service; then
  if [[ ${had_config} == true ]]; then
    mv -T "${backup}" "${nginx_config}"
  else
    rm -f -- "${nginx_config}"
  fi
  nginx -t && systemctl reload nginx.service
  echo "secure ingress reload failed; previous configuration restored" >&2
  exit 1
fi
ingress_ready() {
  local listener tls_status
  listener=$(ss -H -lnt 'sport = :443')
  tls_status=$(curl --silent --show-error --max-time 5 \
    --cacert "${server_chain}" \
    --resolve "${server_name}:443:192.168.251.1" \
    --output /dev/null --write-out '%{http_code}' \
    "https://${server_name}/" || true)
  grep -F '192.168.251.1:443' <<<"${listener}" >/dev/null \
    && ! grep -E '(^|[[:space:]])(0\.0\.0\.0|\*|\[::\]):443([[:space:]]|$)' \
      <<<"${listener}" >/dev/null \
    && [[ ${tls_status} == 404 ]] \
    && curl --fail --silent --max-time 3 http://127.0.0.1:26001/health >/dev/null
}

socket_migration=none
if ! ingress_ready && (( before_connections == 0 )); then
  # A legacy wildcard :443 socket cannot be changed to the private address by
  # graceful reload because the old workers still own the overlapping socket.
  # Permit the one-time socket migration only with zero stable WS consumers.
  systemctl restart nginx.service
  socket_migration=controlled_restart_zero_connections
fi
if ! ingress_ready; then
  if [[ ${had_config} == true ]]; then
    mv -T "${backup}" "${nginx_config}"
  else
    rm -f -- "${nginx_config}"
  fi
  if [[ ${socket_migration} == controlled_restart_zero_connections ]]; then
    nginx -t && systemctl restart nginx.service
  else
    nginx -t && systemctl reload nginx.service
  fi
  echo "trusted-intranet ingress binding or anonymous TLS probe failed; previous configuration restored" >&2
  exit 1
fi
after_connections=$(
  "${release_root}/venv/bin/python" \
    -m scripts.verify.inventory_stable_26001_connections \
    | "${release_root}/venv/bin/python" \
      -c 'import json,sys; print(json.load(sys.stdin)["established_total"])'
)
if (( after_connections < before_connections )); then
  if [[ ${had_config} == true ]]; then
    mv -T "${backup}" "${nginx_config}"
  else
    rm -f -- "${nginx_config}"
  fi
  nginx -t && systemctl reload nginx.service
  echo "stable WebSocket connection count fell; secure ingress rolled back" >&2
  exit 1
fi

echo "REALTIME_TRUSTED_INTRANET_INGRESS=PASS"
echo "COMMIT=${expected_commit}"
echo "SERVER_NAME=${server_name}"
echo "CONNECTIONS_BEFORE=${before_connections}"
echo "CONNECTIONS_AFTER=${after_connections}"
echo "NGINX_SOCKET_MIGRATION=${socket_migration}"
echo "WEBSOCKETS_RESTARTED=FALSE"
echo "AUTO_START_CHANGED=FALSE"
