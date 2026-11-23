#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 3 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: provision_realtime_internal_pki.sh SOURCE_REPOSITORY EXPECTED_COMMIT SERVER_NAME (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
server_name=$3
release_root=/opt/data-platform/releases/${expected_commit}
tls_root=/etc/data-platform/realtime/tls
private_root=/etc/data-platform/realtime/pki-private
client_root=/var/lib/data-platform/realtime/secure-client
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) \
  || ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "internal PKI provisioning requires the clean exact immutable release" >&2
  exit 1
fi
if [[ ! ${server_name} =~ ^[A-Za-z0-9.:-]+$ ]]; then
  echo "server name is invalid" >&2
  exit 1
fi
for path in "${tls_root}" "${private_root}" "${client_root}"; do
  if [[ -e ${path} ]]; then
    echo "refusing to overwrite existing PKI path: ${path}" >&2
    exit 1
  fi
done

umask 0077
install -d -m 0700 -o root -g root "${private_root}" "${client_root}"
install -d -m 0750 -o root -g dp-realtime "${tls_root}"
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:4096 \
  -out "${private_root}/ca-key.pem" >/dev/null 2>&1
openssl req -x509 -new -sha256 -days 3650 \
  -key "${private_root}/ca-key.pem" \
  -subj '/CN=Data Platform Realtime Internal CA' \
  -out "${private_root}/ca-cert.pem"

openssl ecparam -name prime256v1 -genkey -noout -out "${tls_root}/server-key.pem"
openssl req -new -key "${tls_root}/server-key.pem" \
  -subj "/CN=${server_name}" -out "${private_root}/server.csr"
if [[ ${server_name} =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]]; then
  san="IP:${server_name}"
else
  san="DNS:${server_name}"
fi
cat >"${private_root}/server.ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=${san}
EOF
openssl x509 -req -sha256 -days 397 \
  -in "${private_root}/server.csr" \
  -CA "${private_root}/ca-cert.pem" -CAkey "${private_root}/ca-key.pem" \
  -CAcreateserial -extfile "${private_root}/server.ext" \
  -out "${private_root}/server-cert.pem" >/dev/null 2>&1
cat "${private_root}/server-cert.pem" "${private_root}/ca-cert.pem" \
  >"${tls_root}/server-chain.pem"
install -m 0644 -o root -g root "${private_root}/ca-cert.pem" "${tls_root}/client-ca.pem"
chmod 0600 "${tls_root}/server-key.pem"
chown root:root "${tls_root}/server-key.pem" "${tls_root}/server-chain.pem" "${tls_root}/client-ca.pem"

# A single root-only acceptance identity proves the complete mTLS/JWT boundary.
# Production consumers should submit their own CSR and receive separate finite
# entitlements; this private key is never printed or committed.
openssl ecparam -name prime256v1 -genkey -noout -out "${client_root}/client-key.pem"
openssl req -new -key "${client_root}/client-key.pem" \
  -subj '/CN=data-platform-acceptance' -out "${private_root}/client.csr"
cat >"${private_root}/client.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
EOF
openssl x509 -req -sha256 -days 397 \
  -in "${private_root}/client.csr" \
  -CA "${private_root}/ca-cert.pem" -CAkey "${private_root}/ca-key.pem" \
  -CAcreateserial -extfile "${private_root}/client.ext" \
  -out "${client_root}/client-cert.pem" >/dev/null 2>&1
install -m 0644 -o root -g root "${private_root}/ca-cert.pem" "${client_root}/ca-cert.pem"
chmod 0600 "${client_root}/client-key.pem"

install -m 0755 -o root -g root \
  "${release_root}/deploy/realtime/linux/manage_realtime_consumer.sh" \
  /usr/local/libexec/data-platform-realtime-consumer
install -m 0755 -o root -g root \
  "${release_root}/scripts/security/issue_realtime_consumer_token.py" \
  /usr/local/libexec/data-platform-realtime-consumer-token.py
/usr/local/libexec/data-platform-realtime-consumer init

issuer=$(sed -n 's/^DATA_PLATFORM_REALTIME_JWT_ISSUER=//p' \
  /etc/data-platform/realtime/core.env | tail -n 1)
audience=$(sed -n 's/^DATA_PLATFORM_REALTIME_JWT_AUDIENCE=//p' \
  /etc/data-platform/realtime/core.env | tail -n 1)
[[ -n ${issuer} && -n ${audience} ]]
"${release_root}/venv/bin/python" \
  "${release_root}/scripts/security/issue_realtime_consumer_token.py" \
  --secret-file /etc/data-platform/realtime/credentials/jwt-hmac-secret \
  --issuer "${issuer}" --audience "${audience}" \
  --subject data-platform-acceptance --mtls-subject CN=data-platform-acceptance \
  --ttl-seconds 86400 --output "${client_root}/token.txt"

bash "${release_root}/deploy/realtime/linux/install_secure_realtime_ingress.sh" \
  "${source_root}" "${expected_commit}" "${server_name}"

openssl verify -CAfile "${client_root}/ca-cert.pem" "${client_root}/client-cert.pem" >/dev/null
openssl s_client -connect "127.0.0.1:443" -servername "${server_name}" \
  -cert "${client_root}/client-cert.pem" -key "${client_root}/client-key.pem" \
  -CAfile "${client_root}/ca-cert.pem" -verify_return_error </dev/null 2>/dev/null \
  | grep -F 'Verify return code: 0 (ok)' >/dev/null

SERVER_NAME="${server_name}" CLIENT_ROOT="${client_root}" \
  "${release_root}/venv/bin/python" - <<'PY'
import json
import os
import ssl
from pathlib import Path
from websockets.sync.client import connect

root = Path(os.environ["CLIENT_ROOT"])
context = ssl.create_default_context(cafile=str(root / "ca-cert.pem"))
context.load_cert_chain(root / "client-cert.pem", root / "client-key.pem")
token = (root / "token.txt").read_text(encoding="ascii").strip()
with connect(
    f"wss://{os.environ['SERVER_NAME']}/ws/l2-book",
    ssl=context,
    additional_headers={"Authorization": f"Bearer {token}"},
    open_timeout=5,
    close_timeout=2,
) as websocket:
    websocket.send(json.dumps({
        "op": "subscribe", "request_id": "secure-ingress-acceptance",
        "source_id": "qmt", "stream": "l2-book",
        "symbols": ["688981.SH"], "depth": 10,
    }))
    response = json.loads(websocket.recv(timeout=5))
    if response.get("event_type") != "control.subscribed":
        raise SystemExit("secure realtime WebSocket subscription was not accepted")
PY

cat >"${private_root}/provisioned.json" <<EOF
{"version":"realtime_internal_pki.v1","release_commit":"${expected_commit}","server_name":"${server_name}"}
EOF
chmod 0600 "${private_root}/provisioned.json"
echo "REALTIME_INTERNAL_PKI=PASS"
echo "COMMIT=${expected_commit}"
echo "SERVER_NAME=${server_name}"
echo "PRIVATE_KEYS_EXPOSED=FALSE"
echo "SECURE_WEBSOCKET_SUBSCRIPTION=PASS"
echo "WEBSOCKETS_RESTARTED=FALSE"
