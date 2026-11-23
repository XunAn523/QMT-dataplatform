#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -lt 1 ]]; then
  echo "usage: manage_realtime_consumer.sh init|issue ID [TTL]|token ID [TTL]|renew ID [TTL]|enable-renewal ID [TTL]|disable-renewal ID|revoke ID|list|check" >&2
  exit 2
fi
action=$1
consumer_id=${2:-}
ttl=${3:-3600}
config_root=/etc/data-platform/realtime
pki_root=${config_root}/pki-private
tls_root=${config_root}/tls
db_root=${pki_root}/consumer-ca-db
consumer_root=/var/lib/data-platform/realtime/consumers
history_root=${consumer_root}/history
ca_config=${pki_root}/consumer-ca.cnf
token_tool=/usr/local/libexec/data-platform-realtime-consumer-token.py
entitlement_root=${config_root}/consumer-entitlements

validate_id() {
  [[ $1 =~ ^[a-z0-9][a-z0-9-]{1,62}$ ]] || {
    echo "consumer id must be 2..63 lowercase letters, digits or hyphens" >&2
    exit 2
  }
}

initialize_ca() {
  for path in "${pki_root}/ca-key.pem" "${pki_root}/ca-cert.pem"; do
    [[ -f ${path} ]] || { echo "consumer CA material is missing" >&2; exit 1; }
  done
  install -d -m 0700 -o root -g root "${db_root}" "${db_root}/newcerts"
  install -d -m 0700 -o root -g root "${consumer_root}" "${history_root}"
  install -d -m 0750 -o root -g dp-realtime "${entitlement_root}"
  touch "${db_root}/index.txt"
  chmod 0600 "${db_root}/index.txt"
  printf 'unique_subject = no\n' >"${db_root}/index.txt.attr"
  chmod 0600 "${db_root}/index.txt.attr"
  if [[ ! -s ${db_root}/serial ]]; then
    openssl rand -hex 16 | tr '[:lower:]' '[:upper:]' >"${db_root}/serial"
  fi
  [[ -s ${db_root}/crlnumber ]] || printf '1000\n' >"${db_root}/crlnumber"
  chmod 0600 "${db_root}/serial" "${db_root}/crlnumber"
  cat >"${ca_config}" <<EOF
[ ca ]
default_ca = consumer_ca
[ consumer_ca ]
dir = ${db_root}
database = \$dir/index.txt
new_certs_dir = \$dir/newcerts
certificate = ${pki_root}/ca-cert.pem
private_key = ${pki_root}/ca-key.pem
serial = \$dir/serial
crlnumber = \$dir/crlnumber
default_md = sha256
default_days = 90
default_crl_days = 30
unique_subject = no
policy = policy_any
x509_extensions = client_cert
[ policy_any ]
commonName = supplied
[ client_cert ]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = clientAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
EOF
  chmod 0600 "${ca_config}"
  existing=${consumer_root%/consumers}/secure-client/client-cert.pem
  if [[ ! -s ${db_root}/index.txt && -f ${existing} ]]; then
    serial=$(openssl x509 -in "${existing}" -noout -serial | cut -d= -f2 | tr '[:lower:]' '[:upper:]')
    expires=$(date -u -d "$(openssl x509 -in "${existing}" -noout -enddate | cut -d= -f2-)" +%y%m%d%H%M%SZ)
    printf 'V\t%s\t\t%s\tunknown\t/CN=data-platform-acceptance\n' "${expires}" "${serial}" >>"${db_root}/index.txt"
  fi
}

publish_renewal_entitlement() {
  local id=$1 enabled=$2 lifetime=$3 temporary
  [[ ${lifetime} =~ ^[0-9]+$ && ${lifetime} -ge 60 && ${lifetime} -le 86400 ]] || {
    echo "renewal token TTL must be between 60 and 86400 seconds" >&2
    exit 2
  }
  temporary=$(mktemp "${entitlement_root}/.${id}.XXXXXX")
  CONSUMER_ID="${id}" ENABLED="${enabled}" TTL="${lifetime}" OUTPUT="${temporary}" python3 - <<'PY'
import json, os
from pathlib import Path

document = {
    "version": 1,
    "enabled": os.environ["ENABLED"] == "true",
    "consumer_id": os.environ["CONSUMER_ID"],
    "mtls_subject": f'CN={os.environ["CONSUMER_ID"]}',
    "token_ttl_seconds": int(os.environ["TTL"]),
    "sources": ["qmt"],
    "streams": ["raw", "l2-book", "bars"],
    "symbols": None,
    "max_depth": 10,
    "periods": ["1m", "5m", "15m", "30m", "60m"],
}
Path(os.environ["OUTPUT"]).write_text(
    json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
    encoding="utf-8",
)
PY
  chown root:dp-realtime "${temporary}"
  chmod 0640 "${temporary}"
  mv -T "${temporary}" "${entitlement_root}/${id}.json"
}

update_metadata_renewal() {
  local metadata=$1 enabled=$2 lifetime=$3
  CONSUMER_METADATA="${metadata}" ENABLED="${enabled}" TTL="${lifetime}" python3 - <<'PY'
import json, os, time
from pathlib import Path
p=Path(os.environ['CONSUMER_METADATA']); x=json.loads(p.read_text()); x['token_renewal_enabled']=os.environ['ENABLED']=='true'; x['renewal_token_ttl_seconds']=int(os.environ['TTL']); x['token_renewal_updated_at_epoch']=int(time.time()); p.write_text(json.dumps(x,sort_keys=True,separators=(',',':'))+'\n'); os.chmod(p,0o600)
PY
}

publish_crl() {
  local temporary
  temporary=$(mktemp "${tls_root}/.client-crl.XXXXXX")
  openssl ca -batch -config "${ca_config}" -gencrl -out "${temporary}" >/dev/null 2>&1
  crl_next=$(openssl crl -in "${temporary}" -noout -nextupdate | cut -d= -f2-)
  [[ $(date -u -d "${crl_next}" +%s) -ge $(( $(date -u +%s) + 604800 )) ]]
  install -m 0644 -o root -g root "${temporary}" "${tls_root}/client-crl.pem"
  rm -f -- "${temporary}"
}

issue_material() {
  local destination=$1 id=$2 lifetime=$3
  [[ ${lifetime} =~ ^[0-9]+$ && ${lifetime} -ge 60 && ${lifetime} -le 86400 ]] || {
    echo "token TTL must be between 60 and 86400 seconds" >&2
    exit 2
  }
  install -d -m 0700 -o root -g root "${destination}"
  openssl ecparam -name prime256v1 -genkey -noout -out "${destination}/client-key.pem"
  openssl req -new -key "${destination}/client-key.pem" -subj "/CN=${id}" -out "${destination}/client.csr"
  openssl ca -batch -config "${ca_config}" -extensions client_cert -days 90 \
    -in "${destination}/client.csr" -out "${destination}/client-cert.pem" >/dev/null 2>&1
  rm -f -- "${destination}/client.csr"
  install -m 0644 -o root -g root "${pki_root}/ca-cert.pem" "${destination}/ca-cert.pem"
  issuer=$(sed -n 's/^DATA_PLATFORM_REALTIME_JWT_ISSUER=//p' "${config_root}/core.env" | tail -n 1)
  audience=$(sed -n 's/^DATA_PLATFORM_REALTIME_JWT_AUDIENCE=//p' "${config_root}/core.env" | tail -n 1)
  [[ -n ${issuer} && -n ${audience} && -x /opt/data-platform/venv-realtime-core/bin/python && -f ${token_tool} ]]
  /opt/data-platform/venv-realtime-core/bin/python "${token_tool}" \
    --secret-file "${config_root}/credentials/jwt-hmac-secret" \
    --issuer "${issuer}" --audience "${audience}" --subject "${id}" \
    --mtls-subject "CN=${id}" --ttl-seconds "${lifetime}" \
    --output "${destination}/token.txt" >/dev/null
  chmod 0600 "${destination}/client-key.pem" "${destination}/client-cert.pem" "${destination}/token.txt"
  ID="${id}" TTL="${lifetime}" DESTINATION="${destination}" python3 - <<'PY'
import json, os, subprocess, time
from pathlib import Path
p=Path(os.environ['DESTINATION']); cert=p/'client-cert.pem'
def value(flag):
    return subprocess.check_output(['openssl','x509','-in',str(cert),'-noout',flag],text=True).strip().split('=',1)[-1]
doc={'version':'realtime_consumer_identity.v1','consumer_id':os.environ['ID'],'mtls_subject':f"CN={os.environ['ID']}",'serial':value('-serial').upper(),'certificate_not_after':value('-enddate'),'token_ttl_seconds':int(os.environ['TTL']),'issued_at_epoch':int(time.time()),'revoked':False}
(p/'metadata.json').write_text(json.dumps(doc,sort_keys=True,separators=(',',':'))+'\n')
os.chmod(p/'metadata.json',0o600)
PY
}

refresh_token() {
  local destination=$1 id=$2 lifetime=$3 temporary
  [[ ${lifetime} =~ ^[0-9]+$ && ${lifetime} -ge 60 && ${lifetime} -le 86400 ]]
  temporary=${destination}/.token.$$
  rm -f -- "${temporary}"
  issuer=$(sed -n 's/^DATA_PLATFORM_REALTIME_JWT_ISSUER=//p' "${config_root}/core.env" | tail -n 1)
  audience=$(sed -n 's/^DATA_PLATFORM_REALTIME_JWT_AUDIENCE=//p' "${config_root}/core.env" | tail -n 1)
  /opt/data-platform/venv-realtime-core/bin/python "${token_tool}" \
    --secret-file "${config_root}/credentials/jwt-hmac-secret" \
    --issuer "${issuer}" --audience "${audience}" --subject "${id}" \
    --mtls-subject "CN=${id}" --ttl-seconds "${lifetime}" --output "${temporary}" >/dev/null
  chmod 0600 "${temporary}"
  mv -T "${temporary}" "${destination}/token.txt"
  CONSUMER_METADATA="${destination}/metadata.json" TTL="${lifetime}" python3 - <<'PY'
import json, os, time
from pathlib import Path
p=Path(os.environ['CONSUMER_METADATA']); x=json.loads(p.read_text()); x['token_ttl_seconds']=int(os.environ['TTL']); x['token_issued_at_epoch']=int(time.time()); p.write_text(json.dumps(x,sort_keys=True,separators=(',',':'))+'\n'); os.chmod(p,0o600)
PY
}

reload_nginx() {
  nginx -t
  systemctl reload nginx.service
}

wait_for_revocation() {
  local certificate=$1 private_key=$2 ca_certificate=$3 server_name status
  server_name=$(python3 - <<'PY'
import json
from pathlib import Path

print(json.loads(Path("/etc/data-platform/realtime/pki-private/provisioned.json").read_text())["server_name"])
PY
)
  for _ in $(seq 1 40); do
    status=$(curl --silent --show-error --tlsv1.3 \
      --cert "${certificate}" --key "${private_key}" --cacert "${ca_certificate}" \
      "https://${server_name}/ws/l2-book" --resolve "${server_name}:443:127.0.0.1" \
      --output /dev/null --write-out '%{http_code}' 2>/dev/null || true)
    [[ ${status} == 400 ]] && return 0
    sleep 0.25
  done
  echo "revoked consumer certificate is still accepted by Nginx" >&2
  return 1
}

# The trusted-intranet deployment still monitors the server-side TLS
# certificate, but that read-only probe must not initialize or mutate the
# retired consumer-identity CA database.  Keep CA setup scoped to lifecycle
# actions that actually issue, renew or revoke an identity.
case "${action}" in
  check|list) ;;
  *) initialize_ca ;;
esac
case "${action}" in
  init)
    publish_crl
    echo "REALTIME_CONSUMER_CA=READY"
    ;;
  issue)
    validate_id "${consumer_id}"
    destination=${consumer_root}/${consumer_id}
    [[ ! -e ${destination} ]] || { echo "consumer identity already exists" >&2; exit 1; }
    temporary=$(mktemp -d "${consumer_root}/.${consumer_id}.issue.XXXXXX")
    trap 'rm -rf -- "${temporary}"' EXIT
    issue_material "${temporary}" "${consumer_id}" "${ttl}"
    mv -T "${temporary}" "${destination}"
    trap - EXIT
    publish_crl
    echo "REALTIME_CONSUMER_IDENTITY=ISSUED"
    echo "CONSUMER_ID=${consumer_id}"
    ;;
  token)
    validate_id "${consumer_id}"
    destination=${consumer_root}/${consumer_id}
    [[ -f ${destination}/client-cert.pem && -f ${destination}/metadata.json ]] || { echo "active consumer identity is missing" >&2; exit 1; }
    revoked=$(python3 -c 'import json,sys; print(str(json.load(open(sys.argv[1])).get("revoked",False)).lower())' "${destination}/metadata.json")
    [[ ${revoked} != true ]] || { echo "consumer identity is revoked" >&2; exit 1; }
    refresh_token "${destination}" "${consumer_id}" "${ttl}"
    echo "REALTIME_CONSUMER_TOKEN=REFRESHED"
    echo "CONSUMER_ID=${consumer_id}"
    ;;
  enable-renewal)
    validate_id "${consumer_id}"
    destination=${consumer_root}/${consumer_id}
    [[ -f ${destination}/client-cert.pem && -f ${destination}/metadata.json ]] || { echo "active consumer identity is missing" >&2; exit 1; }
    revoked=$(python3 -c 'import json,sys; print(str(json.load(open(sys.argv[1])).get("revoked",False)).lower())' "${destination}/metadata.json")
    [[ ${revoked} != true ]] || { echo "consumer identity is revoked" >&2; exit 1; }
    publish_renewal_entitlement "${consumer_id}" true "${ttl}"
    update_metadata_renewal "${destination}/metadata.json" true "${ttl}"
    echo "REALTIME_CONSUMER_TOKEN_RENEWAL=ENABLED"
    echo "CONSUMER_ID=${consumer_id}"
    ;;
  disable-renewal)
    validate_id "${consumer_id}"
    destination=${consumer_root}/${consumer_id}
    [[ -f ${destination}/metadata.json ]] || { echo "consumer identity is missing" >&2; exit 1; }
    existing_ttl=$(python3 -c 'import json,sys; print(int(json.load(open(sys.argv[1])).get("renewal_token_ttl_seconds",86400)))' "${destination}/metadata.json")
    publish_renewal_entitlement "${consumer_id}" false "${existing_ttl}"
    update_metadata_renewal "${destination}/metadata.json" false "${existing_ttl}"
    echo "REALTIME_CONSUMER_TOKEN_RENEWAL=DISABLED"
    echo "CONSUMER_ID=${consumer_id}"
    ;;
  renew)
    validate_id "${consumer_id}"
    current=${consumer_root}/${consumer_id}
    [[ -f ${current}/client-cert.pem ]] || { echo "active consumer identity is missing" >&2; exit 1; }
    temporary=$(mktemp -d "${consumer_root}/.${consumer_id}.renew.XXXXXX")
    trap 'rm -rf -- "${temporary}"' EXIT
    issue_material "${temporary}" "${consumer_id}" "${ttl}"
    openssl ca -batch -config "${ca_config}" -revoke "${current}/client-cert.pem" -crl_reason superseded >/dev/null 2>&1
    stamp=$(date -u +%Y%m%dT%H%M%SZ)
    install -d -m 0700 -o root -g root "${history_root}/${consumer_id}"
    mv "${current}" "${history_root}/${consumer_id}/${stamp}"
    mv -T "${temporary}" "${current}"
    trap - EXIT
    publish_crl
    reload_nginx
    wait_for_revocation \
      "${history_root}/${consumer_id}/${stamp}/client-cert.pem" \
      "${history_root}/${consumer_id}/${stamp}/client-key.pem" \
      "${history_root}/${consumer_id}/${stamp}/ca-cert.pem"
    echo "REALTIME_CONSUMER_IDENTITY=RENEWED"
    echo "CONSUMER_ID=${consumer_id}"
    ;;
  revoke)
    validate_id "${consumer_id}"
    current=${consumer_root}/${consumer_id}
    [[ -f ${current}/client-cert.pem ]] || { echo "active consumer identity is missing" >&2; exit 1; }
    publish_renewal_entitlement "${consumer_id}" false 86400
    openssl ca -batch -config "${ca_config}" -revoke "${current}/client-cert.pem" -crl_reason cessationOfOperation >/dev/null 2>&1
    publish_crl
    [[ ! -f ${current}/token.txt ]] || mv "${current}/token.txt" "${current}/token.revoked"
    chmod 000 "${current}/token.revoked" 2>/dev/null || true
    CONSUMER_METADATA="${current}/metadata.json" python3 - <<'PY'
import json, os, time
from pathlib import Path
p=Path(os.environ['CONSUMER_METADATA']); x=json.loads(p.read_text()); x['revoked']=True; x['revoked_at_epoch']=int(time.time()); p.write_text(json.dumps(x,sort_keys=True,separators=(',',':'))+'\n'); os.chmod(p,0o600)
PY
    reload_nginx
    wait_for_revocation \
      "${current}/client-cert.pem" "${current}/client-key.pem" "${current}/ca-cert.pem"
    echo "REALTIME_CONSUMER_IDENTITY=REVOKED"
    echo "CONSUMER_ID=${consumer_id}"
    ;;
  list)
    find "${consumer_root}" -mindepth 2 -maxdepth 2 -name metadata.json -type f -print0 | sort -z | xargs -0 -r -n1 cat
    ;;
  check)
    server_chain=${tls_root}/server-chain.pem
    server_key=${tls_root}/server-key.pem
    [[ -f ${server_chain} && -f ${server_key} ]]
    openssl x509 -in "${server_chain}" -checkend 1209600 -noout >/dev/null
    certificate_key=$(openssl x509 -in "${server_chain}" -pubkey -noout \
      | openssl pkey -pubin -outform DER 2>/dev/null | sha256sum | cut -d' ' -f1)
    private_key=$(openssl pkey -in "${server_key}" -pubout -outform DER 2>/dev/null \
      | sha256sum | cut -d' ' -f1)
    [[ ${certificate_key} == "${private_key}" ]]
    echo "REALTIME_SERVER_CREDENTIALS=HEALTHY"
    ;;
  *) echo "unsupported consumer lifecycle action" >&2; exit 2 ;;
esac
