#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 ]]; then
  echo "install_linux_l2_candidate.sh must run as root" >&2
  exit 1
fi
if [[ $# -ne 5 ]]; then
  echo "usage: install_linux_l2_candidate.sh SOURCE_REPOSITORY EXPECTED_COMMIT LEGACY_SPEC LEGACY_BASELINE QMT_PYTHON" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
legacy_spec=$(realpath "$3")
legacy_baseline=$(realpath "$4")
qmt_python=$(realpath "$5")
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
if [[ -e /etc/data-platform/realtime/qmt-production-enabled ]]; then
  echo "production source must be disabled during candidate installation" >&2
  exit 1
fi

temporary_evidence=$(mktemp /tmp/data-platform-legacy-guard.XXXXXX.json)
trap 'rm -f -- "${temporary_evidence}" "${temporary_evidence}.sha256"' EXIT
python3 "${source_root}/scripts/verify/verify_legacy_platform_guard.py" \
  --spec "${legacy_spec}" \
  --baseline "${legacy_baseline}" \
  --output "${temporary_evidence}"

"${source_root}/deploy/realtime/linux/install_stage7.sh" "${source_root}" "${qmt_python}"

native_build_output=$("${qmt_python}" "${source_root}/scripts/release/build_native_ingress.py")
native_build=$(printf '%s\n' "${native_build_output}" | tail -n 1)
if [[ ! -f ${native_build} ]]; then
  echo "native ingress build did not produce a loadable artifact" >&2
  exit 1
fi
native_root="/opt/data-platform/native/${expected_commit}"
install -d -m 0755 -o root -g dp-realtime "${native_root}"
install -m 0755 -o root -g dp-realtime "${native_build}" \
  "${native_root}/libdata_platform_fast_ingress.so"
native_sha=$(sha256sum "${native_root}/libdata_platform_fast_ingress.so" | awk '{print $1}')

evidence_root=/var/lib/data-platform/realtime/deployment
installed_spec=/etc/data-platform/realtime/legacy-platform.json
installed_baseline="${evidence_root}/legacy-platform-baseline.json"
if [[ ${legacy_spec} != "$(realpath -m "${installed_spec}")" ]]; then
  install -m 0640 -o root -g dp-realtime "${legacy_spec}" "${installed_spec}"
else
  chown root:dp-realtime "${installed_spec}"
  chmod 0640 "${installed_spec}"
fi
if [[ ${legacy_baseline} != "$(realpath -m "${installed_baseline}")" ]]; then
  install -m 0640 -o root -g dp-realtime "${legacy_baseline}" "${installed_baseline}"
else
  chown root:dp-realtime "${installed_baseline}"
  chmod 0640 "${installed_baseline}"
fi
installed_baseline_sha=$(sha256sum "${installed_baseline}" | awk '{print $1}')
printf '%s  %s\n' "${installed_baseline_sha}" "$(basename "${installed_baseline}")" \
  >"${installed_baseline}.sha256"
chown root:dp-realtime "${installed_baseline}.sha256"
chmod 0640 "${installed_baseline}.sha256"
postinstall_evidence="${evidence_root}/legacy-guard-postinstall-${expected_commit}.json"
python3 "${source_root}/scripts/verify/verify_legacy_platform_guard.py" \
  --spec "${installed_spec}" \
  --baseline "${installed_baseline}" \
  --output "${postinstall_evidence}"
chown root:dp-realtime "${postinstall_evidence}" "${postinstall_evidence}.sha256"
chmod 0640 "${postinstall_evidence}" "${postinstall_evidence}.sha256"

echo "LINUX_L2_CANDIDATE_INSTALL=READY"
echo "COMMIT=${expected_commit}"
echo "SOURCE_STARTED=FALSE"
echo "OLD_SERVICES_RESTARTED=FALSE"
echo "NGINX_RELOADED=FALSE"
echo "LEGACY_GUARD=${postinstall_evidence}"
echo "NATIVE_INGRESS=${native_root}/libdata_platform_fast_ingress.so"
echo "NATIVE_INGRESS_SHA256=${native_sha}"
