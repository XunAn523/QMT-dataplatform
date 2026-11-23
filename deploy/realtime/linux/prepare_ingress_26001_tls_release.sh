#!/usr/bin/env bash
set -euo pipefail

# Materialize configuration and verification code without changing the
# running core/QMT virtualenv links or restarting any process.
if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: prepare_ingress_26001_tls_release.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 2
fi

source_root=$(realpath "$1")
expected_commit=$2
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
[[ -d ${source_root}/.git \
  && $("${git_source[@]}" rev-parse HEAD) == "${expected_commit}" \
  && $("${git_source[@]}" rev-parse origin/dev) == "${expected_commit}" \
  && -z $("${git_source[@]}" status --short) ]]

install -d -m 0755 /opt/data-platform/releases
if [[ ! -e ${release_root} ]]; then
  temporary=$(mktemp -d "/opt/data-platform/releases/.ingress-${expected_commit}.XXXXXX")
  trap 'rm -rf -- "${temporary}"' EXIT
  "${git_source[@]}" archive --format=tar "${expected_commit}" \
    | tar --warning=no-timestamp -xf - -C "${temporary}"
  printf '%s\n' "${expected_commit}" >"${temporary}/.data-platform-release-commit"
  chmod 0755 "${temporary}"
  mv -T "${temporary}" "${release_root}"
  trap - EXIT
elif [[ ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "existing immutable release marker does not match" >&2
  exit 1
fi

echo "INGRESS_RELEASE_PREPARE=PASS"
echo "COMMIT=${expected_commit}"
echo "RUNNING_SERVICES_RESTARTED=FALSE"
echo "RUNTIME_LINKS_CHANGED=FALSE"
