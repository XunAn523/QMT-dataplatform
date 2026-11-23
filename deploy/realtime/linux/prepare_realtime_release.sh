#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 3 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: prepare_realtime_release.sh SOURCE_REPOSITORY EXPECTED_COMMIT QMT_PYTHON (as root)" >&2
  exit 1
fi

source_root=$(realpath "$1")
expected_commit=$2
qmt_python=$(realpath "$3")
release_root=/opt/data-platform/releases/${expected_commit}
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")

if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) ]]; then
  echo "source repository must be clean and match the expected commit" >&2
  exit 1
fi
if [[ ! -x ${qmt_python} ]] \
  || ! "${qmt_python}" -c 'import ensurepip, sysconfig; assert sysconfig.get_config_var("SOABI")' >/dev/null 2>&1; then
  echo "approved QMT Python must provide venv and a native extension ABI" >&2
  exit 1
fi

install -d -m 0755 /opt/data-platform/releases
if [[ ! -e ${release_root} ]]; then
  temporary=$(mktemp -d /opt/data-platform/releases/.prepare-${expected_commit}.XXXXXX)
  trap 'rm -rf -- "${temporary}"' EXIT
  # Git records the commit timestamp in every archive entry. A small clock skew
  # between the workstation/Git server and the production host must not turn a
  # valid immutable archive into a failed release preparation. Suppress only
  # GNU tar's timestamp warning; all extraction, checksum, disk and permission
  # errors remain fatal under pipefail.
  "${git_source[@]}" archive --format=tar "${expected_commit}" \
    | tar --warning=no-timestamp -xf - -C "${temporary}"
  printf '%s\n' "${expected_commit}" >"${temporary}/.data-platform-release-commit"
  chmod 0755 "${temporary}"
  mv -T "${temporary}" "${release_root}"
  trap - EXIT
elif [[ ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "existing immutable release does not have the expected commit marker" >&2
  exit 1
fi

core_marker=${release_root}/venv/.data-platform-runtime-ready
if [[ ! -x ${release_root}/venv/bin/python ]]; then
  python3 -m venv "${release_root}/venv"
fi
if [[ ! -e ${core_marker} ]]; then
  "${release_root}/venv/bin/python" -m pip install --disable-pip-version-check "${release_root}"
  "${release_root}/venv/bin/python" -c 'import blake3, jsonschema, pyarrow'
  touch "${core_marker}"
fi

qmt_runtime=${release_root}/venv-qmt
qmt_marker=${qmt_runtime}/.data-platform-qmt-runtime-ready
if [[ ! -x ${qmt_runtime}/bin/python ]]; then
  "${qmt_python}" -m venv "${qmt_runtime}"
fi
if [[ ! -e ${qmt_marker} ]]; then
  "${qmt_runtime}/bin/python" -m pip install --disable-pip-version-check \
    "${release_root}[realtime-control-plane]"
  "${qmt_runtime}/bin/python" -c 'import psycopg, zmq'
  touch "${qmt_marker}"
fi

# Publish both links only after both runtimes are complete. Existing processes
# retain their open executable and module mappings until the controlled roll.
ln -sfn "${release_root}/venv" /opt/data-platform/venv-realtime-core
ln -sfn "${qmt_runtime}" /opt/data-platform/venv-realtime-qmt

echo "REALTIME_RELEASE_PREPARE=PASS"
echo "COMMIT=${expected_commit}"
echo "RUNNING_SERVICES_RESTARTED=FALSE"
echo "PRODUCTION_MARKER_CHANGED=FALSE"
