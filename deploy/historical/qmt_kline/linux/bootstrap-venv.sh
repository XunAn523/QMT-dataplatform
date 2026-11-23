#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 4 ]]; then
  echo "usage: bootstrap-venv.sh BASE_PYTHON VENV_PATH WHEELHOUSE REPOSITORY_ROOT" >&2
  exit 2
fi
base_python="$1"
venv_path="$2"
wheelhouse="$3"
repository_root="$4"
if [[ -e "${venv_path}" ]]; then
  echo "Dedicated QMT Importer venv path already exists; refusing to overwrite" >&2
  exit 2
fi

"${base_python}" -c 'import sys; assert sys.version_info >= (3, 12); print(sys.executable, sys.version)'
"${base_python}" -m venv "${venv_path}"
venv_python="${venv_path}/bin/python"
cd "${repository_root}"
"${venv_python}" -m pip install --no-cache-dir --no-index --find-links "${wheelhouse}" 'setuptools>=75'
"${venv_python}" -m pip install --no-cache-dir --no-index --find-links "${wheelhouse}" '.[qmt-delivery]'
"${venv_python}" -m pip check
"${venv_python}" -c "import importlib.metadata as m, sys; assert sys.prefix != sys.base_prefix; assert sys.version_info >= (3, 12); print(sys.executable); print({n:m.version(n) for n in ('httpx','pyarrow','pandas','paramiko')})"
