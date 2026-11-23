#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "usage: bootstrap-venv.sh BASE_PYTHON WHEELHOUSE REPOSITORY_ROOT" >&2
  exit 2
fi
base_python="$1"
wheelhouse="$2"
repository_root="$3"
venv_path="${repository_root}/historical/qmt_trade_records/.venv-linux"
if [[ -e "$venv_path" ]]; then
  echo "Dedicated qmt_trade_records Linux venv already exists; refusing to overwrite" >&2
  exit 2
fi

"$base_python" -c 'import sys; assert sys.version_info >= (3, 12); print(sys.executable, sys.version)'
"$base_python" -m venv "$venv_path"
venv_python="${venv_path}/bin/python"
cd "$repository_root"
"$venv_python" -m pip install --no-cache-dir --no-index --find-links "$wheelhouse" 'setuptools>=75'
"$venv_python" -m pip install --no-cache-dir --no-index --find-links "$wheelhouse" '.[qmt-trade-records-linux]'
"$venv_python" -m pip check
"$venv_python" -c 'import psycopg, sys; assert sys.prefix != sys.base_prefix; print(sys.executable, psycopg.__version__)'
