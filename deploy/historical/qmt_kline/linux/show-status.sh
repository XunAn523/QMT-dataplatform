#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 || "$1" != /* ]]; then
  echo "usage: show-status.sh ABSOLUTE_STATUS_FILE" >&2
  exit 2
fi
[[ -f "$1" && ! -L "$1" ]] || { echo "status file is missing or unsafe" >&2; exit 2; }
python3 -m json.tool "$1"
