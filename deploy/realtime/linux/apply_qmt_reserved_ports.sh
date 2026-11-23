#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: apply_qmt_reserved_ports.sh SOURCE_REPOSITORY EXPECTED_COMMIT (as root)" >&2
  exit 1
fi
source_root=$(realpath "$1")
expected_commit=$2
git_source=(git -c "safe.directory=${source_root}" -C "${source_root}")
if [[ ! -d ${source_root}/.git \
  || $("${git_source[@]}" rev-parse HEAD) != "${expected_commit}" \
  || -n $("${git_source[@]}" status --short) ]]; then
  echo "source repository must be clean and match the expected commit" >&2
  exit 1
fi

destination=/etc/sysctl.d/90-data-platform-qmt-ports.conf
current=$(sysctl -n net.ipv4.ip_local_reserved_ports)
CURRENT="${current}" python3 - "${destination}.tmp.$$" <<'PY'
import os
import sys
from pathlib import Path

ports: set[int] = {58609, 58620, 58621}
for token in filter(None, os.environ["CURRENT"].split(",")):
    bounds = token.split("-", 1)
    first = int(bounds[0])
    last = int(bounds[-1])
    ports.update(range(first, last + 1))
ranges: list[str] = []
start = previous = None
for port in sorted(ports):
    if start is None:
        start = previous = port
    elif port == previous + 1:
        previous = port
    else:
        ranges.append(str(start) if start == previous else f"{start}-{previous}")
        start = previous = port
if start is not None:
    ranges.append(str(start) if start == previous else f"{start}-{previous}")
Path(sys.argv[1]).write_text(
    "net.ipv4.ip_local_reserved_ports = " + ",".join(ranges) + "\n",
    encoding="ascii",
)
PY
chmod 0644 "${destination}.tmp.$$"
chown root:root "${destination}.tmp.$$"
mv -T "${destination}.tmp.$$" "${destination}"
sysctl --load "${destination}" >/dev/null
reserved=$(sysctl -n net.ipv4.ip_local_reserved_ports)
RESERVED="${reserved}" python3 - <<'PY'
import os

ports: set[int] = set()
for token in filter(None, os.environ["RESERVED"].split(",")):
    bounds = token.split("-", 1)
    ports.update(range(int(bounds[0]), int(bounds[-1]) + 1))
assert {58609, 58620, 58621} <= ports
PY
echo "QMT_RESERVED_PORTS=PASS"
echo "PORTS=58609,58620-58621"
