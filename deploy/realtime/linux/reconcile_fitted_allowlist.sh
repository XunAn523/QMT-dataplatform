#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID} -ne 0 || $# -ne 2 || ! $1 =~ ^(check|apply)$ \
  || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
  echo "usage: reconcile_fitted_allowlist.sh check|apply EXPECTED_COMMIT (as root)" >&2
  exit 1
fi

mode=$1
expected_commit=$2
release_root="/opt/data-platform/releases/${expected_commit}"
python_bin="${release_root}/venv/bin/python"
core_env=/etc/data-platform/realtime/core.env
legacy_env=/etc/xuanling/m1-l2-fitted.env
subscription_manifest=/etc/data-platform/realtime/qmt-subscriptions.json
state_root=/var/lib/data-platform/realtime/deployment

if [[ ! -x ${python_bin} || ! -f ${release_root}/.data-platform-release-commit \
  || $(<"${release_root}/.data-platform-release-commit") != "${expected_commit}" ]]; then
  echo "immutable release does not match expected commit" >&2
  exit 1
fi
for path in "${core_env}" "${legacy_env}" "${subscription_manifest}"; do
  if [[ ! -f ${path} ]]; then
    echo "required fitted compatibility input is missing: ${path}" >&2
    exit 1
  fi
done
install -d -m 2770 -o root -g dp-realtime "${state_root}"

"${python_bin}" - "${mode}" "${core_env}" "${legacy_env}" \
  "${subscription_manifest}" "${state_root}" <<'PY'
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import stat
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path


mode, core_name, legacy_name, manifest_name, state_name = sys.argv[1:]
core = Path(core_name)
legacy = Path(legacy_name)
manifest = Path(manifest_name)
state_root = Path(state_name)
symbol_pattern = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")


def env_value(path: Path, key: str) -> tuple[str, list[str]]:
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    values = [line.rstrip("\r\n").split("=", 1)[1] for line in lines if line.startswith(f"{key}=")]
    if len(values) != 1:
        raise SystemExit(f"{path}: expected exactly one {key} entry")
    return values[0], lines


def symbols(value: str, label: str) -> tuple[str, ...]:
    result = tuple(item.strip() for item in value.split(",") if item.strip())
    if not result or len(result) != len(set(result)):
        raise SystemExit(f"{label}: empty or duplicate fitted symbol")
    if any(symbol_pattern.fullmatch(item) is None for item in result):
        raise SystemExit(f"{label}: invalid fitted symbol")
    return result


legacy_value, _ = env_value(legacy, "M1_L2_FITTED_WS_ALLOWED_SYMBOLS")
legacy_symbols = symbols(legacy_value, "legacy allow-list")
candidate_value, core_lines = env_value(core, "DATA_PLATFORM_FITTED_ALLOWED_SYMBOLS")
candidate_symbols = symbols(candidate_value, "candidate allow-list")

document = json.loads(manifest.read_text(encoding="utf-8"))
if document.get("contract_version") != "subscription_parity_manifest.v1":
    raise SystemExit("subscription manifest contract is not approved")
subscriptions = document.get("subscriptions")
if not isinstance(subscriptions, list):
    raise SystemExit("subscription manifest has no subscriptions")
required_periods = ("l2quote", "l2order", "l2transaction")
period_symbols: dict[str, tuple[str, ...]] = {}
for period in required_periods:
    matches = [item for item in subscriptions if isinstance(item, dict) and item.get("period") == period]
    if len(matches) != 1 or not isinstance(matches[0].get("symbols"), list):
        raise SystemExit(f"subscription manifest must contain one {period} lane")
    period_symbols[period] = symbols(
        ",".join(str(item) for item in matches[0]["symbols"]),
        f"subscription manifest {period}",
    )
if any(value != period_symbols[required_periods[0]] for value in period_symbols.values()):
    raise SystemExit("L2 subscription lanes do not have identical ordered symbol parity")
if legacy_symbols != period_symbols[required_periods[0]]:
    raise SystemExit("legacy fitted allow-list differs from the approved L2 subscriptions")

changed = candidate_symbols != legacy_symbols
if mode == "check" and changed:
    raise SystemExit("candidate fitted allow-list differs from the retained contract")
if mode == "apply" and changed:
    source_stat = core.stat()
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = state_root / f"core.env.fitted-allowlist.{timestamp}.bak"
    shutil.copyfile(core, backup)
    os.chown(backup, source_stat.st_uid, source_stat.st_gid)
    os.chmod(backup, stat.S_IMODE(source_stat.st_mode))
    replacement = f"DATA_PLATFORM_FITTED_ALLOWED_SYMBOLS={legacy_value}\n"
    updated = [
        replacement if line.startswith("DATA_PLATFORM_FITTED_ALLOWED_SYMBOLS=") else line
        for line in core_lines
    ]
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=core.parent, delete=False
    ) as handle:
        handle.writelines(updated)
        temporary = Path(handle.name)
    os.chown(temporary, source_stat.st_uid, source_stat.st_gid)
    os.chmod(temporary, stat.S_IMODE(source_stat.st_mode))
    os.replace(temporary, core)

digest = hashlib.sha256(",".join(legacy_symbols).encode("ascii")).hexdigest()
print(
    f"FITTED_ALLOWLIST_RECONCILE=PASS mode={mode} symbols={len(legacy_symbols)} "
    f"changed={str(changed).lower()} sha256={digest}"
)
PY
