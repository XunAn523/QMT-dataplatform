"""Fail-closed Stage 7 evidence manifest and SHA-256 seal."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import date
from pathlib import Path
from time import time_ns


def _sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verified_report(path: Path) -> tuple[dict[str, object], str]:
    if not path.is_file():
        raise RuntimeError(f"evidence file is missing: {path}")
    digest = _sha(path)
    sidecar = path.with_suffix(path.suffix + ".sha256")
    try:
        expected = sidecar.read_text(encoding="ascii").split()[0]
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, IndexError) as error:
        raise RuntimeError(f"evidence cannot be verified: {path}") from error
    if digest != expected or not isinstance(document, dict):
        raise RuntimeError(f"evidence SHA-256 does not match: {path}")
    return document, digest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--linux-report", type=Path, required=True)
    parser.add_argument("--final-report", type=Path, required=True)
    parser.add_argument("--gray-evidence-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    linux, linux_sha = _verified_report(args.linux_report)
    final, final_sha = _verified_report(args.final_report)
    if linux.get("passed") is not True or linux.get("sdk_invoked") is not False:
        raise SystemExit("Linux multi-process evidence is not accepted")
    if final.get("step8_eligible") is not True or final.get("sdk_invoked") is not False:
        raise SystemExit("final Stage 7 gate is not accepted")
    gray = sorted(args.gray_evidence_dir.glob("*.json"))
    if len(gray) < 5:
        raise SystemExit("five gray evidence files are required")
    gray_documents: list[tuple[Path, dict[str, object], str]] = []
    trading_dates: set[str] = set()
    for path in gray:
        document, digest = _verified_report(path)
        trading_date = document.get("trading_date")
        try:
            parsed_date = (
                date.fromisoformat(trading_date)
                if isinstance(trading_date, str)
                else None
            )
        except ValueError:
            parsed_date = None
        if not (
            document.get("acceptance")
            == "qmt-stage7-gray-day-ws-replacement"
            and document.get("source_id") == "qmt"
            and document.get("transport") == "ws-replacement"
            and document.get("sdk_invoked") is False
            and document.get("passed") is True
            and document.get("commit") == linux.get("commit")
            and parsed_date is not None
        ):
            raise SystemExit(f"gray evidence is not accepted: {path}")
        trading_dates.add(parsed_date.isoformat())
        gray_documents.append((path, document, digest))
    if len(trading_dates) < 5:
        raise SystemExit("five distinct gray trading dates are required")
    files = {
        str(args.linux_report.resolve()): linux_sha,
        str(args.final_report.resolve()): final_sha,
        **{
            str(path.resolve()): digest
            for path, _, digest in gray_documents
        },
        **{
            str(path.with_suffix(path.suffix + ".sha256").resolve()): _sha(
                path.with_suffix(path.suffix + ".sha256")
            )
            for path, _, _ in gray_documents
        },
    }
    manifest = {
        "version": "qmt-stage7-evidence-manifest.v1",
        "sealed_at_utc_ns": time_ns(),
        "commit": linux.get("commit"),
        "sdk_invoked": False,
        "step8_eligible": True,
        "files": files,
    }
    encoded = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.output.with_suffix(args.output.suffix + ".tmp")
    temporary.write_text(encoded, encoding="utf-8")
    os.replace(temporary, args.output)
    digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    args.output.with_suffix(args.output.suffix + ".sha256").write_text(
        f"{digest}  {args.output.name}\n", encoding="ascii"
    )
    print(encoded, end="")


if __name__ == "__main__":
    main()
