from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from ..contracts.probe_contract import load_and_validate_probe


def validate_probe_directory(path: Path) -> dict[str, object]:
    root = Path(path).resolve()
    evidence = root / "probe.json"
    digest_path = root / "probe.sha256"
    marker = root / "PROBE_COMPLETE"
    for required in (evidence, digest_path, marker):
        if not required.is_file():
            raise ValueError("probe evidence is incomplete: " + required.name)

    expected = digest_path.read_text(encoding="ascii").strip()
    actual = hashlib.sha256(evidence.read_bytes()).hexdigest()
    if expected != actual:
        raise ValueError("probe.json SHA-256 mismatch")
    document = load_and_validate_probe(evidence)
    return {
        "status": "VALIDATION_PASS",
        "path": str(root),
        "account_id": document["account_id"],
        "account_type": document["account_type"],
        "counts": {
            name: document["queries"][name]["count"]
            for name in ("ACCOUNT", "ORDER", "DEAL")
        },
        "fields": {
            name: document["queries"][name]["fields"]
            for name in ("ACCOUNT", "ORDER", "DEAL")
        },
        "probe_sha256": actual,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Validate QMT trade-detail probe evidence")
    parser.add_argument("probe_directory", type=Path)
    args = parser.parse_args(argv)
    try:
        result = validate_probe_directory(args.probe_directory)
    except Exception as exc:
        print(json.dumps({"status": "VALIDATION_FAIL",
                          "error_type": type(exc).__name__,
                          "error": str(exc)}, ensure_ascii=False, sort_keys=True))
        return 1
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
