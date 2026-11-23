"""Inspect one archived Eastmoney K-line response without network or database I/O."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

KLINE_FIELD_IDS = tuple(f"f{number}" for number in range(51, 62))
_INTEGER_RE = re.compile(r"^-?\d+$")
_DECIMAL_RE = re.compile(r"^-?(?:\d+\.\d*|\d*\.\d+)$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}(?::\d{2})?$")


def inspect_raw_file(path: Path) -> dict[str, object]:
    try:
        body = json.loads(path.read_bytes())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read valid JSON: {exc}") from exc
    if not isinstance(body, dict):
        raise ValueError("response root must be an object")
    data = body.get("data")
    if not isinstance(data, dict):
        raise ValueError("response data must be an object")
    klines = data.get("klines")
    if not isinstance(klines, list) or not klines:
        raise ValueError("response data.klines must be a non-empty list")

    rows: list[list[str]] = []
    for row_number, raw_row in enumerate(klines, start=1):
        if not isinstance(raw_row, str):
            raise ValueError(f"kline row {row_number} must be a string")
        values = raw_row.split(",")
        if len(values) != len(KLINE_FIELD_IDS):
            raise ValueError(
                f"kline row {row_number} has {len(values)} columns; "
                f"expected {len(KLINE_FIELD_IDS)}"
            )
        rows.append(values)

    columns = []
    for position, field_id in enumerate(KLINE_FIELD_IDS):
        values = [row[position] for row in rows]
        columns.append(
            {
                "position": position + 1,
                "source_field": field_id,
                "observed_types": sorted({_observed_type(value) for value in values}),
                "empty_count": sum(value == "" for value in values),
                "sample_values": list(dict.fromkeys(values))[:3],
            }
        )

    return {
        "raw_file": str(path),
        "root_fields": {key: _json_type(value) for key, value in sorted(body.items())},
        "data_fields": {
            key: _json_type(value) for key, value in sorted(data.items()) if key != "klines"
        },
        "row_count": len(rows),
        "column_count": len(KLINE_FIELD_IDS),
        "columns": columns,
    }


def _observed_type(value: str) -> str:
    if value == "":
        return "empty"
    if _DATETIME_RE.fullmatch(value):
        return "datetime_text"
    if _DATE_RE.fullmatch(value):
        return "date_text"
    if _INTEGER_RE.fullmatch(value):
        return "integer_text"
    if _DECIMAL_RE.fullmatch(value):
        return "decimal_text"
    return "text"


def _json_type(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    if isinstance(value, str):
        return "string"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    return type(value).__name__


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect one archived Eastmoney K-line JSON response. No network or DB I/O."
    )
    parser.add_argument("raw_file", type=Path)
    args = parser.parse_args(argv)
    try:
        report = inspect_raw_file(args.raw_file)
    except ValueError as exc:
        print(f"raw inspection failed: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
