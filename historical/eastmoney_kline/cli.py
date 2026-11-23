"""CLI for bounded, authorization-gated Eastmoney capability probes."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

from .adapters.eastmoney_http import (
    AccessPolicy,
    EastmoneyError,
    EastmoneyHttpAdapter,
    KlineRequest,
)
from .adapters.raw_archive import publish_probe_evidence
from .config import ENABLED_ENV, EastmoneyKlineSettings

PERIODS = {
    "1m": "1",
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "60m": "60",
    "1d": "101",
    "1w": "102",
    "1mo": "103",
}
ADJUSTMENTS = {"none": "0", "qfq": "1", "hfq": "2"}


def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected YYYY-MM-DD") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run one bounded Eastmoney K-line capability probe. Network is fail-closed."
    )
    parser.add_argument("--symbol", required=True, help="canonical symbol, for example 688449.SH")
    parser.add_argument("--secid", required=True, help="verified secid from the controlled catalog")
    parser.add_argument("--klt", choices=list(PERIODS.values()))
    parser.add_argument("--fqt", choices=list(ADJUSTMENTS.values()))
    parser.add_argument("--all-combinations", action="store_true")
    parser.add_argument("--begin", required=True, type=_date)
    parser.add_argument("--end", required=True, type=_date)
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument(
        "--authorization-status",
        default="unapproved",
        choices=["unapproved", "risk_accepted", "approved"],
    )
    parser.add_argument("--authorization-evidence", default="")
    parser.add_argument("--risk-acknowledgement", default="")
    parser.add_argument("--contact", default="")
    parser.add_argument("--max-retries", type=int, choices=[0, 1, 2], default=2)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        settings = EastmoneyKlineSettings.from_env()
    except ValueError as exc:
        print(f"eastmoney probe refused: {exc}", file=sys.stderr)
        return 2
    if not settings.enabled:
        print(f"eastmoney probe disabled: {ENABLED_ENV} is false", file=sys.stderr)
        return 2
    policy = AccessPolicy(
        authorization_status=args.authorization_status,
        authorization_evidence=args.authorization_evidence,
        risk_acknowledgement=args.risk_acknowledgement,
        operation_scope="single_day_probe" if args.begin == args.end else "single_request",
        contact=args.contact,
        max_retries=args.max_retries,
    )
    if args.all_combinations:
        if args.begin != args.end:
            print("eastmoney probe refused: --all-combinations requires one day", file=sys.stderr)
            return 2
        combinations = [
            (period, adjustment, klt, fqt)
            for period, klt in PERIODS.items()
            for adjustment, fqt in ADJUSTMENTS.items()
        ]
    else:
        if args.klt is None or args.fqt is None:
            print("eastmoney probe refused: --klt and --fqt are required", file=sys.stderr)
            return 2
        period = next(name for name, value in PERIODS.items() if value == args.klt)
        adjustment = next(name for name, value in ADJUSTMENTS.items() if value == args.fqt)
        combinations = [(period, adjustment, args.klt, args.fqt)]

    summaries: list[dict[str, object]] = []
    try:
        with EastmoneyHttpAdapter(policy) as adapter:
            for period, adjustment, klt, fqt in combinations:
                request = KlineRequest(
                    secid=args.secid,
                    klt=klt,
                    fqt=fqt,
                    begin=args.begin,
                    end=args.end,
                )
                result = adapter.fetch(request)
                entry = publish_probe_evidence(
                    output_root=args.output_root,
                    symbol=args.symbol,
                    trade_date=args.begin,
                    period=period,
                    adjustment=adjustment,
                    request=request,
                    result=result,
                )
                summaries.append(entry)
                target_row_count = int(
                    entry.get(
                        "target_row_count",
                        entry["row_count"] if entry["target_date_present"] else 0,
                    )
                )
                if target_row_count == 0:
                    raise InvalidProbeDate(
                        f"{period}/{adjustment} returned no rows for {args.begin.isoformat()}; "
                        f"observed dates: {entry['observed_dates']}"
                    )
    except (EastmoneyError, ValueError) as exc:
        print(f"eastmoney probe refused: {exc}", file=sys.stderr)
        return 2
    print(
        json.dumps(
            {
                "saved": len(summaries),
                "output_root": str(args.output_root),
                "entries": summaries,
            },
            ensure_ascii=False,
        )
    )
    return 0


class InvalidProbeDate(EastmoneyError):
    """The source returned no rows for the requested day; evidence is saved first."""


if __name__ == "__main__":
    raise SystemExit(main())
