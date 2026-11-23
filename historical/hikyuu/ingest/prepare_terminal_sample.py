"""Offline provisional Hikyuu encoding; never connects to terminal or database."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import io
import json
import math
from pathlib import Path
import re
import tempfile

TABLES = {"1d": "day_k", "1m": "min_k", "5m": "min5_k"}
SHANGHAI = timezone(timedelta(hours=8))
PRICES = ("open", "high", "low", "close")


def convert(row, code, period, day, *, preserve_ohlc_anomalies=False, snap_amount_float=False):
    if not re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", code):
        raise ValueError("Invalid code")
    fmt = "%Y%m%d" if period == "1d" else "%Y%m%d%H%M%S"
    stamp = row["source_index"]
    parsed = datetime.strptime(stamp, fmt).replace(tzinfo=SHANGHAI)
    if parsed.strftime(fmt) != stamp or parsed.strftime("%Y%m%d") != day:
        raise ValueError("Source date mismatch")
    epoch = int(parsed.timestamp())
    if int(row["time"]) != epoch * 1000:
        raise ValueError("Index/time mismatch")
    values = {key: Decimal(row[key]) for key in (*PRICES, "volume", "amount")}
    if any(not v.is_finite() or v < 0 for v in values.values()):
        raise ValueError("Invalid numeric value")
    if any(values[key] <= 0 for key in PRICES):
        raise ValueError("Invalid OHLC")
    if not preserve_ohlc_anomalies and not (values["low"] <= values["open"] <= values["high"]
            and values["low"] <= values["close"] <= values["high"]):
        raise ValueError("Invalid OHLC")
    if values["volume"] != int(values["volume"]):
        raise ValueError("Noninteger volume")
    symbol, market = code.split(".")
    candidate = {"market": market, "code": symbol, "date": epoch}
    losses = {}
    for key in PRICES:
        candidate[key] = int((values[key] * 1000).to_integral_value(rounding=ROUND_HALF_UP))
        if candidate[key] >= 2**32:
            raise ValueError("Price overflow")
        losses[key] = str(Decimal(candidate[key]) / 1000 - values[key])
    candidate["amount"] = int(values["amount"])
    if snap_amount_float:
        nearest = values["amount"].to_integral_value(rounding=ROUND_HALF_UP)
        floating = float(values["amount"])
        if math.isfinite(floating) and abs(values["amount"]-nearest) <= Decimal.from_float(math.ulp(floating))*2:
            candidate["amount"] = int(nearest)
    candidate["volume"] = int(values["volume"]) * 1000
    if max(candidate["amount"], candidate["volume"]) >= 2**64:
        raise ValueError("Amount/volume overflow")
    losses["amount"] = str(values["amount"] - candidate["amount"])
    return candidate, losses


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    source_path = args.manifest.resolve(strict=True)
    manifest_bytes = source_path.read_bytes()
    manifest = json.loads(manifest_bytes)
    if manifest["status"] != "SAMPLE_COLLECTED_NOT_ACCEPTED":
        raise ValueError("Source sample is not complete")
    periods = [item["period"] for item in manifest["periods"]]
    if sorted(periods) not in (sorted(TABLES), ["1m"]):
        raise ValueError("Expected three periods or 1m only")
    # Verify all inputs before emitting any candidates.
    raw = {}
    for item in manifest["periods"]:
        period = item["period"]
        if item["file"] != period + "-raw.csv":
            raise ValueError("Unexpected input filename")
        payload = (source_path.parent / item["file"]).read_bytes()
        if hashlib.sha256(payload).hexdigest() != item["sha256"]:
            raise ValueError("Source hash mismatch")
        rows = list(csv.DictReader(io.StringIO(payload.decode("utf-8-sig"))))
        if not rows or len(rows) != item["rows"]:
            raise ValueError("Source row count mismatch")
        raw[period] = rows
    output = Path(tempfile.mkdtemp(prefix="candidate_", dir=source_path.parent))
    summaries = []
    for period in periods:
        candidates, rounding = [], []
        previous = None
        unit_evidence = {"shares_1": 0, "shares_100": 0, "evaluated": 0}
        for row in raw[period]:
            candidate, losses = convert(row, manifest["code"], period, manifest["day"])
            if previous is not None and candidate["date"] <= previous:
                raise ValueError("Duplicate or unordered timestamps")
            previous = candidate["date"]
            candidates.append(candidate)
            if any(Decimal(v) != 0 for v in losses.values()):
                rounding.append({"source_index": row["source_index"], "losses": losses})
            volume, amount = Decimal(row["volume"]), Decimal(row["amount"])
            if volume > 0 and amount > 0:
                unit_evidence["evaluated"] += 1
                for scale in (1, 100):
                    implied = amount / (volume * scale)
                    if Decimal(row["low"]) <= implied <= Decimal(row["high"]):
                        unit_evidence["shares_" + str(scale)] += 1
        filename = TABLES[period] + "-candidate.jsonl"
        payload = "".join(json.dumps(v) + "\n" for v in candidates).encode("utf-8")
        (output / filename).write_bytes(payload)
        rows = raw[period]
        aggregate = {
            "open": rows[0]["open"], "high": str(max(Decimal(r["high"]) for r in rows)),
            "low": str(min(Decimal(r["low"]) for r in rows)), "close": rows[-1]["close"],
            "volume": str(sum(Decimal(r["volume"]) for r in rows)),
            "amount": str(sum(Decimal(r["amount"]) for r in rows)),
        }
        summary = {"period": period, "rows": len(rows), "candidate": filename,
                   "sha256": hashlib.sha256(payload).hexdigest(), "aggregate": aggregate,
                   "daily_delta": ({k: str(Decimal(v) - Decimal(raw["1d"][0][k]))
                                    for k, v in aggregate.items()} if "1d" in raw else None),
                   "unit_evidence": unit_evidence, "encoding_losses": rounding,
                   "first_encoded": candidates[0]}
        summaries.append(summary)
        print('{} rows={} encoding_loss_rows={} daily_delta={} unit_evidence={}'.format(
            period, len(rows), len(rounding), json.dumps(summary['daily_delta']),
            json.dumps(unit_evidence)))
    report = {
        "status": "PROVISIONAL_CANDIDATES_NOT_IMPORT_APPROVED",
        "source_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "source_manifest": str(source_path), "periods": summaries,
        "rules": "QMT legacy candidate: prices *1000 HALF_UP; volume *1000; amount truncate; date Unix seconds",
        "limitations": "Equity sample only. Unit price-range evidence assumes amount=CNY; not independent proof. Cross-period differences are diagnostics. No database/client readback or adjustment acceptance.",
    }
    (output / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print("STATUS: " + report["status"])
    print("REPORT: " + str(output / "report.json"))


if __name__ == "__main__":
    main()
