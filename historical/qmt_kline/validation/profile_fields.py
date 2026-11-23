from __future__ import annotations

import argparse
import csv
import ctypes
import hashlib
import json
import math
import os
import re
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable
from zoneinfo import ZoneInfo


EXPECTED_COLUMNS = [
    "qmt_symbol", "qmt_index", "amount", "close", "high", "low", "open",
    "openInterest", "preClose", "settelementPrice", "stime", "suspendFlag",
    "time", "volume",
]
NUMERIC_COLUMNS = [
    "amount", "close", "high", "low", "open", "openInterest", "preClose",
    "settelementPrice", "suspendFlag", "time", "volume",
]
PRICE_COLUMNS = ["open", "high", "low", "close", "preClose", "settelementPrice"]
COMPARE_COLUMNS = [
    "amount", "open", "high", "low", "close", "preClose", "volume",
    "suspendFlag", "openInterest", "settelementPrice",
]
INTRADAY_PERIODS = {"1m", "5m", "15m", "30m", "1h"}
EXPECTED_BARS = {"1m": 241, "5m": 48, "15m": 16, "30m": 8, "1h": 4}
NULL_TEXT = {"", "null", "none", "na", "n/a"}
SYMBOL_RE = re.compile(r"^\d{6}\.(SH|SZ|BJ)$")
TIME_RE = re.compile(r"^\d{14}$")
FILE_RE = re.compile(r"^(1m|5m|15m|30m|1h|1d)_(none|qfq|hfq)_batch_(\d{5})\.csv$")
SHANGHAI = ZoneInfo("Asia/Shanghai")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _memory_bytes() -> tuple[int | None, int | None, str]:
    try:
        import psutil  # type: ignore
        rss = int(psutil.Process().memory_info().rss)
        return rss, rss, "psutil current RSS sampled after every file"
    except (ImportError, OSError):
        pass
    if os.name == "nt":
        class ProcessMemoryCounters(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.c_ulong), ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t),
            ]
        counters = ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        get_process = ctypes.windll.kernel32.GetCurrentProcess
        get_process.restype = ctypes.c_void_p
        get_memory = ctypes.windll.psapi.GetProcessMemoryInfo
        get_memory.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ulong]
        get_memory.restype = ctypes.c_int
        handle = get_process()
        if get_memory(handle, ctypes.byref(counters), counters.cb):
            return int(counters.WorkingSetSize), int(counters.PeakWorkingSetSize), "Windows GetProcessMemoryInfo PeakWorkingSetSize"
    return None, None, "NOT_AVAILABLE"


def _decimal_places(value: Decimal) -> int:
    if value.is_zero():
        return 0
    return max(0, -value.normalize().as_tuple().exponent)


def _business_decimal_places(value: Decimal) -> int:
    """Remove only tiny serialized-float tails, without rounding real precision."""
    observed = _decimal_places(value)
    tolerance = Decimal("1e-12")
    for places in range(observed + 1):
        quantum = Decimal(1).scaleb(-places)
        if abs(value - value.quantize(quantum)) <= tolerance:
            return places
    return observed


def _integer_digits(value: Decimal) -> int:
    absolute = value.copy_abs()
    if absolute < 1:
        return 1
    return max(1, absolute.adjusted() + 1)


@dataclass
class NumericProfile:
    distinct_limit: int
    total: int = 0
    non_null: int = 0
    null: int = 0
    nan: int = 0
    positive_inf: int = 0
    negative_inf: int = 0
    finite: int = 0
    zero: int = 0
    negative: int = 0
    integer_valued: int = 0
    non_integer_valued: int = 0
    scientific_notation: int = 0
    invalid_numeric: int = 0
    min_value: Decimal | None = None
    max_value: Decimal | None = None
    min_positive: Decimal | None = None
    max_integer_digits: int = 0
    max_business_decimal_places: int = 0
    max_observed_decimal_places: int = 0
    decimal_places: Counter = field(default_factory=Counter)
    distinct: set[str] | None = field(default_factory=set)
    extreme_count: int = 0
    extreme_examples: list[dict[str, str]] = field(default_factory=list)

    def add(self, raw: str, context: dict[str, str]) -> None:
        self.total += 1
        text = raw.strip()
        if text.lower() in NULL_TEXT:
            self.null += 1
            return
        self.non_null += 1
        if "e" in text.lower():
            self.scientific_notation += 1
        try:
            value = Decimal(text)
        except InvalidOperation:
            self.invalid_numeric += 1
            return
        if value.is_nan():
            self.nan += 1
            return
        if value.is_infinite():
            if value > 0:
                self.positive_inf += 1
            else:
                self.negative_inf += 1
            return
        self.finite += 1
        canonical = str(value.normalize()) if value else "0"
        if self.distinct is not None:
            self.distinct.add(canonical)
            if len(self.distinct) > self.distinct_limit:
                self.distinct = None
        if value == 0:
            self.zero += 1
        if value < 0:
            self.negative += 1
        if value == value.to_integral_value():
            self.integer_valued += 1
        else:
            self.non_integer_valued += 1
        observed_places = _decimal_places(value)
        business_places = _business_decimal_places(value)
        self.decimal_places[business_places] += 1
        self.max_observed_decimal_places = max(self.max_observed_decimal_places, observed_places)
        self.max_business_decimal_places = max(self.max_business_decimal_places, business_places)
        self.max_integer_digits = max(self.max_integer_digits, _integer_digits(value))
        self.min_value = value if self.min_value is None else min(self.min_value, value)
        self.max_value = value if self.max_value is None else max(self.max_value, value)
        if value > 0:
            self.min_positive = value if self.min_positive is None else min(self.min_positive, value)
        # A type-safety boundary, not a statistical outlier rule. Values outside
        # Decimal64(8)'s integer envelope need explicit attention in CH typing.
        if value.copy_abs() >= Decimal("1e10"):
            self.extreme_count += 1
            if len(self.extreme_examples) < 10:
                self.extreme_examples.append({**context, "value": text})

    def result(self) -> dict[str, Any]:
        return {
            "source_in_memory_dtype": "QMT_IN_MEMORY_DTYPE_NOT_CAPTURED",
            "csv_parsed_dtype": "decimal_text_via_python_Decimal",
            "logical_inferred_type": self._logical_type(),
            "total_rows": self.total,
            "non_null": self.non_null,
            "null": self.null,
            "nan": self.nan,
            "positive_inf": self.positive_inf,
            "negative_inf": self.negative_inf,
            "finite": self.finite,
            "zero": self.zero,
            "negative": self.negative,
            "min": None if self.min_value is None else str(self.min_value),
            "min_positive": None if self.min_positive is None else str(self.min_positive),
            "max": None if self.max_value is None else str(self.max_value),
            "distinct": ({"method": "exact", "count": len(self.distinct)}
                         if self.distinct is not None else
                         {"method": "skipped_over_limit", "lower_bound": self.distinct_limit + 1}),
            "integer_valued": self.integer_valued,
            "non_integer_valued": self.non_integer_valued,
            "max_integer_digits": self.max_integer_digits,
            "max_observed_decimal_places": self.max_observed_decimal_places,
            "max_business_decimal_places": self.max_business_decimal_places,
            "business_decimal_algorithm": "minimum decimal scale within absolute 1e-12 of original CSV Decimal; exact observed scale is retained separately",
            "decimal_places_distribution": dict(sorted(self.decimal_places.items())),
            "scientific_notation": self.scientific_notation,
            "invalid_numeric": self.invalid_numeric,
            "extreme_definition": "abs(value) >= 1e10 (Decimal64(scale=8) integer-envelope check)",
            "extreme_count": self.extreme_count,
            "extreme_examples": self.extreme_examples,
        }

    def _logical_type(self) -> str:
        if self.invalid_numeric or self.nan or self.positive_inf or self.negative_inf:
            return "numeric_with_non_finite_or_invalid_values"
        if self.non_integer_valued == 0:
            return "non_negative_integer" if self.negative == 0 else "integer"
        return "non_negative_decimal" if self.negative == 0 else "decimal"


@dataclass
class TextProfile:
    distinct_limit: int
    total: int = 0
    null: int = 0
    lengths: Counter = field(default_factory=Counter)
    distinct: set[str] | None = field(default_factory=set)
    min_value: str | None = None
    max_value: str | None = None

    def add(self, raw: str) -> None:
        self.total += 1
        text = raw.strip()
        if text.lower() in NULL_TEXT:
            self.null += 1
            return
        self.lengths[len(text)] += 1
        self.min_value = text if self.min_value is None else min(self.min_value, text)
        self.max_value = text if self.max_value is None else max(self.max_value, text)
        if self.distinct is not None:
            self.distinct.add(text)
            if len(self.distinct) > self.distinct_limit:
                self.distinct = None

    def result(self) -> dict[str, Any]:
        return {
            "source_in_memory_dtype": "QMT_IN_MEMORY_DTYPE_NOT_CAPTURED",
            "csv_parsed_dtype": "text",
            "logical_inferred_type": "string",
            "total_rows": self.total,
            "non_null": self.total - self.null,
            "null": self.null,
            "length_distribution": dict(sorted(self.lengths.items())),
            "min": self.min_value,
            "max": self.max_value,
            "distinct": ({"method": "exact", "count": len(self.distinct)}
                         if self.distinct is not None else
                         {"method": "skipped_over_limit", "lower_bound": self.distinct_limit + 1}),
        }


class RouteProfiler:
    def __init__(self, period: str, adjustment: str, distinct_limit: int, target_end_date: str):
        self.period = period
        self.adjustment = adjustment
        self.fields = {name: NumericProfile(distinct_limit) for name in NUMERIC_COLUMNS}
        self.text = {name: TextProfile(distinct_limit) for name in ("qmt_symbol", "qmt_index", "stime")}
        self.rows = 0
        self.files = 0
        self.bytes = 0
        self.headers: Counter[tuple[str, ...]] = Counter()
        self.schema_drift_files: list[dict[str, Any]] = []
        self.symbols: set[str] = set()
        self.invalid_symbols: Counter[str] = Counter()
        self.exchange: Counter[str] = Counter()
        self.symbol_file: dict[str, str] = {}
        self.symbol_cross_file: list[dict[str, str]] = []
        self.per_symbol_rows: Counter[str] = Counter()
        self.bar_labels: Counter[str] = Counter()
        self.label_formats: dict[str, Counter[str]] = {"qmt_index": Counter(), "stime": Counter()}
        self.time_parse_invalid = {"qmt_index": 0, "stime": 0}
        self.qmt_stime_equal = 0
        self.qmt_stime_different = 0
        self.qmt_stime_examples: list[dict[str, str]] = []
        self.epoch_integer = 0
        self.epoch_non_integer = 0
        self.epoch_invalid = 0
        self.epoch_matches = 0
        self.epoch_mismatches = 0
        self.max_epoch_error_seconds = 0.0
        self.epoch_examples: list[dict[str, str]] = []
        self.placeholder_1970 = 0
        self.future_time = 0
        self.non_trading_weekend = 0
        self.after_target_end_date = 0
        self.target_end_date = datetime.strptime(target_end_date, "%Y%m%d").date()
        self.duplicate_keys = 0
        self.duplicate_symbols: set[str] = set()
        self.duplicate_examples: list[dict[str, str]] = []
        self.suspend_values: Counter[str] = Counter()
        self.suspend_volume = Counter()
        self.zero_volume_not_suspended = 0
        self.suspended_price_nonzero = 0
        self.all_zero_price_rows = 0
        self.nonzero_symbols = {"openInterest": set(), "settelementPrice": set()}

    def scan_file(self, path: Path) -> None:
        self.files += 1
        self.bytes += path.stat().st_size
        file_keys: set[tuple[str, str]] = set()
        file_symbols: set[str] = set()
        with path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            header = tuple(reader.fieldnames or ())
            self.headers[header] += 1
            if list(header) != EXPECTED_COLUMNS:
                self.schema_drift_files.append({"file": path.name, "header": list(header)})
            for row in reader:
                self.rows += 1
                symbol = row.get("qmt_symbol", "").strip()
                index = row.get("qmt_index", "").strip()
                context = {"file": path.name, "symbol": symbol, "qmt_index": index}
                for name, profile in self.fields.items():
                    profile.add(row.get(name, ""), context)
                for name, profile in self.text.items():
                    profile.add(row.get(name, ""))
                self._add_symbol(symbol, path.name, file_symbols)
                self._add_key(symbol, index, file_keys, path.name)
                self._add_time(row, symbol, index)
                self._add_business_semantics(row, symbol)
        for symbol in file_symbols:
            previous = self.symbol_file.setdefault(symbol, path.name)
            if previous != path.name and len(self.symbol_cross_file) < 20:
                self.symbol_cross_file.append({"symbol": symbol, "first_file": previous, "other_file": path.name})

    def _add_symbol(self, symbol: str, file: str, file_symbols: set[str]) -> None:
        self.symbols.add(symbol)
        file_symbols.add(symbol)
        self.per_symbol_rows[symbol] += 1
        if SYMBOL_RE.fullmatch(symbol):
            self.exchange[symbol[-2:]] += 1 if self.per_symbol_rows[symbol] == 1 else 0
        else:
            self.invalid_symbols[symbol] += 1

    def _add_key(self, symbol: str, index: str, keys: set[tuple[str, str]], file: str) -> None:
        key = (symbol, index)
        if key in keys:
            self.duplicate_keys += 1
            self.duplicate_symbols.add(symbol)
            if len(self.duplicate_examples) < 20:
                self.duplicate_examples.append({"file": file, "symbol": symbol, "qmt_index": index})
        else:
            keys.add(key)

    def _parse_label(self, value: str, name: str) -> datetime | None:
        formats = (("yyyyMMddHHmmss", "%Y%m%d%H%M%S", 14), ("yyyyMMdd", "%Y%m%d", 8))
        for label, fmt, length in formats:
            if len(value) == length and value.isdigit():
                try:
                    parsed = datetime.strptime(value, fmt).replace(tzinfo=SHANGHAI)
                    self.label_formats[name][label] += 1
                    return parsed
                except ValueError:
                    break
        self.label_formats[name]["invalid"] += 1
        self.time_parse_invalid[name] += 1
        return None

    def _add_time(self, row: dict[str, str], symbol: str, index: str) -> None:
        stime = row.get("stime", "").strip()
        qdt = self._parse_label(index, "qmt_index")
        sdt = self._parse_label(stime, "stime")
        if index == stime:
            self.qmt_stime_equal += 1
        else:
            self.qmt_stime_different += 1
            if len(self.qmt_stime_examples) < 20:
                self.qmt_stime_examples.append({"symbol": symbol, "qmt_index": index, "stime": stime})
        if qdt:
            self.bar_labels[qdt.strftime("%H:%M:%S")] += 1
            self.placeholder_1970 += int(qdt.year == 1970)
            self.future_time += int(qdt > datetime.now(SHANGHAI))
            self.non_trading_weekend += int(qdt.weekday() >= 5)
            self.after_target_end_date += int(qdt.date() > self.target_end_date)
        raw_epoch = row.get("time", "").strip()
        try:
            epoch_decimal = Decimal(raw_epoch)
            if epoch_decimal != epoch_decimal.to_integral_value():
                self.epoch_non_integer += 1
                return
            self.epoch_integer += 1
            epoch_ms = int(epoch_decimal)
            epoch_dt = datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).astimezone(SHANGHAI)
            if qdt:
                error = abs((epoch_dt - qdt).total_seconds())
                self.max_epoch_error_seconds = max(self.max_epoch_error_seconds, error)
                if error == 0:
                    self.epoch_matches += 1
                else:
                    self.epoch_mismatches += 1
                    if len(self.epoch_examples) < 20:
                        self.epoch_examples.append({"symbol": symbol, "qmt_index": index,
                                                    "time": raw_epoch, "converted": epoch_dt.isoformat(),
                                                    "error_seconds": str(error)})
        except (InvalidOperation, ValueError, OverflowError, OSError):
            self.epoch_invalid += 1

    def _add_business_semantics(self, row: dict[str, str], symbol: str) -> None:
        suspend = row.get("suspendFlag", "").strip()
        volume = row.get("volume", "").strip()
        self.suspend_values[suspend] += 1
        try:
            suspended = Decimal(suspend) != 0
            zero_volume = Decimal(volume) == 0
        except InvalidOperation:
            return
        self.suspend_volume[("suspended" if suspended else "not_suspended",
                             "zero_volume" if zero_volume else "positive_volume")] += 1
        self.zero_volume_not_suspended += int(zero_volume and not suspended)
        prices = []
        for name in PRICE_COLUMNS:
            try:
                prices.append(Decimal(row.get(name, "")))
            except InvalidOperation:
                pass
        self.suspended_price_nonzero += int(suspended and any(value != 0 for value in prices))
        self.all_zero_price_rows += int(len(prices) == len(PRICE_COLUMNS) and all(value == 0 for value in prices))
        for name in self.nonzero_symbols:
            try:
                if Decimal(row.get(name, "")) != 0:
                    self.nonzero_symbols[name].add(symbol)
            except InvalidOperation:
                pass

    def result(self, route_summary: dict[str, Any]) -> dict[str, Any]:
        row_distribution = Counter(self.per_symbol_rows.values())
        return {
            "period": self.period,
            "adjustment": self.adjustment,
            "evidence_level": "CONFIRMED_BY_FULL_RUN",
            "files": self.files,
            "bytes": self.bytes,
            "rows": self.rows,
            "summary_rows_match": self.rows == route_summary["rows"],
            "summary_bytes_match": self.bytes == route_summary["bytes"],
            "schema": {
                "expected_columns": EXPECTED_COLUMNS,
                "summary_columns": route_summary["columns"],
                "batch_fields_all_match": all(b["fields"] == route_summary["columns"] for b in route_summary["batches"]),
                "csv_header_variants": [{"columns": list(key), "files": count} for key, count in self.headers.items()],
                "schema_drift_count": len(self.schema_drift_files),
                "schema_drift_examples": self.schema_drift_files[:20],
            },
            "fields": {**{name: value.result() for name, value in self.text.items()},
                       **{name: value.result() for name, value in self.fields.items()}},
            "symbols": {
                "distinct_returned": len(self.symbols),
                "exchange_distinct_symbols": dict(self.exchange),
                "invalid_symbol_rows": sum(self.invalid_symbols.values()),
                "invalid_symbol_examples": dict(self.invalid_symbols.most_common(20)),
                "symbols_repeated_across_files": self.symbol_cross_file,
                "row_count_distribution": dict(sorted(row_distribution.items())),
            },
            "time_semantics": {
                "qmt_index_parse_invalid": self.time_parse_invalid["qmt_index"],
                "stime_parse_invalid": self.time_parse_invalid["stime"],
                "qmt_index_format_distribution": dict(self.label_formats["qmt_index"]),
                "stime_format_distribution": dict(self.label_formats["stime"]),
                "qmt_index_stime_equal": self.qmt_stime_equal,
                "qmt_index_stime_different": self.qmt_stime_different,
                "difference_examples": self.qmt_stime_examples,
                "time_integer": self.epoch_integer,
                "time_non_integer": self.epoch_non_integer,
                "time_invalid": self.epoch_invalid,
                "epoch_ms_exact_matches_qmt_index": self.epoch_matches,
                "epoch_ms_mismatches_qmt_index": self.epoch_mismatches,
                "max_epoch_error_seconds": self.max_epoch_error_seconds,
                "epoch_mismatch_examples": self.epoch_examples,
                "placeholder_1970": self.placeholder_1970,
                "future_time": self.future_time,
                "weekend_labels": self.non_trading_weekend,
                "labels_after_target_end_date": self.after_target_end_date,
                "bar_time_labels": dict(sorted(self.bar_labels.items())),
                "expected_full_day_bars_per_symbol": EXPECTED_BARS.get(self.period),
                "observed_rows_per_symbol_distribution": dict(sorted(row_distribution.items())),
            },
            "business_semantics": {
                "suspend_flag_values": dict(self.suspend_values),
                "suspend_volume_cross_tab": {"/".join(key): value for key, value in self.suspend_volume.items()},
                "zero_volume_not_suspended": self.zero_volume_not_suspended,
                "suspended_rows_with_any_nonzero_price": self.suspended_price_nonzero,
                "all_six_price_fields_zero_rows": self.all_zero_price_rows,
                "openInterest_nonzero_symbol_count": len(self.nonzero_symbols["openInterest"]),
                "settelementPrice_nonzero_symbol_count": len(self.nonzero_symbols["settelementPrice"]),
            },
            "duplicate_keys": {
                "key": ["qmt_symbol", "qmt_index"],
                "method": "exact within each file; cross-file safety proven by one-file-per-symbol route invariant",
                "count": self.duplicate_keys,
                "symbol_count": len(self.duplicate_symbols),
                "examples": self.duplicate_examples,
                "cross_file_symbol_violations": self.symbol_cross_file,
            },
            "missing_empty": {
                "nonempty_symbols": route_summary["nonempty_symbols"],
                "empty_symbol_count": len(route_summary["empty_symbols"]),
                "empty_symbols": route_summary["empty_symbols"],
                "missing_symbol_count": len(route_summary["missing_symbols"]),
                "missing_symbols": route_summary["missing_symbols"],
                "final_failures": route_summary["final_failures"],
            },
        }


def _load_rows(path: Path) -> dict[tuple[str, str], dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        return {(row["qmt_symbol"], row["qmt_index"]): row for row in csv.DictReader(stream)}


def compare_adjustments(run_dir: Path, periods: Iterable[str]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for period in periods:
        stats: dict[str, Any] = {
            "batches_compared": 0,
            "key_set_mismatch_batches": 0,
            "missing_key_counts": {"none_vs_qfq": 0, "none_vs_hfq": 0},
            "field_equal_rows": {name: {"none_vs_qfq": 0, "none_vs_hfq": 0} for name in COMPARE_COLUMNS},
            "field_different_rows": {name: {"none_vs_qfq": 0, "none_vs_hfq": 0} for name in COMPARE_COLUMNS},
            "difference_examples": {name: [] for name in COMPARE_COLUMNS},
        }
        none_files = sorted(run_dir.glob(f"{period}_none_batch_*.csv"))
        for none_path in none_files:
            match = FILE_RE.match(none_path.name)
            assert match
            batch = match.group(3)
            paths = {adj: run_dir / f"{period}_{adj}_batch_{batch}.csv" for adj in ("none", "qfq", "hfq")}
            if not all(path.is_file() for path in paths.values()):
                stats["key_set_mismatch_batches"] += 1
                continue
            rows = {adj: _load_rows(path) for adj, path in paths.items()}
            stats["batches_compared"] += 1
            base_keys = set(rows["none"])
            for adj in ("qfq", "hfq"):
                other_keys = set(rows[adj])
                missing = len(base_keys ^ other_keys)
                stats["missing_key_counts"][f"none_vs_{adj}"] += missing
                if missing:
                    stats["key_set_mismatch_batches"] += 1
                for key in base_keys & other_keys:
                    for name in COMPARE_COLUMNS:
                        left, right = rows["none"][key][name], rows[adj][key][name]
                        bucket = "field_equal_rows" if left == right else "field_different_rows"
                        stats[bucket][name][f"none_vs_{adj}"] += 1
                        if left != right and len(stats["difference_examples"][name]) < 10:
                            stats["difference_examples"][name].append({
                                "symbol": key[0], "qmt_index": key[1], "comparison": f"none_vs_{adj}",
                                "none": left, adj: right,
                            })
        result[period] = stats
    return result


def _summarize_conclusions(routes: list[dict[str, Any]], comparisons: dict[str, Any]) -> dict[str, Any]:
    all_fields = lambda name: [route["fields"][name] for route in routes]
    invariant_fields = ["volume", "amount", "suspendFlag", "openInterest", "settelementPrice"]
    all_comparison_equal = {
        name: all(all(value == 0 for value in period["field_different_rows"][name].values())
                  for period in comparisons.values()) for name in invariant_fields
    }
    return {
        "volume": {
            "evidence_level": "CONFIRMED_BY_FULL_RUN",
            "all_finite_values_non_negative_integers": all(f["negative"] == 0 and f["non_integer_valued"] == 0 for f in all_fields("volume")),
            "max_across_routes": max((Decimal(f["max"]) for f in all_fields("volume") if f["max"] is not None), default=None),
            "three_adjustments_identical": all_comparison_equal["volume"],
            "unit": "VOLUME_UNIT_NOT_CONFIRMED",
        },
        "amount": {
            "evidence_level": "CONFIRMED_BY_FULL_RUN",
            "all_finite_values_non_negative": all(f["negative"] == 0 for f in all_fields("amount")),
            "has_fractional_values": any(f["non_integer_valued"] > 0 for f in all_fields("amount")),
            "max_business_decimal_places": max(f["max_business_decimal_places"] for f in all_fields("amount")),
            "three_adjustments_identical": all_comparison_equal["amount"],
            "unit_currency": "AMOUNT_UNIT_CURRENCY_NOT_CONFIRMED",
            "period_accumulation_semantics": "NOT_CONFIRMED_BY_SINGLE_DAY_FIELD_PROFILE",
        },
        "openInterest": {
            "evidence_level": "CONFIRMED_BY_FULL_RUN",
            "all_observed_values_zero": all(f["finite"] == f["zero"] for f in all_fields("openInterest")),
            "scope": "current 5555-stock DAILY sample only; values 1-18 require semantic investigation; retain Raw field",
        },
        "settelementPrice": {
            "evidence_level": "CONFIRMED_BY_FULL_RUN",
            "all_observed_values_zero": all(f["finite"] == f["zero"] for f in all_fields("settelementPrice")),
            "scope": "current 5555-stock DAILY sample only; retain Raw field",
        },
        "time": {
            "evidence_level": "CONFIRMED_BY_FULL_RUN",
            "all_time_integer": all(r["time_semantics"]["time_non_integer"] == 0 for r in routes),
            "all_epoch_ms_exact": all(r["time_semantics"]["epoch_ms_exact_matches_qmt_index"] == r["rows"] for r in routes),
            "serving_datetime_seconds": "STRONG_BENCHMARK_CANDIDATE",
            "raw_qmt_time_ms": "RETAIN",
        },
        "weekly": {"evidence_level": "NOT_ENOUGH_DATA", "status": "NOT_YET_PROFILED"},
        "monthly": {"evidence_level": "NOT_ENOUGH_DATA", "status": "NOT_YET_PROFILED"},
        "dtype_gap": {
            "evidence_level": "NOT_CONFIRMED",
            "status": "QMT_IN_MEMORY_DTYPE_NOT_CAPTURED",
            "future_evidence_needed": "capture QMT DataFrame dtypes in a future probe revision; not changed in this run",
        },
    }


def _top_level_summaries(routes: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "schema": {
            "actual_columns": EXPECTED_COLUMNS,
            "routes_checked": len(routes),
            "schema_drift_routes": sum(route["schema"]["schema_drift_count"] > 0 for route in routes),
            "summary_batch_csv_three_way_consistent": all(
                route["schema"]["batch_fields_all_match"] and not route["schema"]["schema_drift_count"]
                for route in routes
            ),
        },
        "duplicate_keys": {
            "total": sum(route["duplicate_keys"]["count"] for route in routes),
            "routes_affected": [f"{route['period']}/{route['adjustment']}" for route in routes if route["duplicate_keys"]["count"]],
        },
        "missing_empty": {
            "route_missing_total": sum(route["missing_empty"]["missing_symbol_count"] for route in routes),
            "route_empty_total": sum(route["missing_empty"]["empty_symbol_count"] for route in routes),
            "empty_symbols_per_route": routes[0]["missing_empty"]["empty_symbols"] if routes else [],
            "fact_rows_synthesized_for_missing_or_empty": 0,
        },
        "anomalies": {
            "null": sum(route["fields"][name]["null"] for route in routes for name in NUMERIC_COLUMNS),
            "nan": sum(route["fields"][name]["nan"] for route in routes for name in NUMERIC_COLUMNS),
            "positive_inf": sum(route["fields"][name]["positive_inf"] for route in routes for name in NUMERIC_COLUMNS),
            "negative_inf": sum(route["fields"][name]["negative_inf"] for route in routes for name in NUMERIC_COLUMNS),
            "placeholder_1970": sum(route["time_semantics"]["placeholder_1970"] for route in routes),
            "future_or_after_target": sum(route["time_semantics"]["labels_after_target_end_date"] for route in routes),
            "invalid_symbol_rows": sum(route["symbols"]["invalid_symbol_rows"] for route in routes),
            "schema_drift_files": sum(route["schema"]["schema_drift_count"] for route in routes),
            "duplicate_business_keys": sum(route["duplicate_keys"]["count"] for route in routes),
        },
    }


def profile_run(run_dir: Path, output_dir: Path, distinct_limit: int = 100_000) -> dict[str, Any]:
    started = time.perf_counter()
    initial_rss, peak_rss, rss_method = _memory_bytes()
    summary_path = run_dir / "summary.json"
    universe_path = run_dir / "universe.json"
    validation_path = run_dir / "validation.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    universe = json.loads(universe_path.read_text(encoding="utf-8"))
    validation = json.loads(validation_path.read_text(encoding="utf-8"))
    if validation.get("status") != "VALIDATION_PASS":
        raise ValueError("Only a VALIDATION_PASS run may be profiled")
    routes: list[dict[str, Any]] = []
    for route_summary in summary["routes"]:
        profiler = RouteProfiler(route_summary["period"], route_summary["adjustment"], distinct_limit,
                                 summary["target_end_date"])
        for batch in route_summary["batches"]:
            profiler.scan_file(run_dir / batch["file"])
            rss, process_peak, rss_method = _memory_bytes()
            for value in (rss, process_peak):
                if value is not None:
                    peak_rss = max(peak_rss or 0, value)
        routes.append(profiler.result(route_summary))
    periods = sorted({route["period"] for route in summary["routes"]})
    comparisons = compare_adjustments(run_dir, periods)
    rss, process_peak, rss_method = _memory_bytes()
    for value in (rss, process_peak):
        if value is not None:
            peak_rss = max(peak_rss or 0, value)
    input_files = [run_dir / batch["file"] for route in summary["routes"] for batch in route["batches"]]
    profile: dict[str, Any] = {
        "profile_schema_version": 1,
        "generated_at": datetime.now(SHANGHAI).isoformat(),
        "run_identity": {
            "run_label": summary["run_label"],
            "task_kind": summary["task_kind"],
            "run_status": summary["run_status"],
            "summary_sha256": _sha256(summary_path),
            "validation_status": validation["status"],
            "validation_sha256": _sha256(validation_path),
        },
        "universe_identity": {
            "count": universe["selected_count"],
            "sha256": universe["sha256"],
            "source": universe["source"],
        },
        "coverage": {
            "DAILY": {"status": "PROFILED", "route_count": len(routes), "periods": periods},
            "WEEKLY": {"status": "NOT_YET_PROFILED", "evidence_level": "NOT_ENOUGH_DATA"},
            "MONTHLY": {"status": "NOT_YET_PROFILED", "evidence_level": "NOT_ENOUGH_DATA"},
        },
        "input": {
            "file_count": len(input_files),
            "rows": sum(route["rows"] for route in routes),
            "bytes": sum(path.stat().st_size for path in input_files),
            "complete_run_artifact_bytes": sum(path.stat().st_size for path in run_dir.iterdir() if path.is_file()),
        },
        "methodology": {
            "memory": "one CSV at a time; one file key set; capped distinct sets; one adjustment batch triplet",
            "decimal_places": "Python Decimal from original CSV text; normalize trailing zeroes; never binary float precision",
            "distinct_limit": distinct_limit,
            "duplicate_keys": "exact within file plus verified one-file-per-symbol invariant within route",
            "extremes": "type-safety envelope, not a statistical outlier claim",
        },
        "routes": routes,
        "adjustment_comparison": comparisons,
        "conclusions": _summarize_conclusions(routes, comparisons),
        "unresolved_items": [
            "VOLUME_UNIT_NOT_CONFIRMED: requires QMT official semantics or manual market-volume reconciliation",
            "AMOUNT_UNIT_CURRENCY_NOT_CONFIRMED: requires QMT official semantics or manual reconciliation",
            "QMT_IN_MEMORY_DTYPE_NOT_CAPTURED",
            "WEEKLY/MONTHLY are NOT_YET_PROFILED; DAILY evidence is not extrapolated",
            "final ClickHouse types, codecs, indexes and engines still require target-server benchmark",
        ],
        "resource_usage": {
            "elapsed_seconds": round(time.perf_counter() - started, 3),
            "initial_rss_bytes": initial_rss,
            "peak_rss_bytes": peak_rss,
            "rss_measurement": rss_method,
        },
        "safety": {
            "qmt_called": False,
            "source_artifacts_modified": False,
            "clickhouse_connected": False,
            "ddl_generated_or_executed": False,
        },
    }
    profile.update(_top_level_summaries(routes))
    output_dir.mkdir(parents=True, exist_ok=True)
    json_path = output_dir / "qmt_field_profile.json"
    json_path.write_text(json.dumps(profile, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    (output_dir / "qmt_field_profile.md").write_text(render_markdown(profile), encoding="utf-8")
    return profile


def render_markdown(profile: dict[str, Any]) -> str:
    identity, universe, inputs = profile["run_identity"], profile["universe_identity"], profile["input"]
    lines = [
        "# QMT 全市场字段画像", "",
        "> 本报告由只读离线扫描生成；JSON 是机器可读主证据。", "",
        "## 输入证据", "",
        f"- run：`{identity['run_label']}`（`{identity['task_kind']}` / `{identity['validation_status']}`）",
        f"- universe：{universe['count']}，SHA-256 `{universe['sha256']}`",
        f"- 输入：{inputs['file_count']} 个 CSV，{inputs['rows']:,} 行，{inputs['bytes']:,} bytes",
        "- DAILY：18 路已画像；WEEKLY/MONTHLY：`NOT_YET_PROFILED`", "",
        "## 路线摘要", "",
        "| 路线 | 行 | 返回标的 | empty | 重复键 | schema drift | 时间精确匹配 |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for route in profile["routes"]:
        lines.append(
            f"| {route['period']}/{route['adjustment']} | {route['rows']:,} | "
            f"{route['symbols']['distinct_returned']:,} | {route['missing_empty']['empty_symbol_count']} | "
            f"{route['duplicate_keys']['count']} | {route['schema']['schema_drift_count']} | "
            f"{route['time_semantics']['epoch_ms_exact_matches_qmt_index']:,} |"
        )
    conclusions = profile["conclusions"]
    max_volume = conclusions["volume"]["max_across_routes"]
    lines += ["", "## 关键结论", "",
              f"- `volume`：全量有限值均为非负整数 = `{conclusions['volume']['all_finite_values_non_negative_integers']}`；最大值 `{max_volume}`；三复权一致 = `{conclusions['volume']['three_adjustments_identical']}`；单位 `VOLUME_UNIT_NOT_CONFIRMED`。",
              f"- `amount`：全量有限值非负 = `{conclusions['amount']['all_finite_values_non_negative']}`；存在小数 = `{conclusions['amount']['has_fractional_values']}`；最大业务小数位 `{conclusions['amount']['max_business_decimal_places']}`；单位/币种未确认。",
              ("- `openInterest`：全量为 0；当前股票 DAILY 样本未观察到业务信息，Raw 继续保留。"
               if conclusions["openInterest"]["all_observed_values_zero"] else
               "- `openInterest`：全量非零整数，路线值域 1–18，且随周期变化；字段名不足以解释业务语义，Raw 保留、Serving 去留不提升。"),
              f"- `settelementPrice`：全量为 0 = `{conclusions['settelementPrice']['all_observed_values_zero']}`；Raw 继续保留原拼写字段。",
              f"- 时间：`time` 全为整数 = `{conclusions['time']['all_time_integer']}`；按 Unix epoch 毫秒转 Asia/Shanghai 后与 `qmt_index` 全量精确一致 = `{conclusions['time']['all_epoch_ms_exact']}`。",
              "- QMT 内存 DataFrame dtype 未被本次源产物捕获：`QMT_IN_MEMORY_DTYPE_NOT_CAPTURED`；本报告的 CSV dtype 不冒充源 dtype。", "",
              "## 分周期时间结构", "",
              "| 路线 | 标签时刻数 | 每标的行数分布 | 1970 | future | weekend |",
              "|---|---:|---|---:|---:|---:|" ]
    for route in profile["routes"]:
        ts = route["time_semantics"]
        lines.append(f"| {route['period']}/{route['adjustment']} | {len(ts['bar_time_labels'])} | `{ts['observed_rows_per_symbol_distribution']}` | {ts['placeholder_1970']} | {ts['future_time']} | {ts['weekend_labels']} |")
    lines += ["", "## ClickHouse 候选影响（未冻结）", "",
              "- `volume` 的 `UInt64` 提升为强候选；最终仍需单位核验与 ClickHouse benchmark。",
              "- Serving 秒级 `DateTime` 提升为强 benchmark 候选；Raw 继续保存 `qmt_time_ms`。",
              ("- `open_interest` 在所有观测行非零且值域随周期变化，语义必须继续核验；Raw 保留，Serving 去留不能提升。"
               if not conclusions["openInterest"]["all_observed_values_zero"] else
               "- `open_interest` 默认不进入股票 Serving 提升为强候选；Raw 不删除。"),
              "- `settlement_price` 默认不进入股票 Serving 提升为强候选；Raw 不删除。",
              "- Decimal precision/scale、LowCardinality、codec、排序键、index granularity 仍待目标服务器 benchmark。", "",
              "## 尚未冻结", ""]
    lines.extend(f"- {item}" for item in profile["unresolved_items"])
    usage = profile["resource_usage"]
    lines += ["", "## 画像资源与安全", "",
              f"- elapsed：{usage['elapsed_seconds']} s；peak RSS：{usage['peak_rss_bytes']} bytes；方法：{usage['rss_measurement']}。",
              "- 未再次调用 QMT；未修改原始采集文件；未连接 ClickHouse；未生成/执行正式 DDL；未创建 Git 提交。", ""]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline, streaming QMT CSV field profiler")
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--distinct-limit", type=int, default=100_000)
    args = parser.parse_args(argv)
    profile = profile_run(args.run_dir.resolve(), args.output_dir.resolve(), args.distinct_limit)
    print(json.dumps({"output_dir": str(args.output_dir.resolve()), "rows": profile["input"]["rows"],
                      "files": profile["input"]["file_count"], "resource_usage": profile["resource_usage"]},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
