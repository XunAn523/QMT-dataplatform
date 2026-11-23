"""Pure contracts for the first QMT DAILY ClickHouse import.

This module deliberately contains no ClickHouse, SSH, QMT, or filesystem I/O.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from enum import Enum
from typing import Mapping, Sequence
from zoneinfo import ZoneInfo


PERIODS = ("1m", "5m", "15m", "30m", "1h", "1d")
ADJUSTMENT_TO_QMT = {"none": "none", "qfq": "front", "hfq": "back"}
QMT_SOURCE_COLUMNS = (
    "qmt_symbol", "qmt_index", "amount", "close", "high", "low", "open",
    "openInterest", "preClose", "settelementPrice", "stime", "suspendFlag",
    "time", "volume",
)
RAW_COLUMNS = (
    "symbol", "provider_symbol", "exchange", "period", "adjustment",
    "qmt_dividend_type", "trade_date", "bar_time", "qmt_time_ms",
    "qmt_index", "qmt_stime", "open", "high", "low", "close", "pre_close",
    "volume", "amount", "open_interest", "settlement_price", "suspend_flag",
    "is_final", "quality_status", "schema_version", "source_row_hash", "run_id",
    "universe_snapshot_id", "manifest_sha256", "source_file",
    "source_file_sha256", "collected_at", "ingested_at", "revision",
)
CONTENT_HASH_FIELDS = RAW_COLUMNS[:24]
SOURCE_ROW_HASH_CONTRACT = "qmt_daily_source_row_v1"
SOURCE_ROW_HASH_CONTRACT_V2 = "qmt_daily_source_row_v2"
COVERAGE_CONTRACT = "qmt_daily_route_coverage_v1"
ROUTE_METRICS_CONTRACT = "qmt_daily_route_metrics_v1"
PRODUCTION_UNIVERSE_SECTORS = ("沪深A股", "京市A股")

_SHANGHAI = ZoneInfo("Asia/Shanghai")
_SYMBOL_RE = re.compile(r"^[0-9]{6}\.(SH|SZ|BJ)$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_PRICE_QUANTUM = Decimal("0.0000000000000001")
_AMOUNT_QUANTUM = Decimal("0.000001")


def normalize_target_date_identity(value: object) -> str:
    """Canonical date-only identity for manifest and ledger read boundaries."""
    if isinstance(value, date) and not isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            if re.fullmatch(r"[0-9]{8}", value):
                parsed = date(int(value[:4]), int(value[4:6]), int(value[6:]))
            elif re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
                parsed = date.fromisoformat(value)
            else:
                raise ValueError("invalid format")
        except ValueError as exc:
            raise ValueError("target_date must be a valid YYYYMMDD or YYYY-MM-DD date") from exc
    else:
        raise ValueError("target_date must be a date or date-only string")
    return f"{parsed.year:04d}{parsed.month:02d}{parsed.day:02d}"


def derive_universe_member(
    symbol: str, source_mode: object, source_names: Sequence[object]
) -> dict[str, object]:
    """Map one sealed production-universe member to snapshot fields."""
    symbol = _text(symbol, "symbol")
    match = _SYMBOL_RE.fullmatch(symbol)
    if not match:
        raise ValueError("universe symbol is invalid")
    exchange = match.group(1)
    if source_mode == "sector":
        if (not isinstance(source_names, Sequence) or isinstance(source_names, str)
                or set(source_names) != set(PRODUCTION_UNIVERSE_SECTORS)
                or len(source_names) != len(PRODUCTION_UNIVERSE_SECTORS)):
            raise ValueError("production universe sector evidence is invalid")
        source_sector = "京市A股" if exchange == "BJ" else "沪深A股"
    elif source_mode == "acceptance_smoke" and list(source_names) == ["ACCEPTANCE_SYMBOLS"]:
        source_sector = "ACCEPTANCE_SMOKE"
    elif source_mode == "backfill" and list(source_names) == ["BACKFILL_SYMBOLS"]:
        source_sector = "BACKFILL_SYMBOLS"
    else:
        raise ValueError("universe source mode is invalid")
    return {
        "symbol": symbol,
        "exchange": exchange,
        "source_sector": source_sector,
        # Definition: this row is membership in this immutable snapshot.
        "is_active": 1,
    }


def derive_universe_members(
    symbols: Sequence[str], source_mode: object,
    source_entries: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    """Validate sealed source counts and derive every snapshot member."""
    if not isinstance(source_entries, list) or any(
        not isinstance(item, Mapping) or not isinstance(item.get("name"), str)
        or not isinstance(item.get("count"), int) or isinstance(item.get("count"), bool)
        or item["count"] < 0 for item in source_entries
    ):
        raise ValueError("universe sector evidence is invalid")
    names = [item["name"] for item in source_entries]
    if len(names) != len(set(names)):
        raise ValueError("universe sector evidence contains duplicate names")
    members = [derive_universe_member(symbol, source_mode, names) for symbol in symbols]
    counts = {item["name"]: item["count"] for item in source_entries}
    if source_mode == "sector":
        expected = {
            "沪深A股": sum(member["exchange"] in {"SH", "SZ"} for member in members),
            "京市A股": sum(member["exchange"] == "BJ" for member in members),
        }
    elif source_mode == "backfill":
        expected = {"BACKFILL_SYMBOLS": len(members)}
    else:
        expected = {"ACCEPTANCE_SYMBOLS": len(members)}
    if counts != expected:
        raise ValueError("universe sector evidence count mismatch")
    return members


def make_route_coverage(
    period: str,
    adjustment: str,
    universe_symbols: Sequence[str],
    actual_symbols: Sequence[str],
    empty_symbols: Sequence[str],
    missing_symbols: Sequence[str],
    *,
    row_count: int,
) -> dict[str, object]:
    """Validate sealed route evidence without inferring empty from absent rows."""
    if period not in PERIODS or adjustment not in ADJUSTMENT_TO_QMT:
        raise ValueError("coverage route is invalid")
    universe = _canonical_symbol_list(universe_symbols, "universe", allow_empty=False)
    actual = _canonical_symbol_list(actual_symbols, "Parquet", allow_empty=True)
    empty = _canonical_symbol_list(empty_symbols, "empty_symbols", allow_empty=True)
    missing = _canonical_symbol_list(missing_symbols, "missing_symbols", allow_empty=True)
    universe_set, empty_set, missing_set = set(universe), set(empty), set(missing)
    if empty_set & missing_set:
        raise ValueError("empty and missing symbols must be disjoint")
    if not empty_set.issubset(universe_set) or not missing_set.issubset(universe_set):
        raise ValueError("coverage symbol is outside universe")
    nonempty = sorted(universe_set - empty_set - missing_set)
    if actual != nonempty:
        raise ValueError("Parquet symbol set does not match coverage nonempty symbols")
    if not isinstance(row_count, int) or isinstance(row_count, bool) or row_count < len(actual):
        raise ValueError("coverage row_count is invalid")
    return {
        "period": period,
        "adjustment": adjustment,
        "expected_symbol_count": len(universe),
        "nonempty_symbol_count": len(nonempty),
        "empty_symbol_count": len(empty),
        "missing_symbol_count": len(missing),
        "empty_symbols": empty,
        "missing_symbols": missing,
        "empty_symbols_sha256": _canonical_symbol_sha256(empty),
        "missing_symbols_sha256": _canonical_symbol_sha256(missing),
        "row_count": row_count,
    }


def aggregate_run_coverage(
    universe_symbols: Sequence[str], route_coverages: Sequence[Mapping[str, object]]
) -> dict[str, object]:
    """Aggregate route evidence with missing > empty > nonempty priority."""
    universe = _canonical_symbol_list(universe_symbols, "universe", allow_empty=False)
    missing = sorted({symbol for item in route_coverages
                      for symbol in item["missing_symbols"]})
    empty = sorted({symbol for item in route_coverages
                    for symbol in item["empty_symbols"]} - set(missing))
    nonempty = sorted(set(universe) - set(missing) - set(empty))
    metrics_routes = [{key: item[key] for key in (
        "period", "adjustment", "row_count", "expected_symbol_count",
        "nonempty_symbol_count", "empty_symbol_count", "missing_symbol_count",
        "empty_symbols_sha256", "missing_symbols_sha256",
    )} for item in route_coverages]
    metrics_routes.sort(key=lambda item: (PERIODS.index(item["period"]),
                                          tuple(ADJUSTMENT_TO_QMT).index(item["adjustment"])))
    route_metrics = json.dumps(
        {"contract": ROUTE_METRICS_CONTRACT, "routes": metrics_routes},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    )
    return {
        "nonempty_symbols": nonempty,
        "empty_symbols": empty,
        "missing_symbols": missing,
        "nonempty_symbol_count": len(nonempty),
        "empty_symbol_count": len(empty),
        "missing_symbol_count": len(missing),
        "route_metrics": route_metrics,
    }


def _canonical_symbol_list(
    values: Sequence[str], name: str, *, allow_empty: bool
) -> list[str]:
    if not isinstance(values, (list, tuple)):
        raise ValueError(f"{name} must be a sorted and unique symbol list")
    result = list(values)
    if (not allow_empty and not result) or result != sorted(set(result)):
        raise ValueError(f"{name} must be sorted and unique")
    if any(not isinstance(value, str) or not _SYMBOL_RE.fullmatch(value)
           for value in result):
        raise ValueError(f"{name} contains an invalid symbol")
    return result


def _canonical_symbol_sha256(values: Sequence[str]) -> str:
    payload = ("\n".join(values) + ("\n" if values else "")).encode("ascii")
    return hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True)
class RawRoute:
    period: str
    adjustment: str
    target_trade_date: date


@dataclass(frozen=True)
class RawAudit:
    run_id: str
    universe_snapshot_id: str
    manifest_sha256: str
    source_file: str
    source_file_sha256: str
    collected_at: datetime
    ingested_at: datetime
    revision: int


def map_qmt_row_to_raw(
    source: Mapping[str, object], route: RawRoute, audit: RawAudit,
) -> dict[str, object]:
    """Map one validated QMT Parquet row to the exact 33-column Raw contract."""
    return _map_qmt_row_to_raw(
        source, route, audit, _prepare_raw_audit(audit)
    )


def _map_qmt_row_to_raw(
    source: Mapping[str, object], route: RawRoute, audit: RawAudit,
    prepared_audit: Mapping[str, object],
) -> dict[str, object]:
    missing = sorted(set(QMT_SOURCE_COLUMNS) - set(source))
    extra = sorted(set(source) - set(QMT_SOURCE_COLUMNS))
    if missing or extra:
        raise ValueError(f"QMT source columns mismatch; missing={missing}, extra={extra}")
    if route.period not in PERIODS:
        raise ValueError("unsupported DAILY period")
    if route.adjustment not in ADJUSTMENT_TO_QMT:
        raise ValueError("unsupported adjustment")

    symbol = _text(source["qmt_symbol"], "qmt_symbol")
    if not _SYMBOL_RE.fullmatch(symbol):
        raise ValueError("qmt_symbol must look like 688449.SH")
    qmt_index = _digits(source["qmt_index"], "qmt_index")
    qmt_stime = _digits(source["stime"], "stime")
    if qmt_index != qmt_stime:
        raise ValueError("qmt_index and stime disagree")

    qmt_time_ms = _unsigned_integer(source["time"], "time", 2**64 - 1)
    if qmt_time_ms % 1000:
        raise ValueError("QMT time must be exact epoch milliseconds at whole-second precision")
    bar_time = datetime.fromtimestamp(qmt_time_ms // 1000, timezone.utc).astimezone(
        _SHANGHAI
    )
    label_format = "%Y%m%d" if route.period == "1d" else "%Y%m%d%H%M%S"
    if qmt_index != bar_time.strftime(label_format):
        raise ValueError("QMT text label and epoch milliseconds disagree")
    if bar_time.date() != route.target_trade_date:
        raise ValueError("bar_time is outside target_trade_date")
    if route.period == "1d" and bar_time.time().isoformat() != "00:00:00":
        raise ValueError("1d bar_time must be 00:00:00 Asia/Shanghai")

    suspend_flag = _signed_integer(source["suspendFlag"], "suspendFlag")
    amount = _fixed_decimal(source['amount'], 'amount', _PRICE_QUANTUM, 22)
    # Keep byte-for-byte v1 hashes for all amounts the old contract accepted.
    # Only values requiring expanded capacity use the explicitly versioned v2.
    try:
        _fixed_decimal(amount, 'amount', _AMOUNT_QUANTUM, 12)
        schema_version = 1
    except ValueError:
        schema_version = 2
    content: dict[str, object] = {
        "symbol": symbol,
        "provider_symbol": symbol,
        "exchange": symbol.rsplit(".", 1)[1],
        "period": route.period,
        "adjustment": route.adjustment,
        "qmt_dividend_type": ADJUSTMENT_TO_QMT[route.adjustment],
        "trade_date": route.target_trade_date,
        "bar_time": bar_time,
        "qmt_time_ms": qmt_time_ms,
        "qmt_index": qmt_index,
        "qmt_stime": qmt_stime,
        "open": _fixed_decimal(source["open"], "open", _PRICE_QUANTUM, 22),
        "high": _fixed_decimal(source["high"], "high", _PRICE_QUANTUM, 22),
        "low": _fixed_decimal(source["low"], "low", _PRICE_QUANTUM, 22),
        "close": _fixed_decimal(source["close"], "close", _PRICE_QUANTUM, 22),
        "pre_close": _fixed_decimal(
            source["preClose"], "preClose", _PRICE_QUANTUM, 22
        ),
        "volume": _unsigned_integer(source["volume"], "volume", 2**64 - 1),
        "amount": amount,
        "open_interest": _unsigned_integer(
            source["openInterest"], "openInterest", 2**32 - 1
        ),
        "settlement_price": _fixed_decimal(
            source["settelementPrice"], "settelementPrice", _PRICE_QUANTUM, 22
        ),
        "suspend_flag": suspend_flag,
        "is_final": 1,
        "quality_status": "valid" if suspend_flag == 0 else "suspended",
        "schema_version": schema_version,
    }
    row = {
        **content,
        "source_row_hash": hashlib.sha256(
            _canonical_source_row_bytes(content, trusted=True)
        ).hexdigest(),
        **prepared_audit,
    }
    if tuple(row) != RAW_COLUMNS:
        raise AssertionError("internal Raw column order mismatch")
    return row


def _prepare_raw_audit(audit: RawAudit) -> dict[str, object]:
    return {
        "run_id": _text(audit.run_id, "run_id"),
        "universe_snapshot_id": _text(
            audit.universe_snapshot_id, "universe_snapshot_id"
        ),
        "manifest_sha256": _sha256(audit.manifest_sha256, "manifest_sha256"),
        "source_file": _plain_file_name(audit.source_file),
        "source_file_sha256": _sha256(
            audit.source_file_sha256, "source_file_sha256"
        ),
        "collected_at": _utc_datetime(audit.collected_at, "collected_at"),
        "ingested_at": _utc_datetime(audit.ingested_at, "ingested_at"),
        "revision": _positive_integer(audit.revision, "revision", 2**64 - 1),
    }


def canonical_source_row_bytes(row: Mapping[str, object]) -> bytes:
    """Return the versioned, cross-platform canonical content representation."""
    return _canonical_source_row_bytes(row, trusted=False)


def _canonical_source_row_bytes(
    row: Mapping[str, object], *, trusted: bool
) -> bytes:
    missing = [name for name in CONTENT_HASH_FIELDS if name not in row]
    if missing:
        raise ValueError(f"source row content fields missing: {missing}")
    version = _unsigned_integer(row['schema_version'], 'schema_version')
    if version not in (1, 2):
        raise ValueError('unsupported source row schema_version')
    values = [SOURCE_ROW_HASH_CONTRACT if version == 1 else SOURCE_ROW_HASH_CONTRACT_V2]
    for name in CONTENT_HASH_FIELDS:
        value = row[name]
        if value is None:
            raise ValueError(f"{name} may not be null")
        if name == "trade_date":
            if not trusted and (
                not isinstance(value, date) or isinstance(value, datetime)
            ):
                raise ValueError("trade_date must be a date")
            values.append(value.isoformat())
        elif name == "bar_time":
            if not trusted and (
                not isinstance(value, datetime) or value.utcoffset() is None
            ):
                raise ValueError("bar_time must be timezone-aware")
            local = value.astimezone(_SHANGHAI)
            if not trusted and local.microsecond:
                raise ValueError("bar_time must have whole-second precision")
            values.append(local.isoformat(timespec="seconds"))
        elif name in {"open", "high", "low", "close", "pre_close", "settlement_price"}:
            decimal_value = (value if trusted else
                             _fixed_decimal(value, name, _PRICE_QUANTUM, 22))
            values.append(format(decimal_value, ".16f"))
        elif name == "amount":
            decimal_value = (value if trusted else
                             _fixed_decimal(value, name,
                                _AMOUNT_QUANTUM if version == 1 else _PRICE_QUANTUM,
                                12 if version == 1 else 22))
            values.append(format(decimal_value, '.6f' if version == 1 else '.16f'))
        elif name in {
            "qmt_time_ms", "volume", "open_interest", "is_final", "schema_version"
        }:
            values.append(str(value if trusted else _unsigned_integer(value, name)))
        elif name == "suspend_flag":
            values.append(str(value if trusted else _signed_integer(value, name)))
        else:
            values.append(str(value) if trusted else _text(value, name))
    canonical = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return canonical.encode("utf-8")


def source_row_hash(row: Mapping[str, object]) -> str:
    return hashlib.sha256(canonical_source_row_bytes(row)).hexdigest()


def universe_snapshot_id(effective_date: date, universe_sha256: str) -> str:
    return "qmt-universe-v1:{}:{}".format(
        effective_date.strftime("%Y%m%d"), _sha256(universe_sha256, "universe_sha256")
    )


@dataclass(frozen=True)
class StoredRevision:
    revision: int
    source_row_hash: str


class VersionAction(str, Enum):
    NEW_REVISION = "NEW_REVISION"
    REUSE_REVISION = "REUSE_REVISION"


class PhysicalRowAction(str, Enum):
    INSERT = "INSERT"
    SKIP = "SKIP"


class RevisionReason(str, Enum):
    FIRST_VERSION = "FIRST_VERSION"
    NEW_CONTENT = "NEW_CONTENT"
    EXISTING_VERSION_NEW_RUN_ROW = "EXISTING_VERSION_NEW_RUN_ROW"
    CURRENT_RUN_ROW_EXISTS = "CURRENT_RUN_ROW_EXISTS"


@dataclass(frozen=True)
class RevisionDecision:
    revision: int
    version_action: VersionAction
    row_action: PhysicalRowAction
    reason: RevisionReason


def decide_revision(
    existing_versions: Sequence[StoredRevision],
    current_run_rows: Sequence[StoredRevision],
    incoming_hash: str,
) -> RevisionDecision:
    """Decide content revision and current-run audit row independently.

    Both inputs are scoped to one business key. ``existing_versions`` contains
    every Raw row across runs; repeated identical revision/hash pairs are legal.
    ``current_run_rows`` contains only Raw rows already written by the current run.
    """
    incoming_hash = _sha256(incoming_hash, "incoming_hash")
    by_revision: dict[int, str] = {}
    by_hash: dict[str, int] = {}
    for item in existing_versions:
        revision = _positive_integer(item.revision, "stored revision")
        digest = _sha256(item.source_row_hash, "stored source_row_hash")
        if revision in by_revision and by_revision[revision] != digest:
            raise ValueError("same revision has conflicting source_row_hash")
        if digest in by_hash and by_hash[digest] != revision:
            raise ValueError("same source_row_hash has multiple revisions")
        by_revision[revision] = digest
        by_hash[digest] = revision

    seen_current_run_rows: set[tuple[int, str]] = set()
    for item in current_run_rows:
        revision = _positive_integer(item.revision, "current-run revision")
        digest = _sha256(item.source_row_hash, "current-run source_row_hash")
        pair = (revision, digest)
        if pair in seen_current_run_rows:
            raise ValueError("duplicate current-run audit row")
        seen_current_run_rows.add(pair)
        if by_revision.get(revision) != digest or by_hash.get(digest) != revision:
            raise ValueError("current-run audit row is absent from existing versions")

    if incoming_hash in by_hash:
        revision = by_hash[incoming_hash]
        if (revision, incoming_hash) in seen_current_run_rows:
            return RevisionDecision(
                revision,
                VersionAction.REUSE_REVISION,
                PhysicalRowAction.SKIP,
                RevisionReason.CURRENT_RUN_ROW_EXISTS,
            )
        return RevisionDecision(
            revision,
            VersionAction.REUSE_REVISION,
            PhysicalRowAction.INSERT,
            RevisionReason.EXISTING_VERSION_NEW_RUN_ROW,
        )

    revision = max(by_revision, default=0) + 1
    reason = RevisionReason.FIRST_VERSION if not by_revision else RevisionReason.NEW_CONTENT
    return RevisionDecision(
        revision,
        VersionAction.NEW_REVISION,
        PhysicalRowAction.INSERT,
        reason,
    )


def validate_revision_claim(
    existing_versions: Sequence[StoredRevision],
    current_run_rows: Sequence[StoredRevision],
    revision: int,
    incoming_hash: str,
) -> None:
    decision = decide_revision(existing_versions, current_run_rows, incoming_hash)
    if decision.revision != revision:
        raise ValueError(
            f"revision claim conflicts with deterministic decision {decision.revision}"
        )


class IngestState(str, Enum):
    RECEIVED = "RECEIVED"
    VALIDATED = "VALIDATED"
    LOADING = "LOADING"
    LOADED = "LOADED"
    PUBLISHED = "PUBLISHED"
    FAILED = "FAILED"


STATE_TRANSITIONS = {
    None: {IngestState.RECEIVED},
    IngestState.RECEIVED: {IngestState.VALIDATED, IngestState.FAILED},
    IngestState.VALIDATED: {IngestState.LOADING, IngestState.FAILED},
    IngestState.LOADING: {IngestState.LOADED, IngestState.FAILED},
    IngestState.LOADED: {IngestState.PUBLISHED, IngestState.FAILED},
    IngestState.FAILED: {IngestState.RECEIVED},
    IngestState.PUBLISHED: set(),
}


@dataclass(frozen=True)
class LedgerEvent:
    state_version: int
    state: IngestState


def validate_state_history(history: Sequence[LedgerEvent]) -> None:
    previous: IngestState | None = None
    for expected_version, event in enumerate(history, start=1):
        if event.state_version != expected_version:
            raise ValueError("state_version must start at 1 and increase by exactly 1")
        if event.state not in STATE_TRANSITIONS[previous]:
            raise ValueError(f"illegal state transition: {previous} -> {event.state}")
        previous = event.state


def next_ledger_event(
    history: Sequence[LedgerEvent], state: IngestState
) -> LedgerEvent:
    validate_state_history(history)
    previous = history[-1].state if history else None
    if state not in STATE_TRANSITIONS[previous]:
        raise ValueError(f"illegal state transition: {previous} -> {state}")
    return LedgerEvent(len(history) + 1, state)


@dataclass(frozen=True)
class PublishEvidence:
    state: IngestState
    run_id: str
    manifest_sha256: str
    universe_snapshot_id: str
    universe_sha256: str
    routes: frozenset[str]
    file_count: int
    row_count: int
    route_rows: Mapping[str, int]
    duplicate_business_keys: int


def validate_publish_gate(expected: PublishEvidence, actual: PublishEvidence) -> None:
    """Reject any partial, mismatched, duplicate, or not-yet-loaded run."""
    if actual.state is not IngestState.LOADED:
        raise ValueError("only LOADED may enter PUBLISHED")
    if expected.state is not IngestState.LOADED:
        raise ValueError("publish expectation must describe a LOADED run")
    identity_fields = (
        "run_id", "manifest_sha256", "universe_snapshot_id", "universe_sha256"
    )
    for name in identity_fields:
        if getattr(actual, name) != getattr(expected, name):
            raise ValueError(f"publish identity mismatch: {name}")
    if actual.routes != expected.routes:
        raise ValueError("publish route inventory mismatch")
    if actual.file_count != expected.file_count:
        raise ValueError("publish file count mismatch")
    if actual.row_count != expected.row_count:
        raise ValueError("publish total row count mismatch")
    if dict(actual.route_rows) != dict(expected.route_rows):
        raise ValueError("publish route row count mismatch")
    if actual.duplicate_business_keys != 0:
        raise ValueError("publish duplicate business keys detected")


def _text(value: object, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be non-empty text")
    return value


def _digits(value: object, name: str) -> str:
    text = str(value)
    if not text.isascii() or not text.isdigit():
        raise ValueError(f"{name} must contain ASCII digits")
    return text


def _decimal(value: object, name: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{name} must be decimal-compatible") from exc
    if not result.is_finite():
        raise ValueError(f"{name} must be finite")
    return result


def _fixed_decimal(
    value: object, name: str, quantum: Decimal, integer_digits: int
) -> Decimal:
    result = _decimal(value, name)
    try:
        with localcontext() as context:
            context.prec = 50
            quantized = result.quantize(quantum)
    except InvalidOperation as exc:
        raise ValueError(f"{name} exceeds the frozen decimal precision") from exc
    if result != quantized:
        raise ValueError(f"{name} exceeds the frozen decimal scale")
    integer_part = format(abs(quantized), "f").split(".", 1)[0].lstrip("0")
    if len(integer_part) > integer_digits:
        raise ValueError(f"{name} exceeds the frozen decimal precision")
    return quantized


def _integer(value: object, name: str) -> int:
    decimal = _decimal(value, name)
    if decimal != decimal.to_integral_value():
        raise ValueError(f"{name} must be an integer")
    return int(decimal)


def _unsigned_integer(value: object, name: str, maximum: int | None = None) -> int:
    result = _integer(value, name)
    if result < 0:
        raise ValueError(f"{name} must be non-negative")
    if maximum is not None and result > maximum:
        raise ValueError(f"{name} exceeds the target integer type")
    return result


def _positive_integer(value: object, name: str, maximum: int | None = None) -> int:
    result = _integer(value, name)
    if result <= 0:
        raise ValueError(f"{name} must be positive")
    if maximum is not None and result > maximum:
        raise ValueError(f"{name} exceeds the target integer type")
    return result


def _signed_integer(value: object, name: str) -> int:
    result = _integer(value, name)
    if result < -32768 or result > 32767:
        raise ValueError(f"{name} is outside Int16")
    return result


def _sha256(value: object, name: str) -> str:
    text = _text(value, name)
    if not _SHA256_RE.fullmatch(text):
        raise ValueError(f"{name} must be 64 lowercase hexadecimal characters")
    return text


def _plain_file_name(value: object) -> str:
    text = _text(value, "source_file")
    if "/" in text or "\\" in text or text in {".", ".."}:
        raise ValueError("source_file must be a plain manifest entry name")
    return text


def _utc_datetime(value: object, name: str) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)
