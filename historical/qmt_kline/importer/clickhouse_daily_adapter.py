"""Offline-testable QMT DAILY delivery-v3 ClickHouse adapter."""

from __future__ import annotations

import json
import hashlib
import heapq
import itertools
import os
import stat
import tempfile
import time
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Protocol, Sequence
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from ..contracts.common import ADJUSTMENTS, EXPECTED_ROUTES, PERIODS, read_json, sha256_file
from ..contracts.daily_import_contract import (
    RAW_COLUMNS,
    IngestState,
    LedgerEvent,
    PhysicalRowAction,
    PublishEvidence,
    RawAudit,
    RawRoute,
    StoredRevision,
    VersionAction,
    decide_revision,
    derive_universe_members,
    _map_qmt_row_to_raw,
    _prepare_raw_audit,
    next_ledger_event,
    normalize_target_date_identity,
    validate_publish_gate,
    validate_state_history,
)
from ..contracts.parquet_backend import PyArrowParquetBackend
from ..delivery.delivery_v2 import EXPECTED_ROUTE_NAMES, validate_delivery_v3


RAW_TABLES = {
    "1m": "qmt_kline_1m_raw",
    "5m": "qmt_kline_5m_raw",
    "15m": "qmt_kline_15m_raw",
    "30m": "qmt_kline_30m_raw",
    "1h": "qmt_kline_1h_raw",
    "1d": "qmt_kline_1d_raw",
}
LEDGER_TABLE = "qmt_ingest_runs"
UNIVERSE_TABLE = "qmt_universe_snapshot"
SYNC_SETTINGS = {"async_insert": 0, "wait_for_async_insert": 1}
RAW_READ_SYMBOL_BATCH_SIZE = 500
_SHANGHAI = ZoneInfo("Asia/Shanghai")

LEDGER_COLUMNS = (
    "run_id", "state_version", "state", "recorded_at", "task_kind",
    "frequency", "target_date", "manifest_sha256", "universe_snapshot_id",
    "expected_route_count", "actual_route_count", "expected_routes",
    "actual_routes", "file_count", "row_count", "byte_count",
    "schema_version", "nonempty_symbol_count", "empty_symbol_count",
    "missing_symbol_count", "duplicate_key_count", "route_metrics",
    "validation_result", "validation_details", "error_message",
)
UNIVERSE_COLUMNS = (
    "universe_snapshot_id", "effective_date", "generated_at", "source_sector",
    "symbol", "exchange", "universe_sha256", "is_active",
)
RECONCILE_SIGNATURE_FIELDS = (
    "symbol", "period", "adjustment", "bar_time", "revision",
    "source_row_hash", "source_file", "source_file_sha256", "manifest_sha256",
    "universe_snapshot_id",
)
RECONCILE_EXTERNAL_STRUCTURE = (
    "symbol String, period String, adjustment String, "
    "bar_time DateTime('Asia/Shanghai'), revision UInt64, "
    "source_row_hash String, source_file String, source_file_sha256 String, "
    "manifest_sha256 String, universe_snapshot_id String"
)


class AdapterError(RuntimeError):
    pass


class ClickHouseTransportError(AdapterError):
    pass


class ExactReconcileCapabilityError(ClickHouseTransportError):
    pass


class RunIdentityConflict(AdapterError):
    pass


class UniverseSnapshotConflict(AdapterError):
    pass


class ReconcileError(AdapterError):
    pass


class SingleWriterBusy(AdapterError):
    pass


class DeliveryFileChanged(AdapterError):
    pass


class StableDeliveryInput:
    """Hold one verified delivery file open for its complete consumption."""

    def __init__(self, root: Path, entry: Mapping[str, object]):
        self.root = Path(root)
        self.name = str(entry["file"])
        self.expected_size = int(entry["bytes"])
        self.expected_sha256 = str(entry["sha256"])
        self._directory_fd: int | None = None
        self._handle = None
        self._identity: tuple[int, int] | None = None

    def __enter__(self):
        if Path(self.name).name != self.name:
            raise DeliveryFileChanged("delivery route file name is not plain")
        try:
            self._handle = self._open()
            opened = os.fstat(self._handle.fileno())
            path_stat = self._path_stat()
            if not stat.S_ISREG(opened.st_mode) or not stat.S_ISREG(path_stat.st_mode):
                raise DeliveryFileChanged("delivery route is not a regular file: " + self.name)
            self._identity = (opened.st_dev, opened.st_ino)
            if self._identity != (path_stat.st_dev, path_stat.st_ino):
                raise DeliveryFileChanged("delivery route changed while opening: " + self.name)
            if opened.st_size != self.expected_size:
                raise DeliveryFileChanged("delivery route byte count changed: " + self.name)
            if self._digest() != self.expected_sha256:
                raise DeliveryFileChanged("delivery route SHA changed before consumption: " + self.name)
            self._handle.seek(0)
            return self._handle
        except Exception:
            self._close()
            raise

    def __exit__(self, exc_type, _exc, _traceback):
        try:
            if exc_type is None:
                opened = os.fstat(self._handle.fileno())
                path_stat = self._path_stat()
                if ((opened.st_dev, opened.st_ino) != self._identity
                        or (path_stat.st_dev, path_stat.st_ino) != self._identity
                        or opened.st_size != self.expected_size):
                    raise DeliveryFileChanged(
                        "delivery route identity changed during consumption: " + self.name
                    )
                if self._digest() != self.expected_sha256:
                    raise DeliveryFileChanged(
                        "delivery route SHA changed during consumption: " + self.name
                    )
        finally:
            self._close()
        return False

    def _open(self):
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
        no_follow = getattr(os, "O_NOFOLLOW", 0)
        if os.name == "posix":
            if not no_follow:
                raise DeliveryFileChanged("platform does not support O_NOFOLLOW")
            directory_flags = os.O_RDONLY | os.O_DIRECTORY | no_follow
            self._directory_fd = os.open(self.root, directory_flags)
            descriptor = os.open(
                self.name, flags | no_follow, dir_fd=self._directory_fd
            )
        else:
            path = self.root / self.name
            path_stat = path.lstat()
            reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
            if path.is_symlink() or getattr(path_stat, "st_file_attributes", 0) & reparse:
                raise DeliveryFileChanged("delivery route is a link: " + self.name)
            descriptor = os.open(path, flags)
        return os.fdopen(descriptor, "rb")

    def _path_stat(self):
        if self._directory_fd is not None:
            return os.stat(self.name, dir_fd=self._directory_fd, follow_symlinks=False)
        return (self.root / self.name).lstat()

    def _digest(self) -> str:
        digest = hashlib.sha256()
        self._handle.seek(0)
        for chunk in iter(lambda: self._handle.read(1024 * 1024), b""):
            digest.update(chunk)
        return digest.hexdigest()

    def _close(self) -> None:
        if self._handle is not None:
            self._handle.close()
            self._handle = None
        if self._directory_fd is not None:
            os.close(self._directory_fd)
            self._directory_fd = None


@dataclass(frozen=True)
class ClickHouseConfig:
    host: str = "127.0.0.1"
    port: int = 8123
    base_url: str | None = None
    database: str = "qmt_history_dev"
    username: str = "default"
    password: str = ""
    connect_timeout: float = 5.0
    read_timeout: float = 30.0
    insert_batch_rows: int = 10_000
    single_writer_lock_path: Path = Path("/tmp/qmt-daily-clickhouse.lock")

    def __post_init__(self) -> None:
        if not self.database.replace("_", "").isalnum():
            raise ValueError("database must be a fixed SQL identifier")
        if self.port < 1 or self.port > 65535:
            raise ValueError("port is invalid")
        if self.insert_batch_rows < 1:
            raise ValueError("insert_batch_rows must be positive")

    @property
    def endpoint(self) -> str:
        value = self.base_url or f"http://{self.host}:{self.port}"
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("base_url must be an HTTP(S) URL")
        if parsed.query or parsed.fragment:
            raise ValueError("base_url must not contain query or fragment")
        return value.rstrip("/") + "/"


class ClickHouseTransport(Protocol):
    def query_rows(
        self, sql: str, params: Mapping[str, object]
    ) -> list[dict[str, object]]: ...

    def insert_rows(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Mapping[str, object]],
        *,
        settings: Mapping[str, int],
    ) -> None: ...

    def exact_signature_diff(
        self, tables: Sequence[str], run_id: str, expected_path: Path
    ) -> Mapping[str, int]: ...

    def current_signature_diff(
        self, tables: Sequence[str], target_date: str, expected_path: Path
    ) -> Mapping[str, int]: ...


class HttpxClickHouseTransport:
    """ClickHouse HTTP transport; construction performs no request."""

    def __init__(self, config: ClickHouseConfig, client: object | None = None):
        self.config = config
        self._owns_client = client is None
        if client is None:
            try:
                import httpx
            except ImportError as exc:
                raise RuntimeError(
                    "httpx is required for real ClickHouse HTTP transport"
                ) from exc
            self._transport_errors = (httpx.TransportError,)
            self._client = httpx.Client(
                auth=(config.username, config.password),
                timeout=httpx.Timeout(
                    config.read_timeout, connect=config.connect_timeout
                ),
            )
        else:
            self._transport_errors = (OSError,)
            self._client = client

    def query_rows(
        self, sql: str, params: Mapping[str, object]
    ) -> list[dict[str, object]]:
        request_params = {"query": sql, **_http_params(params)}
        response = self._post(params=request_params)
        try:
            return [
                json.loads(line, parse_float=Decimal)
                for line in response.text.splitlines() if line
            ]
        except (TypeError, ValueError) as exc:
            raise ClickHouseTransportError("ClickHouse returned invalid JSONEachRow") from exc

    def insert_rows(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Mapping[str, object]],
        *,
        settings: Mapping[str, int],
    ) -> None:
        if not rows:
            return
        query = "INSERT INTO {} ({}) FORMAT JSONEachRow".format(
            table, ", ".join(columns)
        )
        params = {"query": query, **{name: str(value) for name, value in settings.items()}}
        self._post(
            params=params,
            content=serialize_json_each_row(rows),
            headers={"Content-Type": "application/x-ndjson"},
        )

    def exact_signature_diff(
        self, tables: Sequence[str], run_id: str, expected_path: Path
    ) -> Mapping[str, int]:
        try:
            return self._external_signature_diff(tables, run_id, expected_path)
        except ExactReconcileCapabilityError as external_error:
            try:
                return _merge_signature_diff(
                    _sorted_expected_signatures(expected_path),
                    self._iter_actual_signatures(tables, run_id),
                )
            except Exception as fallback_error:
                raise ClickHouseTransportError(
                    "external-table and sorted-stream exact reconcile both failed: "
                    f"external={external_error}; fallback={fallback_error}"
                ) from fallback_error

    def current_signature_diff(
        self, tables: Sequence[str], target_date: str, expected_path: Path
    ) -> Mapping[str, int]:
        try:
            return self._external_signature_diff(
                tables, "", expected_path, target_date=target_date
            )
        except ExactReconcileCapabilityError as external_error:
            try:
                return _merge_signature_diff(
                    _sorted_expected_signatures(expected_path),
                    self._iter_actual_signatures(
                        tables, "", target_date=target_date
                    ),
                )
            except Exception as fallback_error:
                raise ClickHouseTransportError(
                    "external-table and sorted-stream current reconcile both failed: "
                    f"external={external_error}; fallback={fallback_error}"
                ) from fallback_error

    def _external_signature_diff(
        self, tables: Sequence[str], run_id: str, expected_path: Path, *,
        target_date: str | None = None,
    ) -> Mapping[str, int]:
        fields = ", ".join(RECONCILE_SIGNATURE_FIELDS)
        predicate = ("trade_date = {target_date:Date}" if target_date
                     else "run_id = {run_id:String}")
        actual = " UNION ALL ".join(
            "SELECT {} FROM {} WHERE {}".format(fields, table, predicate)
            for table in tables
        )
        sql = (
            "/* qmt:exact-reconcile */ WITH actual AS ({actual}) "
            "SELECT "
            "(SELECT count() FROM (SELECT {fields} FROM expected_signatures "
            "EXCEPT ALL SELECT {fields} FROM actual)) AS expected_only, "
            "(SELECT count() FROM (SELECT {fields} FROM actual "
            "EXCEPT ALL SELECT {fields} FROM expected_signatures)) AS actual_only "
            "FORMAT JSONEachRow"
        ).format(actual=actual, fields=fields)
        data = {
            "query": sql,
            "expected_signatures_format": "JSONEachRow",
            "expected_signatures_structure": RECONCILE_EXTERNAL_STRUCTURE,
        }
        data["param_target_date" if target_date else "param_run_id"] = (
            target_date or run_id
        )
        with Path(expected_path).open("rb") as handle:
            try:
                response = self._client.post(
                    self.config.endpoint,
                    data=data,
                    files={"expected_signatures": (
                        "expected-signatures.jsonl", handle, "application/x-ndjson"
                    )},
                )
            except self._transport_errors as exc:
                raise ClickHouseTransportError(
                    f"ClickHouse external reconcile transport failed: {exc}"
                ) from exc
        if response.status_code != 200:
            detail = response.text.strip().replace("\n", " ")[:300]
            error = (
                f"ClickHouse external reconcile returned HTTP {response.status_code}: "
                f"{detail or '<empty>'}"
            )
            if response.status_code == 400:
                raise ExactReconcileCapabilityError(error)
            raise ClickHouseTransportError(error)
        try:
            row = json.loads(response.text, parse_int=int)
            return {"expected_only": int(row["expected_only"]),
                    "actual_only": int(row["actual_only"])}
        except (KeyError, TypeError, ValueError) as exc:
            raise ExactReconcileCapabilityError(
                "ClickHouse returned invalid exact reconcile result") from exc

    def _iter_actual_signatures(
        self, tables: Sequence[str], run_id: str, *, target_date: str | None = None,
        symbols: Sequence[str] | None = None,
    ) -> Iterable[tuple[str, ...]]:
        fields = ", ".join(RECONCILE_SIGNATURE_FIELDS)
        predicate = ("trade_date = {target_date:Date}" if target_date
                     else "run_id = {run_id:String}")
        if symbols is not None:
            if not symbols or not target_date:
                raise ValueError("scoped reconciliation needs explicit symbols and date")
            predicate += " AND symbol IN {scope_symbols:Array(String)}"
        actual = " UNION ALL ".join(
            "SELECT {} FROM {} WHERE {}".format(fields, table, predicate)
            for table in tables
        )
        order = ", ".join(
            "toString(revision)" if field == "revision" else field
            for field in RECONCILE_SIGNATURE_FIELDS
        )
        sql = (
            "/* qmt:exact-reconcile-stream */ SELECT {fields} FROM ({actual}) "
            "ORDER BY {order} FORMAT JSONEachRow"
        ).format(fields=fields, actual=actual, order=order)
        params = {"query": sql,
                  "param_target_date" if target_date else "param_run_id":
                  target_date or run_id}
        if symbols is not None:
            params.update(_http_params({"scope_symbols": list(symbols)}))
        try:
            stream = self._client.stream("POST", self.config.endpoint, params=params)
            with stream as response:
                if response.status_code != 200:
                    detail = response.read().decode("utf-8", errors="replace")
                    raise ClickHouseTransportError(
                        "ClickHouse signature stream returned HTTP {}: {}".format(
                            response.status_code,
                            detail.strip().replace("\n", " ")[:300] or "<empty>",
                        )
                    )
                for line in response.iter_lines():
                    if line:
                        yield _signature(json.loads(line), RECONCILE_SIGNATURE_FIELDS)
        except self._transport_errors as exc:
            raise ClickHouseTransportError(
                f"ClickHouse signature stream failed: {exc}"
            ) from exc

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _post(self, **kwargs: object):
        try:
            response = self._client.post(self.config.endpoint, **kwargs)
        except self._transport_errors as exc:
            raise ClickHouseTransportError(f"ClickHouse transport failed: {exc}") from exc
        if response.status_code != 200:
            detail = response.text.strip().replace("\n", " ")[:300]
            raise ClickHouseTransportError(
                f"ClickHouse returned HTTP {response.status_code}: {detail or '<empty>'}"
            )
        return response


class FakeClickHouseTransport:
    """Stateful in-memory substitute for all adapter ClickHouse I/O."""

    def __init__(
        self,
        *,
        fail_query_number: int | None = None,
        fail_insert_number: int | None = None,
        fail_table: str | None = None,
        reconcile_mutator: Callable[[list[dict[str, object]]], list[dict[str, object]]] | None = None,
    ) -> None:
        self.fail_query_number = fail_query_number
        self.fail_insert_number = fail_insert_number
        self.fail_table = fail_table
        self.reconcile_mutator = reconcile_mutator
        self.query_count = 0
        self.insert_count = 0
        self.ledger: dict[str, list[dict[str, object]]] = {}
        self.universe_rows: list[dict[str, object]] = []
        self.raw_rows: list[dict[str, object]] = []
        self.insert_calls: list[dict[str, object]] = []

    def query_rows(
        self, sql: str, params: Mapping[str, object]
    ) -> list[dict[str, object]]:
        self.query_count += 1
        if self.fail_query_number == self.query_count:
            raise ClickHouseTransportError("injected query failure")
        if "/* qmt:ledger */" in sql:
            return [dict(row) for row in self.ledger.get(str(params["run_id"]), [])]
        if "/* qmt:universe */" in sql:
            snapshot_id = str(params["snapshot_id"])
            return [dict(row) for row in self.universe_rows
                    if row["universe_snapshot_id"] == snapshot_id]
        if "/* qmt:run-count */" in sql:
            table = sql.split(" FROM ", 1)[1].split()[0]
            return [{"rows": sum(row["__table"] == table
                                 and row["run_id"] == params["run_id"]
                                 and ("target_date" not in params or
                                      row["trade_date"].isoformat() == params["target_date"])
                                 for row in self.raw_rows)}]
        if "/* qmt:raw-read */" in sql:
            symbols = set(params["symbols"])
            table = sql.split(" FROM ", 1)[1].split()[0]
            return [dict(row) for row in self.raw_rows
                    if row["__table"] == table
                    and row["trade_date"].isoformat() == params["target_date"]
                    and row["adjustment"] == params["adjustment"]
                    and row["symbol"] in symbols]
        if "/* qmt:reconcile-summary */" in sql:
            table = sql.split(" FROM ", 1)[1].split()[0]
            rows = [dict(row) for row in self.raw_rows
                    if row["__table"] == table
                    and row["run_id"] == params["run_id"]]
            rows = self.reconcile_mutator(rows) if self.reconcile_mutator else rows
            result = []
            for adjustment in sorted({str(row["adjustment"]) for row in rows}):
                route_rows = [row for row in rows
                              if str(row["adjustment"]) == adjustment]
                result.append(_fake_reconcile_summary(route_rows))
            return result
        if "/* qmt:reconcile */" in sql:
            table = sql.split(" FROM ", 1)[1].split()[0]
            rows = [dict(row) for row in self.raw_rows
                    if row["__table"] == table
                    and row["run_id"] == params["run_id"]]
            return self.reconcile_mutator(rows) if self.reconcile_mutator else rows
        raise AssertionError("Fake received unknown query")

    def insert_rows(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Mapping[str, object]],
        *,
        settings: Mapping[str, int],
    ) -> None:
        self.insert_count += 1
        if self.fail_insert_number == self.insert_count or self.fail_table == table:
            raise ClickHouseTransportError("injected insert failure")
        if tuple(columns) not in {RAW_COLUMNS, LEDGER_COLUMNS, UNIVERSE_COLUMNS}:
            raise AssertionError("unexpected explicit insert columns")
        if dict(settings) != SYNC_SETTINGS:
            raise AssertionError("adapter insert must be synchronous")
        values = [dict(row) for row in rows]
        self.insert_calls.append({"table": table, "rows": values, "settings": dict(settings)})
        if table.endswith("." + LEDGER_TABLE):
            for row in values:
                self.ledger.setdefault(str(row["run_id"]), []).append(row)
        elif table.endswith("." + UNIVERSE_TABLE):
            self.universe_rows.extend(values)
        elif any(table.endswith("." + name) for name in RAW_TABLES.values()):
            for row in values:
                row["__table"] = table
                self.raw_rows.append(row)
        else:
            raise AssertionError("unexpected table")

    def ledger_rows(self, run_id: str) -> list[dict[str, object]]:
        return [dict(row) for row in self.ledger.get(run_id, [])]

    def raw_for_run(self, run_id: str) -> list[dict[str, object]]:
        return [dict(row) for row in self.raw_rows if row["run_id"] == run_id]

    def exact_signature_diff(
        self, tables: Sequence[str], run_id: str, expected_path: Path
    ) -> Mapping[str, int]:
        with Path(expected_path).open("r", encoding="utf-8") as handle:
            expected_rows = [json.loads(line) for line in handle if line.strip()]
        actual_rows = [dict(row) for row in self.raw_rows
                       if row["__table"] in set(tables) and row["run_id"] == run_id]
        if self.reconcile_mutator:
            mutated = []
            for table in tables:
                table_rows = [row for row in actual_rows if row["__table"] == table]
                mutated.extend(self.reconcile_mutator(table_rows))
            actual_rows = mutated
        expected = Counter(_signature(row, RECONCILE_SIGNATURE_FIELDS)
                           for row in expected_rows)
        actual = Counter(_signature(row, RECONCILE_SIGNATURE_FIELDS)
                         for row in actual_rows)
        return {
            "expected_only": sum((expected - actual).values()),
            "actual_only": sum((actual - expected).values()),
        }

    def current_signature_diff(
        self, tables: Sequence[str], target_date: str, expected_path: Path
    ) -> Mapping[str, int]:
        with Path(expected_path).open("r", encoding="utf-8") as handle:
            expected_rows = [json.loads(line) for line in handle if line.strip()]
        actual_rows = [dict(row) for row in self.raw_rows
                       if row["__table"] in set(tables)
                       and str(row["trade_date"]) == target_date]
        expected = Counter(_signature(row, RECONCILE_SIGNATURE_FIELDS)
                           for row in expected_rows)
        actual = Counter(_signature(row, RECONCILE_SIGNATURE_FIELDS)
                         for row in actual_rows)
        return {"expected_only": sum((expected - actual).values()),
                "actual_only": sum((actual - expected).values())}


class SingleWriterGuard:
    """One-host process lock. It is deliberately not a distributed lock."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self._file = None

    def __enter__(self) -> "SingleWriterGuard":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = self.path.open("a+b")
        if self.path.stat().st_size == 0:
            handle.write(b"0")
            handle.flush()
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (OSError, IOError) as exc:
            handle.close()
            raise SingleWriterBusy("QMT DAILY single-writer lock is busy") from exc
        self._file = handle
        return self

    def __exit__(self, *_exc: object) -> None:
        if self._file is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
        finally:
            self._file.close()
            self._file = None


@dataclass(frozen=True)
class AdapterResult:
    run_id: str
    state: str
    ack_eligible: bool
    reconciliation: Mapping[str, object]


class ExpectedSignatureSpool:
    """Bounded-memory JSONEachRow spool for exact ClickHouse reconciliation."""

    def __init__(self, directory: Path):
        Path(directory).mkdir(parents=True, exist_ok=True)
        handle = tempfile.NamedTemporaryFile(
            mode="wb", prefix="qmt-expected-", suffix=".jsonl",
            dir=directory, delete=False,
        )
        self.path = Path(handle.name)
        self._handle = handle
        self.row_count = 0

    def write_rows(self, rows: Sequence[Mapping[str, object]]) -> None:
        signatures = [
            {field: row[field] for field in RECONCILE_SIGNATURE_FIELDS}
            for row in rows
        ]
        if signatures:
            self._handle.write(serialize_json_each_row(signatures))
            self.row_count += len(signatures)

    def finish(self) -> Path:
        if not self._handle.closed:
            self._handle.flush()
            os.fsync(self._handle.fileno())
            self._handle.close()
        return self.path

    def cleanup(self) -> None:
        if not self._handle.closed:
            self._handle.close()
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass


class ClickHouseDailyAdapter:
    def __init__(
        self,
        config: ClickHouseConfig,
        transport: ClickHouseTransport,
        *,
        backend=None,
        clock: Callable[[], datetime] | None = None,
        progress: Callable[[Mapping[str, object]], None] | None = None,
    ) -> None:
        self.config = config
        self.transport = transport
        self.backend = backend or PyArrowParquetBackend()
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.progress = progress

    def dry_run(self, delivery_dir: Path) -> dict[str, object]:
        if not isinstance(self.transport, FakeClickHouseTransport):
            raise ValueError("dry_run requires FakeClickHouseTransport and never uses network")
        validation, manifest, universe = self._load_delivery(delivery_dir)
        history = self._ledger_rows(manifest["run_id"])
        self._validate_identity(history, manifest, validation)
        universe_action = self._universe_action(universe)
        route_plan = self._plan_routes(
            Path(delivery_dir), manifest, validation, write=False,
            stage="DRY_RUN",
        )
        return {
            "run_id": manifest["run_id"],
            "target_date": manifest["target_trade_date"],
            "routes": route_plan,
            "universe_action": universe_action,
            "planned_state_transitions": [
                "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"
            ],
        }

    def preflight(self, delivery_dir: Path) -> dict[str, object]:
        """Validate and plan against real read state without inserting rows."""
        validation, manifest, universe = self._load_delivery(delivery_dir)
        return self._preflight_loaded(
            Path(delivery_dir), validation, manifest, universe, plan_routes=True
        )

    def safety_preflight(self, delivery_dir: Path, *, validated_delivery=None):
        """Validate one incremental run without performing full row planning."""
        if validated_delivery is None:
            validation, manifest, universe = self._load_delivery(delivery_dir)
        else:
            validation, manifest, universe = validated_delivery
            self._verify_prevalidated_delivery(
                Path(delivery_dir), validation, manifest, universe
            )
        report = self._preflight_loaded(
            Path(delivery_dir), validation, manifest, universe, plan_routes=False
        )
        return report, (validation, manifest, universe)

    def _preflight_loaded(
        self, delivery_dir: Path, validation, manifest, universe, *,
        plan_routes: bool,
    ) -> dict[str, object]:
        with SingleWriterGuard(self.config.single_writer_lock_path):
            self._writer_admission('preflight')
            history = self._ledger_rows(manifest["run_id"])
            self._validate_identity(history, manifest, validation)
            validate_state_history([
                LedgerEvent(int(row["state_version"]), IngestState(row["state"]))
                for row in history
            ])
            current_raw = self._current_run_counts(
                manifest["run_id"], manifest["target_trade_date"])
            if not history:
                classification = "CONFLICT" if sum(current_raw.values()) else "NEW_RUN"
            elif history[-1]["state"] == "FAILED":
                classification = "FAILED_RETRY"
            elif history[-1]["state"] == "PUBLISHED":
                classification = "ALREADY_PUBLISHED"
            else:
                classification = "CONFLICT"
            universe_action = self._universe_action(universe)
            route_plan = None
            if plan_routes:
                route_plan = self._plan_routes(
                    Path(delivery_dir), manifest, validation, write=False,
                    stage="PREFLIGHT",
                )
        result = {
            "run_classification": classification,
            "ledger_latest_state": history[-1]["state"] if history else None,
            "current_state_version": int(history[-1]["state_version"]) if history else 0,
            "universe_action": universe_action,
            "current_run_raw_rows": current_raw,
            "planning_mode": "FULL" if plan_routes else "SAFETY_ONLY",
            "coverage": {
                name: validation["coverage"][name] for name in (
                    "nonempty_symbol_count", "empty_symbol_count",
                    "missing_symbol_count",
                )
            },
        }
        if route_plan is not None:
            result["raw_plan_totals"] = {
                key: sum(route[key] for route in route_plan) for key in (
                    "input_rows", "insert_rows", "skip_rows",
                    "new_revision_rows", "reuse_revision_rows",
                )
            }
            result["routes"] = route_plan
        return result

    def execute(
        self, delivery_dir: Path, *, require_new_run: bool = False,
        approved_manifest_sha256: str | None = None,
        validated_delivery=None,
    ) -> AdapterResult:
        root = Path(delivery_dir)
        if validated_delivery is None:
            manifest = read_json(root / "manifest.json")
            prevalidation = {"manifest_sha256": sha256_file(root / "manifest.json")}
            validation = universe = None
        else:
            validation, manifest, universe = validated_delivery
            prevalidation = {"manifest_sha256": validation["manifest_sha256"]}
        run_id = manifest["run_id"]
        with SingleWriterGuard(self.config.single_writer_lock_path):
            self._writer_admission('execute')
            if validated_delivery is not None:
                prevalidation = {"manifest_sha256": self._verify_prevalidated_delivery(
                    root, validation, manifest, universe
                )}
            if require_new_run:
                if validated_delivery is None:
                    checked, manifest, universe = self._load_delivery(root)
                    validation = checked
                else:
                    checked = validation
                if checked["manifest_sha256"] != approved_manifest_sha256:
                    raise RunIdentityConflict("approved manifest SHA changed before write")
                prevalidation = {"manifest_sha256": checked["manifest_sha256"]}
                run_id = manifest["run_id"]
            history = self._ledger_rows(run_id)
            self._validate_identity(history, manifest, prevalidation)
            resumed = self._resume_publication(manifest, prevalidation)
            if resumed is not None:
                return resumed
            if require_new_run and (history or sum(self._current_run_counts(
                    run_id, manifest["target_trade_date"]).values())):
                raise RunIdentityConflict("FIRST REAL requires NEW_RUN under writer lock")
            if history and history[-1]["state"] == "PUBLISHED":
                if validation is None:
                    validation, _, _ = self._load_delivery(root)
                return AdapterResult(run_id, "PUBLISHED", True, {"status": "PASS"})
            if history and history[-1]["state"] != "FAILED":
                raise RunIdentityConflict("existing run is neither FAILED nor PUBLISHED")
            try:
                version = self._append_state(manifest, prevalidation, "RECEIVED")
                self._emit({"event": "STATE", "run_id": run_id,
                            "state": "RECEIVED", "state_version": version})
                if validation is None or universe is None:
                    validation, _, universe = self._load_delivery(root)
                version = self._append_state(
                    manifest, validation, "VALIDATED", coverage=validation["coverage"]
                )
                self._emit({"event": "STATE", "run_id": run_id,
                            "state": "VALIDATED", "state_version": version})
                self._write_or_verify_universe(universe)
                version = self._append_state(
                    manifest, validation, "LOADING", coverage=validation["coverage"]
                )
                self._emit({"event": "STATE", "run_id": run_id,
                            "state": "LOADING", "state_version": version})
                spool = ExpectedSignatureSpool(self.config.single_writer_lock_path.parent)
                try:
                    self._begin_raw_write(manifest, validation)
                    self._plan_routes(
                        root, manifest, validation, write=True,
                        signature_spool=spool, stage="EXECUTE",
                    )
                    spool.finish()
                    reconcile_started = time.monotonic()
                    self._emit({"event": "RECONCILE_START", "run_id": run_id,
                                "expected_rows": spool.row_count,
                                "expected_bytes": spool.path.stat().st_size})
                    reconciliation = self._reconcile(
                        manifest, validation, universe, spool.path
                    )
                    self._emit({
                        "event": "RECONCILE_COMPLETE", "run_id": run_id,
                        "duration_seconds": round(
                            time.monotonic() - reconcile_started, 3
                        ),
                        "row_count": reconciliation["row_count"],
                    })
                finally:
                    spool.cleanup()
                version = self._append_state(
                    manifest, validation, "LOADED", reconciliation=reconciliation,
                    coverage=validation["coverage"],
                )
                self._emit({"event": "STATE", "run_id": run_id,
                            "state": "LOADED", "state_version": version})
                evidence = self._publish_evidence(manifest, validation, reconciliation)
                validate_publish_gate(evidence, evidence)
                self._commit_raw_write(manifest, validation, reconciliation)
                version = self._append_state(
                    manifest, validation, "PUBLISHED", reconciliation=reconciliation,
                    coverage=validation["coverage"],
                )
                self._emit({"event": "STATE", "run_id": run_id,
                            "state": "PUBLISHED", "state_version": version})
                self._finish_raw_write()
                return AdapterResult(run_id, "PUBLISHED", True, reconciliation)
            except Exception as exc:
                self._append_failed_if_allowed(
                    manifest, validation or prevalidation, exc,
                    coverage=None if validation is None else validation["coverage"],
                )
                raise

    def _resume_publication(self, manifest, validation):
        return None

    def _writer_admission(self, stage):
        """Optional scheduling check performed while holding the writer lock."""
        pass

    def _begin_raw_write(self, manifest, validation):
        pass

    def _commit_raw_write(self, manifest, validation, reconciliation):
        pass

    def _finish_raw_write(self):
        pass

    def _decide_raw_row(self, draft, matching, manifest):
        existing = [StoredRevision(int(row["revision"]), str(row["source_row_hash"]))
                    for row in matching]
        current = [StoredRevision(int(row["revision"]), str(row["source_row_hash"]))
                   for row in matching if row["run_id"] == manifest["run_id"]]
        decision = decide_revision(existing, current, draft["source_row_hash"])
        final = dict(draft)
        final["revision"] = decision.revision
        return decision, final

    def _write_raw_rows(self, period, rows):
        self._insert(self._raw_table(period), RAW_COLUMNS, rows)

    def _load_delivery(self, delivery_dir: Path):
        validation = validate_delivery_v3(Path(delivery_dir), backend=self.backend)
        manifest = read_json(Path(delivery_dir) / "manifest.json")
        universe = read_json(Path(delivery_dir) / "universe.json")
        return validation, manifest, universe

    def _current_run_counts(
        self, run_id: str, target_trade_date: str | None = None
    ) -> dict[str, int]:
        # A sealed run writes only its target trade date. Include that partition
        # in production checks so a large history does not exhaust the HTTP timeout.
        target_date = (_target_date(target_trade_date).isoformat()
                       if target_trade_date is not None else None)
        counts = {}
        for period in PERIODS:
            predicate = 'run_id = {run_id:String}'
            params = {'run_id': run_id}
            if target_date is not None:
                predicate = 'trade_date = {target_date:Date} AND ' + predicate
                params['target_date'] = target_date
            rows = self.transport.query_rows(
                "/* qmt:run-count */ SELECT count() AS rows FROM "
                + self._raw_table(period)
                + ' WHERE ' + predicate + ' FORMAT JSONEachRow',
                params,
            )
            counts[period] = int(rows[0]["rows"])
        return counts

    def audit(self, delivery_dir: Path) -> dict[str, object]:
        """Recheck PUBLISHED evidence without writing or creating an ACK."""
        validation, manifest, universe = self._load_delivery(delivery_dir)
        with SingleWriterGuard(self.config.single_writer_lock_path):
            self._writer_admission('audit')
            history, distribution = self._audit_metadata(
                validation, manifest, universe
            )
            spool = ExpectedSignatureSpool(self.config.single_writer_lock_path.parent)
            try:
                audit_started = time.monotonic()
                self._emit({"event": "AUDIT_START", "run_id": manifest["run_id"]})
                self._plan_routes(
                    Path(delivery_dir), manifest, validation, write=False,
                    signature_spool=spool, stage="AUDIT",
                )
                spool.finish()
                audit_reconcile_started = time.monotonic()
                self._emit({
                    "event": "AUDIT_RECONCILE_START",
                    "run_id": manifest["run_id"],
                    "expected_rows": spool.row_count,
                    "expected_bytes": spool.path.stat().st_size,
                })
                reconciliation = self._reconcile(
                    manifest, validation, universe, spool.path,
                    required_state="PUBLISHED",
                )
                self._emit({
                    "event": "AUDIT_RECONCILE_COMPLETE",
                    "run_id": manifest["run_id"],
                    "duration_seconds": round(
                        time.monotonic() - audit_reconcile_started, 3
                    ),
                    "row_count": reconciliation["row_count"],
                })
                self._emit({
                    "event": "AUDIT_COMPLETE", "run_id": manifest["run_id"],
                    "duration_seconds": round(time.monotonic() - audit_started, 3),
                    "row_count": reconciliation["row_count"],
                })
            finally:
                spool.cleanup()
        return {
            "run_id": manifest["run_id"], "status": "PASS",
            "first_real_daily_import": "SUCCESS", "ack_state": "ACK_READY",
            "ack_eligible": True, "reconciliation": reconciliation,
            "ledger": [{name: row[name] for name in (
                "state", "state_version", "recorded_at", "validation_result",
                "nonempty_symbol_count", "empty_symbol_count", "missing_symbol_count",
            )} for row in history],
            "universe": {name: universe[name] for name in (
                "universe_snapshot_id", "effective_date", "symbol_count", "universe_sha256",
            )},
            "universe_sector_exchange_counts": distribution,
        }

    def lightweight_audit(
        self, delivery_dir: Path, reconciliation: Mapping[str, object], *,
        validated_delivery=None,
    ) -> dict[str, object]:
        """Verify persisted reconcile and PUBLISHED metadata without remapping Raw."""
        if validated_delivery is None:
            validation, manifest, universe = self._load_delivery(delivery_dir)
        else:
            validation, manifest, universe = validated_delivery
            self._verify_prevalidated_delivery(
                Path(delivery_dir), validation, manifest, universe
            )
        with SingleWriterGuard(self.config.single_writer_lock_path):
            history, distribution = self._audit_metadata(
                validation, manifest, universe
            )
            self._validate_reconciliation_evidence(
                manifest, validation, reconciliation
            )
        return {
            "run_id": manifest["run_id"], "status": "PASS",
            "audit_profile": "INCREMENTAL_LIGHTWEIGHT",
            "ack_state": "ACK_READY", "ack_eligible": True,
            "reconciliation": dict(reconciliation),
            "ledger": [{name: row[name] for name in (
                "state", "state_version", "recorded_at", "validation_result",
                "nonempty_symbol_count", "empty_symbol_count", "missing_symbol_count",
            )} for row in history],
            "universe": {name: universe[name] for name in (
                "universe_snapshot_id", "effective_date", "symbol_count", "universe_sha256",
            )},
            "universe_sector_exchange_counts": distribution,
        }

    def _audit_metadata(self, validation, manifest, universe):
        history = self._ledger_rows(manifest["run_id"])
        validate_state_history([
            LedgerEvent(int(row["state_version"]), IngestState(row["state"]))
            for row in history
        ])
        history = self._audit_success_history(history)
        if [row["state"] for row in history] != [
            "RECEIVED", "VALIDATED", "LOADING", "LOADED", "PUBLISHED"
        ]:
            raise ReconcileError("audit requires clean PUBLISHED history")
        for row in history:
            self._validate_identity([row], manifest, validation)
            details = json.loads(row["validation_details"])
            received = row["state"] == "RECEIVED"
            if (row["validation_result"] != ("NOT_RUN" if received else "PASS")
                    or details.get("coverage_counts_status") != (
                        "NOT_VALIDATED" if received else "VALIDATED")):
                raise ReconcileError("ledger validation evidence mismatch")
            for name in (
                "nonempty_symbol_count", "empty_symbol_count", "missing_symbol_count"
            ):
                if int(row[name]) != (0 if received else validation["coverage"][name]):
                    raise ReconcileError("ledger coverage mismatch")
            if not received and (
                row["route_metrics"] != validation["coverage"]["route_metrics"]
                or sorted(row["actual_routes"]) != sorted(manifest["expected_routes"])
                or int(row["actual_route_count"]) != manifest["route_count"]
            ):
                raise ReconcileError("ledger route evidence mismatch")
            for column in ("row_count", "file_count", "byte_count"):
                if int(row[column]) != manifest[column]:
                    raise ReconcileError("ledger totals mismatch")
        if self._universe_action(universe) != "SKIP":
            raise ReconcileError("PUBLISHED universe snapshot is absent")
        distribution: dict[str, int] = {}
        for row in self._read_universe(universe["universe_snapshot_id"]):
            group = f"{row['source_sector']}/{row['exchange']}"
            distribution[group] = distribution.get(group, 0) + 1
        return history, distribution

    def _audit_success_history(self, history):
        return history

    def _validate_reconciliation_evidence(
        self, manifest, validation, reconciliation: Mapping[str, object]
    ) -> None:
        try:
            exact = reconciliation.get("exact_signature_diff")
            exact_matches = (
                isinstance(exact, Mapping)
                and int(exact.get("expected_only", -1)) == 0
                and int(exact.get("actual_only", -1)) == 0
            )
        except (TypeError, ValueError):
            exact_matches = False
        if (reconciliation.get("status") != "PASS"
                or not exact_matches
                or reconciliation.get("universe_snapshot_id")
                != manifest["universe_snapshot_id"]):
            raise ReconcileError("persisted exact reconcile evidence mismatch")
        expected = PublishEvidence(
            state=IngestState.LOADED,
            run_id=manifest["run_id"],
            manifest_sha256=validation["manifest_sha256"],
            universe_snapshot_id=manifest["universe_snapshot_id"],
            universe_sha256=manifest["universe_sha256"],
            routes=frozenset(manifest["expected_routes"]),
            file_count=manifest["file_count"],
            row_count=int(manifest.get("current_row_count", manifest["row_count"])),
            route_rows={
                f"{entry['period']}/{entry['adjustment']}": int(
                    entry.get("current_row_count", entry["row_count"])
                )
                for entry in manifest["files"]
            },
            duplicate_business_keys=0,
        )
        try:
            actual = self._publish_evidence(manifest, validation, reconciliation)
            validate_publish_gate(expected, actual)
        except (KeyError, TypeError, ValueError) as exc:
            raise ReconcileError("persisted reconcile evidence mismatch") from exc

    def _verify_prevalidated_delivery(
        self, root: Path, validation, manifest, universe
    ) -> str:
        root = Path(root)
        current_sha = sha256_file(root / "manifest.json")
        try:
            sidecar = (root / "manifest.sha256").read_text(
                encoding="ascii"
            ).strip()
        except (OSError, UnicodeError) as exc:
            raise DeliveryFileChanged(
                "manifest SHA sidecar changed after safety preflight"
            ) from exc
        if (read_json(root / "manifest.json") != manifest
                or read_json(root / "universe.json") != universe
                or current_sha != validation["manifest_sha256"]
                or sidecar != current_sha):
            raise DeliveryFileChanged("sealed metadata changed after safety preflight")
        return current_sha

    def _ledger_rows(self, run_id: str) -> list[dict[str, object]]:
        sql = (
            "/* qmt:ledger */ SELECT * FROM {}.{} WHERE run_id = {{run_id:String}} "
            "ORDER BY state_version FORMAT JSONEachRow"
        ).format(self.config.database, LEDGER_TABLE)
        return self.transport.query_rows(sql, {"run_id": run_id})

    def _validate_identity(self, history, manifest, validation) -> None:
        if not history:
            return
        expected = {
            "target_date": normalize_target_date_identity(manifest["target_trade_date"]),
            "task_kind": manifest.get("task_kind", "DAILY"),
            "frequency": "DAILY",
            "manifest_sha256": validation["manifest_sha256"],
            "universe_snapshot_id": manifest["universe_snapshot_id"],
            "schema_version": manifest["schema_version"],
            "expected_routes": manifest.get("expected_routes", list(EXPECTED_ROUTE_NAMES)),
        }
        first = history[0]
        for name, value in expected.items():
            actual = first[name]
            if name == "target_date":
                actual = normalize_target_date_identity(actual)
            if actual != value:
                raise RunIdentityConflict(f"sealed run identity mismatch: {name}")

    def _append_state(
        self, manifest, validation, state: str, *, reconciliation=None,
        coverage=None, error="", failure_stage=""
    ) -> int:
        history = self._ledger_rows(manifest["run_id"])
        events = [LedgerEvent(int(row["state_version"]), IngestState(row["state"]))
                  for row in history]
        event = next_ledger_event(events, IngestState(state))
        actual_routes = sorted((reconciliation or {}).get("actual_routes", []))
        if coverage is not None and not actual_routes:
            actual_routes = sorted(
                f"{item['period']}/{item['adjustment']}"
                for item in validation["route_coverages"]
            )
        validation_result = "NOT_RUN" if state == "RECEIVED" else (
            "FAIL" if state == "FAILED" and coverage is None else "PASS"
        )
        coverage_status = "NOT_VALIDATED" if coverage is None else "VALIDATED"
        validation_details = {
            "validation_status": validation_result,
            "coverage_counts_status": coverage_status,
        }
        if reconciliation and reconciliation.get("storage_contract") == "qmt_current_state_v1":
            validation_details["current_state_reconciliation"] = reconciliation
        if error:
            validation_details["error_type"] = type(error).__name__
            validation_details["failure_stage"] = failure_stage
        row = {
            "run_id": manifest["run_id"],
            "state_version": event.state_version,
            "state": state,
            "recorded_at": _utc_ms(self.clock()),
            "task_kind": manifest.get("task_kind", "DAILY"),
            "frequency": "DAILY",
            "target_date": _target_date(manifest["target_trade_date"]),
            "manifest_sha256": validation["manifest_sha256"],
            "universe_snapshot_id": manifest["universe_snapshot_id"],
            "expected_route_count": manifest["route_count"],
            "actual_route_count": len(actual_routes),
            "expected_routes": manifest["expected_routes"],
            "actual_routes": actual_routes,
            "file_count": manifest["file_count"],
            "row_count": manifest["row_count"],
            "byte_count": manifest["byte_count"],
            "schema_version": manifest["schema_version"],
            "nonempty_symbol_count": int((coverage or {}).get("nonempty_symbol_count", 0)),
            "empty_symbol_count": int((coverage or {}).get("empty_symbol_count", 0)),
            "missing_symbol_count": int((coverage or {}).get("missing_symbol_count", 0)),
            "duplicate_key_count": int((reconciliation or {}).get("duplicates", 0)),
            "route_metrics": (coverage or {}).get("route_metrics", "{}"),
            "validation_result": validation_result,
            "validation_details": json.dumps(
                validation_details, sort_keys=True, separators=(",", ":")
            ),
            "error_message": (
                "ClickHouse request failed; inspect state before recovery"
                if isinstance(error, ClickHouseTransportError) else
                (str(error).replace(self.config.password, "[REDACTED]")
                 if self.config.password else str(error))[:1000] if error else ""
            ),
        }
        self._insert(self._table(LEDGER_TABLE), LEDGER_COLUMNS, [row])
        return event.state_version

    def _append_failed_if_allowed(
        self, manifest, validation, exc: Exception, *, coverage=None
    ) -> None:
        try:
            history = self._ledger_rows(manifest["run_id"])
            if not history or history[-1]["state"] in {"FAILED", "PUBLISHED"}:
                return
            events = [LedgerEvent(int(row["state_version"]), IngestState(row["state"]))
                      for row in history]
            validate_state_history(events)
            next_ledger_event(events, IngestState.FAILED)
            failure_stage = "VALIDATION" if coverage is None else history[-1]["state"]
            version = self._append_state(
                manifest, validation, "FAILED", error=exc, coverage=coverage,
                failure_stage=failure_stage,
            )
            self._emit({"event": "STATE", "run_id": manifest["run_id"],
                        "state": "FAILED", "state_version": version})
        except Exception:
            return

    def _universe_action(self, universe) -> str:
        rows = self._read_universe(universe["universe_snapshot_id"])
        if not rows:
            return "INSERT"
        expected_symbols = set(universe["symbols"])
        if (
            {row["symbol"] for row in rows} != expected_symbols
            or len(rows) != universe["symbol_count"]
            or {str(row["effective_date"]) for row in rows} != {universe["effective_date"]}
            or {row["universe_sha256"] for row in rows} != {universe["universe_sha256"]}
        ):
            raise UniverseSnapshotConflict("universe snapshot identity maps to different content")
        members = {member["symbol"]: member for member in derive_universe_members(
            universe["symbols"], universe["source"], universe["sources"]
        )}
        if any(any(row[name] != members[row["symbol"]][name]
                   for name in ("exchange", "source_sector", "is_active")) for row in rows):
            raise UniverseSnapshotConflict("universe member mapping mismatch")
        return "SKIP"

    def _write_or_verify_universe(self, universe) -> None:
        if self._universe_action(universe) == "SKIP":
            return
        source_entries = universe.get("sources")
        members = derive_universe_members(
            universe["symbols"], universe.get("source"), source_entries
        )
        rows = []
        for member in members:
            rows.append({
                "universe_snapshot_id": universe["universe_snapshot_id"],
                "effective_date": date.fromisoformat(universe["effective_date"]),
                "generated_at": _parse_datetime(universe["generated_at"]),
                "source_sector": member["source_sector"],
                "symbol": member["symbol"],
                "exchange": member["exchange"],
                "universe_sha256": universe["universe_sha256"],
                "is_active": member["is_active"],
            })
        self._insert(self._table(UNIVERSE_TABLE), UNIVERSE_COLUMNS, rows)

    def _read_universe(self, snapshot_id: str):
        sql = (
            "/* qmt:universe */ SELECT * FROM {}.{} "
            "WHERE universe_snapshot_id = {{snapshot_id:String}} FORMAT JSONEachRow"
        ).format(self.config.database, UNIVERSE_TABLE)
        return self.transport.query_rows(sql, {"snapshot_id": snapshot_id})

    def _plan_routes(
        self, root: Path, manifest, validation, *, write: bool,
        signature_spool: ExpectedSignatureSpool | None = None,
        stage: str | None = None,
    ):
        route_plan = []
        stage = stage or ("EXECUTE" if write else "PREFLIGHT")
        phase_started = time.monotonic()
        overall_total_rows = int(manifest.get("current_row_count", manifest["row_count"]))
        completed_before_route = 0
        target = _target_date(manifest["target_trade_date"])
        collected_at = _parse_datetime(manifest["collection_completed_at"])
        for route_number, entry in enumerate(manifest["files"], start=1):
            period, adjustment = entry["period"], entry["adjustment"]
            if period not in PERIODS or adjustment not in ADJUSTMENTS:
                raise ValueError("unknown fixed DAILY route")
            stats = {
                "route": f"{period}/{adjustment}",
                "input_rows": int(entry["row_count"]),
                "current_rows": int(entry.get("current_row_count", entry["row_count"])),
                "overwritten_duplicate_rows": int(entry.get("duplicate_business_keys", 0)),
                "insert_rows": 0, "skip_rows": 0,
                "new_revision_rows": 0, "reuse_revision_rows": 0,
            }
            route_started = time.monotonic()
            with StableDeliveryInput(root, entry) as source_handle:
                batches = self._record_batches(source_handle)
                batches = self._prepare_route_batches(batches, entry, stats)
                for batch_number, chunk in enumerate(batches, start=1):
                    self._plan_route_batch(
                        chunk, batch_number, route_number, route_started,
                        period, adjustment, target, collected_at, manifest,
                        validation, entry, stats, signature_spool, write,
                        stage, phase_started, completed_before_route,
                        overall_total_rows,
                    )
            route_plan.append(stats)
            completed_before_route += stats["insert_rows"] + stats["skip_rows"]
            self._emit({
                "event": "ROUTE_COMPLETE", "stage": stage,
                "run_id": manifest["run_id"],
                "current_route": route_number, "route_count": len(manifest["files"]),
                "period": period, "adjustment": adjustment,
                "route_input_rows": stats["input_rows"],
                "inserted": stats["insert_rows"], "skipped": stats["skip_rows"],
                "duration_seconds": round(time.monotonic() - route_started, 3),
            })
        return route_plan

    def _prepare_route_batches(self, batches, entry, stats):
        """Hook for task-specific source-row preparation before raw mapping."""
        return batches

    def _plan_route_batch(
        self, chunk, batch_number, route_number, route_started,
        period, adjustment, target, collected_at, manifest, validation,
        entry, stats, signature_spool, write, stage, phase_started,
        completed_before_route, overall_total_rows,
    ) -> None:
        symbols = sorted({str(row["qmt_symbol"]) for row in chunk})
        history = self._read_raw(period, target, adjustment, symbols)
        history_by_key: dict[tuple[object, ...], list[dict[str, object]]] = {}
        for row in history:
            history_by_key.setdefault(_raw_key(row), []).append(row)
        ingested_at = _utc_ms(self.clock())
        insert_rows = []
        final_rows = []
        raw_audit = RawAudit(
            run_id=manifest["run_id"],
            universe_snapshot_id=manifest["universe_snapshot_id"],
            manifest_sha256=validation["manifest_sha256"],
            source_file=entry["file"],
            source_file_sha256=entry["sha256"],
            collected_at=collected_at,
            ingested_at=ingested_at,
            revision=1,
        )
        prepared_audit = _prepare_raw_audit(raw_audit)
        for source in chunk:
            draft = _map_qmt_row_to_raw(
                source,
                RawRoute(period, adjustment, target),
                raw_audit,
                prepared_audit,
            )
            key = (draft["symbol"], draft["adjustment"], draft["bar_time"])
            matching = history_by_key.get(key, ())
            decision, final = self._decide_raw_row(draft, matching, manifest)
            final_rows.append(final)
            if decision.version_action is VersionAction.NEW_REVISION:
                stats["new_revision_rows"] += 1
            else:
                stats["reuse_revision_rows"] += 1
            if decision.row_action is PhysicalRowAction.INSERT:
                stats["insert_rows"] += 1
                insert_rows.append(final)
            else:
                stats["skip_rows"] += 1
        if signature_spool is not None:
            signature_spool.write_rows(final_rows)
        if write and insert_rows:
            insert_started = time.monotonic()
            self._emit({
                "event": "INSERT_BATCH_START", "stage": stage,
                "run_id": manifest["run_id"], "period": period,
                "adjustment": adjustment, "batch": batch_number,
                "batch_rows": len(insert_rows),
                "table": self._raw_table(period),
            })
            try:
                self._write_raw_rows(period, insert_rows)
            except Exception as exc:
                self._emit({
                    "event": "INSERT_BATCH_FAILED", "stage": stage,
                    "run_id": manifest["run_id"], "period": period,
                    "adjustment": adjustment, "batch": batch_number,
                    "batch_rows": len(insert_rows),
                    "duration_seconds": round(time.monotonic() - insert_started, 3),
                    "error_type": type(exc).__name__,
                })
                raise
            self._emit({
                "event": "INSERT_BATCH_COMPLETE", "stage": stage,
                "run_id": manifest["run_id"], "period": period,
                "adjustment": adjustment, "batch": batch_number,
                "batch_rows": len(insert_rows),
                "duration_seconds": round(time.monotonic() - insert_started, 3),
                "table": self._raw_table(period),
            })
        route_elapsed = max(time.monotonic() - route_started, 0.000001)
        phase_elapsed = max(time.monotonic() - phase_started, 0.000001)
        processed_rows = stats["insert_rows"] + stats["skip_rows"]
        overall_processed_rows = completed_before_route + processed_rows
        remaining_rows = max(overall_total_rows - overall_processed_rows, 0)
        phase_rate = overall_processed_rows / phase_elapsed
        estimated_remaining = (
            remaining_rows / phase_rate if phase_rate > 0 else None
        )
        self._emit({
            "event": "ROUTE_PROGRESS", "stage": stage,
            "run_id": manifest["run_id"],
            "current_route": route_number, "route_count": len(manifest["files"]),
            "period": period, "adjustment": adjustment,
            "route_input_rows": stats["input_rows"], "batch": batch_number,
            "batch_rows": len(chunk), "processed_rows": processed_rows,
            "inserted": stats["insert_rows"], "skipped": stats["skip_rows"],
            "route_elapsed_seconds": round(route_elapsed, 3),
            "rows_per_second": round(processed_rows / route_elapsed, 1),
            "overall_processed_rows": overall_processed_rows,
            "overall_total_rows": overall_total_rows,
            "overall_progress_percent": round(
                100.0 * overall_processed_rows / overall_total_rows, 3
            ) if overall_total_rows else 100.0,
            "phase_elapsed_seconds": round(phase_elapsed, 3),
            "phase_rows_per_second": round(phase_rate, 1),
            "estimated_remaining_seconds": (
                None if estimated_remaining is None
                else round(estimated_remaining, 3)
            ),
        })

    def _record_batches(self, path: Path):
        iterator = getattr(self.backend, "iter_records", None)
        if callable(iterator):
            yield from iterator(path, self.config.insert_batch_rows)
            return
        frame = self.backend.read(path)
        yield from _chunks(frame.to_dict("records"), self.config.insert_batch_rows)

    def _read_raw(self, period: str, target: date, adjustment: str, symbols):
        table = self._raw_table(period)
        sql = (
            "/* qmt:raw-read */ SELECT symbol, adjustment, bar_time, revision, "
            "source_row_hash, run_id FROM {} WHERE trade_date = {{target_date:Date}} "
            "AND adjustment = {{adjustment:String}} AND symbol IN {{symbols:Array(String)}} "
            "FORMAT JSONEachRow"
        ).format(table)
        rows = []
        symbols = list(symbols)
        for index in range(0, len(symbols), RAW_READ_SYMBOL_BATCH_SIZE):
            rows.extend(self.transport.query_rows(sql, {
                "target_date": target.isoformat(),
                "adjustment": adjustment,
                "symbols": symbols[index:index + RAW_READ_SYMBOL_BATCH_SIZE],
            }))
        for row in rows:
            row["bar_time"] = _parse_bar_time(row["bar_time"])
        return rows

    def _reconcile(
        self, manifest, validation, universe, expected_path: Path, *,
        required_state="LOADING",
    ):
        history = self._ledger_rows(manifest["run_id"])
        if not history or history[-1]["state"] != required_state:
            raise ReconcileError("reconcile requires current " + required_state + " state")
        exact_diff = self.transport.exact_signature_diff(
            tuple(self._raw_table(period) for period in PERIODS),
            manifest["run_id"], expected_path,
        )
        if (int(exact_diff["expected_only"]) != 0
                or int(exact_diff["actual_only"]) != 0):
            raise ReconcileError("current run Raw rows do not match delivery plan")

        summaries = []
        for period in PERIODS:
            table = self._raw_table(period)
            sql = (
                "/* qmt:reconcile-summary */ SELECT period, adjustment, "
                "count() AS rows, "
                "uniqExact(tuple(symbol, adjustment, bar_time)) AS distinct_business_keys, "
                "uniqExact(tuple(symbol, period, adjustment, bar_time, revision, "
                "source_row_hash, source_file, source_file_sha256, manifest_sha256, "
                "universe_snapshot_id)) AS distinct_signatures, "
                "groupUniqArray(symbol) AS symbols, min(bar_time) AS min_bar_time, "
                "max(bar_time) AS max_bar_time, "
                "groupUniqArray(manifest_sha256) AS manifest_sha256_values, "
                "groupUniqArray(universe_snapshot_id) AS universe_snapshot_id_values, "
                "groupUniqArray(source_file) AS source_files, "
                "groupUniqArray(source_file_sha256) AS source_file_sha256_values "
                "FROM {} WHERE run_id = {{run_id:String}} "
                "GROUP BY period, adjustment FORMAT JSONEachRow"
            ).format(table)
            summaries.extend(self.transport.query_rows(sql, {
                "run_id": manifest["run_id"]
            }))

        summary_by_route = {
            f"{row['period']}/{row['adjustment']}": row for row in summaries
        }
        route_rows = {
            route: int(row["rows"]) for route, row in summary_by_route.items()
        }
        actual_routes = sorted(route_rows)
        if actual_routes != sorted(manifest["expected_routes"]):
            raise ReconcileError("current run route inventory mismatch")
        actual_row_count = sum(route_rows.values())
        if actual_row_count != manifest["row_count"]:
            raise ReconcileError("current run row count mismatch")
        universe_symbols = set(universe["symbols"])
        file_by_route = {
            f"{entry['period']}/{entry['adjustment']}": entry
            for entry in manifest["files"]
        }
        route_statistics = []
        for item in validation["route_coverages"]:
            route = f"{item['period']}/{item['adjustment']}"
            summary = summary_by_route[route]
            rows = int(summary["rows"])
            if (rows != int(summary["distinct_business_keys"])
                    or rows != int(summary["distinct_signatures"])):
                raise ReconcileError("current run contains duplicate Raw rows")
            expected_symbols = universe_symbols - set(item["empty_symbols"]) - set(
                item["missing_symbols"]
            )
            actual_symbols = set(summary["symbols"])
            if actual_symbols != expected_symbols:
                raise ReconcileError("current run route coverage symbol mismatch")
            entry = file_by_route[route]
            if set(summary["manifest_sha256_values"]) != {
                validation["manifest_sha256"]
            }:
                raise ReconcileError("current run manifest mismatch")
            if set(summary["universe_snapshot_id_values"]) != {
                manifest["universe_snapshot_id"]
            }:
                raise ReconcileError("current run universe identity mismatch")
            if set(summary["source_files"]) != {entry["file"]}:
                raise ReconcileError("current run source file mismatch")
            if set(summary["source_file_sha256_values"]) != {entry["sha256"]}:
                raise ReconcileError("current run source file SHA mismatch")
            route_statistics.append({
                "period": item["period"], "adjustment": item["adjustment"],
                "row_count": rows, "distinct_symbols": len(actual_symbols),
                "min_bar_time": _iso_bar_time(summary["min_bar_time"]),
                "max_bar_time": _iso_bar_time(summary["max_bar_time"]),
            })
        return {
            "status": "PASS", "actual_routes": actual_routes,
            "route_rows": route_rows, "row_count": actual_row_count, "duplicates": 0,
            "exact_signature_diff": dict(exact_diff),
            "route_statistics": route_statistics,
            "file_count": manifest["file_count"], "byte_count": manifest["byte_count"],
            "universe_snapshot_id": manifest["universe_snapshot_id"],
        }

    def _publish_evidence(self, manifest, validation, reconciliation):
        return PublishEvidence(
            state=IngestState.LOADED,
            run_id=manifest["run_id"],
            manifest_sha256=validation["manifest_sha256"],
            universe_snapshot_id=manifest["universe_snapshot_id"],
            universe_sha256=manifest["universe_sha256"],
            routes=frozenset(reconciliation["actual_routes"]),
            file_count=reconciliation["file_count"],
            row_count=reconciliation["row_count"],
            route_rows=reconciliation["route_rows"],
            duplicate_business_keys=reconciliation["duplicates"],
        )

    def _insert(self, table, columns, rows) -> None:
        self.transport.insert_rows(table, columns, rows, settings=SYNC_SETTINGS)

    def _table(self, name: str) -> str:
        return f"{self.config.database}.{name}"

    def _raw_table(self, period: str) -> str:
        if period not in RAW_TABLES:
            raise ValueError("unsupported period table route")
        return self._table(RAW_TABLES[period])

    def _emit(self, event: Mapping[str, object]) -> None:
        if self.progress is not None:
            self.progress(dict(event))


def serialize_json_each_row(rows: Sequence[Mapping[str, object]]) -> bytes:
    return ("\n".join(
        json.dumps({key: _json_value(key, value) for key, value in row.items()},
                   ensure_ascii=False, separators=(",", ":"))
        for row in rows
    ) + "\n").encode("utf-8")


def _json_value(name: str, value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        if name == "bar_time":
            return value.astimezone(_SHANGHAI).strftime("%Y-%m-%d %H:%M:%S")
        return _utc_ms(value).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    if isinstance(value, date):
        return value.isoformat()
    return value


def _http_params(params: Mapping[str, object]) -> dict[str, str]:
    result = {}
    for name, value in params.items():
        if isinstance(value, list):
            if not all(isinstance(item, str) for item in value):
                raise TypeError("ClickHouse array parameters must contain only strings")
            encoded = "[{}]".format(",".join(
                "'{}'".format(item.replace("\\", "\\\\").replace("'", "\\'"))
                for item in value
            ))
        else:
            encoded = str(value)
        result["param_" + name] = encoded
    return result


def _utc_ms(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("adapter timestamps must be timezone-aware")
    value = value.astimezone(timezone.utc)
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


def _parse_datetime(value: object) -> datetime:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        raise ValueError("datetime value is invalid")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _target_date(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").date()


def _raw_key(row: Mapping[str, object]):
    return (str(row["symbol"]), str(row["adjustment"]), _parse_bar_time(row["bar_time"]))


def _signature(row: Mapping[str, object], fields: Sequence[str]):
    values = []
    for field in fields:
        value = row[field]
        if field == "bar_time":
            value = _parse_bar_time(value).isoformat()
        values.append(str(value))
    return tuple(values)


def _fake_reconcile_summary(rows: Sequence[Mapping[str, object]]) -> dict[str, object]:
    times = [_parse_bar_time(row["bar_time"]) for row in rows]
    return {
        "period": str(rows[0]["period"]),
        "adjustment": str(rows[0]["adjustment"]),
        "rows": len(rows),
        "distinct_business_keys": len({
            _signature(row, ("symbol", "adjustment", "bar_time"))
            for row in rows
        }),
        "distinct_signatures": len({
            _signature(row, RECONCILE_SIGNATURE_FIELDS) for row in rows
        }),
        "symbols": sorted({str(row["symbol"]) for row in rows}),
        "min_bar_time": min(times),
        "max_bar_time": max(times),
        "manifest_sha256_values": sorted({
            str(row["manifest_sha256"]) for row in rows
        }),
        "universe_snapshot_id_values": sorted({
            str(row["universe_snapshot_id"]) for row in rows
        }),
        "source_files": sorted({str(row["source_file"]) for row in rows}),
        "source_file_sha256_values": sorted({
            str(row["source_file_sha256"]) for row in rows
        }),
    }


def _sorted_expected_signatures(
    path: Path, chunk_rows: int = 100_000
) -> Iterable[tuple[str, ...]]:
    """External merge-sort expected signatures with bounded Python memory."""
    with tempfile.TemporaryDirectory(
        prefix="qmt-reconcile-sort-", dir=Path(path).parent
    ) as temporary:
        chunk_paths = []
        chunk: list[tuple[str, ...]] = []
        with Path(path).open("r", encoding="utf-8") as handle:
            for line in handle:
                if not line.strip():
                    continue
                chunk.append(_signature(
                    json.loads(line), RECONCILE_SIGNATURE_FIELDS
                ))
                if len(chunk) >= chunk_rows:
                    chunk_paths.append(_write_signature_chunk(
                        Path(temporary), len(chunk_paths), chunk
                    ))
                    chunk = []
        if chunk:
            chunk_paths.append(_write_signature_chunk(
                Path(temporary), len(chunk_paths), chunk
            ))
        iterators = [_read_signature_chunk(item) for item in chunk_paths]
        yield from heapq.merge(*iterators)


def _write_signature_chunk(
    directory: Path, number: int, signatures: list[tuple[str, ...]]
) -> Path:
    target = directory / f"chunk-{number:06d}.jsonl"
    signatures.sort()
    with target.open("w", encoding="utf-8", newline="\n") as handle:
        for signature in signatures:
            handle.write(json.dumps(signature, ensure_ascii=False, separators=(",", ":")))
            handle.write("\n")
    return target


def _read_signature_chunk(path: Path) -> Iterable[tuple[str, ...]]:
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            yield tuple(json.loads(line))


def _merge_signature_diff(
    expected: Iterable[tuple[str, ...]], actual: Iterable[tuple[str, ...]]
) -> dict[str, int]:
    """Compare two sorted counted sets without retaining either full input."""
    expected_groups = iter((key, sum(1 for _ in group))
                           for key, group in itertools.groupby(expected))
    actual_groups = iter((key, sum(1 for _ in group))
                         for key, group in itertools.groupby(actual))
    sentinel = object()
    left = next(expected_groups, sentinel)
    right = next(actual_groups, sentinel)
    expected_only = actual_only = 0
    while left is not sentinel or right is not sentinel:
        if right is sentinel or (left is not sentinel and left[0] < right[0]):
            expected_only += left[1]
            left = next(expected_groups, sentinel)
        elif left is sentinel or right[0] < left[0]:
            actual_only += right[1]
            right = next(actual_groups, sentinel)
        else:
            expected_only += max(0, left[1] - right[1])
            actual_only += max(0, right[1] - left[1])
            left = next(expected_groups, sentinel)
            right = next(actual_groups, sentinel)
    return {"expected_only": expected_only, "actual_only": actual_only}


def _iso_bar_time(value: object) -> str | None:
    if value is None:
        return None
    return _parse_bar_time(value).isoformat()


def _chunks(values: Sequence[Mapping[str, object]], size: int) -> Iterable[Sequence[Mapping[str, object]]]:
    for start in range(0, len(values), size):
        yield values[start:start + size]


def _parse_bar_time(value: object) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(_SHANGHAI)
    if not isinstance(value, str):
        raise ValueError("bar_time is invalid")
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=_SHANGHAI) if parsed.tzinfo is None else parsed.astimezone(_SHANGHAI)
