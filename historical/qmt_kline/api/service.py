from __future__ import annotations

import datetime as dt
import logging
import re
import secrets
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import Protocol
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from ..contracts.common import ADJUSTMENTS
from .clickhouse import ClickHouseClient, ClickHouseConfig, ClickHouseError
from .fields import (PUBLIC_COLUMNS, BarsResponse, DetailResponse, RoutesResponse,
                     record)

PREFIX = "/api/qmt-kline/v1"
PERIOD_TABLES = {
    "1m": "qmt_kline_1m_raw", "5m": "qmt_kline_5m_raw",
    "15m": "qmt_kline_15m_raw", "30m": "qmt_kline_30m_raw",
    "1h": "qmt_kline_1h_raw", "1d": "qmt_kline_1d_raw",
}
SCHEMA_MARKER = "qmt_current_state_v1"
SHANGHAI = ZoneInfo("Asia/Shanghai")
LOG = logging.getLogger("qmt_kline.api")


class QueryClient(Protocol):
    def query(self, statement: str, params: dict[str, object]) -> list[dict[str, object]]: ...
    def close(self) -> None: ...


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str | None = None):
        self.status, self.code, self.message = status, code, message or code


class TokenStore:
    def __init__(self, capacity: int = 10000):
        self.capacity, self.entries, self.lock = capacity, {}, threading.Lock()

    def put(self, kind: str, value: object, expires: float) -> str:
        with self.lock:
            now = time.monotonic()
            self.entries = {key: item for key, item in self.entries.items() if item[2] > now}
            if len(self.entries) >= self.capacity:
                raise ApiError(503, "SERVICE_UNAVAILABLE")
            token = secrets.token_urlsafe(32)
            self.entries[token] = (kind, value, expires)
            return token

    def get(self, token: str, kind: str) -> object:
        with self.lock:
            item = self.entries.get(token)
            if not item or item[0] != kind or item[2] <= time.monotonic():
                raise ApiError(410, kind.upper() + "_EXPIRED")
            return item[1]


@dataclass(frozen=True)
class Snapshot:
    context: tuple[object, ...]
    coverage: tuple[tuple[str, int, int, int], ...]
    created: dt.datetime
    expires: dt.datetime
    deadline: float


class Database:
    def __init__(self, client: QueryClient, database: str, max_connections: int = 8):
        self.client, self.database = client, database
        self.slots = threading.BoundedSemaphore(max_connections)

    @contextmanager
    def read(self):
        if not self.slots.acquire(blocking=False):
            raise ApiError(429, "RATE_LIMITED")
        try:
            yield self.client
        finally:
            self.slots.release()

    def check(self) -> None:
        names = list(PERIOD_TABLES.values())
        with self.read() as client:
            tables = client.query(
                "/* kline-api:preflight-tables */ SELECT name, engine, comment FROM system.tables "
                "WHERE database={database:String} AND name IN {names:Array(String)} FORMAT JSONEachRow",
                {"database": self.database, "names": names},
            )
            columns = client.query(
                "/* kline-api:preflight-columns */ SELECT table, name, type FROM system.columns "
                "WHERE database={database:String} AND table IN {names:Array(String)} "
                "AND name IN {columns:Array(String)} FORMAT JSONEachRow",
                {"database": self.database, "names": names, "columns": list(PUBLIC_COLUMNS)},
            )
        if (len(tables) != len(names) or {row["name"] for row in tables} != set(names)
                or any(row["engine"] != "MergeTree" or row["comment"] != SCHEMA_MARKER for row in tables)):
            raise ClickHouseError("current-state K-line tables are not ready")
        by_table = {name: set() for name in names}
        types: dict[tuple[object, object], object] = {}
        for row in columns:
            if row["table"] in by_table:
                by_table[row["table"]].add(row["name"])
                types[(row["table"], row["name"])] = row["type"]
        if any(values != set(PUBLIC_COLUMNS) for values in by_table.values()):
            raise ClickHouseError("K-line public columns are incomplete")
        if any(types[(name, "amount")] != "Decimal(38, 16)" for name in names):
            raise ClickHouseError("K-line amount precision migration is incomplete")


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso_utc(value: dt.datetime) -> str:
    return value.astimezone(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def parse_date(value: str | None) -> dt.date:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value or ""):
        raise ApiError(400, "INVALID_ARGUMENT", "Use YYYY-MM-DD dates")
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        raise ApiError(400, "INVALID_ARGUMENT", "Invalid date") from None


def parse_bar_time(value: str | None) -> str:
    try:
        parsed = dt.datetime.fromisoformat((value or "").replace(" ", "T"))
    except ValueError:
        raise ApiError(400, "INVALID_ARGUMENT", "Invalid bar_time") from None
    if parsed.tzinfo is None or parsed.utcoffset() != dt.timedelta(hours=8):
        raise ApiError(400, "INVALID_ARGUMENT", "bar_time must include +08:00")
    return parsed.astimezone(SHANGHAI).strftime("%Y-%m-%d %H:%M:%S")


def parse_common(request: Request, symbol: str, *, detail: bool = False):
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,32}", symbol):
        raise ApiError(400, "INVALID_ARGUMENT", "Invalid symbol")
    pairs = list(request.query_params.multi_items())
    params = dict(pairs)
    required = {"period", "adjustment", "bar_time"} if detail else {
        "period", "adjustment", "date_from", "date_to"
    }
    allowed = required if detail else required | {"limit", "cursor", "snapshot_token"}
    if len(pairs) != len(params) or not required <= params.keys() or params.keys() - allowed:
        raise ApiError(400, "INVALID_ARGUMENT", "Missing, duplicate or unknown parameter")
    if params["period"] not in PERIOD_TABLES or params["adjustment"] not in ADJUSTMENTS:
        raise ApiError(400, "INVALID_ARGUMENT", "Unsupported period or adjustment")
    if detail:
        return params, parse_bar_time(params["bar_time"])
    start, end = parse_date(params["date_from"]), parse_date(params["date_to"])
    if not 0 <= (end - start).days < 366:
        raise ApiError(400, "INVALID_ARGUMENT", "Date range must contain 1 to 366 days")
    if not re.fullmatch(r"[0-9]+", params.get("limit", "200")):
        raise ApiError(400, "INVALID_ARGUMENT", "Invalid limit")
    limit = int(params.get("limit", "200"))
    if not 1 <= limit <= 1000:
        raise ApiError(400, "INVALID_ARGUMENT", "limit must be 1 to 1000")
    return params, start, end, limit


def query_parameters(detail: bool = False) -> list[dict[str, object]]:
    names = (["period", "adjustment", "bar_time"] if detail else
             ["period", "adjustment", "date_from", "date_to", "limit", "cursor", "snapshot_token"])
    required = {"period", "adjustment", "bar_time"} if detail else {
        "period", "adjustment", "date_from", "date_to"
    }
    result = []
    for name in names:
        schema: dict[str, object] = {"type": "string"}
        if name == "period":
            schema["enum"] = list(PERIOD_TABLES)
        elif name == "adjustment":
            schema["enum"] = list(ADJUSTMENTS)
        elif name in {"date_from", "date_to"}:
            schema["format"] = "date"
        elif name == "bar_time":
            schema["format"] = "date-time"
        elif name == "limit":
            schema = {"type": "integer", "minimum": 1, "maximum": 1000, "default": 200}
        result.append({"name": name, "in": "query", "required": name in required, "schema": schema})
    return result


def base_params(database: str, symbol: str, adjustment: str,
                start: dt.date, end: dt.date) -> dict[str, object]:
    return {"database": database, "symbol": symbol, "adjustment": adjustment,
            "date_from": start.isoformat(), "date_to": end.isoformat()}


def coverage_query(client: QueryClient, database: str, table: str, symbol: str,
                   adjustment: str, start: dt.date, end: dt.date) -> tuple[tuple[str, int, int, int], ...]:
    rows = client.query(
        "/* kline-api:snapshot */ SELECT toString(trade_date) AS trade_date_text, count() AS row_count, "
        "toUInt64(sum(cityHash64(symbol, adjustment, bar_time, revision, source_row_hash, run_id))) AS hash_sum, "
        "groupBitXor(cityHash64(symbol, adjustment, bar_time, revision, source_row_hash, run_id)) AS hash_xor "
        f"FROM {{database:Identifier}}.{table} WHERE symbol={{symbol:String}} "
        "AND adjustment={adjustment:String} AND trade_date BETWEEN {date_from:Date} AND {date_to:Date} "
        "GROUP BY trade_date ORDER BY trade_date FORMAT JSONEachRow",
        base_params(database, symbol, adjustment, start, end),
    )
    return tuple((str(row["trade_date_text"]), int(row["row_count"]),
                  int(row["hash_sum"]), int(row["hash_xor"])) for row in rows)


def bars_query(client: QueryClient, database: str, table: str, symbol: str,
               adjustment: str, start: dt.date, end: dt.date,
               limit: int, last: str | None) -> list[dict[str, object]]:
    params = base_params(database, symbol, adjustment, start, end)
    predicate = ""
    if last:
        predicate = " AND bar_time>{last:DateTime('Asia/Shanghai')}"
        params["last"] = last
    return client.query(
        "/* kline-api:bars */ SELECT " + ", ".join(PUBLIC_COLUMNS) +
        f" FROM {{database:Identifier}}.{table} WHERE symbol={{symbol:String}} "
        "AND adjustment={adjustment:String} AND trade_date BETWEEN {date_from:Date} AND {date_to:Date}" +
        predicate + " ORDER BY bar_time LIMIT {limit:UInt16} FORMAT JSONEachRow",
        {**params, "limit": limit},
    )


def create_app(config: ClickHouseConfig, *, client: QueryClient | None = None,
               token_ttl: float = 1800, token_capacity: int = 10000) -> FastAPI:
    backend = client or ClickHouseClient(config)
    db, store = Database(backend, config.database), TokenStore(token_capacity)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        from starlette.concurrency import run_in_threadpool
        try:
            await run_in_threadpool(db.check)
            app.state.ready = True
        except (ApiError, ClickHouseError):
            app.state.ready = False
        yield
        backend.close()

    app = FastAPI(title="QMT K-line (internal read-only)", version="0.1.0",
                  lifespan=lifespan, docs_url=None, redoc_url=None)
    app.state.database, app.state.tokens, app.state.ready = db, store, False

    def error_response(request: Request, exc: ApiError) -> JSONResponse:
        headers = {"Retry-After": "2"} if exc.status in {429, 503} else {}
        return JSONResponse({"error": {"code": exc.code, "message": exc.message},
                             "request_id": request.state.request_id},
                            status_code=exc.status, headers=headers)

    @app.middleware("http")
    async def boundary(request: Request, call_next):
        request.state.request_id = secrets.token_hex(12)
        started = time.monotonic()
        try:
            if len(request.scope.get("raw_path", b"")) + len(request.scope.get("query_string", b"")) > 16384:
                raise ApiError(414, "URI_TOO_LONG")
            response = await call_next(request)
        except ApiError as exc:
            response = error_response(request, exc)
        except ClickHouseError:
            response = error_response(request, ApiError(503, "SERVICE_UNAVAILABLE"))
        except Exception:
            LOG.error("internal_error request_id=%s", request.state.request_id)
            response = error_response(request, ApiError(500, "INTERNAL_ERROR"))
        response.headers["X-Request-ID"] = request.state.request_id
        response.headers["Cache-Control"] = "no-store"
        route = request.scope.get("route")
        LOG.info("request_id=%s route=%s status=%s duration_ms=%.1f", request.state.request_id,
                 getattr(route, "path", "unmatched"), response.status_code,
                 (time.monotonic() - started) * 1000)
        return response

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException):
        code = "NOT_FOUND" if exc.status_code == 404 else "METHOD_NOT_ALLOWED"
        return error_response(request, ApiError(exc.status_code, code))

    def ensure_ready() -> None:
        if not app.state.ready:
            db.check()
            app.state.ready = True

    @app.get("/health/live")
    def live():
        return {"status": "ok"}

    @app.get("/health/ready")
    def ready():
        app.state.ready = False
        db.check()
        app.state.ready = True
        return {"status": "ok"}

    @app.get(PREFIX + "/routes", response_model=RoutesResponse)
    def routes(request: Request):
        if request.query_params:
            raise ApiError(400, "INVALID_ARGUMENT")
        return {"items": [{"period": period, "adjustment": adjustment}
                          for period in PERIOD_TABLES for adjustment in ADJUSTMENTS],
                "meta": {"request_id": request.state.request_id, "served_at": iso_utc(utcnow())}}

    @app.get(PREFIX + "/symbols/{symbol}/bars", response_model=BarsResponse,
             openapi_extra={"parameters": query_parameters()})
    def bars(request: Request, symbol: str):
        params, start, end, limit = parse_common(request, symbol)
        period, adjustment = params["period"], params["adjustment"]
        context = (symbol, period, adjustment, start, end, limit)
        snapshot_token, last = params.get("snapshot_token"), None
        if params.get("cursor"):
            cursor = store.get(params["cursor"], "cursor")
            if cursor["context"] != context or (snapshot_token and snapshot_token != cursor["snapshot"]):
                raise ApiError(400, "CURSOR_MISMATCH")
            snapshot_token, last = cursor["snapshot"], cursor["last"]
        snapshot = store.get(snapshot_token, "snapshot") if snapshot_token else None
        if snapshot and snapshot.context != context:
            raise ApiError(400, "INVALID_ARGUMENT")
        ensure_ready()
        table = PERIOD_TABLES[period]
        with db.read() as backend_read:
            before = coverage_query(backend_read, db.database, table, symbol, adjustment, start, end)
            if snapshot and before != snapshot.coverage:
                raise ApiError(409, "SNAPSHOT_INVALIDATED")
            rows = bars_query(backend_read, db.database, table, symbol, adjustment,
                              start, end, limit + 1, last)
            after = coverage_query(backend_read, db.database, table, symbol, adjustment, start, end)
        if before != after:
            raise ApiError(409, "SNAPSHOT_INVALIDATED")
        if snapshot is None:
            created = utcnow()
            snapshot = Snapshot(context, before, created,
                                created + dt.timedelta(seconds=token_ttl),
                                time.monotonic() + token_ttl)
            snapshot_token = store.put("snapshot", snapshot, snapshot.deadline)
        next_cursor = None
        if len(rows) > limit:
            final = rows[limit - 1]
            next_cursor = store.put("cursor", {"context": context, "snapshot": snapshot_token,
                                                "last": str(final["bar_time"])}, snapshot.deadline)
        return {"items": [record(row) for row in rows[:limit]],
                "coverage": [{"trade_date": day, "row_count": count}
                             for day, count, _sum, _xor in snapshot.coverage],
                "meta": {"request_id": request.state.request_id, "served_at": iso_utc(utcnow()),
                         "snapshot_token": snapshot_token,
                         "snapshot_created_at": iso_utc(snapshot.created),
                         "snapshot_expires_at": iso_utc(snapshot.expires),
                         "returned": min(len(rows), limit), "next_cursor": next_cursor}}

    @app.get(PREFIX + "/symbols/{symbol}/bars/detail", response_model=DetailResponse,
             openapi_extra={"parameters": query_parameters(True)})
    def detail(request: Request, symbol: str):
        params, bar_time = parse_common(request, symbol, detail=True)
        ensure_ready()
        table = PERIOD_TABLES[params["period"]]
        with db.read() as backend_read:
            rows = backend_read.query(
                "/* kline-api:detail */ SELECT " + ", ".join(PUBLIC_COLUMNS) +
                f" FROM {{database:Identifier}}.{table} WHERE symbol={{symbol:String}} "
                "AND adjustment={adjustment:String} AND bar_time={bar_time:DateTime('Asia/Shanghai')} "
                "LIMIT 2 FORMAT JSONEachRow",
                {"database": db.database, "symbol": symbol,
                 "adjustment": params["adjustment"], "bar_time": bar_time},
            )
        if not rows:
            raise ApiError(404, "BAR_NOT_FOUND")
        if len(rows) != 1:
            raise ApiError(409, "DATA_CONFLICT")
        return {"item": record(rows[0]),
                "meta": {"request_id": request.state.request_id, "served_at": iso_utc(utcnow())}}

    original_openapi = app.openapi

    def openapi():
        spec = original_openapi()
        error_schema = {"type": "object", "required": ["error", "request_id"], "properties": {
            "request_id": {"type": "string"}, "error": {"type": "object",
            "required": ["code", "message"], "properties": {
                "code": {"type": "string"}, "message": {"type": "string"}}}}}
        for methods in spec["paths"].values():
            for method in methods.values():
                method["responses"].pop("422", None)
                for status in (400, 404, 409, 410, 414, 429, 500, 503):
                    method["responses"][str(status)] = {
                        "description": "Error response",
                        "content": {"application/json": {"schema": error_schema}},
                    }
        return spec

    app.openapi = openapi
    return app
