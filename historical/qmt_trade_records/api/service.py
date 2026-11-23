from __future__ import annotations

import datetime as dt
import logging
import re
import secrets
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass

import psycopg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from starlette.exceptions import HTTPException

from .fields import (COLUMNS, RUN_COLUMNS, AccountsResponse, CoverageResponse,
                     encode, record, response_model)

PREFIX = "/api/qmt-trade-records/v1"
LOG = logging.getLogger("qmt_trade_records.api")
TEXT_FILTERS = {"exchange_id", "instrument_id", "order_sys_id", "order_ref"}
INT_FILTERS = {"direction", "offset_flag"}


class ApiError(Exception):
    def __init__(self, status, code, message=None):
        self.status, self.code = status, code
        self.message = message or code


def utcnow():
    return dt.datetime.now(dt.timezone.utc)


class TokenStore:
    """One bounded store shared by snapshots and cursors; never evicts live tokens."""
    def __init__(self, capacity=10000):
        self.capacity = capacity
        self.entries = {}
        self.lock = threading.Lock()

    def put(self, kind, value, expires):
        with self.lock:
            now = time.monotonic()
            self.entries = {k: v for k, v in self.entries.items() if v[2] > now}
            if len(self.entries) >= self.capacity:
                raise ApiError(503, "SERVICE_UNAVAILABLE")
            token = secrets.token_urlsafe(32)
            self.entries[token] = (kind, value, expires)
            return token

    def get(self, token, kind):
        with self.lock:
            entry = self.entries.get(token)
            if not entry or entry[0] != kind or entry[2] <= time.monotonic():
                raise ApiError(410, kind.upper() + "_EXPIRED")
            return entry[1]


@dataclass
class Snapshot:
    account: str
    start: dt.date
    end: dt.date
    runs: list
    created: dt.datetime
    expires: dt.datetime
    deadline: float


def parse_date(value):
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value or ""):
        raise ApiError(400, "INVALID_ARGUMENT", "Use YYYY-MM-DD dates")
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        raise ApiError(400, "INVALID_ARGUMENT", "Invalid date") from None


def filter_names(table):
    return (TEXT_FILTERS | ({"trade_id"} if table == "trades" else set()),
            INT_FILTERS | ({"order_status", "order_submit_status"} if table == "orders" else set()))


def parse_query(request, account, table, detail):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", account):
        raise ApiError(400, "INVALID_ARGUMENT", "Invalid account_id")
    pairs = list(request.query_params.multi_items())
    params = dict(pairs)
    text_fields, int_fields = filter_names(table)
    if detail:
        required = {"trade_date", "exchange_id", "order_sys_id" if table == "orders" else "trade_id"}
        allowed = required | {"snapshot_token"}
    else:
        required = {"date_from", "date_to"}
        allowed = required | {"snapshot_token"}
        if table != "coverage":
            allowed |= text_fields | int_fields | {"limit", "cursor"}
    if len(pairs) != len(params) or not required <= params.keys() or params.keys() - allowed:
        raise ApiError(400, "INVALID_ARGUMENT", "Missing, duplicate or unknown parameter")
    if any(not value or len(value) > 256 for value in params.values()):
        raise ApiError(400, "INVALID_ARGUMENT", "Empty or oversized parameter")
    start = parse_date(params.get("trade_date") if detail else params.get("date_from"))
    end = start if detail else parse_date(params.get("date_to"))
    if not 0 <= (end - start).days < 31:
        raise ApiError(400, "INVALID_ARGUMENT", "Date range must contain 1 to 31 days")
    if "instrument_id" in params and "exchange_id" not in params:
        raise ApiError(400, "INVALID_ARGUMENT", "instrument_id requires exchange_id")
    filters = {name: value for name, value in params.items() if name in text_fields}
    for name in int_fields | {"limit"}:
        if name in params:
            if not re.fullmatch(r"-?[0-9]+", params[name]):
                raise ApiError(400, "INVALID_ARGUMENT", "Invalid integer")
            value = int(params[name])
            if not -(2**31) <= value < 2**31:
                raise ApiError(400, "INVALID_ARGUMENT", "Integer out of range")
            if name != "limit":
                filters[name] = value
    limit = int(params.get("limit", "200"))
    if not 1 <= limit <= 1000:
        raise ApiError(400, "INVALID_ARGUMENT", "limit must be 1 to 1000")
    return params, start, end, filters, limit


def read_runs(conn, account, start, end):
    return conn.execute(
        sql.SQL("SELECT {} FROM qmt_trade_records.import_runs WHERE account_id=%s "
                "AND trade_date BETWEEN %s AND %s ORDER BY trade_date, run_id COLLATE \"C\"").format(
                    sql.SQL(", ").join(map(sql.Identifier, RUN_COLUMNS))),
        (account, start, end),
    ).fetchall()


def coverage(snapshot, start, end):
    result = []
    for offset in range((end - start).days + 1):
        day = start + dt.timedelta(days=offset)
        runs = [run for run in snapshot.runs if run["trade_date"] == day]
        state = "NOT_IMPORTED" if not runs else "IMPORTED" if len(runs) == 1 else "CONFLICT"
        item = {"trade_date": day, "state": state}
        for name in ("run_id", "account_type", "collected_at", "imported_at", "order_rows", "trade_rows"):
            item[name] = runs[0][name] if state == "IMPORTED" else None
        result.append(item)
    return encode(result)


def rows_query(conn, table, account, start, end, filters, runs, limit, last=None):
    key = "order_sys_id" if table == "orders" else "trade_id"
    ordering = sql.SQL('trade_date, exchange_id COLLATE "C", {} COLLATE "C"').format(sql.Identifier(key))
    clauses = [sql.SQL("account_id=%s"), sql.SQL("trade_date BETWEEN %s AND %s")]
    values = [account, start, end]
    batch_clauses = []
    for run in runs:
        batch_clauses.append(sql.SQL("(trade_date=%s AND source_run_id=%s)"))
        values.extend((run["trade_date"], run["run_id"]))
    clauses.append(sql.SQL("({})").format(sql.SQL(" OR ").join(batch_clauses)) if batch_clauses else sql.SQL("FALSE"))
    for name, value in sorted(filters.items()):
        clauses.append(sql.SQL("{}=%s").format(sql.Identifier(name)))
        values.append(value)
    if last:
        clauses.append(sql.SQL('({}) > (%s, %s COLLATE "C", %s COLLATE "C")').format(ordering))
        values.extend(last)
    values.append(limit)
    query = sql.SQL("SELECT {} FROM qmt_trade_records.{} WHERE {} ORDER BY {} LIMIT %s").format(
        sql.SQL(", ").join(map(sql.Identifier, COLUMNS[table])), sql.Identifier(table),
        sql.SQL(" AND ").join(clauses), ordering)
    return conn.execute(query, values).fetchall()


class Database:
    def __init__(self, dsn, max_connections=8):
        self.slots = threading.BoundedSemaphore(max_connections)
        self.pool = ConnectionPool(dsn, min_size=0, max_size=max_connections, open=False,
                                   kwargs={"row_factory": dict_row, "connect_timeout": 3},
                                   timeout=5)

    @contextmanager
    def read(self):
        if not self.slots.acquire(blocking=False):
            raise ApiError(429, "RATE_LIMITED")
        try:
            with self.pool.connection() as conn:
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                conn.execute("SET LOCAL statement_timeout = '5s'")
                conn.execute("SET LOCAL idle_in_transaction_session_timeout = '10s'")
                yield conn
        finally:
            self.slots.release()

    def check(self):
        # Existing ingestion credentials may have writes; this service still uses
        # a READ ONLY transaction and explicit SELECT projections on every read.
        with self.read() as conn:
            for table, columns in {**COLUMNS, "import_runs": RUN_COLUMNS}.items():
                conn.execute(sql.SQL("SELECT {} FROM qmt_trade_records.{} LIMIT 0").format(
                    sql.SQL(", ").join(map(sql.Identifier, columns)), sql.Identifier(table)))

def query_parameters(table, detail=False):
    if detail:
        required = {"trade_date", "exchange_id", "order_sys_id" if table == "orders" else "trade_id"}
        names = required | {"snapshot_token"}
    else:
        required = {"date_from", "date_to"}
        names = required | {"snapshot_token"}
        if table != "coverage":
            text, ints = filter_names(table)
            names |= text | ints | {"limit", "cursor"}
    ints = filter_names(table)[1] | {"limit"}
    return [{"name": name, "in": "query", "required": name in required,
             "schema": ({"type": "integer", "minimum": 1, "maximum": 1000, "default": 200} if name == "limit"
                        else {"type": "integer", "minimum": -(2**31), "maximum": 2**31-1} if name in ints
                        else {"type": "string", **({"format": "date"} if name in {"trade_date", "date_from", "date_to"} else {})})}
            for name in sorted(names)]


def create_app(dsn, *, token_ttl=1800, token_capacity=10000):
    logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)
    db = Database(dsn)
    store = TokenStore(token_capacity)

    @asynccontextmanager
    async def lifespan(app):
        db.pool.open()
        try:
            # A failed preflight keeps liveness available but gates all business reads.
            from starlette.concurrency import run_in_threadpool
            try:
                await run_in_threadpool(db.check)
                app.state.ready = True
            except (ApiError, psycopg.Error, PoolTimeout):
                app.state.ready = False
            yield
        finally:
            db.pool.close()

    app = FastAPI(title="QMT trade records (internal read-only)", version="0.1.0",
                  lifespan=lifespan, docs_url=None, redoc_url=None)
    app.state.database, app.state.tokens, app.state.ready = db, store, False

    def error_response(request, exc):
        headers = {"Retry-After": "2"} if exc.status in (429, 503) else {}
        return JSONResponse({"error": {"code": exc.code, "message": exc.message},
                             "request_id": request.state.request_id}, status_code=exc.status, headers=headers)

    @app.middleware("http")
    async def boundary(request, call_next):
        request.state.request_id = secrets.token_hex(12)
        started = time.monotonic()
        try:
            if len(request.scope.get("raw_path", b"")) + len(request.scope.get("query_string", b"")) > 16384:
                raise ApiError(414, "URI_TOO_LONG")
            response = await call_next(request)
        except ApiError as exc:
            response = error_response(request, exc)
        except psycopg.errors.QueryCanceled:
            response = error_response(request, ApiError(503, "QUERY_TIMEOUT"))
        except (psycopg.Error, PoolTimeout):
            response = error_response(request, ApiError(503, "SERVICE_UNAVAILABLE"))
        except Exception:
            # Never log exception text: database errors may contain private values.
            LOG.error("internal_error request_id=%s", request.state.request_id)
            response = error_response(request, ApiError(500, "INTERNAL_ERROR"))
        response.headers["X-Request-ID"] = request.state.request_id
        response.headers["Cache-Control"] = "no-store"
        route = request.scope.get("route")
        LOG.info("request_id=%s route=%s status=%s duration_ms=%.1f", request.state.request_id,
                 getattr(route, "path", "unmatched"), response.status_code, (time.monotonic()-started)*1000)
        return response

    @app.exception_handler(HTTPException)
    async def http_error(request, exc):
        return error_response(request, ApiError(exc.status_code, "NOT_FOUND" if exc.status_code == 404 else "METHOD_NOT_ALLOWED"))

    def ensure_ready():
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

    @app.get(PREFIX + "/accounts", response_model=AccountsResponse)
    def accounts(request: Request):
        if request.query_params:
            raise ApiError(400, "INVALID_ARGUMENT")
        ensure_ready()
        with db.read() as conn:
            rows = conn.execute('SELECT DISTINCT account_id COLLATE "C" AS account_id '
                                'FROM qmt_trade_records.import_runs ORDER BY account_id').fetchall()
        return {"items": rows, "meta": {"request_id": request.state.request_id, "served_at": encode(utcnow())}}

    def endpoint(table, detail=False):
        def read(request: Request, account_id: str):
            params, start, end, filters, limit = parse_query(request, account_id, table, detail)
            context = (account_id, table, detail, start, end, tuple(sorted(filters.items())), limit)
            snapshot_token = params.get("snapshot_token")
            last = None
            if params.get("cursor"):
                cursor = store.get(params["cursor"], "cursor")
                if cursor["context"] != context or (snapshot_token and snapshot_token != cursor["snapshot"]):
                    raise ApiError(400, "CURSOR_MISMATCH")
                snapshot_token, last = cursor["snapshot"], cursor["last"]
            snapshot = store.get(snapshot_token, "snapshot") if snapshot_token else None
            if snapshot and (snapshot.account != account_id or
                             (not detail and (snapshot.start != start or snapshot.end != end)) or
                             not snapshot.start <= start <= end <= snapshot.end):
                raise ApiError(400, "INVALID_ARGUMENT")
            ensure_ready()
            with db.read() as conn:
                if snapshot:
                    current = read_runs(conn, account_id, snapshot.start, snapshot.end)
                    # Previously absent days can arrive, but existing batch metadata is immutable.
                    for day in {run["trade_date"] for run in snapshot.runs}:
                        if [r for r in current if r["trade_date"] == day] != [r for r in snapshot.runs if r["trade_date"] == day]:
                            raise ApiError(409, "SNAPSHOT_INVALIDATED")
                else:
                    created = utcnow()
                    snapshot = Snapshot(account_id, start, end, read_runs(conn, account_id, start, end),
                                        created, created + dt.timedelta(seconds=token_ttl), time.monotonic()+token_ttl)
                days = coverage(snapshot, start, end)
                if table != "coverage" and any(day["state"] == "CONFLICT" for day in coverage(snapshot, snapshot.start, snapshot.end)):
                    raise ApiError(409, "DATA_CONFLICT")
                if detail and days[0]["state"] == "NOT_IMPORTED":
                    raise ApiError(409, "DATA_NOT_IMPORTED")
                rows = [] if table == "coverage" else rows_query(
                    conn, table, account_id, start, end, filters,
                    snapshot.runs, limit+1 if not detail else 1, last)
                if detail and not rows:
                    raise ApiError(404, "RECORD_NOT_FOUND")
            if not snapshot_token:
                snapshot_token = store.put("snapshot", snapshot, snapshot.deadline)
            meta = {"request_id": request.state.request_id, "served_at": encode(utcnow()),
                    "snapshot_token": snapshot_token, "snapshot_created_at": encode(snapshot.created),
                    "snapshot_expires_at": encode(snapshot.expires)}
            result = {"coverage": days, "meta": meta}
            if table == "coverage":
                return result
            if detail:
                result["item"] = record(rows[0], table)
            else:
                next_cursor = None
                if len(rows) > limit:
                    final = rows[limit-1]
                    key = "order_sys_id" if table == "orders" else "trade_id"
                    next_cursor = store.put("cursor", {"context": context, "snapshot": snapshot_token,
                                                      "last": (final["trade_date"], final["exchange_id"], final[key])}, snapshot.deadline)
                result["items"] = [record(row, table) for row in rows[:limit]]
                meta.update(returned=len(result["items"]), next_cursor=next_cursor)
            return result
        return read

    for table in ("orders", "trades", "coverage"):
        for detail in ((False,) if table == "coverage" else (False, True)):
            path = PREFIX + "/accounts/{account_id}/" + table + ("/detail" if detail else "")
            app.add_api_route(path, endpoint(table, detail), methods=["GET"],
                              name=table + ("_detail" if detail else "_list"),
                              response_model=CoverageResponse if table == "coverage" else response_model(table, detail),
                              openapi_extra={"parameters": query_parameters(table, detail)})
    original_openapi = app.openapi

    def openapi():
        spec = original_openapi()
        error_schema = {"type": "object", "required": ["error", "request_id"], "properties": {
            "request_id": {"type": "string"}, "error": {"type": "object", "required": ["code", "message"],
            "properties": {"code": {"type": "string"}, "message": {"type": "string"}}}}}
        for path, methods in spec["paths"].items():
            for method in methods.values():
                method["responses"].pop("422", None)
                for status in (400, 404, 409, 410, 414, 429, 500, 503):
                    method["responses"][str(status)] = {"description": "See DESIGN.md error contract",
                        "content": {"application/json": {"schema": error_schema}}}
        return spec

    app.openapi = openapi
    return app
