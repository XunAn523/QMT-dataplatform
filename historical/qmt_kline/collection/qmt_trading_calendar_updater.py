#coding:gbk
"""Standalone QMT 3.6 strategy: publish observed dates, never predict dates."""
from __future__ import print_function

import datetime as dt
import io
import itertools
import json
import numbers
import os
import re
import sys
import tempfile
import threading
import traceback


CALENDAR_START_DATE = "20260829"
STATE_ROOT = r"D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\state"
TRADING_CALENDAR_PATH = os.path.join(STATE_ROOT, "trading_calendar.json")
SH_REFERENCE = "000001.SH"
SZ_REFERENCE = "399001.SZ"
BJ_REFERENCE = "899050.BJ"
REFERENCES = (("SH", SH_REFERENCE), ("SZ", SZ_REFERENCE), ("BJ", BJ_REFERENCE))
SHANGHAI = dt.timezone(dt.timedelta(hours=8))
_READY = False
_UPDATE_LOCK = threading.Lock()  # This strategy instance only, not a DAILY lock.


def _emit(key, value):
    if not isinstance(value, str):
        value = json.dumps(value, ensure_ascii=True, sort_keys=True)
    print("{}={}".format(key, value))


def _exception(stage, exc):
    _emit("EXCEPTION_STAGE", stage)
    _emit("EXCEPTION_TYPE", type(exc).__name__)
    _emit("EXCEPTION_MESSAGE", json.dumps(str(exc), ensure_ascii=True))
    _emit("EXCEPTION_TRACEBACK", json.dumps(traceback.format_exc(), ensure_ascii=True))


def _date_text(value):
    return "{:04d}{:02d}{:02d}".format(value.year, value.month, value.day)


def _strict_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{8}", value):
        raise ValueError("expected YYYYMMDD string: {!r}".format(value))
    return dt.datetime.strptime(value, "%Y%m%d").date()


def normalize_date(value):
    """Observed date representations only; epochs/aware datetimes use UTC+08."""
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(SHANGHAI)
        return _date_text(value)
    if isinstance(value, dt.date):
        return _date_text(value)
    if isinstance(value, bool):
        raise TypeError("boolean is not a date")
    if isinstance(value, numbers.Integral):
        text = str(int(value))
        if len(text) in (10, 13) and value > 0:
            seconds = int(value) / (1000.0 if len(text) == 13 else 1.0)
            return _date_text(dt.datetime.fromtimestamp(seconds, SHANGHAI))
        value = text
    if isinstance(value, str):
        for pattern, fmt in ((r"[0-9]{8}", "%Y%m%d"),
                             (r"[0-9]{4}-[0-9]{2}-[0-9]{2}", "%Y-%m-%d"),
                             (r"[0-9]{14}", "%Y%m%d%H%M%S")):
            if re.fullmatch(pattern, value):
                return _date_text(dt.datetime.strptime(value, fmt))
    raise ValueError("unsupported date: {!r} ({})".format(value, type(value).__name__))


def validate_dates(dates, start, end):
    if _strict_date(start) > _strict_date(end):
        raise ValueError("calendar start is after today")
    if not isinstance(dates, list):
        raise TypeError("trade_dates must be a list")
    parsed = [_strict_date(day) for day in dates]
    if len(set(dates)) != len(dates):
        raise ValueError("duplicate trade dates")
    if dates != sorted(dates):
        raise ValueError("trade dates must be sorted ascending")
    if any(day > end for day in dates):
        raise ValueError("future/out-of-range dates: {}".format([d for d in dates if d > end]))
    if any(day < start for day in dates):
        raise ValueError("dates before calendar start: {}".format([d for d in dates if d < start]))
    # Reject anomalous evidence; never generate dates or filter weekends out.
    if any(day.weekday() >= 5 for day in parsed):
        raise ValueError("weekend returned as trade date")
    return list(dates)


def validate_api_dates(raw, start, end, count):
    if raw is None or isinstance(raw, (str, bytes, dict, set, frozenset)):
        raise TypeError("expected an ordered date sequence, not scalar/mapping/set/None")
    items = list(itertools.islice(iter(raw), count + 1))
    if len(items) > count:
        raise ValueError("API response exceeds requested count")
    return validate_dates([normalize_date(item) for item in items], start, end)


def compare_markets(dates):
    return {"SH_" + market + "_DIFFERENCE":
            (sorted(set(dates["SH"]) ^ set(dates[market]))
             if dates["SH"] is not None and dates[market] is not None else None)
            for market in ("SZ", "BJ")}


def validate_existing(value, today):
    if not isinstance(value, dict) or set(value) != {"schema_version", "market", "trade_dates"}:
        raise ValueError("calendar must contain exactly schema_version, market, trade_dates")
    if type(value["schema_version"]) is not int or value["schema_version"] != 1:
        raise ValueError("calendar schema_version must be integer 1")
    if value["market"] != "CN_A":
        raise ValueError("calendar market must be CN_A")
    return validate_dates(value["trade_dates"], CALENDAR_START_DATE, today)


def transition_action(existing, observed):
    """Inputs already validated. Existing history is sealed, not repaired here."""
    if existing is None:
        return "CREATE"
    missing = sorted(set(existing) - set(observed))
    added = sorted(set(observed) - set(existing))
    historical_additions = [day for day in added if existing and day <= existing[-1]]
    if missing or historical_additions:
        raise ValueError("sealed history conflict; missing={} historical_additions={}; manual review required".
                         format(missing, historical_additions))
    return "UPDATE" if added else "NO_CHANGE"


def build_payload(dates):
    return {"schema_version": 1, "market": "CN_A", "trade_dates": list(dates)}


def _unique_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON key: " + key)
        value[key] = item
    return value


def _read_existing(today):
    try:
        with io.open(TRADING_CALENDAR_PATH, "r", encoding="utf-8") as stream:
            value = json.load(stream, object_pairs_hook=_unique_object)
        dates = validate_existing(value, today)
    except FileNotFoundError:
        _emit("EXISTING_FILE_STATUS", "ABSENT")
        _emit("EXISTING_TRADE_DATES", None)
        return None
    except Exception:
        _emit("EXISTING_FILE_STATUS", "INVALID")
        raise
    _emit("EXISTING_FILE_STATUS", "VALID")
    _emit("EXISTING_TRADE_DATES", dates)
    return dates


def atomic_publish(path, payload):
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".qmt_calendar_", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(payload, ensure_ascii=True, sort_keys=True, indent=2) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            try:
                os.remove(temporary)
            except Exception as exc:
                _exception("temporary file cleanup", exc)


def run_update(C, today=None):
    if not _UPDATE_LOCK.acquire(False):
        _emit("UPDATE_SKIPPED", "BUSY")
        return None
    try:
        _emit("TRADING_CALENDAR_UPDATE_START", True)
        _emit("RUNTIME_PYTHON", sys.version)
        today = today or _date_text(_now_shanghai())
        _emit("TODAY", today)
        _emit("CALENDAR_START_DATE", CALENDAR_START_DATE)
        for market, reference in REFERENCES:
            _emit(market + "_REFERENCE", reference)
        count = (_strict_date(today) - _strict_date(CALENDAR_START_DATE)).days + 1
        if count <= 0:
            raise ValueError("calendar start is after today")
        existing = _read_existing(today)
        dates, errors = {}, []
        for market, reference in REFERENCES:
            try:
                _emit("API_CALL", [reference, CALENDAR_START_DATE, today, count, "1d"])
                raw = C.get_trading_dates(reference, CALENDAR_START_DATE, today, count, "1d")
                dates[market] = validate_api_dates(raw, CALENDAR_START_DATE, today, count)
            except Exception as exc:
                _exception(market + " query/validation", exc)
                dates[market] = None
                errors.append("{}: {}: {}".format(market, type(exc).__name__, exc))
            _emit(market + "_DATES", dates[market])
        differences = compare_markets(dates)
        for key, value in differences.items():
            _emit(key, value)
        if errors or any(differences.values()):
            raise ValueError("three-market verification failed; errors={} differences={}".
                             format(errors, differences))
        observed = dates["SH"]
        _emit("NEW_TRADE_DATES", observed)
        _emit("COVERAGE_LIMITATION", "observed dates only; missing today/empty is NOT proof of non-trading or freshness")
        action = transition_action(existing, observed)
        if action != "NO_CHANGE":
            atomic_publish(TRADING_CALENDAR_PATH, build_payload(observed))
        _emit("UPDATE_ACTION", action)
        _emit("TRADING_CALENDAR_UPDATE_RESULT", "PASS")
        return {"result": "PASS", "action": action, "trade_dates": observed}
    except Exception as exc:
        _exception("calendar update", exc)
        _emit("UPDATE_ACTION", "STOP")
        _emit("FAIL_REASON", str(exc))
        _emit("TRADING_CALENDAR_UPDATE_RESULT", "FAIL")
        return {"result": "FAIL", "action": "STOP", "reason": str(exc)}
    finally:
        _UPDATE_LOCK.release()


def _now_shanghai():
    return dt.datetime.now(SHANGHAI)


def _shanghai_time(now):
    return now.replace(tzinfo=SHANGHAI) if now.tzinfo is None else now.astimezone(SHANGHAI)


def update_due(now):
    now = _shanghai_time(now)
    return _date_text(now) >= CALENDAR_START_DATE and (now.hour, now.minute) >= (15, 20)


def next_check(now):
    now = _shanghai_time(now)
    first = now.replace(hour=15, minute=20, second=0, microsecond=0)
    if first <= now:
        intervals = int((now - first).total_seconds() // (30 * 60)) + 1
        first += dt.timedelta(minutes=30 * intervals)
    return first


def init(C):
    global _READY
    _READY = False
    first = next_check(_now_shanghai())
    # QMT schedule_run consumes host-local naive datetime (same API as DAILY).
    try:
        C.schedule_run(calendar_schedule_callback, first.astimezone().replace(tzinfo=None),
                       -1, dt.timedelta(minutes=30), "qmt_trading_calendar_update")
    except Exception as exc:
        _exception("schedule registration", exc)
        _emit("UPDATE_ACTION", "STOP")
        _emit("FAIL_REASON", str(exc))
        _emit("TRADING_CALENDAR_UPDATE_RESULT", "FAIL")
        raise
    _emit("CALENDAR_NEXT_CHECK_SHANGHAI", first.isoformat())
    _emit("CALENDAR_LIFECYCLE", "INIT_ONLY; waiting for after_init")


def after_init(C):
    global _READY
    _READY = True
    return calendar_schedule_callback(C)


def calendar_schedule_callback(C):
    if not _READY:
        _emit("UPDATE_SKIPPED", "WAITING_FOR_AFTER_INIT")
        return None
    now = _now_shanghai()
    if not update_due(now):
        _emit("UPDATE_SKIPPED", "BEFORE_UPDATE_WINDOW")
        return None
    return run_update(C, _date_text(now))


def handlebar(C):
    return None
