import ast
import importlib.util
import json
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

HERE = Path(__file__).resolve().parent
COLLECTOR_PATH = HERE.parent / "collection" / "daily_incremental_collector.py"
VALIDATOR_PATH = HERE.parent / "validation" / "validate_daily_run.py"


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("available,blocked", [
    (4 * 1024**3 - 1, True),
    (4 * 1024**3, False),
    (8277037056, False),  # Observed at the 2026-09-04 failed startup.
])
def test_daily_available_memory_four_gib_boundary(available, blocked):
    module = load_module("qmt_daily_memory_boundary", COLLECTOR_PATH)
    assert module.STOP_THRESHOLDS["min_available_memory_bytes"] == 4 * 1024**3
    values = {
        "errors": [], "available_memory_bytes": available,
        "current_working_set_bytes": 250150912,
        "peak_working_set_bytes": 1000361984,
        "disk_free_bytes": 152652009472,
    }
    if blocked:
        with pytest.raises(RuntimeError, match="available_memory_bytes"):
            module._enforce_resources(values)
    else:
        module._enforce_resources(values)


@pytest.mark.parametrize("field,value", [
    ("current_working_set_bytes", 6 * 1024**3 + 1),
    ("peak_working_set_bytes", 8 * 1024**3 + 1),
    ("disk_free_bytes", 50 * 1024**3 - 1),
])
def test_daily_other_resource_limits_remain_enforced(field, value):
    module = load_module("qmt_daily_other_resource_limits", COLLECTOR_PATH)
    values = {
        "errors": [], "available_memory_bytes": 4 * 1024**3,
        "current_working_set_bytes": 100,
        "peak_working_set_bytes": 200,
        "disk_free_bytes": 50 * 1024**3,
    }
    values[field] = value
    with pytest.raises(RuntimeError, match=field):
        module._enforce_resources(values)


@pytest.mark.parametrize("field,limit", [
    ("current_working_set_bytes", 6 * 1024**3),
    ("peak_working_set_bytes", 8 * 1024**3),
])
def test_daily_working_set_boundaries_are_raised(field, limit):
    module = load_module("qmt_daily_working_set_boundary_" + field, COLLECTOR_PATH)
    assert module.STOP_THRESHOLDS[
        "max_current_working_set_bytes" if field == "current_working_set_bytes"
        else "max_peak_working_set_bytes"] == limit
    values = {
        "errors": [], "available_memory_bytes": 10 * 1024**3,
        "current_working_set_bytes": 100,
        "peak_working_set_bytes": 200,
        "disk_free_bytes": 100 * 1024**3,
    }
    values[field] = limit
    module._enforce_resources(values)
    values[field] = limit + 1
    with pytest.raises(RuntimeError, match=field):
        module._enforce_resources(values)


def test_resource_preflight_blocks_before_creating_failed_run(collector, monkeypatch):
    thresholds = dict(collector.STOP_THRESHOLDS)
    thresholds["max_current_working_set_bytes"] = 100
    monkeypatch.setattr(collector, "STOP_THRESHOLDS", thresholds)
    monkeypatch.setattr(collector, "_windows_resources", lambda: ({
        "current_working_set_bytes": 101,
        "peak_working_set_bytes": 101,
        "process_handle_count": 1,
        "available_memory_bytes": 10**12,
    }, []))
    monkeypatch.setattr(
        collector, "_new_id",
        lambda *args: pytest.fail("resource gate must run before run id creation"))

    assert collector.run_due_once(
        FakeContext(), datetime(2026, 8, 28, 15, 30)) is None
    assert not Path(collector.LEDGER_PATH).exists()
    assert not list((Path(collector.OUTPUT_ROOT) / "failed").iterdir())
    heartbeat = collector._read_json(collector.HEARTBEAT_PATH)
    assert heartbeat["state"] == "failed"
    assert "current_working_set_bytes" in heartbeat["error"]


@pytest.mark.parametrize("free,blocked", [
    (50 * 1024**3 - 1, True),
    (50 * 1024**3, False),
    (75 * 1024**3, False),
])
def test_daily_disk_free_fifty_gib_boundary(free, blocked):
    module = load_module("qmt_daily_disk_boundary", COLLECTOR_PATH)
    assert module.STOP_THRESHOLDS["min_disk_free_bytes"] == 50 * 1024**3
    values = {
        "errors": [], "available_memory_bytes": 4 * 1024**3,
        "current_working_set_bytes": 100,
        "peak_working_set_bytes": 200,
        "disk_free_bytes": free,
    }
    if blocked:
        with pytest.raises(RuntimeError, match="disk_free_bytes"):
            module._enforce_resources(values)
    else:
        module._enforce_resources(values)


@pytest.fixture
def collector(tmp_path, monkeypatch):
    module = load_module("qmt_daily_test", COLLECTOR_PATH)
    monkeypatch.setattr(module, "ACCEPTANCE_SMOKE", False)
    state = tmp_path / "state"
    output = tmp_path / "output"
    monkeypatch.setattr(module, "STATE_ROOT", str(state))
    monkeypatch.setattr(module, "OUTPUT_ROOT", str(output))
    monkeypatch.setattr(module, "TRADING_CALENDAR_PATH", str(state / "calendar.json"))
    monkeypatch.setattr(module, "LEDGER_PATH", str(state / "ledger.json"))
    monkeypatch.setattr(module, "HEARTBEAT_PATH", str(state / "heartbeat.json"))
    monkeypatch.setattr(module, "LOCK_ROOT", str(state / "locks"))
    monkeypatch.setattr(module, "COLLECTION_START_TRADE_DATE", "20260828")
    monkeypatch.setattr(module, "RETRY_DELAY_SECONDS", 0.0)
    thresholds = dict(module.STOP_THRESHOLDS)
    thresholds.update({"min_available_memory_bytes": 0,
                       "max_current_working_set_bytes": 10**15,
                       "max_peak_working_set_bytes": 10**15,
                       "min_disk_free_bytes": 0})
    monkeypatch.setattr(module, "STOP_THRESHOLDS", thresholds)
    monkeypatch.setattr(module, "_windows_resources", lambda: ({
        "current_working_set_bytes": 100,
        "peak_working_set_bytes": 200,
        "process_handle_count": 9001,
        "available_memory_bytes": 10**12}, []))
    module._ensure_dirs()
    module._atomic_json(module.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260828", "20260831", "20260901"]})
    module._STARTUP_ID = "startup_test"
    yield module
    module._release_all_locks()


class FakeContext:
    def __init__(self, symbols=None, empty_sector=False, empty_symbols=(),
                 missing_symbols=(), empty_by_route=None, batch_failure_symbols=(),
                 read_error_symbols=(), calendar_dates=None,
                 calendar_responses=None):
        self.symbols = symbols or ["000001.SZ", "600000.SH"]
        self.empty_sector = empty_sector
        self.empty_symbols = set(empty_symbols)
        self.missing_symbols = set(missing_symbols)
        self.empty_by_route = empty_by_route or {}
        self.batch_failure_symbols = set(batch_failure_symbols)
        self.read_error_symbols = set(read_error_symbols)
        self.schedules = []
        self.read_calls = []
        self.sector_calls = []
        self.calendar_calls = []
        self.calendar_dates = calendar_dates or ["20260831", "20260901",
                                                  "20260902"]
        self.calendar_responses = calendar_responses or {}

    def schedule_run(self, *args):
        self.schedules.append(args)
        return len(self.schedules)

    def get_stock_list_in_sector(self, sector):
        self.sector_calls.append(sector)
        if self.empty_sector and len(self.sector_calls) == 2:
            return []
        midpoint = max(1, len(self.symbols) // 2)
        return self.symbols[:midpoint] if len(self.sector_calls) % 2 else self.symbols[midpoint:]

    def get_trading_dates(self, reference, start, end, count, period):
        self.calendar_calls.append((reference, start, end, count, period))
        response = self.calendar_responses.get(reference, self.calendar_dates)
        if isinstance(response, Exception):
            raise response
        return [value for value in response if start <= value <= end]

    def get_market_data_ex(self, fields, batch, **kwargs):
        self.read_calls.append((list(fields), list(batch), dict(kwargs)))
        if len(batch) > 1 and set(batch) & self.batch_failure_symbols:
            raise RuntimeError("batch read failed")
        if len(batch) == 1 and batch[0] in self.read_error_symbols:
            raise RuntimeError("single symbol read failed")
        result = {}
        for symbol in batch:
            if symbol in self.missing_symbols:
                continue
            route = (kwargs.get("period"), kwargs.get("dividend_type"))
            if (symbol in self.empty_symbols or
                    symbol in set(self.empty_by_route.get(route, ()))):
                result[symbol] = pd.DataFrame(columns=["open", "high", "low", "close",
                                                        "volume", "amount"])
            else:
                result[symbol] = pd.DataFrame({"open": [1.0], "high": [2.0],
                    "low": [0.5], "close": [1.5], "volume": [100],
                    "amount": [150.0]}, index=["20260828150000"])
        return result


def install_download(collector, monkeypatch, fail=False, recover=False):
    calls = []
    failures = set()

    def download(symbol, period, start, end):
        key = (symbol, period)
        calls.append((symbol, period, start, end))
        if fail:
            raise RuntimeError("download failed")
        if recover and key not in failures:
            failures.add(key)
            raise RuntimeError("transient")
        return True

    monkeypatch.setattr(collector, "download_history_data", download,
                        raising=False)
    return calls


def run_success(collector, monkeypatch, symbols=None):
    calls = install_download(collector, monkeypatch)
    context = FakeContext(symbols=symbols)
    result = collector.run_due_once(context, datetime(2026, 8, 28, 15, 30))
    assert result is not None
    return Path(result), context, calls


def test_static_daily_contract_and_ascii():
    raw = COLLECTOR_PATH.read_bytes()
    text = raw.decode("ascii")
    ast.parse(text, feature_version=(3, 6))
    module = load_module("qmt_daily_static", COLLECTOR_PATH)
    assert raw.isascii() and raw.startswith(b"#coding:gbk")
    assert len(module.ROUTES) == 18
    assert module.BASE_PERIODS == (("1m", "1m"), ("5m", "5m"), ("1d", "1d"))
    assert module.READ_BATCH_SIZE == 10
    assert module.ACCEPTANCE_SMOKE is False
    assert module.ACCEPTANCE_TARGET_TRADE_DATE == "20260828"
    assert module.ACCEPTANCE_SYMBOLS == ("688449.SH",)
    assert "subscribe=True" not in text and "fill_data=True" not in text
    assert "passorder" not in text and "order_stock" not in text
    assert "resample(" not in text and "TASK_MODE" not in text
    assert "WEEKLY" not in text and "MONTHLY" not in text
    assert "qmt_trading_calendar_updater" not in text
    assert module.CALENDAR_REFERENCES == (
        ("SH", "000001.SH"), ("SZ", "399001.SZ"), ("BJ", "899050.BJ"))


def test_schedule_contract(collector, capsys):
    context = FakeContext()
    collector.init(context)
    assert len(context.schedules) == 3
    calendar, daily, heartbeat = context.schedules
    assert calendar[0] is collector.calendar_timer_callback
    assert calendar[2] == 0 and calendar[3] is None
    assert daily[0] is collector.daily_timer_callback
    assert daily[2] == 0 and daily[3] is None
    assert heartbeat[0] is collector.heartbeat_schedule_callback
    assert heartbeat[3] == timedelta(minutes=5)
    output = capsys.readouterr().out
    assert "current_working_set_limit={}".format(
        collector.STOP_THRESHOLDS["max_current_working_set_bytes"]) in output
    assert "peak_working_set_limit={}".format(
        collector.STOP_THRESHOLDS["max_peak_working_set_bytes"]) in output


@pytest.mark.parametrize("kind,finished,expected", [
    ("daily", datetime(2026, 9, 7, 15, 53, 7), datetime(2026, 9, 7, 16, 0)),
    ("daily", datetime(2026, 9, 7, 23, 30), datetime(2026, 9, 8, 15, 30)),
    ("daily", datetime(2026, 9, 8, 15, 30), datetime(2026, 9, 8, 16, 0)),
    ("calendar", datetime(2026, 9, 7, 15, 53, 7), datetime(2026, 9, 7, 16, 20)),
])
@pytest.mark.parametrize("raises", [False, True])
def test_timer_rearms_on_wall_clock_after_work(
        collector, monkeypatch, kind, finished, expected, raises):
    context = FakeContext()
    clock = [datetime(2026, 9, 7, 15, 30)]
    monkeypatch.setattr(collector, "_local_now", lambda: clock[0])

    def work(C):
        assert C is context
        clock[0] = finished
        if raises:
            raise RuntimeError("callback failed")
        return "done"

    monkeypatch.setattr(collector, kind + "_schedule_callback", work)
    timer = getattr(collector, kind + "_timer_callback")
    if raises:
        with pytest.raises(RuntimeError, match="callback failed"):
            timer(context)
    else:
        assert timer(context) == "done"
    assert len(context.schedules) == 1
    callback, due, repeats, interval, name = context.schedules[0]
    assert callback is timer
    assert due == expected
    assert repeats == 0 and interval is None


def test_slow_collection_does_not_shift_next_days_1530(collector, monkeypatch):
    # Replay QMT's observed completion-relative repeats with both real timers.
    context = FakeContext()
    clock = [datetime(2026, 9, 7, 9, 54, 23)]
    starts = []
    monkeypatch.setattr(collector, "_local_now", lambda: clock[0])
    monkeypatch.setattr(collector, "_refresh_trading_calendar",
                        lambda C, today: {"result": "PASS"})

    def collect_once(C, now):
        if not starts or starts[-1].date() != now.date():
            starts.append(now)
            clock[0] += timedelta(minutes=23, seconds=7)

    monkeypatch.setattr(collector, "run_due_once", collect_once)
    collector.init(context)
    context.schedules = [item for item in context.schedules
                         if item[0] is not collector.heartbeat_schedule_callback]
    limit = datetime(2026, 9, 8, 15, 31)
    for _ in range(200):
        context.schedules.sort(key=lambda item: item[1])
        callback, due, repeats, interval, name = context.schedules.pop(0)
        if due > limit:
            break
        clock[0] = max(clock[0], due)
        callback(context)
        if repeats == -1:
            context.schedule_run(callback, clock[0] + interval,
                                 repeats, interval, name)
    else:
        pytest.fail("timer failed to advance")
    assert starts == [datetime(2026, 9, 7, 15, 30),
                      datetime(2026, 9, 8, 15, 30)]


def test_acceptance_smoke_immediate_full_lifecycle_and_no_repeat(
        collector, monkeypatch):
    monkeypatch.setattr(collector, "ACCEPTANCE_SMOKE", True)
    collector._ensure_dirs()
    downloads = install_download(collector, monkeypatch)
    context = FakeContext(symbols=["000001.SZ", "600000.SH"])
    collector.init(context)
    collector.after_init(context)

    completed = list((Path(collector.OUTPUT_ROOT) / "acceptance_smoke" /
                      "completed" / "trade_date=20260828").glob("*"))
    assert len(completed) == 1
    run_dir = completed[0]
    manifest = collector._read_json(str(run_dir / "manifest.json"))
    success = collector._read_json(str(run_dir / "SUCCESS"))
    ledger = collector._read_json(collector._active_ledger_path())
    heartbeat = collector._read_json(collector._active_heartbeat_path())

    assert context.sector_calls == []
    assert len(downloads) == 3
    assert len(context.read_calls) == 18
    assert manifest["acceptance_smoke"] is True
    assert manifest["acceptance_symbols"] == ["688449.SH"]
    assert manifest["universe_count"] == 1
    assert success["acceptance_smoke"] is True
    assert ledger["tasks"]["20260828"]["status"] == "success"
    assert ledger["last_success_trade_date"] == "20260828"
    assert [attempt["status"] for attempt in
            ledger["tasks"]["20260828"]["attempts"]] == ["success"]
    assert heartbeat["state"] == "idle"
    assert not (Path(collector.LOCK_ROOT) / "daily.lock").exists()
    assert not (Path(collector.LOCK_ROOT) / "qmt_heavy.lock").exists()

    validator = load_module("qmt_daily_smoke_validator", VALIDATOR_PATH)
    result = validator.validate_run(run_dir)
    assert result["status"] == "VALIDATION_PASS"
    assert result["metrics"]["universe_count"] == 1
    assert result["metrics"]["calls"]["download"]["logical_calls"] == 3
    assert result["metrics"]["calls"]["read"]["logical_calls"] == 18

    collector.after_init(context)
    assert len(downloads) == 3
    assert len(context.read_calls) == 18
    assert len(list((Path(collector.OUTPUT_ROOT) / "acceptance_smoke" /
                     "completed" / "trade_date=20260828").glob("*"))) == 1


@pytest.mark.parametrize("now,expected", [
    (datetime(2026, 8, 28, 14, 0), datetime(2026, 8, 28, 15, 30)),
    (datetime(2026, 8, 28, 15, 31), datetime(2026, 8, 28, 16, 0)),
    (datetime(2026, 8, 28, 23, 31), datetime(2026, 8, 29, 15, 30)),
])
def test_schedule_grid(collector, now, expected):
    assert collector._next_daily_check(now) == expected


@pytest.mark.parametrize("now,expected", [
    (datetime(2026, 8, 28, 14, 0), datetime(2026, 8, 28, 15, 20)),
    (datetime(2026, 8, 28, 15, 20), datetime(2026, 8, 28, 15, 50)),
    (datetime(2026, 8, 28, 23, 55), datetime(2026, 8, 29, 0, 20)),
])
def test_calendar_schedule_grid(collector, now, expected):
    assert collector._next_calendar_check(now) == expected


def test_unified_calendar_refresh_before_1530_waits_to_collect(
        collector, monkeypatch):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260831", "20260901"]})
    ledger = collector._new_ledger()
    ledger["tasks"] = {
        "20260831": {"status": "success", "attempts": []},
        "20260901": {"status": "success", "attempts": []},
    }
    collector._save_ledger(ledger)
    now = datetime(2026, 9, 2, 15, 20)
    monkeypatch.setattr(collector, "_local_now", lambda: now)
    monkeypatch.setattr(collector, "run_due_once",
                        lambda *args: pytest.fail("must wait until 15:30"))
    context = FakeContext()

    result = collector.after_init(context)

    assert result["result"] == "PASS" and result["action"] == "UPDATE"
    assert collector._load_calendar()[-1] == "20260902"
    assert len(context.calendar_calls) == 3


def test_after_init_collects_confirmed_prior_backlog_before_1530(
        collector, monkeypatch):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260831", "20260901", "20260902"]})
    ledger = collector._new_ledger()
    ledger["tasks"] = {
        "20260831": {"status": "success", "attempts": []},
        "20260901": {"status": "success", "attempts": []},
    }
    collector._save_ledger(ledger)
    now = datetime(2026, 9, 3, 9, 30)
    monkeypatch.setattr(collector, "_local_now", lambda: now)
    collected = []
    monkeypatch.setattr(
        collector, "run_due_once",
        lambda C, observed_now: collected.append(observed_now) or "completed")

    result = collector.after_init(FakeContext())

    assert result == "completed"
    assert collected == [now]


def test_unified_calendar_refresh_after_1530_collects_immediately(
        collector, monkeypatch):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260831", "20260901"]})
    ledger = collector._new_ledger()
    ledger["tasks"] = {
        "20260831": {"status": "success", "attempts": []},
        "20260901": {"status": "success", "attempts": []},
    }
    collector._save_ledger(ledger)
    now = datetime(2026, 9, 2, 19, 10)
    monkeypatch.setattr(collector, "_local_now", lambda: now)
    collected = []
    monkeypatch.setattr(
        collector, "run_due_once",
        lambda C, observed_now: collected.append(observed_now) or "completed")

    result = collector.after_init(FakeContext())

    assert result["result"] == "PASS"
    assert collected == [now]


def test_unified_calendar_failure_never_collects_or_rewrites(
        collector, monkeypatch):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260831", "20260901"]})
    before = Path(collector.TRADING_CALENDAR_PATH).read_bytes()
    monkeypatch.setattr(collector, "run_due_once",
                        lambda *args: pytest.fail("failed calendar must not collect"))
    context = FakeContext(calendar_responses={
        "899050.BJ": RuntimeError("calendar unavailable")})

    result = collector.daily_schedule_callback(
        context, datetime(2026, 9, 2, 15, 30))

    assert result["result"] == "FAIL"
    assert Path(collector.TRADING_CALENDAR_PATH).read_bytes() == before


def test_unified_calendar_market_difference_blocks_collection(
        collector, monkeypatch):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260831", "20260901"]})
    monkeypatch.setattr(collector, "run_due_once",
                        lambda *args: pytest.fail("different calendars must not collect"))
    context = FakeContext(calendar_responses={
        "399001.SZ": ["20260831", "20260901"]})

    result = collector.calendar_schedule_callback(
        context, datetime(2026, 9, 2, 15, 50))

    assert result["result"] == "FAIL"


def test_unified_strategy_rolls_into_next_day_without_restart(
        collector, monkeypatch):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260831", "20260901"]})
    context = FakeContext(calendar_dates=[
        "20260831", "20260901", "20260902", "20260903"])
    collected = []
    monkeypatch.setattr(
        collector, "run_due_once",
        lambda C, observed_now: collected.append(observed_now) or "completed")

    collector.calendar_schedule_callback(
        context, datetime(2026, 9, 2, 15, 20))
    assert collected == []
    collector.daily_schedule_callback(
        context, datetime(2026, 9, 2, 15, 30))
    collector.calendar_schedule_callback(
        context, datetime(2026, 9, 3, 15, 20))
    collector.daily_schedule_callback(
        context, datetime(2026, 9, 3, 15, 30))

    assert collected == [datetime(2026, 9, 2, 15, 30),
                         datetime(2026, 9, 3, 15, 30)]
    assert collector._load_calendar()[-1] == "20260903"


def test_successful_collection_does_not_expire_next_days_preflight(
        collector, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(collector.time, "perf_counter", lambda: clock[0])
    install_download(collector, monkeypatch)
    context = FakeContext()

    first = collector.run_due_once(context, datetime(2026, 8, 28, 15, 30))
    assert first is not None
    assert collector._RUN_STARTED is None
    clock[0] += collector.STOP_THRESHOLDS["max_task_seconds"] + 1

    second = collector.run_due_once(context, datetime(2026, 8, 31, 15, 30))
    assert second is not None
    ledger = collector._load_ledger()
    assert ledger["tasks"]["20260828"]["status"] == "success"
    assert ledger["tasks"]["20260831"]["status"] == "success"


def test_active_collection_still_enforces_task_deadline(collector, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(collector.time, "perf_counter", lambda: clock[0])
    collector._COLLECTING = True
    collector._RUN_STARTED = clock[0]
    clock[0] += collector.STOP_THRESHOLDS["max_task_seconds"] + 1
    values = {"errors": [], "available_memory_bytes": 10 * 1024**3,
              "current_working_set_bytes": 100,
              "peak_working_set_bytes": 200,
              "disk_free_bytes": 100 * 1024**3}

    with pytest.raises(RuntimeError, match="task deadline exceeded"):
        collector._enforce_resources(values)


def test_unified_calendar_callback_does_not_overlap_collection(collector):
    context = FakeContext()
    collector._COLLECTING = True
    try:
        result = collector.calendar_schedule_callback(
            context, datetime(2026, 9, 2, 15, 50))
    finally:
        collector._COLLECTING = False

    assert result == {"result": "SKIP", "action": "COLLECTING"}
    assert context.calendar_calls == []


def test_window_contract(collector):
    assert collector._inside_window(datetime(2026, 8, 28, 15, 30))
    assert collector._inside_window(datetime(2026, 8, 28, 23, 30))
    assert not collector._inside_window(datetime(2026, 8, 28, 15, 29))
    assert not collector._inside_window(datetime(2026, 8, 28, 23, 31))


def test_success_pipeline_qmt_parameters_and_dynamic_universe(collector, monkeypatch):
    run_dir, context, downloads = run_success(
        collector, monkeypatch, ["000001.SZ", "600000.SH", "920001.BJ"])
    manifest = collector._read_json(str(run_dir / "manifest.json"))
    universe = collector._read_json(str(run_dir / "universe.json"))
    ledger = collector._load_ledger()
    assert len(downloads) == 3 * 3
    assert len(context.read_calls) == 18
    assert manifest["universe_count"] == 3
    assert universe["symbols"] == ["000001.SZ", "600000.SH", "920001.BJ"]
    assert all(call[1] == universe["symbols"] for call in context.read_calls)
    assert all(call[2] == {"period": call[2]["period"],
                           "start_time": "20260828", "end_time": "20260828",
                           "count": -1, "dividend_type": call[2]["dividend_type"],
                           "fill_data": False, "subscribe": False}
               for call in context.read_calls)
    assert (run_dir / "SUCCESS").is_file()
    assert ledger["last_success_trade_date"] == "20260828"
    assert ledger["tasks"]["20260828"]["status"] == "success"
    assert manifest["process_handle_policy"] == "OBSERVE_ONLY"
    assert manifest["resource_summary"]["max_process_handle_count_observed"] == 9001


def test_sector_empty_fails_without_success_or_cursor(collector, monkeypatch):
    install_download(collector, monkeypatch)
    result = collector.run_due_once(FakeContext(empty_sector=True),
                                    datetime(2026, 8, 28, 15, 30))
    assert result is None
    ledger = collector._load_ledger()
    assert ledger["last_success_trade_date"] is None
    assert ledger["tasks"]["20260828"]["status"] == "failed"
    assert not list(Path(collector.OUTPUT_ROOT).rglob("SUCCESS"))


def test_final_failure_uses_new_run_id_and_preserves_failed_run(collector, monkeypatch):
    install_download(collector, monkeypatch, fail=True)
    context = FakeContext()
    assert collector.run_due_once(context, datetime(2026, 8, 28, 15, 30)) is None
    assert collector._RUN_STARTED is None
    first = collector._load_ledger()["tasks"]["20260828"]["attempts"][0]["run_id"]
    install_download(collector, monkeypatch)
    assert collector.run_due_once(context, datetime(2026, 8, 28, 16, 0)) is not None
    attempts = collector._load_ledger()["tasks"]["20260828"]["attempts"]
    assert len(attempts) == 2 and attempts[1]["run_id"] != first
    assert Path(attempts[0]["failed_path"]).is_dir()


def test_global_qmt_read_failure_blocks_run(
        collector, monkeypatch):
    install_download(collector, monkeypatch)
    context = FakeContext(symbols=["{:06d}.SZ".format(value)
                                   for value in range(1, 101)])

    calls = []

    def fail_read(*_args, **_kwargs):
        calls.append(True)
        raise RuntimeError("QMT global read unavailable")

    context.get_market_data_ex = fail_read
    assert collector.run_due_once(
        context, datetime(2026, 8, 28, 15, 30)) is None
    attempt = collector._load_ledger()["tasks"]["20260828"]["attempts"][0]
    assert "read fallback symbol failure" in attempt["error"]
    assert len(calls) == 4
    assert not list(Path(collector.OUTPUT_ROOT).rglob("SUCCESS"))


def test_schema_drift_is_systemic(collector):
    frame = pd.DataFrame({"qmt_symbol": ["collision"], "open": [1.0]},
                         index=["20260828150000"])
    with pytest.raises(RuntimeError, match="reserved qmt_symbol"):
        collector._prepare_batch({"000001.SZ": frame}, ["000001.SZ"])


@pytest.mark.parametrize("kind", ["empty", "missing"])
def test_empty_or_missing_symbols_do_not_block_or_filter_returned_rows(
        collector, monkeypatch, kind):
    symbols = ["{:06d}.SZ".format(value) for value in range(1, 11)]
    affected = symbols[0]
    install_download(collector, monkeypatch)
    kwargs = {"empty_symbols": {affected}} if kind == "empty" else {
        "missing_symbols": {affected}}
    context = FakeContext(symbols=symbols, **kwargs)
    completed = collector.run_due_once(
        context, datetime(2026, 8, 28, 15, 30))
    assert completed is not None
    manifest = collector._read_json(os.path.join(completed, "manifest.json"))
    assert manifest[kind + "_symbols"] == [affected]
    assert "quarantine" not in manifest
    assert "repair_backlog" not in collector._load_ledger()
    for route in manifest["routes"]:
        published = set()
        for entry in route["files"]:
            frame = pd.read_csv(Path(completed) / entry["file"],
                                dtype={"qmt_symbol": str})
            published.update(frame["qmt_symbol"])
        assert published == set(symbols) - {affected}
    validator = load_module("qmt_daily_raw_validator_" + kind, VALIDATOR_PATH)
    assert validator.validate_run(Path(completed))["status"] == "VALIDATION_PASS"


def test_route_coverage_below_90_percent_fails_then_retries(
        collector, monkeypatch):
    symbols = ["{:06d}.SZ".format(value) for value in range(1, 11)]
    install_download(collector, monkeypatch)

    assert collector.run_due_once(
        FakeContext(symbols=symbols, empty_symbols=set(symbols[:2])),
        datetime(2026, 8, 28, 15, 30),
    ) is None
    ledger = collector._load_ledger()
    assert ledger["tasks"]["20260828"]["status"] == "failed"
    assert "route coverage below 90 percent" in (
        ledger["tasks"]["20260828"]["attempts"][-1]["error"]
    )
    assert not list(Path(collector.OUTPUT_ROOT).rglob("SUCCESS"))

    completed = collector.run_due_once(
        FakeContext(symbols=symbols), datetime(2026, 8, 28, 16, 0)
    )
    assert completed is not None
    attempts = collector._load_ledger()["tasks"]["20260828"]["attempts"]
    assert [item["status"] for item in attempts] == ["failed", "success"]


def test_single_symbol_read_error_after_fallback_blocks_run(
        collector, monkeypatch):
    symbols = ["{:06d}.SZ".format(value) for value in range(1, 201)]
    failed = symbols[0]
    install_download(collector, monkeypatch)
    context = FakeContext(
        symbols=symbols, batch_failure_symbols={failed},
        read_error_symbols={failed})
    assert collector.run_due_once(
        context, datetime(2026, 8, 28, 15, 30)) is None
    attempt = collector._load_ledger()["tasks"]["20260828"]["attempts"][0]
    assert "read fallback symbol failure" in attempt["error"]


def test_failed_batch_recovers_by_single_symbol_reads(collector, monkeypatch):
    symbols = ["000001.SZ", "000002.SZ"]
    install_download(collector, monkeypatch)
    context = FakeContext(symbols=symbols, batch_failure_symbols={symbols[0]})
    completed = collector.run_due_once(
        context, datetime(2026, 8, 28, 15, 30))
    assert completed is not None
    manifest = collector._read_json(os.path.join(completed, "manifest.json"))
    assert manifest["retry_statistics"]["read"]["fallback_batches"] == 18


def test_multiple_failed_batches_in_one_route_are_systemic(collector, monkeypatch):
    symbols = ["{:06d}.SZ".format(value) for value in range(1, 201)]
    install_download(collector, monkeypatch)
    context = FakeContext(
        symbols=symbols,
        batch_failure_symbols={symbols[0], symbols[collector.READ_BATCH_SIZE]},
    )
    assert collector.run_due_once(
        context, datetime(2026, 8, 28, 15, 30)) is None
    attempt = collector._load_ledger()["tasks"]["20260828"]["attempts"][0]
    assert "read fallback batch limit exceeded" in attempt["error"]


def test_task_lock_and_stale_recovery(collector):
    assert collector._acquire_lock(collector.DAILY_LOCK_NAME)
    assert not collector._acquire_lock(collector.DAILY_LOCK_NAME)
    owner_path = Path(collector.LOCK_ROOT) / "daily.lock" / "owner.json"
    owner = collector._read_json(str(owner_path))
    owner["refreshed_epoch"] = time.time() - collector.LOCK_LEASE_SECONDS - 1
    collector._atomic_json(str(owner_path), owner)
    collector._LOCKS.clear()
    assert collector._acquire_lock(collector.DAILY_LOCK_NAME)


def test_atomic_json_retries_transient_windows_permission_error(
        collector, monkeypatch, tmp_path, capsys):
    destination = tmp_path / "atomic.json"
    real_replace = collector.os.replace
    attempts = []
    sleeps = []

    def transient_replace(source, target):
        attempts.append((source, target))
        if len(attempts) < 3:
            raise PermissionError(5, "access denied", target)
        return real_replace(source, target)

    monkeypatch.setattr(collector.os, "replace", transient_replace)
    monkeypatch.setattr(collector.time, "sleep", sleeps.append)

    collector._atomic_json(str(destination), {"status": "ok"})

    assert collector._read_json(str(destination)) == {"status": "ok"}
    assert len(attempts) == 3
    assert sleeps == [collector.ATOMIC_REPLACE_RETRY_SECONDS] * 2
    output = capsys.readouterr().out
    assert output.count("[WARN][ATOMIC_REPLACE_RETRY]") == 2
    assert "attempt=1/20" in output and "attempt=2/20" in output


def test_atomic_replace_permission_error_retry_limit(
        collector, monkeypatch):
    attempts = []
    sleeps = []

    def denied_replace(source, target):
        attempts.append((source, target))
        raise PermissionError(5, "access denied", target)

    monkeypatch.setattr(collector.os, "replace", denied_replace)
    monkeypatch.setattr(collector.time, "sleep", sleeps.append)

    with pytest.raises(PermissionError, match="access denied"):
        collector._replace_with_retry("source", "target")

    assert len(attempts) == collector.ATOMIC_REPLACE_MAX_ATTEMPTS
    assert sleeps == [collector.ATOMIC_REPLACE_RETRY_SECONDS] * (
        collector.ATOMIC_REPLACE_MAX_ATTEMPTS - 1)
    assert collector.ATOMIC_REPLACE_MAX_ATTEMPTS == 20
    assert collector.ATOMIC_REPLACE_RETRY_SECONDS == 0.25


def test_atomic_heartbeat_states(collector):
    collector._write_heartbeat("collecting", {"run_id": "r", "target_trade_date": "d",
        "collection_started_at": "t", "stage": "read", "period": "1m",
        "adjustment": "none", "batch_index": 2})
    value = collector._read_json(collector.HEARTBEAT_PATH)
    assert value["state"] == "collecting" and value["batch_index"] == 2
    assert not list(Path(collector.STATE_ROOT).rglob("*.tmp.*"))


def test_non_trade_day_and_success_short_circuit(collector, monkeypatch):
    calls = install_download(collector, monkeypatch)
    context = FakeContext()
    assert collector.run_due_once(context, datetime(2026, 8, 29, 15, 30)) is not None
    before = len(calls)
    assert collector.run_due_once(context, datetime(2026, 8, 29, 16, 0)) is None
    assert len(calls) == before


def test_missing_dates_are_oldest_first(collector):
    ledger = collector._new_ledger()
    assert collector._next_missing_trade_date(ledger, "20260901") == "20260828"
    ledger["tasks"]["20260828"] = {"status": "success"}
    assert collector._next_missing_trade_date(ledger, "20260901") == "20260831"


@pytest.mark.parametrize("calendar,success,today,status,target", [
    (["20260831", "20260901"], ["20260831"], "20260901", "PENDING", "20260901"),
    (["20260831", "20260901"], ["20260831", "20260901"], "20260901",
     "NO_PENDING_CONFIRMED", None),
    (["20260831"], ["20260831"], "20260901", "WAIT_CALENDAR_FRESHNESS", None),
    (["20260831"], [], "20260901", "PENDING", "20260831"),
    (["20260828", "20260831"], [], "20260901", "PENDING", "20260828"),
    (["20260831"], ["20260831"], "20260905", "WAIT_CALENDAR_FRESHNESS", None),
    (["20260831"], ["20260831"], "20260906", "WAIT_CALENDAR_FRESHNESS", None),
])
def test_calendar_readiness_decision(collector, calendar, success, today, status, target):
    result = collector._decide_calendar_readiness(calendar, success, today)
    assert result == {"status": status, "target": target,
                      "today": today, "today_observed": today in calendar}


def test_freshness_wait_has_no_run_or_artifact_side_effects(collector, monkeypatch, capsys):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A", "trade_dates": ["20260831"]})
    ledger = collector._new_ledger()
    ledger["tasks"]["20260831"] = {"status": "success"}
    collector._save_ledger(ledger)
    roots = (Path(collector.STATE_ROOT), Path(collector.OUTPUT_ROOT))
    before = {str(path): path.read_bytes() for root in roots for path in root.rglob("*")
              if path.is_file()}
    monkeypatch.setattr(collector, "_new_id", lambda *args: pytest.fail("WAIT must not create run_id"))
    monkeypatch.setattr(collector, "_ensure_pending", lambda *args: pytest.fail("WAIT must not write ledger"))
    monkeypatch.setattr(collector, "_acquire_lock", lambda *args: pytest.fail("WAIT must not acquire locks"))
    monkeypatch.setattr(collector, "_collect_target", lambda *args: pytest.fail("WAIT must not collect"))
    context = FakeContext()
    assert collector.run_due_once(context, datetime(2026, 9, 1, 15, 30)) is None
    after = {str(path): path.read_bytes() for root in roots for path in root.rglob("*")
             if path.is_file()}
    assert after == before
    assert context.sector_calls == [] and context.read_calls == []
    text = capsys.readouterr().out
    assert "DAILY_CALENDAR_TODAY=20260901" in text
    assert "DAILY_CALENDAR_TODAY_OBSERVED=false" in text
    assert "DAILY_CALENDAR_PENDING_TARGET=null" in text
    assert "DAILY_CALENDAR_READINESS=WAIT_CALENDAR_FRESHNESS" in text
    assert "DAILY_CALENDAR_WAIT_REASON=TODAY_NOT_OBSERVED_AND_NO_KNOWN_PENDING" in text
    assert "today_is_non_trading" not in text


def test_wait_is_reloaded_next_callback_then_today_becomes_pending(collector, monkeypatch):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A", "trade_dates": ["20260831"]})
    ledger = collector._new_ledger()
    ledger["tasks"]["20260831"] = {"status": "success"}
    collector._save_ledger(ledger)
    calls = []
    monkeypatch.setattr(collector, "_ensure_pending", lambda target: calls.append(("pending", target)))
    monkeypatch.setattr(collector, "_acquire_lock", lambda name: True)
    monkeypatch.setattr(collector, "_release_lock", lambda name: None)
    monkeypatch.setattr(collector, "_collect_target", lambda C, target: calls.append(("collect", target)) or target)
    assert collector.run_due_once(FakeContext(), datetime(2026, 9, 1, 15, 30)) is None
    assert calls == []
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A",
        "trade_dates": ["20260831", "20260901"]})
    assert collector.run_due_once(FakeContext(), datetime(2026, 9, 1, 16, 0)) == "20260901"
    assert calls == [("pending", "20260901"), ("collect", "20260901")]


def test_historical_pending_bypasses_today_freshness_wait(collector, monkeypatch, capsys):
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 1, "market": "CN_A", "trade_dates": ["20260831"]})
    calls = []
    monkeypatch.setattr(collector, "_ensure_pending", lambda target: calls.append(("pending", target)))
    monkeypatch.setattr(collector, "_acquire_lock", lambda name: True)
    monkeypatch.setattr(collector, "_release_lock", lambda name: None)
    monkeypatch.setattr(collector, "_collect_target", lambda C, target: calls.append(("collect", target)) or target)
    assert collector.run_due_once(FakeContext(), datetime(2026, 9, 1, 15, 30)) == "20260831"
    assert calls == [("pending", "20260831"), ("collect", "20260831")]
    text = capsys.readouterr().out
    assert "DAILY_CALENDAR_TODAY_OBSERVED=false" in text
    assert "DAILY_CALENDAR_PENDING_TARGET=20260831" in text
    assert "DAILY_CALENDAR_READINESS=PENDING" in text


def test_missing_or_invalid_calendar_keeps_existing_failure_contract(collector):
    os.remove(collector.TRADING_CALENDAR_PATH)
    with pytest.raises(FileNotFoundError):
        collector.run_due_once(FakeContext(), datetime(2026, 9, 1, 15, 30))
    collector._atomic_json(collector.TRADING_CALENDAR_PATH, {
        "schema_version": 2, "market": "CN_A", "trade_dates": []})
    with pytest.raises(RuntimeError, match="invalid trading calendar schema"):
        collector.run_due_once(FakeContext(), datetime(2026, 9, 1, 16, 0))


def test_startup_recovers_running_to_failed(collector):
    ledger = collector._new_ledger()
    ledger["tasks"]["20260828"] = {"status": "running", "attempts": [
        {"run_id": "r", "status": "running"}]}
    collector._save_ledger(ledger)
    collector._recover_ledger()
    recovered = collector._load_ledger()["tasks"]["20260828"]
    assert recovered["status"] == "failed"
    assert recovered["attempts"][0]["error"] == "startup_recovery_incomplete_run"


def test_manifest_hash_failure_never_seals(collector, monkeypatch):
    install_download(collector, monkeypatch)
    original = collector._validate_staging
    monkeypatch.setattr(collector, "_validate_staging",
                        lambda path: (_ for _ in ()).throw(RuntimeError("hash fail")))
    assert collector.run_due_once(FakeContext(), datetime(2026, 8, 28, 15, 30)) is None
    assert not list(Path(collector.OUTPUT_ROOT).rglob("SUCCESS"))
    assert collector._load_ledger()["last_success_trade_date"] is None
    monkeypatch.setattr(collector, "_validate_staging", original)


def test_validator_pass_and_console_independence(collector, monkeypatch, capsys):
    run_dir, _, _ = run_success(collector, monkeypatch)
    validator = load_module("qmt_daily_validator", VALIDATOR_PATH)
    first = validator.validate_run(run_dir)
    assert first["status"] == "VALIDATION_PASS"
    capsys.readouterr()
    second = validator.validate_run(run_dir)
    assert second["status"] == "VALIDATION_PASS"
    assert second["metrics"]["route_count"] == 18


@pytest.mark.parametrize("mutation,expected", [
    ("missing_success", "SUCCESS missing"),
    ("bad_manifest_hash", "manifest SHA mismatch"),
    ("duplicate", "duplicate keys"),
    ("placeholder", "19700101 placeholder"),
])
def test_validator_rejects_corruption(collector, monkeypatch, mutation, expected):
    run_dir, _, _ = run_success(collector, monkeypatch)
    validator = load_module("qmt_daily_validator_" + mutation, VALIDATOR_PATH)
    if mutation == "missing_success":
        (run_dir / "SUCCESS").unlink()
    elif mutation == "bad_manifest_hash":
        (run_dir / "manifest.sha256").write_text("0" * 64 + "\n", encoding="ascii")
    else:
        manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
        csv_name = manifest["routes"][0]["files"][0]["file"]
        path = run_dir / csv_name
        frame = pd.read_csv(path)
        if mutation == "duplicate":
            frame = pd.concat([frame, frame.iloc[[0]]], ignore_index=True)
        else:
            frame["qmt_index"] = frame["qmt_index"].astype(str)
            frame.loc[0, "qmt_index"] = "19700101000000"
        frame.to_csv(path, index=False)
        manifest["routes"][0]["files"][0]["sha256"] = validator.sha256_file(path)
        manifest["routes"][0]["files"][0]["rows"] = len(frame)
        manifest["routes"][0]["row_count"] = len(frame)
        for entry in manifest["files"]:
            if entry["file"] == csv_name:
                entry["sha256"] = validator.sha256_file(path)
                entry["bytes"] = path.stat().st_size
        (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=2,
            sort_keys=True), encoding="utf-8")
        digest = validator.sha256_file(run_dir / "manifest.json")
        (run_dir / "manifest.sha256").write_text(digest + "\n", encoding="ascii")
        success = json.loads((run_dir / "SUCCESS").read_text(encoding="utf-8"))
        success["manifest_sha256"] = digest
        (run_dir / "SUCCESS").write_text(json.dumps(success), encoding="utf-8")
    result = validator.validate_run(run_dir)
    assert result["status"] == "VALIDATION_FAIL"
    assert any(expected in error for error in result["errors"])


def test_retry_recovery_is_recorded(collector, monkeypatch):
    install_download(collector, monkeypatch, recover=True)
    run_dir = collector.run_due_once(FakeContext(), datetime(2026, 8, 28, 15, 30))
    assert run_dir is None  # 100 percent retry rate exceeds the frozen post-run gate.
    assert collector._load_ledger()["last_success_trade_date"] is None


def test_source_has_no_background_workers_or_sleep_loop():
    text = COLLECTOR_PATH.read_text(encoding="ascii")
    assert "threading" not in text and "while True" not in text
    assert "schedule_run" in text
    assert "time.sleep(RETRY_DELAY_SECONDS)" in text
