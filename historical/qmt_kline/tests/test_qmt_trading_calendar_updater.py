import ast
import datetime as dt
import importlib.util
import json
from pathlib import Path

import pytest


PATH = (Path(__file__).resolve().parent.parent / "collection" /
        "qmt_trading_calendar_updater.py")
TODAY = "20260831"
REFERENCES = ("000001.SH", "399001.SZ", "899050.BJ")


@pytest.fixture
def updater(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("calendar_updater_test", PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "STATE_ROOT", str(tmp_path / "state"))
    monkeypatch.setattr(module, "TRADING_CALENDAR_PATH", str(tmp_path / "state" / "trading_calendar.json"))
    monkeypatch.setattr(module, "_now_shanghai", lambda: dt.datetime(2026, 8, 31, 15, 25, tzinfo=module.SHANGHAI))
    return module


class FakeContext:
    def __init__(self, dates=None, responses=None):
        self.dates = [TODAY] if dates is None else dates
        self.responses = responses or {}
        self.calls = []
        self.schedules = []

    def get_trading_dates(self, reference, start, end, count, period):
        self.calls.append((reference, start, end, count, period))
        result = self.responses.get(reference, self.dates)
        if isinstance(result, Exception):
            raise result
        return result

    def schedule_run(self, *args):
        self.schedules.append(args)


def write_existing(updater, dates=None, payload=None):
    path = Path(updater.TRADING_CALENDAR_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    value = updater.build_payload([TODAY] if dates is None else dates) if payload is None else payload
    path.write_text(json.dumps(value), encoding="utf-8")
    return path, path.read_bytes()


def assert_stopped_without_change(updater, context, today=TODAY):
    path = Path(updater.TRADING_CALENDAR_PATH)
    before = path.read_bytes() if path.exists() else None
    result = updater.run_update(context, today)
    assert result["result"] == "FAIL" and result["action"] == "STOP"
    assert (path.read_bytes() if path.exists() else None) == before
    assert not list(path.parent.glob(".qmt_calendar_*.tmp"))
    return result


def test_three_market_create_exact_contract_and_logs(updater, capsys):
    context = FakeContext()
    result = updater.run_update(context, TODAY)
    assert result == {"result": "PASS", "action": "CREATE", "trade_dates": [TODAY]}
    assert context.calls == [(reference, "20260829", TODAY, 3, "1d") for reference in REFERENCES]
    assert json.loads(Path(updater.TRADING_CALENDAR_PATH).read_text()) == {
        "schema_version": 1, "market": "CN_A", "trade_dates": [TODAY]}
    log = capsys.readouterr().out
    for marker in ("TRADING_CALENDAR_UPDATE_START=true", "RUNTIME_PYTHON=", "TODAY=20260831",
                   "CALENDAR_START_DATE=20260829", "SH_REFERENCE=000001.SH",
                   "SZ_REFERENCE=399001.SZ", "BJ_REFERENCE=899050.BJ", 'SH_DATES=["20260831"]',
                   'SZ_DATES=["20260831"]', 'BJ_DATES=["20260831"]', "SH_SZ_DIFFERENCE=[]",
                   "SH_BJ_DIFFERENCE=[]", "EXISTING_FILE_STATUS=ABSENT", "EXISTING_TRADE_DATES=null",
                   'NEW_TRADE_DATES=["20260831"]', "UPDATE_ACTION=CREATE",
                   "TRADING_CALENDAR_UPDATE_RESULT=PASS"):
        assert marker in log


def test_append_new_day(updater):
    write_existing(updater)
    result = updater.run_update(FakeContext(dates=[TODAY, "20260901"]), "20260901")
    assert result["action"] == "UPDATE"
    assert json.loads(Path(updater.TRADING_CALENDAR_PATH).read_text())["trade_dates"] == [TODAY, "20260901"]


@pytest.mark.parametrize("today", [TODAY, "20260905"])
def test_no_change_never_rewrites(updater, monkeypatch, today):
    path, before = write_existing(updater)
    before_stat = path.stat().st_mtime_ns
    monkeypatch.setattr(updater, "atomic_publish", lambda *args: pytest.fail("NO_CHANGE must not publish"))
    for _ in range(2):
        assert updater.run_update(FakeContext(), today)["action"] == "NO_CHANGE"
    assert path.read_bytes() == before and path.stat().st_mtime_ns == before_stat


@pytest.mark.parametrize("reference, difference", [("399001.SZ", "SH_SZ_DIFFERENCE"), ("899050.BJ", "SH_BJ_DIFFERENCE")])
def test_market_difference_stops_without_merging(updater, capsys, reference, difference):
    write_existing(updater)
    context = FakeContext(responses={reference: []})
    assert_stopped_without_change(updater, context)
    assert len(context.calls) == 3
    assert difference + '=["20260831"]' in capsys.readouterr().out


@pytest.mark.parametrize("reference", REFERENCES)
def test_api_exception_still_observes_all_three_and_stops(updater, capsys, reference):
    write_existing(updater)
    context = FakeContext(responses={reference: RuntimeError("QMT unavailable")})
    assert_stopped_without_change(updater, context)
    assert len(context.calls) == 3
    log = capsys.readouterr().out
    for marker in ("EXCEPTION_TYPE=RuntimeError", "QMT unavailable", "EXCEPTION_TRACEBACK=",
                   "Traceback (most recent call last)", "UPDATE_ACTION=STOP", "FAIL_REASON=",
                   "TRADING_CALENDAR_UPDATE_RESULT=FAIL"):
        assert marker in log


@pytest.mark.parametrize("response", [None, 42, "20260831", {"day": TODAY}, {TODAY},
    [True], [20260831.5], ["bad"], ["20260230"], [TODAY, TODAY],
    ["20260901", TODAY], ["20260828"], ["20260902"], ["20260829"], ["20260830"]])
def test_bad_api_evidence_stops_and_preserves_calendar(updater, response):
    write_existing(updater)
    assert_stopped_without_change(updater, FakeContext(responses={"000001.SH": response}), "20260901")


@pytest.mark.parametrize("raw", [[20260831], [dt.date(2026, 8, 31)], [dt.datetime(2026, 8, 31)],
    ["2026-08-31"], ["20260831152000"], [1788105600], [1788105600000],
    [dt.datetime(2026, 8, 30, 16, tzinfo=dt.timezone.utc)]])
def test_supported_observed_date_representations(updater, raw):
    assert updater.run_update(FakeContext(dates=raw), TODAY)["trade_dates"] == [TODAY]


@pytest.mark.parametrize("payload", [None, [], {},
    {"schema_version": 2, "market": "CN_A", "trade_dates": [TODAY]},
    {"schema_version": True, "market": "CN_A", "trade_dates": [TODAY]},
    {"schema_version": 1, "market": "SH", "trade_dates": [TODAY]},
    {"schema_version": 1, "market": "CN_A", "trade_dates": TODAY},
    {"schema_version": 1, "market": "CN_A", "trade_dates": [TODAY], "generated_at": TODAY}])
def test_invalid_existing_schema(updater, capsys, payload):
    path, _ = write_existing(updater)
    path.write_text(json.dumps(payload), encoding="utf-8")
    context = FakeContext()
    assert_stopped_without_change(updater, context)
    assert context.calls == []
    assert "EXISTING_FILE_STATUS=INVALID" in capsys.readouterr().out


@pytest.mark.parametrize("dates", [["20260901", TODAY], [TODAY, TODAY], ["20260902"],
    ["20260828"], ["20260829"], [20260831], ["2026-08-31"], ["20260230"], ["20260831\n"]])
def test_invalid_existing_dates_never_overwritten(updater, dates):
    write_existing(updater, dates=dates)
    result = assert_stopped_without_change(updater, FakeContext(), "20260901")
    if dates == ["20260902"]:
        assert "future" in result["reason"]


@pytest.mark.parametrize("text", ['{"schema_version":', '{"schema_version":1,"schema_version":1,"market":"CN_A","trade_dates":[]}'])
def test_invalid_json_and_duplicate_keys_stop(updater, text):
    path, _ = write_existing(updater)
    path.write_text(text, encoding="utf-8")
    assert_stopped_without_change(updater, FakeContext())


def test_disappearing_history_stops(updater):
    write_existing(updater)
    result = assert_stopped_without_change(updater, FakeContext(dates=[]))
    assert "missing=['20260831']" in result["reason"]


def test_backfilled_sealed_history_requires_review(updater):
    write_existing(updater, dates=[TODAY, "20260902"])
    result = assert_stopped_without_change(updater, FakeContext(dates=[TODAY, "20260901", "20260902"]), "20260902")
    assert "historical_additions=['20260901']" in result["reason"]


def test_three_empty_results_are_only_empty_observation_not_closed_day_proof(updater, capsys):
    assert updater.run_update(FakeContext(dates=[]), "20260830")["action"] == "CREATE"
    assert "NOT proof of non-trading or freshness" in capsys.readouterr().out
    assert updater.run_update(FakeContext(), TODAY)["action"] == "UPDATE"


def test_atomic_order_and_deterministic_json(updater, monkeypatch):
    path, before = write_existing(updater)
    events = []
    real_fsync, real_replace = updater.os.fsync, updater.os.replace

    def fsync(fd):
        events.append("fsync")
        assert path.read_bytes() == before
        # Seeing full content from another handle proves the preceding flush.
        temporary = next(path.parent.glob(".qmt_calendar_*.tmp"))
        assert json.loads(temporary.read_text())["trade_dates"] == [TODAY, "20260901"]
        real_fsync(fd)

    def replace(source, target):
        assert events == ["fsync"] and path.read_bytes() == before
        assert Path(source).parent == path.parent and str(target) == str(path)
        events.append("replace")
        real_replace(source, target)

    monkeypatch.setattr(updater.os, "fsync", fsync)
    monkeypatch.setattr(updater.os, "replace", replace)
    result = updater.run_update(FakeContext(dates=[TODAY, "20260901"]), "20260901")
    assert result["action"] == "UPDATE" and events == ["fsync", "replace"]
    expected = json.dumps(updater.build_payload([TODAY, "20260901"]), ensure_ascii=True, sort_keys=True, indent=2) + "\n"
    assert path.read_bytes() == expected.encode("utf-8")
    assert not list(path.parent.glob(".qmt_calendar_*.tmp"))


@pytest.mark.parametrize("stage", ["serialization", "fsync", "replace"])
def test_atomic_failure_keeps_original_and_cleans_own_temp(updater, monkeypatch, stage):
    write_existing(updater)

    def fail(*args, **kwargs):
        raise OSError("injected " + stage)

    if stage == "serialization":
        original = updater.json.dumps

        def dumps(value, **kwargs):
            if kwargs.get("indent") == 2:
                fail()
            return original(value, **kwargs)

        monkeypatch.setattr(updater.json, "dumps", dumps)
    else:
        monkeypatch.setattr(updater.os, stage, fail)
    result = assert_stopped_without_change(updater, FakeContext(dates=[TODAY, "20260901"]), "20260901")
    assert "injected " + stage in result["reason"]


def test_reentrant_callback_cannot_write_concurrently(updater):
    class Reentrant(FakeContext):
        def get_trading_dates(self, *args):
            assert updater.run_update(self, TODAY) is None
            return super().get_trading_dates(*args)

    context = Reentrant()
    assert updater.run_update(context, TODAY)["action"] == "CREATE"
    assert len(context.calls) == 3
    assert updater.run_update(FakeContext(), TODAY)["action"] == "NO_CHANGE"


def test_failed_attempt_releases_guard_for_retry(updater):
    assert_stopped_without_change(updater, FakeContext(responses={"000001.SH": RuntimeError("retry later")}))
    assert updater.run_update(FakeContext(), TODAY)["action"] == "CREATE"


@pytest.mark.parametrize("clock, expected", [("15:19", False), ("15:20", True), ("15:25", True), ("23:59", True), ("00:20", False)])
def test_due_time(updater, clock, expected):
    now = dt.datetime.strptime("20260831 " + clock, "%Y%m%d %H:%M")
    assert updater.update_due(now) is expected


@pytest.mark.parametrize("clock, expected", [("15:19", "20260831 15:20"), ("15:20", "20260831 15:50"),
    ("15:25", "20260831 15:50"), ("23:55", "20260901 00:20")])
def test_schedule_grid(updater, clock, expected):
    now = dt.datetime.strptime("20260831 " + clock, "%Y%m%d %H:%M")
    assert updater.next_check(now).strftime("%Y%m%d %H:%M") == expected


def test_timezone_is_shanghai_not_host_or_utc(updater):
    utc = dt.datetime(2026, 8, 31, 7, 25, tzinfo=dt.timezone.utc)
    assert updater.update_due(utc)
    assert updater.next_check(utc).isoformat() == "2026-08-31T15:50:00+08:00"


def test_init_no_data_call_after_init_catchup_and_idempotent_callback(updater):
    context = FakeContext()
    updater.init(context)
    assert context.calls == [] and not Path(updater.STATE_ROOT).exists()
    assert len(context.schedules) == 1
    callback, first, repeat, delta, name = context.schedules[0]
    assert callback is updater.calendar_schedule_callback
    assert first == updater.next_check(updater._now_shanghai()).astimezone().replace(tzinfo=None)
    assert repeat == -1 and delta == dt.timedelta(minutes=30) and name == "qmt_trading_calendar_update"
    assert callback(context) is None and context.calls == []
    assert updater.after_init(context)["action"] == "CREATE"
    assert callback(context)["action"] == "NO_CHANGE"
    count = len(context.calls)
    updater.handlebar(context)
    assert len(context.calls) == count


def test_morning_start_waits_then_runs_at_1520(updater, monkeypatch):
    monkeypatch.setattr(updater, "_now_shanghai", lambda: dt.datetime(2026, 8, 31, 9))
    context = FakeContext()
    updater.init(context)
    assert updater.after_init(context) is None and context.calls == []
    monkeypatch.setattr(updater, "_now_shanghai", lambda: dt.datetime(2026, 8, 31, 15, 20))
    assert updater.calendar_schedule_callback(context)["action"] == "CREATE"


def test_schedule_registration_failure_is_explicit(updater, capsys):
    class BrokenSchedule(FakeContext):
        def schedule_run(self, *args):
            raise RuntimeError("schedule registration unavailable")

    context = BrokenSchedule()
    with pytest.raises(RuntimeError, match="schedule registration unavailable"):
        updater.init(context)
    assert not updater._READY and context.calls == []
    assert not Path(updater.STATE_ROOT).exists()
    text = capsys.readouterr().out
    assert "EXCEPTION_TYPE=RuntimeError" in text and "EXCEPTION_TRACEBACK=" in text
    assert "TRADING_CALENDAR_UPDATE_RESULT=FAIL" in text


def test_before_start_date_never_queries(updater):
    context = FakeContext()
    assert not updater.update_due(dt.datetime(2026, 8, 28, 16))
    assert_stopped_without_change(updater, context, "20260828")
    assert context.calls == []


def test_count_grows_with_range_never_requests_future(updater):
    context = FakeContext()
    assert updater.run_update(context, "20281231")["result"] == "PASS"
    expected = (dt.date(2028, 12, 31) - dt.date(2026, 8, 29)).days + 1
    assert expected > 512
    assert all(call[1:4] == ("20260829", "20281231", expected) for call in context.calls)


def test_count_overflow_rejected(updater):
    with pytest.raises(ValueError, match="exceeds requested count"):
        updater.validate_api_dates([TODAY] * 4, "20260829", TODAY, 3)


def test_only_calendar_written_not_daily_state(updater, tmp_path):
    state = Path(updater.STATE_ROOT)
    for relative in ("state/ledger.json", "state/heartbeat.json", "state/locks/qmt_heavy.lock/owner.json",
                     "qmt_daily/completed/test/SUCCESS", "qmt_daily/completed/test/manifest.json"):
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"unchanged evidence")
    before = {path.relative_to(tmp_path): path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    updater.init(FakeContext())
    assert updater.run_update(FakeContext(), TODAY)["result"] == "PASS"
    after = {path.relative_to(tmp_path): path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    calendar = (state / "trading_calendar.json").relative_to(tmp_path)
    assert set(after) - set(before) == {calendar}
    assert all(after[name] == content for name, content in before.items())


def test_python36_ascii_self_contained_and_no_forbidden_calls():
    source = PATH.read_bytes()
    assert source.isascii() and source.startswith(b"#coding:gbk")
    tree = ast.parse(source.decode("ascii"), feature_version=(3, 6))
    imports = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
    assert imports <= {"datetime", "io", "itertools", "json", "numbers", "os", "re", "sys", "tempfile", "threading", "traceback"}
    assert all(node.module == "__future__" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom))
    forbidden = {"get_market_data_ex", "download_history_data", "connect", "execute"}
    calls = {node.func.id if isinstance(node.func, ast.Name) else node.func.attr
             for node in ast.walk(tree) if isinstance(node, ast.Call)
             and isinstance(node.func, (ast.Name, ast.Attribute))}
    assert calls.isdisjoint(forbidden)
    assert b"daily_incremental_collector" not in source and b"qmt_trading_calendar_probe" not in source
