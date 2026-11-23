from __future__ import annotations

import ast
import hashlib
import importlib.util
import json
from pathlib import Path

import pandas as pd
import pytest

HERE = Path(__file__).parent
PROBES = {
    "DAILY": HERE / "PROTOTYPE_full_market_feasibility.py",
    "WEEKLY": HERE / "PROTOTYPE_full_market_weekly_feasibility.py",
    "MONTHLY": HERE / "PROTOTYPE_full_market_monthly_feasibility.py",
}
VALIDATOR_PATH = HERE / "PROTOTYPE_validate_full_market.py"


def load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class FakeContext:
    def __init__(self, module, fail_reads=0, empty=False):
        self.module = module
        self.fail_reads = fail_reads
        self.empty = empty
        self.read_calls = []

    def set_universe(self, _symbols):
        return None

    def get_stock_list_in_sector(self, sector):
        return ["688449.SH"] if sector else []

    def get_market_data_ex(self, _fields, symbols, **_kwargs):
        self.read_calls.append((list(symbols), dict(_kwargs)))
        if self.fail_reads:
            self.fail_reads -= 1
            raise RuntimeError("temporary read failure")
        if self.empty:
            return {symbol: pd.DataFrame() for symbol in symbols}
        label = self.module.TARGET_END_DATE
        frame = pd.DataFrame({"open": [10.0], "high": [11.0], "low": [9.0],
                              "close": [10.5], "volume": [100.0],
                              "amount": [1000.0]}, index=[label])
        return {symbol: frame.copy() for symbol in symbols}


def configure(module, root: Path, fail_downloads=0):
    module.OUTPUT_ROOT = str(root)
    module.RUN_LABEL = module.TASK_KIND.lower() + "_0001_test"
    module.RUN_SCOPE = "SMOKE_1"
    module.UNIVERSE_SOURCE = "manual"
    module.MANUAL_SYMBOLS = ("688449.SH",)
    module.SYMBOL_LIMIT = 1
    module.READ_BATCH_SIZE = 10
    module.ALLOW_FULL_MARKET = False
    module.FULL_MARKET_CONFIRM = ""
    module.STOP_THRESHOLDS_APPROVAL_STATUS = "SMOKE_TEST_ONLY"
    module.RETRY_DELAY_SECONDS = 0.0
    if hasattr(module, "POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS"):
        module.POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS = (0.0,)
    module._RAN = False
    state = {"remaining": fail_downloads}
    module._TEST_DOWNLOAD_CALLS = []

    def download(*_args, **_kwargs):
        module._TEST_DOWNLOAD_CALLS.append((_args, dict(_kwargs)))
        if state["remaining"]:
            state["remaining"] -= 1
            raise RuntimeError("temporary download failure")

    module.download_history_data = download
    module._windows_resources = lambda: ({
        "current_working_set_bytes": 1,
        "peak_working_set_bytes": 2,
        "process_handle_count": 3,
        "available_memory_bytes": 4,
    }, [])
    return root / module.RUN_LABEL


def run_probe(kind: str, tmp_path: Path, fail_downloads=0, fail_reads=0,
              empty=False):
    module = load(PROBES[kind], "probe_" + kind.lower() + str(id(tmp_path)))
    run_dir = configure(module, tmp_path, fail_downloads)
    module._run_once(FakeContext(module, fail_reads=fail_reads, empty=empty))
    return module, run_dir


def test_probe_sources_are_qmt_compatible_and_have_fixed_routes():
    expected = {"DAILY": 18, "WEEKLY": 3, "MONTHLY": 3}
    for kind, path in PROBES.items():
        raw = path.read_bytes()
        assert raw.splitlines()[0] == b"#coding:gbk"
        raw.decode("ascii")
        compile(raw, str(path), "exec")
        text = raw.decode("ascii")
        assert "TASK_MODE" not in text
        assert "manifest.json" not in text
        assert 'TASK_KIND = "' + kind + '"' in text
        module = load(path, "contract_" + kind.lower())
        assert len(module.ROUTES) * len(module.ADJUSTMENTS) == expected[kind]
        assert module.READ_BATCH_SIZE == 10
        if kind == "DAILY":
            assert module.RUN_SCOPE == "FULL_MARKET"
            assert module.SYMBOL_LIMIT == 0
            assert module.ALLOW_FULL_MARKET is True
            assert "daily_full_" in module.RUN_LABEL
        else:
            assert module.RUN_SCOPE == "SMOKE_1"
            assert module.SYMBOL_LIMIT == 1
            assert module.ALLOW_FULL_MARKET is False
            assert f"{kind.lower()}_0001_" in module.RUN_LABEL
    assert PROBES["DAILY"].read_text("ascii").count('("1w", "1w")') == 0
    assert PROBES["DAILY"].read_text("ascii").count('("1mon", "1mon")') == 0


def test_shared_function_bodies_do_not_drift():
    daily_v2_functions = {"_run_once", "_validate_full_market_thresholds",
        "_new_summary", "_new_timing", "_finish_timing", "_checkpoint",
        "_sample_resource", "_enforce_resource_thresholds",
        "_log_resource_record", "_log_completion"}
    function_maps = []
    for path in PROBES.values():
        tree = ast.parse(path.read_text("ascii"))
        function_maps.append({node.name: ast.dump(node, include_attributes=False)
                              for node in tree.body
                              if isinstance(node, (ast.FunctionDef, ast.ClassDef))
                              and node.name != "_validate_config"
                              and node.name not in daily_v2_functions})
    common_names = set(function_maps[0]) & set(function_maps[1]) & set(function_maps[2])
    function_maps = [{key: value for key, value in mapping.items()
                      if key in common_names} for mapping in function_maps]
    assert function_maps[0] == function_maps[1] == function_maps[2]
    daily_text = PROBES["DAILY"].read_text("ascii")
    for name in ("_post_collection_cooldown", "_observe_process_handle",
                 "_apply_handle_observation"):
        assert "def " + name in daily_text
        assert "def " + name not in PROBES["WEEKLY"].read_text("ascii")
        assert "def " + name not in PROBES["MONTHLY"].read_text("ascii")


def test_progress_logging_contract_and_qmt_call_contract_are_unchanged(
        tmp_path, capsys):
    expected_routes = {"DAILY": 18, "WEEKLY": 3, "MONTHLY": 3}
    expected_base_periods = {"DAILY": 3, "WEEKLY": 1, "MONTHLY": 1}
    for kind in PROBES:
        module = load(PROBES[kind], "logging_calls_" + kind.lower())
        configure(module, tmp_path / kind.lower())
        context = FakeContext(module)
        module._run_once(context)
        assert len(module._TEST_DOWNLOAD_CALLS) == expected_base_periods[kind]
        assert len(context.read_calls) == expected_routes[kind]
        assert all(len(call[0]) == 4 and not call[1] and
                   call[0][2] == module.TARGET_START_DATE and
                   call[0][3] == module.TARGET_END_DATE
                   for call in module._TEST_DOWNLOAD_CALLS)
        assert all(call[1]["count"] == -1 and
                   call[1]["fill_data"] is False and
                   call[1]["subscribe"] is False and
                   call[1]["start_time"] == module.TARGET_START_DATE and
                   call[1]["end_time"] == module.TARGET_END_DATE
                   for call in context.read_calls)
        assert all(len(call[0]) == 1 for call in context.read_calls)
        assert module.READ_BATCH_SIZE == 10
        assert module.DOWNLOAD_PROGRESS_EVERY_SYMBOLS == 100
        assert module.READ_PROGRESS_EVERY_BATCHES == 25
        assert module.RESOURCE_PROGRESS_EVERY_READ_BATCHES == 100
    output = capsys.readouterr().out
    for event in ("START", "UNIVERSE", "STAGE", "DOWNLOAD_PROGRESS",
                  "READ_PROGRESS", "RESOURCE", "COMPLETION"):
        assert "][{}]".format(event) in output
    assert "run_complete_!=_validation_pass" in output


def test_daily_full_market_logical_call_count_formula_is_explicit():
    module = load(PROBES["DAILY"], "daily_call_count_formula")
    symbol_count = 5555
    batch_count = (symbol_count + module.READ_BATCH_SIZE - 1) // module.READ_BATCH_SIZE
    assert len(module.BASE_PERIODS) == 3
    assert len(module.ROUTES) * len(module.ADJUSTMENTS) == 18
    assert symbol_count * len(module.BASE_PERIODS) == 16665
    assert batch_count * len(module.ROUTES) * len(module.ADJUSTMENTS) == 10008


def test_read_progress_is_throttled_to_25_batches(tmp_path, capsys):
    module = load(PROBES["DAILY"], "logging_throttle")
    configure(module, tmp_path)
    route = {"period": "1m", "adjustment": "none", "rows": 0, "bytes": 0,
        "call_stats": {"recovered_retry_successes": 0, "final_failures": 0}}
    started = module.time.perf_counter()
    module._log_read_progress(route, 1, 100, 10, 1000, started, started,
                              False, None)
    assert "READ_PROGRESS" not in capsys.readouterr().out
    module._log_read_progress(route, 25, 100, 250, 1000, started, started,
                              False, None)
    assert "READ_PROGRESS" in capsys.readouterr().out


def test_retry_final_failure_stop_and_fatal_logs(tmp_path, capsys):
    run_probe("DAILY", tmp_path / "retry", fail_downloads=1)
    retry_output = capsys.readouterr().out
    assert "[WARN][RETRY]" in retry_output
    module = load(PROBES["WEEKLY"], "logging_final_failure")
    configure(module, tmp_path / "final")
    module.ABORT_AFTER_FINAL_FAILURES = 1
    module._run_once(FakeContext(module, fail_reads=module.MAX_ATTEMPTS))
    failure_output = capsys.readouterr().out
    assert "[ERROR][FINAL_FAILURE]" in failure_output
    assert "[STOP][THRESHOLD]" in failure_output
    assert "[ERROR][FATAL]" in failure_output


def test_resource_warning_uses_existing_sample_only(capsys):
    module = load(PROBES["DAILY"], "logging_resource_warning")
    record = {"stage": "route_batch", "available_memory_bytes": 9 * 1024**3,
        "current_working_set_bytes": 1 * 1024**3,
        "peak_working_set_bytes": 1 * 1024**3,
        "process_handle_count": 100, "disk_free_bytes": 200 * 1024**3}
    module._log_resource_record(record)
    output = capsys.readouterr().out
    assert "[WARN][RESOURCE]" in output
    assert "available_memory_bytes" in output


def test_console_output_does_not_participate_in_validation(tmp_path, capsys):
    _module, run_dir = run_probe("WEEKLY", tmp_path)
    assert "COMPLETION" in capsys.readouterr().out
    print("operator-only console noise")
    validator = load(VALIDATOR_PATH, "validator_ignores_console")
    assert validator.validate_run(run_dir)["status"] == "VALIDATION_PASS"


def test_common_output_schema_is_consistent(tmp_path):
    summaries = []
    calls = []
    resources = []
    for kind in PROBES:
        _module, run_dir = run_probe(kind, tmp_path / kind.lower())
        summaries.append(json.loads((run_dir / "summary.json").read_text("utf-8")))
        calls.append(json.loads((run_dir / "calls.jsonl").read_text("utf-8").splitlines()[0]))
        resources.append(json.loads((run_dir / "resources.jsonl").read_text("utf-8").splitlines()[0]))
    daily_only = {"collection_completed_at", "collection_wall_seconds",
        "post_collection_observation_seconds", "post_collection_handle_samples",
        "starting_process_handle_count", "max_process_handle_count_observed",
        "max_process_handle_timestamp", "max_process_handle_stage",
        "max_process_handle_period", "max_process_handle_adjustment",
        "max_process_handle_batch_index", "collection_end_process_handle_count",
        "post_collection_handle_count_60s", "handle_drop_from_peak_to_60s",
        "handle_drop_fraction_from_peak_to_60s", "handle_tail_trend"}
    assert set(summaries[0]) - daily_only == set(summaries[1]) == set(summaries[2])
    daily_timing_only = {"collection_wall_seconds",
        "post_collection_observation_seconds", "total_wall_seconds"}
    assert (set(summaries[0]["timing"]) - daily_timing_only ==
            set(summaries[1]["timing"]) == set(summaries[2]["timing"]))
    assert len({tuple(sorted(value)) for value in calls}) == 1
    assert set(resources[0]) - {"offset_seconds"} == set(resources[1]) == set(resources[2])


def test_task_date_contracts_reject_invalid_ranges():
    daily = load(PROBES["DAILY"], "bad_daily")
    daily.TARGET_START_DATE = "20260827"
    with pytest.raises(ValueError, match="identical"):
        daily._validate_config()
    monthly = load(PROBES["MONTHLY"], "bad_monthly")
    monthly.TARGET_END_DATE = "20260801"
    with pytest.raises(ValueError, match="calendar month"):
        monthly._validate_config()


def _approved_thresholds():
    return {"qmt_unresponsive_seconds": 120,
        "min_available_memory_bytes": 8 * 1024**3,
        "max_current_working_set_bytes": 4 * 1024**3,
        "max_peak_working_set_bytes": 6 * 1024**3,
        "max_process_handle_count": None,
        "min_disk_free_bytes": 100 * 1024**3,
        "max_consecutive_final_failures": 3, "max_batch_seconds": 60,
        "max_task_seconds": 8 * 60 * 60,
        "stop_on_resource_sampling_error": True,
        "stop_on_evidence_write_error": True}


def _approved_stability():
    return {"download_recovered_retry_rate_max": 0.005,
        "read_recovered_retry_rate_max": 0.005,
        "download_final_failures_required": 0,
        "read_final_failures_required": 0}


def test_daily_default_full_market_configuration_is_frozen():
    module = load(PROBES["DAILY"], "daily_frozen_full_config")
    assert module.UNIVERSE_SOURCE == "sector"
    assert module.FULL_MARKET_CONFIRM == module.FULL_MARKET_CONFIRM_REQUIRED
    assert module.EXPECTED_UNIVERSE_COUNT == 5555
    assert module.EXPECTED_UNIVERSE_SHA256 == (
        "fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974"
    )
    assert module.SCALE_WAIVER_BASIS == (
        "historical_5216_symbols_24_routes_same_environment"
    )
    assert module.STOP_THRESHOLDS_APPROVAL_STATUS == "APPROVED"
    assert module.STOP_THRESHOLDS == {
        "qmt_unresponsive_seconds": 120,
        "min_available_memory_bytes": 8 * 1024**3,
        "max_current_working_set_bytes": 4 * 1024**3,
        "max_peak_working_set_bytes": 6 * 1024**3,
        "max_process_handle_count": None,
        "min_disk_free_bytes": 100 * 1024**3,
        "max_consecutive_final_failures": 3,
        "max_batch_seconds": 60,
        "max_task_seconds": 8 * 60 * 60,
        "stop_on_resource_sampling_error": True,
        "stop_on_evidence_write_error": True,
    }
    assert module.RUN_LABEL == "daily_full_20260828_v2_final"
    assert module.PROCESS_HANDLE_POLICY == "OBSERVE_ONLY"
    assert module.HANDLE_POLICY_BASIS == (
        "v1_resource_stop_plus_repeat_unique_and_fixed_18_route_diagnostics")
    assert module.POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS == (
        0.0, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0)
    assert module.STABILITY_ACCEPTANCE_APPROVAL_STATUS == "APPROVED"
    assert module.STABILITY_ACCEPTANCE == _approved_stability()
    module._validate_config()


def test_weekly_monthly_do_not_inherit_daily_stability_acceptance():
    for kind in ("WEEKLY", "MONTHLY"):
        module = load(PROBES[kind], "stability_not_inherited_" + kind.lower())
        assert module.STABILITY_ACCEPTANCE_APPROVAL_STATUS != "APPROVED"
        assert module.STABILITY_ACCEPTANCE[
            "download_recovered_retry_rate_max"] is None
        assert module.STABILITY_ACCEPTANCE["read_recovered_retry_rate_max"] is None
        assert not hasattr(module, "PROCESS_HANDLE_POLICY")
        assert not hasattr(module, "POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS")


def _arm_daily_full(module):
    module.RUN_SCOPE = "FULL_MARKET"
    module.RUN_LABEL = "daily_full_20260828_v2_final"
    module.UNIVERSE_SOURCE = "sector"
    module.SECTOR_NAMES = ("沪深A股", "京市A股")
    module.SYMBOL_LIMIT = 0
    module.READ_BATCH_SIZE = 10
    module.ALLOW_FULL_MARKET = True
    module.FULL_MARKET_CONFIRM = module.FULL_MARKET_CONFIRM_REQUIRED
    module.STOP_THRESHOLDS_APPROVAL_STATUS = "APPROVED"
    module.STOP_THRESHOLDS = _approved_thresholds()


def test_scope_unlock_overwrite_and_empty_sector_guards(tmp_path):
    module = load(PROBES["DAILY"], "guards")
    module.RUN_SCOPE = "FULL_MARKET"
    module.ALLOW_FULL_MARKET = False
    with pytest.raises(RuntimeError, match="FULL_MARKET"):
        module._validate_config()
    module.SYMBOL_LIMIT = 1
    module.UNIVERSE_SOURCE = "sector"
    class Empty:
        def get_stock_list_in_sector(self, _sector):
            return []
    with pytest.raises(RuntimeError, match="sector is empty"):
        module._load_symbols(Empty())
    run_dir = configure(module, tmp_path)
    run_dir.mkdir(parents=True)
    with pytest.raises(RuntimeError, match="output exists"):
        module._run_once(FakeContext(module))


def test_daily_full_market_unlock_and_frozen_universe_guards():
    module = load(PROBES["DAILY"], "full_unlock")
    _arm_daily_full(module)
    module._validate_config()
    correct = {"selected_count": 5555,
        "sha256": module.EXPECTED_UNIVERSE_SHA256,
        "sources": [{"type": "sector", "name": "沪深A股", "count": 5216},
                    {"type": "sector", "name": "京市A股", "count": 339}]}
    module._validate_actual_universe(correct)
    wrong_count = dict(correct, selected_count=5554)
    with pytest.raises(RuntimeError, match="count"):
        module._validate_actual_universe(wrong_count)
    wrong_sha = dict(correct, sha256="0" * 64)
    with pytest.raises(RuntimeError, match="SHA"):
        module._validate_actual_universe(wrong_sha)


def test_approved_stop_thresholds_are_snapshotted_and_enforced():
    module = load(PROBES["DAILY"], "threshold_enforcement")
    _arm_daily_full(module)
    module._validate_config()
    assert module._new_summary()["config"]["stop_thresholds"] == _approved_thresholds()
    record = {"errors": [], "available_memory_bytes": 16 * 1024**3,
        "current_working_set_bytes": 5 * 1024**3,
        "peak_working_set_bytes": 5 * 1024**3,
        "process_handle_count": 9000, "disk_free_bytes": 200 * 1024**3}
    with pytest.raises(RuntimeError, match="current_working_set_bytes"):
        module._enforce_resource_thresholds(record)
    with pytest.raises(RuntimeError, match="batch"):
        module._enforce_batch_duration(61)


def test_daily_v2_handle_is_observed_but_not_a_stop_threshold():
    module = load(PROBES["DAILY"], "daily_handle_observe_only")
    _arm_daily_full(module)
    module._validate_config()
    safe = {"errors": [], "available_memory_bytes": 16 * 1024**3,
        "current_working_set_bytes": 2 * 1024**3,
        "peak_working_set_bytes": 3 * 1024**3,
        "process_handle_count": 50000,
        "disk_free_bytes": 200 * 1024**3}
    module._enforce_resource_thresholds(safe)
    unsafe = dict(safe, available_memory_bytes=7 * 1024**3)
    with pytest.raises(RuntimeError, match="available_memory_bytes"):
        module._enforce_resource_thresholds(unsafe)


def test_daily_v2_cooldown_schedule_is_cumulative_and_has_no_qmt_dependency(
        monkeypatch):
    module = load(PROBES["DAILY"], "daily_cooldown_schedule")
    module._HANDLE_OBSERVATION = module._new_handle_observation()
    module._HANDLE_OBSERVATION["max_process_handle_count_observed"] = 12000
    clock = {"now": 100.0}
    sleeps = []
    offsets = []

    def perf_counter():
        return clock["now"]

    def sleep(seconds):
        sleeps.append(seconds)
        clock["now"] += seconds

    def sample(_output_dir, stage, period=None, adjustment=None,
               batch_index=None, offset_seconds=None):
        offsets.append(offset_seconds)
        return {"timestamp": "test", "stage": stage, "period": period,
            "adjustment": adjustment, "batch_index": batch_index,
            "offset_seconds": offset_seconds,
            "process_handle_count": 9000,
            "current_working_set_bytes": 2 * 1024**3,
            "available_memory_bytes": 16 * 1024**3}

    monkeypatch.setattr(module.time, "perf_counter", perf_counter)
    monkeypatch.setattr(module.time, "sleep", sleep)
    monkeypatch.setattr(module, "_sample_resource", sample)
    monkeypatch.setattr(module, "_log", lambda *_args: None)
    samples = module._post_collection_cooldown("unused")
    assert tuple(offsets) == module.POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS
    assert samples[-1]["offset_seconds"] == 60.0
    assert sum(sleeps) == pytest.approx(60.0)
    assert clock["now"] == pytest.approx(160.0)
    assert "C" not in module._post_collection_cooldown.__code__.co_varnames


def test_daily_v2_collection_timing_excludes_cooldown(monkeypatch):
    module = load(PROBES["DAILY"], "daily_timing_boundaries")
    module._TIMING = module._new_timing()
    monkeypatch.setattr(module.time, "perf_counter", lambda: 200.0)
    module._finish_timing(100.0, collection_wall_seconds=39.0,
                          post_collection_observation_seconds=60.0)
    assert module._TIMING["collection_wall_seconds"] == 39.0
    assert module._TIMING["post_collection_observation_seconds"] == 60.0
    assert module._TIMING["total_wall_seconds"] == 100.0
    assert module._TIMING["wall_seconds"] == 100.0


def _daily_v2_resource_evidence(validator):
    base = {"timestamp": "2026-08-29T15:30:00", "task_kind": "DAILY",
        "period": None, "adjustment": None, "batch_index": None,
        "current_working_set_bytes": 2 * 1024**3,
        "peak_working_set_bytes": 3 * 1024**3,
        "available_memory_bytes": 16 * 1024**3,
        "disk_free_bytes": 200 * 1024**3, "errors": []}
    records = [dict(base, stage="run_start", process_handle_count=4500,
                    offset_seconds=None),
        dict(base, stage="route_batch", period="1m", adjustment="none",
             batch_index=116, process_handle_count=12000,
             offset_seconds=None)]
    cooldown = []
    for index, offset in enumerate(validator.DAILY_V2_COOLDOWN_OFFSETS):
        record = dict(base, stage="post_collection_cooldown",
            process_handle_count=9000 - index * 250,
            offset_seconds=offset,
            timestamp="2026-08-29T15:31:{:02d}".format(min(int(offset), 59)))
        records.append(record)
        cooldown.append({"offset_seconds": offset,
            "process_handle_count": record["process_handle_count"],
            "current_working_set_bytes": record["current_working_set_bytes"],
            "available_memory_bytes": record["available_memory_bytes"],
            "timestamp": record["timestamp"]})
    count_60 = cooldown[-1]["process_handle_count"]
    summary = {"task_kind": "DAILY", "collection_wall_seconds": 100.0,
        "config": {"run_scope": "FULL_MARKET",
                   "stop_thresholds": dict(validator.DAILY_V2_STOP_THRESHOLDS)},
        "starting_process_handle_count": 4500,
        "max_process_handle_count_observed": 12000,
        "max_process_handle_timestamp": "2026-08-29T15:30:00",
        "max_process_handle_stage": "route_batch",
        "max_process_handle_period": "1m",
        "max_process_handle_adjustment": "none",
        "max_process_handle_batch_index": 116,
        "collection_end_process_handle_count": cooldown[0][
            "process_handle_count"],
        "post_collection_handle_samples": cooldown,
        "post_collection_handle_count_60s": count_60,
        "handle_drop_from_peak_to_60s": 12000 - count_60,
        "handle_drop_fraction_from_peak_to_60s":
            (12000 - count_60) / 12000.0,
        "handle_tail_trend": "DECREASING"}
    return summary, records


def test_validator_rebuilds_daily_v2_handle_peak_without_numeric_handle_gate():
    validator = load(VALIDATOR_PATH, "validator_daily_v2_handles")
    summary, records = _daily_v2_resource_evidence(validator)
    report = {"checks": [], "errors": [], "warnings": []}
    validator._validate_daily_v2_resources(summary, records, report)
    assert not report["errors"]
    assert summary["max_process_handle_count_observed"] > 8000


def test_validator_keeps_non_handle_resource_thresholds_hard():
    validator = load(VALIDATOR_PATH, "validator_daily_v2_other_resources")
    summary, records = _daily_v2_resource_evidence(validator)
    records[2]["current_working_set_bytes"] = 5 * 1024**3
    report = {"checks": [], "errors": [], "warnings": []}
    validator._validate_daily_v2_resources(summary, records, report)
    assert any(item["check"] == "daily_v2_non_handle_resource_thresholds"
               for item in report["errors"])


@pytest.mark.parametrize("change", ["confirm", "batch", "threshold",
                                     "run_label", "qmt_contract"])
def test_daily_full_market_rejects_incomplete_unlock(change):
    module = load(PROBES["DAILY"], "full_incomplete_" + change)
    _arm_daily_full(module)
    if change == "confirm":
        module.FULL_MARKET_CONFIRM = ""
    elif change == "batch":
        module.READ_BATCH_SIZE = 9
    elif change == "run_label":
        module.RUN_LABEL = "daily_full_changed"
    elif change == "qmt_contract":
        module.RETRY_DELAY_SECONDS = 0.5
    else:
        module.STOP_THRESHOLDS["max_task_seconds"] = "PENDING_APPROVAL"
    with pytest.raises((RuntimeError, ValueError)):
        module._validate_config()


@pytest.mark.parametrize("kind", ["WEEKLY", "MONTHLY"])
def test_weekly_monthly_do_not_inherit_daily_full_market_waiver(kind):
    module = load(PROBES[kind], "no_daily_waiver_" + kind.lower())
    _arm_daily_full(module)
    module.RUN_LABEL = kind.lower() + "_full_test"
    with pytest.raises(RuntimeError, match="not approved"):
        module._validate_config()


def test_retry_recovery_and_split_timing(tmp_path):
    _module, run_dir = run_probe("DAILY", tmp_path, fail_downloads=1,
                                 fail_reads=1)
    summary = json.loads((run_dir / "summary.json").read_text("utf-8"))
    assert summary["call_aggregates"]["download"]["first_attempt_failures"] == 1
    assert summary["call_aggregates"]["download"]["recovered_retry_successes"] == 1
    assert summary["call_aggregates"]["read"]["first_attempt_failures"] == 1
    assert summary["call_aggregates"]["read"]["recovered_retry_successes"] == 1
    assert summary["timing"]["serialize_seconds"] >= 0
    assert summary["timing"]["hash_seconds"] >= 0
    assert summary["timing"]["accounted_seconds"] >= 0


def test_final_failure_is_preserved(tmp_path):
    module = load(PROBES["WEEKLY"], "final_failure")
    run_dir = configure(module, tmp_path, fail_downloads=module.MAX_ATTEMPTS)
    module._run_once(FakeContext(module))
    summary = json.loads((run_dir / "summary.json").read_text("utf-8"))
    assert summary["call_aggregates"]["download"]["final_failures"] == 1
    assert summary["anomaly_counts"]["download_final_failures"] == 1


def test_download_final_failure_is_hard_validation_failure(tmp_path):
    module = load(PROBES["WEEKLY"], "download_final_validation")
    run_dir = configure(module, tmp_path, fail_downloads=module.MAX_ATTEMPTS)
    module._run_once(FakeContext(module))
    validator = load(VALIDATOR_PATH, "validator_download_final")
    report = validator.validate_run(run_dir)
    assert report["status"] == "VALIDATION_FAIL"
    assert any(item["check"] == "call_final_failures"
               for item in report["errors"])
    evidence = [{"symbol": "688449.SH", "target_start_date": "20260824",
        "target_end_date": "20260828",
        "classification": "SUSPENDED_ENTIRE_PERIOD",
        "evidence_reference": "status-snapshot"}]
    (run_dir / "symbol_exceptions.json").write_text(json.dumps(evidence),
                                                     encoding="utf-8")
    report = validator.validate_run(run_dir)
    assert report["status"] == "VALIDATION_FAIL"
    assert any(item["check"] == "call_final_failures"
               for item in report["errors"])


def test_non_windows_resource_api_returns_null_without_crash(monkeypatch):
    module = load(PROBES["DAILY"], "resource_null")
    monkeypatch.setattr(module.os, "name", "posix")
    values, errors = module._windows_resources()
    assert all(value is None for value in values.values())
    assert errors == ["windows_process_api_unavailable"]


def test_legal_empty_requires_exact_external_evidence(tmp_path):
    _module, run_dir = run_probe("DAILY", tmp_path, empty=True)
    validator = load(VALIDATOR_PATH, "validator_empty_evidence")
    assert validator.validate_run(run_dir)["status"] == "VALIDATION_FAIL"
    evidence = [{"symbol": "688449.SH", "target_start_date": "20260828",
        "target_end_date": "20260828", "classification": "NOT_LISTED_YET",
        "evidence_reference": "broker-security-status-snapshot-001"}]
    (run_dir / "symbol_exceptions.json").write_text(json.dumps(evidence),
                                                     encoding="utf-8")
    assert validator.validate_run(run_dir)["status"] == "VALIDATION_PASS"


@pytest.mark.parametrize("classification", ["UNKNOWN_EMPTY", "PERMISSION_ERROR",
                                              "PLACEHOLDER"])
def test_illegal_empty_classification_cannot_pass(classification, tmp_path):
    _module, run_dir = run_probe("DAILY", tmp_path, empty=True)
    evidence = [{"symbol": "688449.SH", "target_start_date": "20260828",
        "target_end_date": "20260828", "classification": classification,
        "evidence_reference": "status-snapshot"}]
    (run_dir / "symbol_exceptions.json").write_text(json.dumps(evidence),
                                                     encoding="utf-8")
    validator = load(VALIDATOR_PATH, "validator_bad_class_" + classification)
    assert validator.validate_run(run_dir)["status"] == "VALIDATION_FAIL"


@pytest.mark.parametrize("hard_failure", ["hash", "schema", "route",
                                           "final_failure"])
def test_exception_file_cannot_waive_hard_failure(hard_failure, tmp_path):
    _module, run_dir = run_probe("DAILY", tmp_path)
    summary_path = run_dir / "summary.json"
    summary = json.loads(summary_path.read_text("utf-8"))
    if hard_failure == "hash":
        summary["routes"][0]["batches"][0]["sha256"] = "0" * 64
    elif hard_failure == "schema":
        summary["routes"][0]["batches"][0]["fields"] = ["wrong"]
    elif hard_failure == "route":
        summary["routes"].pop()
    else:
        summary["routes"][0]["final_failures"] = [{"error": "QMT failed"}]
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    evidence = [{"symbol": "688449.SH", "target_start_date": "20260828",
        "target_end_date": "20260828", "classification": "NOT_LISTED_YET",
        "evidence_reference": "status-snapshot"}]
    (run_dir / "symbol_exceptions.json").write_text(json.dumps(evidence),
                                                     encoding="utf-8")
    validator = load(VALIDATOR_PATH, "validator_exception_" + hard_failure)
    assert validator.validate_run(run_dir)["status"] == "VALIDATION_FAIL"


@pytest.mark.parametrize("failure", [None, "count", "sha", "sector"])
def test_validator_checks_frozen_full_market_scope(failure):
    validator = load(VALIDATOR_PATH, "validator_full_scope_" + str(failure))
    universe = [f"{index:06d}.SZ" for index in range(5555)]
    digest = hashlib.sha256(("\n".join(universe) + "\n").encode()).hexdigest()
    summary = {"task_kind": "DAILY",
        "run_label": "daily_full_20260828_v2_final",
        "symbol_count": 5555,
        "universe": {"sha256": digest, "sources": [
            {"type": "sector", "name": "沪深A股", "count": 5216},
            {"type": "sector", "name": "京市A股", "count": 339}]},
        "config": {"run_scope": "FULL_MARKET", "universe_source": "sector",
            "symbol_limit": 0, "read_batch_size": 10,
            "allow_full_market": True, "full_market_confirmed": True,
            "expected_universe_count": 5555,
            "expected_universe_sha256": digest,
            "scale_waiver_basis": validator.DAILY_WAIVER,
            "process_handle_policy": "OBSERVE_ONLY",
            "handle_policy_basis": validator.DAILY_V2_HANDLE_POLICY_BASIS,
            "stop_thresholds_approval_status": "APPROVED",
            "stop_thresholds": _approved_thresholds(),
            "stability_acceptance_approval_status": "APPROVED",
            "stability_acceptance": _approved_stability()}}
    if failure == "count":
        universe.pop()
    elif failure == "sha":
        summary["config"]["expected_universe_sha256"] = "0" * 64
    elif failure == "sector":
        summary["universe"]["sources"].pop()
    report = {"checks": [], "errors": [], "warnings": []}
    validator._validate_scope(summary, universe, report)
    assert (not report["errors"]) is (failure is None)


def _call_records(kind, logical_calls, recovered):
    records = []
    for index in range(logical_calls):
        key = {"call_type": kind, "contract_period": "1d",
            "adjustment": None if kind == "download" else "none",
            "symbol": "{:06d}.SZ".format(index) if kind == "download" else None,
            "batch_id": None if kind == "download" else "batch-{:06d}".format(index),
            "retry_sleep_seconds": 0.0}
        if index < recovered:
            records.append(dict(key, attempt=1, success=False, is_retry=False))
            records.append(dict(key, attempt=2, success=True, is_retry=True))
        else:
            records.append(dict(key, attempt=1, success=True, is_retry=False))
    return records


@pytest.mark.parametrize("kind", ["download", "read"])
@pytest.mark.parametrize("logical_calls,passes", [(201, True), (200, True),
                                                    (199, False)])
def test_full_market_recovered_retry_rate_acceptance(kind, logical_calls, passes):
    validator = load(VALIDATOR_PATH,
                     "validator_stability_{}_{}".format(kind, logical_calls))
    reconstructed = {
        "download": validator._call_counter(
            _call_records("download", 200, 0), "download"),
        "read": validator._call_counter(_call_records("read", 200, 0), "read"),
    }
    reconstructed[kind] = validator._call_counter(
        _call_records(kind, logical_calls, 1), kind)
    summary = {"config": {"run_scope": "FULL_MARKET",
        "stability_acceptance_approval_status": "APPROVED",
        "stability_acceptance": _approved_stability()}}
    report = {"checks": [], "errors": [], "warnings": [], "stats": {}}
    validator._validate_stability_acceptance(summary, reconstructed, report)
    assert (not report["errors"]) is passes
    assert report["stats"]["call_stability"][kind]["logical_calls"] == logical_calls


@pytest.mark.parametrize("kind", ["DAILY", "WEEKLY", "MONTHLY"])
def test_minimal_valid_run_passes_validation(kind, tmp_path):
    _module, run_dir = run_probe(kind, tmp_path)
    validator = load(VALIDATOR_PATH, "validator_" + kind.lower())
    before = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
              for path in run_dir.glob("*.csv")}
    report = validator.validate_run(run_dir)
    after = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
             for path in run_dir.glob("*.csv")}
    assert report["status"] == "VALIDATION_PASS", report["errors"]
    assert before == after
    saved = json.loads((run_dir / "validation.json").read_text("utf-8"))
    assert saved["status"] == "VALIDATION_PASS"


@pytest.mark.parametrize("failure", ["placeholder", "zero", "empty", "missing",
                                     "hash", "schema", "duplicate"])
def test_validator_hard_failures(failure, tmp_path):
    _module, run_dir = run_probe("WEEKLY", tmp_path)
    summary_path = run_dir / "summary.json"
    summary = json.loads(summary_path.read_text("utf-8"))
    first_batch = summary["routes"][0]["batches"][0]
    csv_path = run_dir / first_batch["file"]
    frame = pd.read_csv(csv_path, dtype={"qmt_symbol": "string",
                                        "qmt_index": "string"})
    if failure == "placeholder":
        frame.loc[0, "qmt_index"] = "19700101"
    elif failure == "zero":
        frame.loc[0, ["open", "high", "low", "close", "volume"]] = 0
    elif failure == "empty":
        summary["routes"][0]["empty_symbols"] = ["688449.SH"]
    elif failure == "missing":
        summary["routes"][0]["missing_symbols"] = ["688449.SH"]
    elif failure == "hash":
        first_batch["sha256"] = "0" * 64
    elif failure == "schema":
        frame = frame.drop(columns=["volume"])
    elif failure == "duplicate":
        frame = pd.concat([frame, frame], ignore_index=True)
    if failure in {"placeholder", "zero", "schema", "duplicate"}:
        frame.to_csv(csv_path, index=False)
        first_batch["bytes"] = csv_path.stat().st_size
        first_batch["sha256"] = hashlib.sha256(csv_path.read_bytes()).hexdigest()
        first_batch["rows"] = len(frame)
        first_batch["fields"] = list(frame.columns)
        summary["routes"][0]["rows"] = len(frame)
        summary["routes"][0]["bytes"] = csv_path.stat().st_size
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    validator = load(VALIDATOR_PATH, "validator_fail_" + failure)
    report = validator.validate_run(run_dir)
    assert report["status"] == "VALIDATION_FAIL"


def test_legacy_contract_fails_clearly(tmp_path):
    (tmp_path / "summary.json").write_text(json.dumps({"status": "completed"}),
                                           encoding="utf-8")
    validator = load(VALIDATOR_PATH, "validator_legacy")
    report = validator.validate_run(tmp_path)
    assert report["status"] == "VALIDATION_FAIL"
    assert any("legacy/incompatible" in str(item) for item in report["errors"])


@pytest.mark.parametrize("kind,label", [
    ("WEEKLY", "20260817"),
    ("MONTHLY", "20260715"),
    ("MONTHLY", "20260930"),
])
def test_validator_rejects_abnormal_weekly_monthly_labels(kind, label, tmp_path):
    _module, run_dir = run_probe(kind, tmp_path)
    summary_path = run_dir / "summary.json"
    summary = json.loads(summary_path.read_text("utf-8"))
    batch = summary["routes"][0]["batches"][0]
    csv_path = run_dir / batch["file"]
    frame = pd.read_csv(csv_path, dtype={"qmt_symbol": "string",
                                        "qmt_index": "string"})
    frame.loc[0, "qmt_index"] = label
    frame.to_csv(csv_path, index=False)
    batch["bytes"] = csv_path.stat().st_size
    batch["sha256"] = hashlib.sha256(csv_path.read_bytes()).hexdigest()
    summary["routes"][0]["bytes"] = csv_path.stat().st_size
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    validator = load(VALIDATOR_PATH, "validator_label_" + kind + label)
    assert validator.validate_run(run_dir)["status"] == "VALIDATION_FAIL"


@pytest.mark.parametrize("evidence_file", ["calls.jsonl", "resources.jsonl"])
def test_validator_rejects_malformed_jsonl(evidence_file, tmp_path):
    _module, run_dir = run_probe("DAILY", tmp_path)
    (run_dir / evidence_file).write_text("not-json\n", encoding="utf-8")
    validator = load(VALIDATOR_PATH, "validator_malformed_" + evidence_file)
    assert validator.validate_run(run_dir)["status"] == "VALIDATION_FAIL"
