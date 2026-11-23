from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path


HERE = Path(__file__).parent
DIAGNOSTIC = HERE / "PROTOTYPE_diagnose_qmt_handle_growth_routes.py"
FORMAL_PROBES = (
    HERE.parent / "feasibility" / "PROTOTYPE_full_market_feasibility.py",
    HERE.parent / "feasibility" / "PROTOTYPE_full_market_weekly_feasibility.py",
    HERE.parent / "feasibility" / "PROTOTYPE_full_market_monthly_feasibility.py",
)


def load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class FakeFrame:
    columns = ("open", "high", "low", "close", "volume")

    def __len__(self):
        return 1


class FakeContext:
    def __init__(self, symbols):
        self.symbols = symbols
        self.calls = []
        self.sector_calls = 0

    def get_stock_list_in_sector(self, _sector):
        midpoint = len(self.symbols) // 2
        self.sector_calls += 1
        return (self.symbols[:midpoint] if self.sector_calls == 1
                else self.symbols[midpoint:])

    def get_market_data_ex(self, fields, batch, **kwargs):
        self.calls.append((list(fields), list(batch), dict(kwargs)))
        return {symbol: FakeFrame() for symbol in batch}


def _symbols():
    return ["{:06d}.SZ".format(index) for index in range(5555)]


def _sample_factory(module, initial_handles=100, growth_per_call=3):
    state = {"handles": initial_handles}

    def sample(point, _output_dir):
        if point == "immediately_after_get_market_data_ex":
            state["handles"] += growth_per_call
        return {"sample_point": point, "timestamp": "test",
            "process_handle_count": state["handles"],
            "current_working_set_bytes": 1000,
            "peak_working_set_bytes": 2000,
            "available_memory_bytes": 100 * 1024**3,
            "disk_free_bytes": 500 * 1024**3, "errors": []}

    module._resource_sample = sample
    return state


def _prepare(module, tmp_path, label):
    symbols = _symbols()
    module.EXPECTED_UNIVERSE_SHA256 = module._symbol_hash(sorted(symbols))
    module.AFTER_WAIT_SECONDS = 0
    module.AFTER_ROUTE_WAIT_SECONDS = 0
    module.DIAGNOSTIC_MAX_HANDLE_COUNT = 100000
    module.DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES = 1
    module.DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES = 1000000000
    module.OUTPUT_ROOT = str(tmp_path)
    module.RUN_LABEL = label
    return symbols


def test_route_diagnostic_static_contract_is_ascii_and_isolated():
    raw = DIAGNOSTIC.read_bytes()
    assert raw.splitlines()[0] == b"#coding:gbk"
    text = raw.decode("ascii")
    compile(raw, str(DIAGNOSTIC), "exec")
    assert "TASK_MODE" not in text
    assert "download_history_data" not in text
    assert "to_csv" not in text
    module = load(DIAGNOSTIC, "route_diag_contract")
    assert module.RUN_DOWNLOAD is False
    assert module.FIXED_SYMBOL_COUNT == 40
    assert module.BATCH_SIZE == 10
    assert module.AFTER_WAIT_SECONDS == 0.5
    assert module.AFTER_ROUTE_WAIT_SECONDS == 2.0
    assert module.EXPECTED_QMT_READ_LOGICAL_CALLS == 72
    assert module.DIAGNOSTIC_MAX_HANDLE_COUNT == 7500
    assert module.DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES == 10 * 1024**3
    assert module.DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES == 4 * 1024**3


def test_fake_context_runs_fixed_40_symbols_across_exact_18_routes(
        tmp_path, capsys):
    before = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
              for path in FORMAL_PROBES}
    module = load(DIAGNOSTIC, "route_diag_fake")
    symbols = _prepare(module, tmp_path, "fake_route_diag")
    _sample_factory(module)
    context = FakeContext(symbols)
    module._run_once(context)

    expected_routes = [
        (period, adjustment, qmt_adjustment)
        for period in ("1m", "5m", "15m", "30m", "1h", "1d")
        for adjustment, qmt_adjustment in (
            ("none", "none"), ("qfq", "front"), ("hfq", "back"))]
    assert [(route[0], route[2], route[3]) for route in module.ROUTES] == (
        expected_routes)
    assert len(context.calls) == 72
    fixed = sorted(symbols)[:40]
    expected_batches = [fixed[index:index + 10] for index in range(0, 40, 10)]
    actual_route_order = []
    for route_index, (period, _adjustment, qmt_adjustment) in enumerate(
            expected_routes):
        calls = context.calls[route_index * 4:(route_index + 1) * 4]
        assert [call[1] for call in calls] == expected_batches
        actual_route_order.append((calls[0][2]["period"],
                                   calls[0][2]["dividend_type"]))
        for fields, batch, kwargs in calls:
            assert fields == []
            assert len(batch) == 10
            assert kwargs == {"period": period, "start_time": "20260828",
                "end_time": "20260828", "count": -1,
                "dividend_type": qmt_adjustment, "fill_data": False,
                "subscribe": False}
    assert actual_route_order == [(value[0], value[2])
                                  for value in expected_routes]
    assert set(symbol for _fields, batch, _kwargs in context.calls
               for symbol in batch) == set(fixed)

    run_dir = tmp_path / module.RUN_LABEL
    assert {path.name for path in run_dir.iterdir()} == {
        "diagnostic_routes.jsonl", "summary.json"}
    assert not list(run_dir.rglob("*.csv"))
    records = [json.loads(line) for line in
               (run_dir / "diagnostic_routes.jsonl").read_text(
                   "utf-8").splitlines()]
    batches = [value for value in records if value["record_type"] == "batch"]
    routes = [value for value in records
              if value["record_type"] == "route_summary"]
    assert len(batches) == 72
    assert len(routes) == 18
    assert set(batches[0]["samples"]) == {
        "before_get_market_data_ex", "immediately_after_get_market_data_ex",
        "after_data_inspection", "after_del", "after_gc", "after_wait"}
    for route in routes:
        stat = route["route"]
        assert set(("route_start", "route_end_immediate",
                    "route_end_after_gc", "route_end_after_wait")) <= set(stat)
        assert stat["batch_count"] == 4

    summary = json.loads((run_dir / "summary.json").read_text("utf-8"))
    assert summary["run_status"] == "DIAGNOSTIC_COMPLETE"
    assert summary["fixed_symbols"] == fixed
    assert summary["fixed_symbol_count"] == 40
    assert summary["fixed_symbol_sha256"] == module._symbol_hash(fixed)
    assert summary["fixed_symbols_sha256"] == module._symbol_hash(fixed)
    assert summary["actual_universe_count"] == 5555
    assert summary["actual_universe_sha256"] == module.EXPECTED_UNIVERSE_SHA256
    assert summary["route_count"] == 18
    assert summary["routes_completed"] == 18
    assert summary["expected_qmt_read_logical_calls"] == 72
    assert summary["actual_qmt_read_logical_calls"] == 72
    assert summary["starting_handle_count"] is not None
    assert summary["ending_handle_count"] is not None
    assert summary["maximum_handle_count"] is not None
    assert summary["outputs"] == ["diagnostic_routes.jsonl", "summary.json"]
    assert summary["classification"] in {
        "SYMBOL_ONLY_LIKE", "ROUTE_DIMENSION_RELATED",
        "PERIOD_DIMENSION_RELATED", "ADJUSTMENT_DIMENSION_RELATED",
        "MIXED_OR_INCONCLUSIVE", "SAFETY_STOPPED"}
    assert summary["diagnostic_classification"] == summary["classification"]
    assert summary["console_is_machine_evidence"] is False
    for key in ("baseline_route_handle_delta",
                "same_symbols_additional_route_deltas",
                "period_group_deltas", "adjustment_group_deltas",
                "median_route_handle_delta_after_baseline",
                "max_route_handle_delta_after_baseline",
                "handle_release_after_route_gc",
                "handle_release_after_route_wait"):
        assert key in summary
    assert "not leak confirmation" in summary["note"]
    output = capsys.readouterr().out
    assert output.count("[HANDLE_ROUTE_DIAG][BATCH]") == 72
    assert output.count("[HANDLE_ROUTE_DIAG][ROUTE_START]") == 18
    assert output.count("[HANDLE_ROUTE_DIAG][ROUTE_DONE]") == 18
    after = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
             for path in FORMAL_PROBES}
    assert after == before


def test_safety_stop_preserves_jsonl_and_atomic_summary(tmp_path, capsys):
    module = load(DIAGNOSTIC, "route_diag_safety")
    symbols = _prepare(module, tmp_path, "fake_route_diag_safety")
    module.DIAGNOSTIC_MAX_HANDLE_COUNT = 102
    _sample_factory(module, initial_handles=100, growth_per_call=3)
    context = FakeContext(symbols)
    module._run_once(context)

    run_dir = tmp_path / module.RUN_LABEL
    records = (run_dir / "diagnostic_routes.jsonl").read_text(
        "utf-8").splitlines()
    summary = json.loads((run_dir / "summary.json").read_text("utf-8"))
    assert len(context.calls) == 1
    assert len(records) == 1
    assert summary["run_status"] == "SAFETY_STOPPED"
    assert summary["classification"] == "SAFETY_STOPPED"
    assert summary["stop_reason"] == "diagnostic_handle_limit_reached"
    assert summary["safety_trigger"]["route"]["route_index"] == 1
    assert summary["safety_trigger"]["batch_index"] == 1
    assert summary["actual_qmt_read_logical_calls"] == 1
    assert "[HANDLE_ROUTE_DIAG][STOP]" in capsys.readouterr().out


def test_classification_rules_are_conservative_and_console_independent():
    module = load(DIAGNOSTIC, "route_diag_classification")
    route_stats = []
    for index, route in enumerate(module.ROUTES, 1):
        identity = module._route_identity(index, route)
        identity.update({"route_handle_delta_after_wait": 0,
                         "handle_release_after_route_gc": 0,
                         "handle_release_after_route_wait": 0})
        route_stats.append(identity)
    route_stats[0]["route_handle_delta_after_wait"] = 120
    result = module._classify_route_pattern(
        route_stats, "DIAGNOSTIC_COMPLETE")
    assert result["classification"] == "SYMBOL_ONLY_LIKE"
    module._log("BATCH", "operator-only noise")
    assert module._classify_route_pattern(
        route_stats, "DIAGNOSTIC_COMPLETE") == result
    assert result["classification_rules"]["meaning"].endswith(
        "not leak confirmation")
