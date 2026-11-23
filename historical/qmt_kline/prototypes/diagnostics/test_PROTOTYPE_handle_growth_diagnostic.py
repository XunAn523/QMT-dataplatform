from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path


HERE = Path(__file__).parent
DIAGNOSTIC = HERE / "PROTOTYPE_diagnose_qmt_handle_growth.py"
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


def test_handle_diagnostic_is_ascii_and_has_no_download_path():
    raw = DIAGNOSTIC.read_bytes()
    assert raw.splitlines()[0] == b"#coding:gbk"
    text = raw.decode("ascii")
    compile(raw, str(DIAGNOSTIC), "exec")
    assert "TASK_MODE" not in text
    assert "download_history_data" not in text
    module = load(DIAGNOSTIC, "handle_diag_contract")
    assert module.RUN_DOWNLOAD is False
    assert module.PERIOD == "1m"
    assert module.ADJUSTMENT == "none"
    assert module.BATCH_SIZE == 10


def test_fake_context_diagnostic_contract_and_output(tmp_path, capsys):
    before = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
              for path in FORMAL_PROBES}
    module = load(DIAGNOSTIC, "handle_diag_fake")
    symbols = ["{:06d}.SZ".format(index) for index in range(5555)]
    module.EXPECTED_UNIVERSE_SHA256 = module._symbol_hash(sorted(symbols))
    module.REPEAT_CALLS = 3
    module.UNIQUE_MAX_BATCHES = 2
    module.REPEAT_PROGRESS_EVERY_CALLS = 2
    module.UNIQUE_PROGRESS_EVERY_BATCHES = 1
    module.AFTER_WAIT_SECONDS = 0
    module.DIAGNOSTIC_MAX_HANDLE_COUNT = 100000
    module.DIAGNOSTIC_MIN_AVAILABLE_MEMORY_BYTES = 1
    module.DIAGNOSTIC_MAX_CURRENT_WORKING_SET_BYTES = 1000000000
    module.OUTPUT_ROOT = str(tmp_path)
    module.RUN_LABEL = "fake_handle_diag"
    state = {"handles": 100}

    def sample(point):
        if point == "immediately_after_get_market_data_ex":
            state["handles"] += 3
        return {"sample_point": point, "timestamp": "test",
            "process_handle_count": state["handles"],
            "current_working_set_bytes": 1000,
            "peak_working_set_bytes": 2000,
            "available_memory_bytes": 1000000, "errors": []}

    module._resource_sample = sample
    context = FakeContext(symbols)
    module._run_once(context)
    run_dir = tmp_path / module.RUN_LABEL
    assert len(context.calls) == 5
    for fields, batch, kwargs in context.calls:
        assert fields == []
        assert len(batch) == 10
        assert kwargs == {"period": "1m", "start_time": "20260828",
            "end_time": "20260828", "count": -1,
            "dividend_type": "none", "fill_data": False,
            "subscribe": False}
    assert {path.name for path in run_dir.iterdir()} == {
        "diagnostic.jsonl", "summary.json"}
    assert not list(run_dir.glob("*.csv"))
    records = [json.loads(line) for line in
               (run_dir / "diagnostic.jsonl").read_text("utf-8").splitlines()]
    assert len(records) == 5
    assert set(records[0]["samples"]) == {
        "before_get_market_data_ex", "immediately_after_get_market_data_ex",
        "after_data_inspection", "after_del", "after_gc", "after_wait"}
    summary = json.loads((run_dir / "summary.json").read_text("utf-8"))
    assert summary["status"] == "DIAGNOSTIC_COMPLETE"
    assert summary["run_download"] is False
    assert summary["repeat_calls_completed"] == 3
    assert summary["unique_batches_completed"] == 2
    for key in ("repeated_same_batch_handle_slope",
                "unique_batches_handle_slope", "handle_release_after_del",
                "handle_release_after_gc", "handle_release_after_wait",
                "approximately_linear_with_unique_symbols",
                "approximately_linear_with_call_count"):
        assert key in summary
    output = capsys.readouterr().out
    assert output.count("[HANDLE_DIAG][REPEAT]") == 2
    assert output.count("[HANDLE_DIAG][UNIQUE]") == 2
    after = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
             for path in FORMAL_PROBES}
    assert after == before


def test_diagnostic_safety_stop_is_independent():
    module = load(DIAGNOSTIC, "handle_diag_safety")
    module.DIAGNOSTIC_MAX_HANDLE_COUNT = 200
    record = {"samples": {"after_wait": None, "after_gc": {
        "errors": [], "process_handle_count": 200,
        "available_memory_bytes": 100 * 1024**3,
        "current_working_set_bytes": 1}}}
    try:
        module._check_diagnostic_safety(record)
    except module.DiagnosticStop as exc:
        assert "diagnostic_handle_limit_reached" in str(exc)
    else:
        raise AssertionError("diagnostic safety limit did not stop")
