from __future__ import annotations

import importlib
import sys
import threading
import time
from pathlib import Path

import pytest


SIM_ROOT = Path(__file__).resolve().parent


@pytest.fixture()
def simulator(monkeypatch):
    monkeypatch.setenv("DATA_PLATFORM_QMT_SIMULATOR_ALLOWED", "1")
    monkeypatch.syspath_prepend(str(SIM_ROOT))
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]
    xtdc = importlib.import_module("xtquant.xtdatacenter")
    xtdata = importlib.import_module("xtquant.xtdata")
    controller_type = importlib.import_module(
        "realtime.tests.qmt_simulator.engine"
    ).SimulatorController
    controller = controller_type()
    controller.reset()
    yield xtdc, xtdata, controller
    xtdata.disconnect()
    xtdc.shutdown()
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]


def test_simulator_refuses_accidental_production_import(monkeypatch) -> None:
    monkeypatch.delenv("DATA_PLATFORM_QMT_SIMULATOR_ALLOWED", raising=False)
    monkeypatch.syspath_prepend(str(SIM_ROOT))
    for name in tuple(sys.modules):
        if name == "xtquant" or name.startswith("xtquant."):
            del sys.modules[name]
    with pytest.raises(RuntimeError, match="test-only xtquant simulator"):
        importlib.import_module("xtquant.xtdata")


def test_callbacks_require_the_blocking_run_pump(simulator) -> None:
    xtdc, xtdata, controller = simulator
    xtdc.init()
    assert xtdc.listen(port=(58620, 58650))[1] == 58620
    assert xtdata.connect(port=58620).is_connected()
    observed: list[object] = []
    sid = xtdata.subscribe_quote("600000.SH", period="l2quote", callback=observed.append)
    assert sid > 0
    controller.emit("600000.SH", "l2quote", [{"time": 1}])
    time.sleep(0.03)
    assert observed == []
    runner = threading.Thread(target=xtdata.run, daemon=True)
    runner.start()
    assert controller.wait_until_running()
    deadline = time.monotonic() + 1
    while not observed and time.monotonic() < deadline:
        time.sleep(0.005)
    assert observed == [{"600000.SH": [{"time": 1}]}]
    assert xtdata.unsubscribe_quote(sid) is True
    controller.emit("600000.SH", "l2quote", [{"time": 2}])
    time.sleep(0.03)
    assert len(observed) == 1
    xtdata.disconnect()
    runner.join(1)
    assert not runner.is_alive()


def test_whole_quote_uses_one_handle_and_routes_multiple_symbols(simulator) -> None:
    xtdc, xtdata, controller = simulator
    xtdc.init()
    xtdc.listen()
    xtdata.connect(port=58620)
    observed: list[object] = []
    sid = xtdata.subscribe_whole_quote(
        ["600000.SH", "000001.SZ"], callback=observed.append, timeout_second=30
    )
    assert sid > 0
    assert controller.snapshot()["subscription_ids"] == (sid,)
    runner = threading.Thread(target=xtdata.run, daemon=True)
    runner.start()
    assert controller.wait_until_running()
    controller.emit("600000.SH", "tick", {"time": 1})
    controller.emit("000001.SZ", "tick", {"time": 2})
    deadline = time.monotonic() + 1
    while len(observed) < 2 and time.monotonic() < deadline:
        time.sleep(0.005)
    assert observed == [
        {"600000.SH": {"time": 1}},
        {"000001.SZ": {"time": 2}},
    ]
    assert xtdata.unsubscribe_quote(sid) is True
    xtdata.disconnect()
    runner.join(1)


@pytest.mark.parametrize("result", [0, -1, None, RuntimeError("rejected")])
def test_subscription_failures_are_injectable(simulator, result) -> None:
    xtdc, xtdata, controller = simulator
    xtdc.init()
    xtdc.listen()
    xtdata.connect(port=58620)
    controller.configure(subscription_results=(result,))
    if isinstance(result, BaseException):
        with pytest.raises(RuntimeError, match="rejected"):
            xtdata.subscribe_quote("600000.SH", callback=lambda _: None)
    else:
        assert xtdata.subscribe_quote("600000.SH", callback=lambda _: None) == result


def test_run_failure_and_shutdown_are_observable(simulator) -> None:
    xtdc, xtdata, controller = simulator
    xtdc.init()
    xtdc.listen()
    xtdata.connect(port=58620)
    controller.configure(run_error_after=1)
    xtdata.subscribe_quote("600000.SH", period="tick", callback=lambda _: None)
    controller.emit("600000.SH", "tick", {"time": 1})
    errors: list[BaseException] = []

    def run() -> None:
        try:
            xtdata.run()
        except BaseException as error:
            errors.append(error)

    runner = threading.Thread(target=run)
    runner.start()
    runner.join(1)
    assert errors and "injected xtdata.run failure" in str(errors[0])
    assert controller.snapshot()["run_exited"] is True
