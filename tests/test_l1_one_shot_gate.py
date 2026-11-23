from concurrent.futures import ThreadPoolExecutor
import subprocess
import sys
from threading import Barrier

import pytest

from realtime.intraday_quote_bars.one_shot_gate import GateError, OneShotGate


KEY = dict(trading_date='2026-10-30', symbol='600900.SH', period='1m', label_ns=1793323860000000000)


def test_reservation_persists_across_new_instance_and_never_reissues(tmp_path):
    path = tmp_path / 'one-shot.sqlite'
    gate = OneShotGate.initialize(path, trading_date='2026-10-30', max_entries=3)
    assert gate.reserve(**KEY)
    assert not OneShotGate(path, trading_date='2026-10-30', max_entries=3).reserve(**KEY)
    assert OneShotGate(path, trading_date='2026-10-30', max_entries=3).reserve(**{**KEY, 'period': '5m'})


def test_capacity_fails_closed_without_erasing_existing_decisions(tmp_path):
    gate = OneShotGate.initialize(tmp_path / 'one-shot.sqlite', trading_date='2026-10-30', max_entries=1)
    assert gate.reserve(**KEY)
    assert not gate.reserve(**KEY)
    with pytest.raises(GateError, match='capacity'):
        gate.reserve(**{**KEY, 'symbol': '603601.SH'})
    assert not gate.reserve(**KEY)


def test_capacity_policy_cannot_change_under_same_database(tmp_path):
    path = tmp_path / 'one-shot.sqlite'
    OneShotGate.initialize(path, trading_date='2026-10-30', max_entries=1)
    with pytest.raises(GateError, match='configuration'):
        OneShotGate(path, trading_date='2026-10-30', max_entries=2)


def test_missing_existing_gate_never_silently_creates_or_overwrites(tmp_path):
    path = tmp_path / 'one-shot.sqlite'
    with pytest.raises(GateError):
        OneShotGate(path, trading_date='2026-10-30', max_entries=3)
    OneShotGate.initialize(path, trading_date='2026-10-30', max_entries=3)
    with pytest.raises(GateError):
        OneShotGate.initialize(path, trading_date='2026-10-30', max_entries=3)


def test_deleted_gate_is_not_recreated_by_existing_instance(tmp_path):
    path = tmp_path / 'one-shot.sqlite'
    gate = OneShotGate.initialize(path, trading_date='2026-10-30', max_entries=3)
    assert gate.reserve(**KEY)
    path.unlink()
    with pytest.raises(GateError):
        gate.reserve(**KEY)
    assert not path.exists()


@pytest.mark.parametrize('changes', [dict(trading_date='not-date'), dict(symbol=' '),
                                     dict(period='2m'), dict(period=[]), dict(label_ns=0),
                                     dict(label_ns=True), dict(symbol='X' * 33)])
def test_invalid_key_never_reserves(tmp_path, changes):
    gate = OneShotGate.initialize(tmp_path / 'one-shot.sqlite', trading_date='2026-10-30', max_entries=3)
    with pytest.raises(GateError):
        gate.reserve(**{**KEY, **changes})
    assert gate.reserve(**KEY)


def test_simultaneous_reservations_cannot_both_win(tmp_path):
    path = tmp_path / 'one-shot.sqlite'
    gates = [OneShotGate.initialize(path, trading_date='2026-10-30', max_entries=3),
             OneShotGate(path, trading_date='2026-10-30', max_entries=3)]
    barrier = Barrier(2)

    def run(gate):
        barrier.wait()
        try:
            return gate.reserve(**KEY)
        except GateError:
            return 'busy'

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, gates))
    assert results.count(True) == 1
    assert not OneShotGate(path, trading_date='2026-10-30', max_entries=3).reserve(**KEY)


def test_separate_processes_cannot_both_reserve(tmp_path):
    path = tmp_path / 'one-shot.sqlite'
    OneShotGate.initialize(path, trading_date='2026-10-30', max_entries=3)
    program = '''
import sys
from pathlib import Path
from realtime.intraday_quote_bars.one_shot_gate import GateError, OneShotGate
try:
    gate = OneShotGate(Path(sys.argv[1]), trading_date="2026-10-30", max_entries=3)
    print(int(gate.reserve(trading_date="2026-10-30", symbol="600900.SH", period="1m", label_ns=1793323860000000000)))
except GateError:
    print("busy")
'''
    children = [subprocess.Popen([sys.executable, '-c', program, str(path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(2)]
    outputs = []
    for child in children:
        output, error = child.communicate(timeout=15)
        assert child.returncode == 0, error
        outputs.append(output.strip())
    assert outputs.count('1') == 1
    assert not OneShotGate(path, trading_date='2026-10-30', max_entries=3).reserve(**KEY)
