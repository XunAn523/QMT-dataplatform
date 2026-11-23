from datetime import datetime
from pathlib import Path
import csv
from decimal import Decimal

from historical.qmt_trade_records.operations.acceptance_fixture import ACCOUNTS, build_fixture
from historical.qmt_trade_records.delivery.windows_daily_poll import poll_once


def test_synthetic_fixture_has_four_isolated_accounts(tmp_path):
    now = datetime(2026, 9, 4, 10, 30).astimezone()
    build_fixture(tmp_path, now)
    result = poll_once(tmp_path / 'source', tmp_path / 'queue', ACCOUNTS,
                       '20260904', deadline_passed=False)
    assert result['counts']['READY'] == 4
    assert [(r['orders'], r['trades']) for r in result['accounts']] == [(1, 1), (1, 1), (0, 0), (0, 0)]
    assert all(r['account_id'].startswith('SYNTHETIC_') for r in result['accounts'])


def test_queue_and_ack_temporary_paths_fit_windows_limit(tmp_path, monkeypatch):
    from historical.qmt_trade_records.delivery.windows_daily_poll import enqueue_ready
    from historical.qmt_trade_records.delivery.windows_ack_receiver import _atomic_bytes
    original_open = Path.open

    def limited_open(path, *args, **kwargs):
        if len(str(path.resolve())) >= 260:
            raise FileNotFoundError('Windows MAX_PATH exceeded')
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, 'open', limited_open)
    root = tmp_path / ('x' * (140 - len(str(tmp_path)) - 1))
    ready = dict(status='READY', account_id='SYNTHETIC_01',
                 run_id='trade_records_20260904_20260904T133159_d4fadc6d',
                 path='synthetic', manifest_sha256='a' * 64, orders=0, trades=0)
    result = enqueue_ready(root, ready, '20260904', 'now')
    assert result['status'] == 'QUEUED'
    receipt = Path(result['path']).with_suffix('.sha256')
    _atomic_bytes(receipt, b'hash')
    assert receipt.read_bytes() == b'hash'


def test_synthetic_fixture_passes_production_fee_calculator(tmp_path):
    from historical.qmt_trade_records.importer.fees import FeeRule, calculate_fees, rule_key
    build_fixture(tmp_path, datetime(2026, 9, 4, 15, 30).astimezone())
    total = Decimal(0)
    for path in (tmp_path / 'source').rglob('orders.csv'):
        with path.open(encoding='utf-8', newline='') as stream:
            orders = list(csv.DictReader(stream))
        with path.with_name('trades.csv').open(encoding='utf-8', newline='') as stream:
            trades = list(csv.DictReader(stream))
        rules = {rule_key(o): FeeRule(Decimal('0.00008'), Decimal(5), Decimal(0), Decimal('0.00001'))
                 for o in orders}
        computed, fills = calculate_fees(orders, trades, rules)
        total += sum((o['commission'] for o in computed), Decimal(0))
        assert all(t['transfer_fee'] == Decimal('0.01') for t in fills)
    assert total == Decimal(10)
