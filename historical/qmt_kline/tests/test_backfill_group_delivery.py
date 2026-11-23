import json
from pathlib import Path

import pandas as pd
import pytest

from ..collection import backfill_flow_state as flow
from ..contracts.common import read_json, sha256_file
from ..delivery.backfill_delivery_cli import prepare
from ..delivery.backfill_group_delivery import prepare_group
from ..delivery.delivery_v2 import validate_delivery_v3
from ..importer.backfill_current_state_adapter import BackfillScope
from ..importer.linux_backfill_import_cli import run_one
from .test_backfill_pipeline import source_probe, setup
from .test_backfill_current_state_adapter import ScopedFake


def group_fixture(tmp_path):
    _, env = setup(tmp_path)
    symbols = ['600584.SH', '600900.SH']
    p = {'contract': flow.CONTRACT, 'task_id': 'group_test', 'start_date': '20240307',
         'end_date': '20260904', 'symbols': symbols,
         'listed_dates': {s: '20260828' for s in symbols},
         'calendars': {'SH': ['20240307', '20260828', '20260904']},
         'tasks': [{'date': d, 'symbol': s} for d in ['20260828', '20260904'] for s in symbols]}
    deliveries = []
    for index, symbol in enumerate(symbols):
        source_root = tmp_path/str(index)
        source_root.mkdir()
        report_path = source_probe(source_root)
        report = read_json(report_path)
        report.update(symbol=symbol, completed_symbols=[symbol])
        for entry in report['routes']:
            path = report_path.parent/entry['file']
            frame = pd.read_csv(path, dtype={'qmt_symbol': 'string', 'qmt_index': 'string', 'stime': 'string'})
            frame['qmt_symbol'] = symbol
            frame.to_csv(path, index=False)
            entry['sha256'] = sha256_file(path)
        flow.save(report_path, report)
        (report_path.parent/'events.jsonl').write_text(json.dumps(
            {'stage': 'after_symbol', 'symbol': symbol, 'timestamp': '2026-08-28T16:32:12.345'})+'\n')
        deliveries.append(prepare(report_path, source_root/'delivery', frozen_plan=p, strict_opening=True))
    return p, deliveries, env


def test_group_import(tmp_path):
    p, deliveries, env = group_fixture(tmp_path)
    before = {str(f): sha256_file(f) for root in deliveries for f in root.iterdir()}
    group = prepare_group(deliveries, tmp_path/'group', frozen_plan=p)
    assert prepare_group(list(reversed(deliveries)), tmp_path/'group', frozen_plan=p) == group
    manifest = read_json(group/'manifest.json')
    assert manifest['row_count'] == sum(read_json(d/'manifest.json')['row_count'] for d in deliveries)
    assert manifest['file_count'] == 18
    for entry in manifest['files']:
        combined = pd.read_parquet(group/entry['file'])
        for symbol, original in zip(p['symbols'], deliveries):
            expected = pd.read_parquet(original/entry['file'])
            actual = combined.loc[combined['qmt_symbol'] == symbol].reset_index(drop=True)
            pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    group_fake, singles_fake = ScopedFake(), ScopedFake()
    def options(fake, suffix):
        return dict(execute=True, receipt_root=tmp_path/suffix, frozen_plan=p,
                    transport_factory=lambda _: fake, health=lambda *_: None)
    for symbol, delivery in zip(p['symbols'], deliveries):
        assert run_one(delivery, BackfillScope('20260828', (symbol,)), env,
                       **options(singles_fake, 'single_receipts'))['status'] == 'BACKFILL_VERIFIED'
    scope = BackfillScope('20260828', tuple(p['symbols']))
    queue_path = Path(env['QMT_DAILY_LINUX_QUEUE_FILE'])
    original_queue = read_json(queue_path)
    flow.save(queue_path, dict(original_queue, runs={'daily': {'status': 'READY_FOR_PREFLIGHT'}}))
    assert run_one(group, scope, env, **options(group_fake, 'group_receipts'))['status'] == 'WAITING_FOR_DAILY'
    assert not group_fake.ledger and not group_fake.raw_rows
    flow.save(queue_path, original_queue)
    result = run_one(group, scope, env, **options(group_fake, 'group_receipts'))
    assert result['status'] == 'BACKFILL_VERIFIED'
    assert group_fake.replace_count * 2 == singles_fake.replace_count
    replacements = group_fake.replace_count
    assert run_one(group, scope, env, **options(group_fake, 'group_receipts'))['status'] == 'BACKFILL_VERIFIED'
    assert group_fake.replace_count == replacements
    assert before == {str(f): sha256_file(f) for root in deliveries for f in root.iterdir()}
    with pytest.raises(ValueError): validate_delivery_v3(group)  # DAILY rejects it.


def test_group_corruption(tmp_path):
    p, deliveries, _ = group_fixture(tmp_path)
    with pytest.raises(ValueError, match='distinct'):
        prepare_group([deliveries[0]]*2, tmp_path/'group', frozen_plan=p)
    payload = next(deliveries[1].glob('*.parquet'))
    payload.write_bytes(payload.read_bytes()+b'corruption')
    with pytest.raises(ValueError):
        prepare_group(deliveries, tmp_path/'group', frozen_plan=p)
    assert not (tmp_path/'group'/'ready').exists()


@pytest.mark.parametrize('count', [0, 1, 11])
def test_group_size_bound(tmp_path, count):
    from .test_stream_backfill import plan
    paths = []
    for index in range(count):
        path = tmp_path/str(index)
        path.mkdir()
        paths.append(path)
    with pytest.raises(ValueError, match='2..10'):
        prepare_group(paths, tmp_path/'out', frozen_plan=plan())
