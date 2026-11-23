from collections import Counter
from copy import deepcopy
from datetime import date
import ast
import json

import httpx
import pandas as pd
import pytest

from .test_current_state_adapter import CurrentFake, live_rows
from .test_clickhouse_daily_adapter import build_run as build_daily_run, NOW
from .test_delivery_v2 import FakeParquetBackend
from ..importer.backfill_current_state_adapter import (
    BackfillScope, BackfillCurrentStateAdapter, BackfillClickHouseTransport, DailyWorkPending,
)
from ..importer.clickhouse_daily_adapter import (
    ClickHouseConfig, RECONCILE_SIGNATURE_FIELDS, _signature, ReconcileError,
    RunIdentityConflict, SingleWriterGuard,
)
from ..importer.current_state_adapter import CurrentStateDailyAdapter
from ..contracts.common import PERIODS
from ..contracts.daily_ack import canonical_sha256
from ..importer.linux_daily_inbox_cli import _new_queue


def build_run(*args, **kwargs):
    return build_daily_run(*args, **kwargs, backfill=True)


class ScopedFake(CurrentFake):
    def scoped_current_signature_diff(self, tables, date, path, symbols):
        expected = [json.loads(line) for line in path.read_text().splitlines()]
        actual = [r for r in self.raw_rows if r['__table'] in tables and
                  str(r['trade_date']) == date and r['symbol'] in symbols]
        e = Counter(_signature(r, RECONCILE_SIGNATURE_FIELDS) for r in expected)
        a = Counter(_signature(r, RECONCILE_SIGNATURE_FIELDS) for r in actual)
        return {'expected_only':sum((e-a).values()), 'actual_only':sum((a-e).values())}


def service(tmp_path):
    fake = ScopedFake()
    config = ClickHouseConfig(single_writer_lock_path=tmp_path/'writer.lock')
    queue = tmp_path/'daily.json'
    queue.write_text(json.dumps(_new_queue()))
    adapter = BackfillCurrentStateAdapter(
        config, fake, scope=BackfillScope('20260828', ('688449.SH','600000.SH')),
        daily_queue_path=queue, daily_writer_lock_path=config.single_writer_lock_path,
        backend=FakeParquetBackend(), clock=lambda:NOW)
    return adapter, fake, queue


def test_backfill_run_count_prunes_to_sealed_day(tmp_path):
    adapter, fake, _ = service(tmp_path)
    table = adapter._raw_table('5m')
    fake.raw_rows.extend([
        {'__table': table, 'run_id': 'backfill_20260828_example',
         'trade_date': date(2026, 8, 28)},
        {'__table': table, 'run_id': 'backfill_20260828_example',
         'trade_date': date(2026, 8, 27)},
    ])
    queries = []
    original = fake.query_rows

    def capture(sql, params):
        queries.append((sql, params))
        return original(sql, params)

    fake.query_rows = capture
    counts = adapter._current_run_counts('backfill_20260828_example', '20260828')

    assert counts['5m'] == 1
    assert all(counts[period] == 0 for period in PERIODS if period != '5m')
    assert len(queries) == len(PERIODS)
    assert all('trade_date = {target_date:Date}' in sql
               and 'run_id = {run_id:String}' in sql
               and params['target_date'] == '2026-08-28'
               for sql, params in queries)


def test_overlap_preserves_other_symbols_and_duplicate_skips(tmp_path):
    adapter, fake, _ = service(tmp_path)
    adapter.execute(build_run(tmp_path,'first'))
    outsiders = [{**r, 'symbol':'600999.SH'} for r in live_rows(fake) if r['symbol']=='600000.SH']
    fake.raw_rows.extend(deepcopy(outsiders))
    before = deepcopy(live_rows(fake))
    adapter.execute(build_run(tmp_path,'repeat'))
    assert live_rows(fake) == before
    def change(frames):
        frames[('1m','none')].loc[0,'close'] = 9.99
    changed = build_run(tmp_path,'changed',mutate=change)
    result = adapter.execute(changed)
    assert result.ack_eligible
    assert len(live_rows(fake)) == len(before)
    sort_key = lambda r: (r['period'], r['adjustment'], str(r['bar_time']))
    assert sorted([r for r in live_rows(fake) if r['symbol']=='600999.SH'], key=sort_key) == sorted(outsiders, key=sort_key)
    assert sum(r['revision']==2 for r in live_rows(fake)) == 1
    assert adapter.audit(changed)['status'] == 'PASS'


def test_same_source_key_last_qmt_file_row_wins_without_blocking(tmp_path):
    adapter, fake, _ = service(tmp_path)

    def append_last_rows(values):
        for route, frame in list(values.items()):
            duplicate = frame.iloc[[0]].copy()
            duplicate.loc[:, "close"] = 9.99
            values[route] = pd.concat([frame, duplicate], ignore_index=True)

    delivery = build_run(tmp_path, "same-file-duplicates", mutate=append_last_rows)
    result = adapter.execute(delivery)

    assert result.ack_eligible
    assert len(live_rows(fake)) == 36
    selected = [
        row for row in live_rows(fake)
        if row["symbol"] == "688449.SH"
    ]
    assert len(selected) == 18
    assert all(float(row["close"]) == 9.99 for row in selected)
    audit = adapter.audit(delivery)
    assert audit["status"] == "PASS"
    assert audit["reconciliation"]["source_row_count"] == 54
    assert audit["reconciliation"]["row_count"] == 36
    assert audit["reconciliation"]["overwritten_duplicate_rows"] == 18


def test_in_scope_extra_bar_is_not_hidden_by_returned_keys(tmp_path):
    adapter, fake, _ = service(tmp_path)
    adapter.execute(build_run(tmp_path,'first'))
    extra = dict(live_rows(fake)[0])
    from datetime import timedelta
    extra['bar_time'] += timedelta(minutes=1)
    fake.raw_rows.append(extra)
    before = deepcopy(live_rows(fake))
    with pytest.raises(ReconcileError, match='sealed source plan'):
        adapter.execute(build_run(tmp_path,'next'))
    assert live_rows(fake) == before


def test_priority_defers_before_ledger_writes_and_shares_lock(tmp_path):
    adapter, fake, queue = service(tmp_path)
    run = build_run(tmp_path,'first')
    q = _new_queue()
    q['runs']['daily'] = {'status':'READY_FOR_PREFLIGHT'}
    queue.write_text(json.dumps(q))
    with pytest.raises(DailyWorkPending):
        adapter.execute(run)
    assert not fake.ledger and not fake.raw_rows
    queue.write_text(json.dumps(_new_queue()))
    with SingleWriterGuard(adapter.config.single_writer_lock_path):
        with pytest.raises(Exception, match='lock|writer'):
            adapter.execute(run)
    assert not fake.ledger


def test_daily_publication_journal_defers_and_can_retry_automatically(tmp_path):
    adapter, fake, _ = service(tmp_path)
    run = build_run(tmp_path, 'first')
    payload = {
        'manifest': {'run_id': 'daily_20260916_example', 'task_kind': 'DAILY'},
        'validation': {'manifest_sha256': 'daily-manifest'},
    }
    adapter.journal_path.write_text(json.dumps({
        'payload': payload,
        'sha256': canonical_sha256(payload),
    }))

    with pytest.raises(DailyWorkPending, match='DAILY partition publication pending'):
        adapter.safety_preflight(run)
    assert not fake.ledger and not fake.raw_rows

    adapter.journal_path.unlink()
    assert adapter.execute(run).ack_eligible


def test_corrupt_daily_publication_journal_still_requires_review(tmp_path):
    adapter, _, _ = service(tmp_path)
    run = build_run(tmp_path, 'first')
    payload = {
        'manifest': {'run_id': 'daily_20260916_example', 'task_kind': 'DAILY'},
        'validation': {'manifest_sha256': 'daily-manifest'},
    }
    adapter.journal_path.write_text(json.dumps({
        'payload': payload,
        'sha256': 'invalid',
    }))

    with pytest.raises(ReconcileError, match='another partition publication'):
        adapter.safety_preflight(run)


def test_scope_mismatch_refuses_before_writes(tmp_path):
    adapter, fake, _ = service(tmp_path)
    adapter.scope = BackfillScope('20260828', ('688449.SH',))
    with pytest.raises(ReconcileError, match='universe'):
        adapter.execute(build_run(tmp_path,'first'))
    assert not fake.ledger and not fake.raw_rows


def test_partial_period_scope_writes_and_audits_only_selected_tables(tmp_path):
    adapter, fake, _ = service(tmp_path)
    adapter.scope = BackfillScope('20260828', ('688449.SH', '600000.SH'), ('1m',))
    def only_1m(values):
        for route in list(values):
            if route[0] != '1m':
                del values[route]
    def only_1m_manifest(value):
        value['routes'] = [route for route in value['routes'] if route['period'] == '1m']
    delivery = build_run(tmp_path, 'partial-backfill', mutate=only_1m,
                         manifest_mutate=only_1m_manifest)
    assert adapter.execute(delivery).ack_eligible
    assert {row['period'] for row in live_rows(fake)} == {'1m'}
    assert adapter.audit(delivery)['status'] == 'PASS'


def test_other_period_stage_preserves_acknowledged_one_minute_rows(tmp_path):
    adapter, fake, _ = service(tmp_path)
    def select(values, keep_1m):
        for route in list(values):
            if (route[0] == '1m') != keep_1m:
                del values[route]
    def select_manifest(value, keep_1m):
        value['routes'] = [route for route in value['routes']
                           if (route['period'] == '1m') == keep_1m]
    first = build_run(tmp_path, 'priority-1m',
                      mutate=lambda values: select(values, True),
                      manifest_mutate=lambda value: select_manifest(value, True))
    adapter.scope = BackfillScope('20260828', ('688449.SH', '600000.SH'), ('1m',))
    adapter.execute(first)
    one_minute = deepcopy([row for row in live_rows(fake) if row['period'] == '1m'])
    other_periods = ('5m', '15m', '30m', '1h', '1d')
    second = build_run(tmp_path, 'priority-other',
                       mutate=lambda values: select(values, False),
                       manifest_mutate=lambda value: select_manifest(value, False))
    adapter.scope = BackfillScope('20260828', ('688449.SH', '600000.SH'), other_periods)
    assert adapter.execute(second).ack_eligible
    assert [row for row in live_rows(fake) if row['period'] == '1m'] == one_minute
    assert {row['period'] for row in live_rows(fake)} == set(('1m',) + other_periods)


def test_fully_empty_native_scope_reconciles_as_zero_database_rows(tmp_path):
    adapter, fake, _ = service(tmp_path)

    def empty_frames(values):
        for frame in values.values():
            frame.drop(frame.index, inplace=True)

    def record_empty(manifest):
        for route in manifest['routes']:
            route['empty_symbols'] = ['600000.SH', '688449.SH']

    run = build_run(tmp_path, 'empty-native', mutate=empty_frames,
                    manifest_mutate=record_empty)
    result = adapter.execute(run)
    assert result.ack_eligible
    assert not live_rows(fake)
    assert adapter.audit(run)['status'] == 'PASS'


def test_signature_http_failure_precedes_publication_and_retry_works(tmp_path, monkeypatch):
    adapter, fake, _ = service(tmp_path)
    run = build_run(tmp_path,'stream_failure')
    original = fake.scoped_current_signature_diff
    def failed(*args):
        raise RuntimeError('signature stream HTTP 400')
    monkeypatch.setattr(fake,'scoped_current_signature_diff',failed)
    with pytest.raises(RuntimeError,match='HTTP 400'):
        adapter.execute(run)
    assert not live_rows(fake) and fake.replace_count == 0
    assert fake.ledger_rows('stream_failure')[-1]['state'] == 'FAILED'
    monkeypatch.setattr(fake,'scoped_current_signature_diff',original)
    assert adapter.execute(run).ack_eligible
    assert len(live_rows(fake)) == 36


def test_resume_finishes_owned_publication_before_daily(tmp_path):
    adapter, fake, queue = service(tmp_path)
    run = build_run(tmp_path,'first')
    fake.fail_replace = 2
    with pytest.raises(RuntimeError, match='lost replace'):
        adapter.execute(run)
    payload = json.loads(adapter.journal_path.read_text())['payload']
    assert payload['reconciliation']['backfill_scope'] == adapter.scope.evidence()
    q = _new_queue()
    q['runs']['daily'] = {'status':'READY_FOR_PREFLIGHT'}
    queue.write_text(json.dumps(q))
    fake.fail_replace = None
    assert adapter.execute(run).ack_eligible
    assert len(live_rows(fake)) == 36


def test_stream_scope_is_parameterized_and_daily_is_unfiltered(tmp_path):
    class Response:
        status_code = 200
        def __enter__(self): return self
        def __exit__(self,*args): pass
        def iter_lines(self): return iter(())
    class Client:
        def stream(self, method, endpoint, *, params):
            self.params = params
            return Response()
    client = Client()
    transport = BackfillClickHouseTransport(ClickHouseConfig(),client=client)
    path = tmp_path/'expected.jsonl'
    path.write_text('')
    symbol = "x'; DROP TABLE t; --"
    assert transport.scoped_current_signature_diff(['db.t'],'2026-08-28',path,[symbol]) == {
        'expected_only':0,'actual_only':0}
    assert symbol not in client.params['query']
    assert client.params['param_scope_symbols'] == "['x\\'; DROP TABLE t; --']"
    transport.scoped_current_signature_diff(['db.t'],'2026-08-28',path,['600584.SH'])
    assert client.params['param_scope_symbols'] == "['600584.SH']"
    list(transport._iter_actual_signatures(['db.t'],'',target_date='2026-08-28'))
    assert 'scope_symbols' not in client.params['query']


def test_full_market_scope_keeps_signature_queries_bounded_and_exact(tmp_path):
    symbols = ['%06d.SZ' % number for number in range(1, 4598)]

    def signature(symbol):
        return {'symbol': symbol, 'period': '1m', 'adjustment': 'none',
                'bar_time': '2026-09-04 09:30:00', 'revision': 1,
                'source_row_hash': symbol, 'source_file': 'raw.csv',
                'source_file_sha256': 'source', 'manifest_sha256': 'manifest',
                'universe_snapshot_id': 'universe'}

    actual = {symbols[0], symbols[2999], symbols[-1]}
    expected_path = tmp_path / 'expected.jsonl'
    expected_path.write_text('\n'.join(json.dumps(signature(symbol)) for symbol in
                                       (symbols[0], symbols[2499], symbols[-1])) + '\n')

    class Response:
        status_code = 200

        def __init__(self, rows):
            self.rows = rows

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def iter_lines(self):
            return iter(json.dumps(signature(symbol)) for symbol in self.rows)

    class Client:
        def __init__(self):
            self.batches = []

        def stream(self, method, endpoint, *, params):
            httpx.URL(endpoint, params=params)  # Reproduces the original InvalidURL.
            selected = ast.literal_eval(params['param_scope_symbols'])
            self.batches.append(selected)
            return Response(sorted(actual.intersection(selected)))

    client = Client()
    transport = BackfillClickHouseTransport(ClickHouseConfig(), client=client)
    assert transport.scoped_current_signature_diff(
        ['db.t'], '2026-09-04', expected_path, symbols) == {
            'expected_only': 1, 'actual_only': 1}
    assert len(client.batches) == 10
    assert all(len(batch) <= 500 for batch in client.batches)
    assert [symbol for batch in client.batches for symbol in batch] == symbols


def test_full_market_empty_scope_check_uses_bounded_queries(monkeypatch):
    symbols = tuple('%06d.SZ' % number for number in range(1, 4598))
    batches = []

    class Transport:
        def query_rows(self, sql, params):
            httpx.URL('http://localhost:8123/', params={'query': sql,
                      'param_symbols': str(params['symbols'])})
            batches.append(params['symbols'])
            return [{'n': 0}]

    def older_acquisition(*args):
        raise RunIdentityConflict('older acquisition')

    monkeypatch.setattr(CurrentStateDailyAdapter, '_check_acquisition_watermark',
                        older_acquisition)
    adapter = object.__new__(BackfillCurrentStateAdapter)
    adapter.scope = BackfillScope('20260904', symbols)
    adapter.allow_empty_scope_older_acquisition = True
    adapter.transport = Transport()
    adapter._raw_table = lambda period: 'db.raw_' + period
    adapter._check_acquisition_watermark({})
    assert len(batches) == 10 * len(PERIODS)
    assert all(len(batch) <= 500 for batch in batches)
    assert [symbol for batch in batches[:10] for symbol in batch] == list(symbols)
