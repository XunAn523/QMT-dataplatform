import json
import shutil
from pathlib import Path

import pandas as pd
import pytest

from .test_clickhouse_daily_adapter import build_run
from .test_backfill_current_state_adapter import ScopedFake
from ..contracts.common import read_json, sha256_file, atomic_json
from ..delivery.backfill_delivery_cli import prepare, BackfillSftpPublisher
from ..delivery.delivery_v2 import validate_delivery_v3
from ..importer.backfill_current_state_adapter import BackfillScope
from ..importer.linux_backfill_import_cli import run_one
from ..importer.linux_daily_inbox_cli import _new_queue


def source_probe(tmp_path):
    delivery = build_run(tmp_path,'source')
    source = tmp_path/'probe'
    source.mkdir()
    routes = []
    for entry in read_json(delivery/'manifest.json')['files']:
        frame = pd.read_pickle(delivery/entry['file']).iloc[:1].copy()
        frame['qmt_symbol'] = '600584.SH'
        period = entry['period']
        count = {'1m':241,'5m':48,'15m':16,'30m':8,'1h':4,'1d':1}[period]
        frame = pd.concat([frame]*count,ignore_index=True)
        frame['volume'] = 240
        frame['amount'] = 240.
        if period != '1d':
            dates = pd.date_range('2026-08-28 09:30',periods=count,freq='min',tz='Asia/Shanghai')
            frame['qmt_index'] = dates.strftime('%Y%m%d%H%M%S')
            frame['stime'] = frame['qmt_index']
            frame['time'] = dates.asi8 // 1000000
            frame['volume'] = ([0]+[1]*240) if period=='1m' else 240//count
            frame['amount'] = frame['volume'].astype(float)
        name = entry['period']+'_'+entry['adjustment']+'.csv'
        frame.to_csv(source/name,index=False)
        routes.append({'route':name[:-4],'rows':count,'file':name,'sha256':sha256_file(source/name),
                       'empty':[],'missing':[]})
    atomic_json(source/'report.json',{'symbol':'600584.SH','target_date':'20260828',
                'status':'PROBE_COMPLETE_REQUIRES_REVIEW','completed_symbols':['600584.SH'],'routes':routes})
    (source/'events.jsonl').write_text(json.dumps({'stage':'after_symbol','symbol':'600584.SH',
                                               'timestamp':'2026-08-28T16:32:12.345'})+'\n')
    return source/'report.json'


class LocalSftp:
    """SFTP filesystem operations only; no network."""
    def stat(self,path): return Path(path).stat()
    def mkdir(self,path): Path(path).mkdir()
    def put(self,local,remote): shutil.copyfile(local,remote)
    def rename(self,old,new): Path(old).rename(new)
    def open(self,path,mode): return open(path,mode)


def setup(tmp_path):
    ready = prepare(source_probe(tmp_path), tmp_path/'delivery')
    incoming = tmp_path/'daily_incoming'
    incoming.mkdir()
    queue = tmp_path/'daily_queue.json'
    atomic_json(queue,_new_queue())
    env = {'CLICKHOUSE_URL':'http://127.0.0.1:8123','CLICKHOUSE_DATABASE':'qmt_history_dev',
           'CLICKHOUSE_USER':'test','CLICKHOUSE_PASSWORD':'test',
           'QMT_DAILY_CLICKHOUSE_LOCK_PATH':str(tmp_path/'writer.lock'),
           'QMT_DAILY_LINUX_QUEUE_FILE':str(queue),'QMT_DAILY_LINUX_INCOMING_ROOT':str(incoming)}
    return ready, env


def test_real_parquet_sftp_layout_import_receipt_and_replay(tmp_path):
    ready, env = setup(tmp_path)
    assert read_json(ready/'manifest.json')['task_kind']=='BACKFILL'
    with pytest.raises(ValueError,match='task_kind'):
        validate_delivery_v3(ready)  # DAILY continues rejecting BACKFILL.
    publisher = BackfillSftpPublisher(LocalSftp(),str(tmp_path/'backfill_incoming'))
    remote = Path(publisher.publish(ready))
    assert Path(publisher.publish(ready)) == remote
    fake = ScopedFake()
    options = dict(receipt_root=tmp_path/'receipts',transport_factory=lambda _:fake,health=lambda *_:None)
    scope = BackfillScope('20260828',('600584.SH',))
    assert run_one(remote,scope,env,**options)['status']=='PREFLIGHT_PASS'
    assert not fake.ledger and not fake.raw_rows
    first = run_one(remote,scope,env,execute=True,**options)
    assert first['status']=='BACKFILL_VERIFIED'
    assert read_json(Path(first['receipt_path']))['audit']['ack_eligible']
    replacements = fake.replace_count
    assert run_one(remote,scope,env,execute=True,**options)['status']=='BACKFILL_VERIFIED'
    assert fake.replace_count == replacements
    assert {r['task_kind'] for rows in fake.ledger.values() for r in rows} == {'BACKFILL'}


@pytest.mark.parametrize('amount', [179747150.64000002, 144502732.00000003])
def test_observed_amount_tail_through_parquet_import_and_replay(tmp_path, amount):
    _, env = setup(tmp_path)
    source = tmp_path/'probe'
    report = read_json(source/'report.json')
    for entry in report['routes']:
        if entry['route'].startswith('1d_'):
            path = source/entry['file']
            frame = pd.read_csv(path, dtype={'qmt_symbol':'string','qmt_index':'string','stime':'string'})
            frame['amount'] = amount
            frame.to_csv(path, index=False)
            entry['sha256'] = sha256_file(path)
    atomic_json(source/'report.json', report)
    ready = prepare(source/'report.json', tmp_path/'amount_delivery')
    before = {p.name:sha256_file(p) for p in ready.iterdir()}
    fake = ScopedFake()
    opts = dict(execute=True, receipt_root=tmp_path/'receipts',
                transport_factory=lambda _:fake, health=lambda *_:None)
    scope = BackfillScope('20260828', ('600584.SH',))
    assert run_one(ready,scope,env,**opts)['status'] == 'BACKFILL_VERIFIED'
    replacements = fake.replace_count
    assert run_one(ready,scope,env,**opts)['status'] == 'BACKFILL_VERIFIED'
    assert fake.replace_count == replacements
    assert before == {p.name:sha256_file(p) for p in ready.iterdir()}


def test_unqueued_daily_blocks_backfill_without_touching_daily_queue(tmp_path):
    ready, env = setup(tmp_path)
    incoming = Path(env['QMT_DAILY_LINUX_INCOMING_ROOT'])/'new_daily'
    incoming.mkdir()
    (incoming/'manifest.json').write_text('{}')
    (incoming/'manifest.sha256').write_text('unprocessed')
    before = Path(env['QMT_DAILY_LINUX_QUEUE_FILE']).read_bytes()
    fake = ScopedFake()
    result = run_one(ready,BackfillScope('20260828',('600584.SH',)),env,execute=True,
                     receipt_root=tmp_path/'receipts',transport_factory=lambda _:fake,health=lambda *_:None)
    assert result['status']=='WAITING_FOR_DAILY'
    assert not fake.ledger and not fake.raw_rows
    assert Path(env['QMT_DAILY_LINUX_QUEUE_FILE']).read_bytes() == before


def test_daily_arrival_after_backfill_publish_blocks_full_audit(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from ..importer import linux_backfill_import_cli as backfill_cli

    ready, env = setup(tmp_path)
    queue_path = Path(env['QMT_DAILY_LINUX_QUEUE_FILE'])

    class Adapter:
        def __init__(self, *_args, **_kwargs):
            self.idle_checks = 0

        def safety_preflight(self, _delivery):
            return ({'run_classification': 'NEW_RUN'}, ({'manifest_sha256': 'a' * 64},
                    {'run_id': 'backfill_test'}, {}))

        def execute(self, *_args, **_kwargs):
            queue = read_json(queue_path)
            queue['runs']['daily_arrived'] = {'status': 'READY_FOR_PREFLIGHT'}
            atomic_json(queue_path, queue)
            return SimpleNamespace(state='PUBLISHED', ack_eligible=True,
                                   reconciliation={})

        def ensure_daily_idle(self):
            self.idle_checks += 1
            raise backfill_cli.DailyWorkPending('DAILY arrived after publish')

        def audit(self, _delivery):
            pytest.fail('backfill audit must yield to newly arrived DAILY work')

    monkeypatch.setattr(backfill_cli, 'BackfillCurrentStateAdapter', Adapter)
    result = run_one(
        ready, BackfillScope('20260828', ('600584.SH',)), env, execute=True,
        receipt_root=tmp_path/'receipts', transport_factory=lambda _: ScopedFake(),
        health=lambda *_: None,
    )
    assert result['status'] == 'WAITING_FOR_DAILY'


def test_changed_source_refuses_conversion(tmp_path):
    report = source_probe(tmp_path)
    route = report.parent/read_json(report)['routes'][0]['file']
    route.write_text('changed')
    with pytest.raises(ValueError,match='hash'):
        prepare(report,tmp_path/'delivery')


def test_published_intermediate_cleanup_can_resume_after_failure(tmp_path):
    from .test_current_state_adapter import live_rows
    ready, env = setup(tmp_path)
    fake = ScopedFake()
    original = fake.query_rows
    dropped = []
    fail = [True]
    def query(sql, params):
        if sql.startswith('DROP TABLE IF EXISTS '):
            name = sql.split()[-1]
            if len(dropped)==1 and fail[0]:
                fail[0]=False
                raise RuntimeError('cleanup interrupted')
            fake.raw_rows=[r for r in fake.raw_rows if r['__table'] != name]
            dropped.append(name)
            return []
        return original(sql,params)
    fake.query_rows=query
    options=dict(receipt_root=tmp_path/'receipts',transport_factory=lambda _:fake,
                 health=lambda *_:None,execute=True,cleanup_intermediates=True)
    scope=BackfillScope('20260828',('600584.SH',))
    with pytest.raises(RuntimeError,match='cleanup interrupted'):
        run_one(ready,scope,env,**options)
    assert len(live_rows(fake))==954
    replacements=fake.replace_count
    result=run_one(ready,scope,env,**options)
    assert result['status']=='BACKFILL_VERIFIED'
    assert result['cleaned_intermediate_count']==18
    assert fake.replace_count==replacements and len(live_rows(fake))==954
    assert all('_candidate_' in n or '_delta_' in n or '_before_' in n for n in dropped)


@pytest.mark.parametrize('stamp,expected', [
    ('2026-08-28T16:32:12.345678','2026-08-28T08:32:12.345Z'),
    ('2026-08-28T23:59:59.999999+08:00','2026-08-28T15:59:59.999Z'),
    ('2026-08-28T08:32:12.000001Z','2026-08-28T08:32:12.000Z'),
])
def test_probe_microseconds_convert_to_ms_without_changing_evidence(tmp_path,stamp,expected):
    report = source_probe(tmp_path)
    events = report.parent/'events.jsonl'
    events.write_text(json.dumps({'stage':'after_symbol','symbol':'600584.SH','timestamp':stamp})+'\n')
    before = events.read_bytes()
    ready = prepare(report,tmp_path/'delivery')
    assert read_json(ready/'manifest.json')['collection_completed_at'] == expected
    assert read_json(ready/'universe.json')['generated_at'] == expected
    assert events.read_bytes() == before
    assert prepare(report,tmp_path/'delivery') == ready
