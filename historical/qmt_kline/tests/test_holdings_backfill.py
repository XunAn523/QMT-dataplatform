from types import SimpleNamespace
from pathlib import Path
import json
import ast

import pytest

from ..collection import holdings_backfill_collector as collector
from ..delivery import holdings_backfill_pipeline as pipeline
from ..contracts.common import atomic_json, read_json, sha256_file
from ..prototypes.backfill import PROTOTYPE_holdings_probe as probe
from .test_backfill_pipeline import source_probe, LocalSftp


def test_plan_keeps_fixed_bounds_and_respects_listing(tmp_path):
    helpers = SimpleNamespace(_windows_resources=lambda:({},[]),_enforce_resources=lambda v:None,
                              _validate_calendar_api_dates=lambda raw,*args:raw)
    p = SimpleNamespace(load_helpers=lambda:helpers,REPOSITORY_ROOT=str(tmp_path),
                        HOLDINGS=probe.HOLDINGS,LISTED_DATES=probe.LISTED_DATES,FIXED_START_DATE='20240307')
    calls = []
    class Context:
        def get_trading_dates(self,*args):
            calls.append(args)
            return ['20240307','20260904']
    plan = collector.make_plan(Context(),p)
    assert len(calls)==3
    assert len(plan['tasks'])==14
    assert all(t['date'] >= max(plan['start_date'],plan['listed_dates'][t['symbol']]) for t in plan['tasks'])


def test_collection_resume_verifies_existing_csv_and_never_redownloads(tmp_path,monkeypatch):
    report = source_probe(tmp_path)
    calls = []
    helpers = SimpleNamespace(_atomic_json=lambda p,v:atomic_json(Path(p),v))
    p = SimpleNamespace(load_helpers=lambda:helpers,HOLDINGS=('600584.SH',),
                        LISTED_DATES={'600584.SH':'20030603'},FIXED_START_DATE='20240307',
                        review_day=lambda *args:{'needs_review':False})
    def run(context):
        calls.append((p.SYMBOL,p.TARGET_DATE))
        return str(report.parent)
    p.run_probe = run
    plan = {'task_id':collector.TASK_ID,'start_date':'20240307','end_date':collector.END_DATE,
            'listed_dates':p.LISTED_DATES,'symbols':list(p.HOLDINGS),'calendars':{'SH':['20260828']},
            'tasks':[{'date':'20260828','symbol':'600584.SH'}]}
    monkeypatch.setattr(collector,'make_plan',lambda *args:plan)
    state = tmp_path/'state'
    assert collector.collect(None,p,str(state),None)['status']=='COLLECTION_FINISHED'
    assert collector.collect(None,p,str(state),None)['completed_count']==1
    assert len(calls)==1
    (report.parent/'1m_none.csv').write_text('changed')
    with pytest.raises(ValueError,match='CSV changed'):
        collector.collect(None,p,str(state),None)
    assert len(calls)==1


def test_empty_day_is_not_automatically_a_suspension():
    report = {'status':'PROBE_COMPLETE_REQUIRES_REVIEW','routes':[{'rows':0}]*18,
              'symbol':'600584.SH','target_date':'20240320'}
    assert collector.classify(report,probe)=='CONFIRMED_SUSPENSION'
    report['target_date']='20240319'
    assert collector.classify(report,probe)=='EMPTY_REQUIRES_REVIEW'


def test_sender_and_import_resume_finish_with_review(tmp_path,monkeypatch):
    report = source_probe(tmp_path)
    state, output, daily = tmp_path/'state', tmp_path/'output', tmp_path/'remote_daily'
    state.mkdir()
    tasks = [{'date':'20260828','symbol':'600584.SH'}, {'date':'20260831','symbol':'600584.SH'}]
    monkeypatch.setattr(pipeline,'HOLDINGS',('600584.SH',))
    monkeypatch.setattr(pipeline,'LISTED_DATES',{'600584.SH':'20030603'})
    monkeypatch.setattr(pipeline,'FIXED_START_DATE','20260828')
    monkeypatch.setattr(pipeline,'END_DATE','20260831')
    atomic_json(state/'plan.json',{'task_id':collector.TASK_ID,'end_date':'20260831','start_date':'20260828',
                'symbols':['600584.SH'],'listed_dates':pipeline.LISTED_DATES,
                'calendars':{'SH':['20260828','20260831']},'tasks':tasks})
    atomic_json(state/'plan.json.seal',{'sha256':sha256_file(state/'plan.json')})
    atomic_json(state/'tasks/20260828_600584.SH.json',dict(tasks[0],status='COLLECTED',report_path=str(report),report_sha256=sha256_file(report)))
    empty_report = tmp_path/'empty.json'
    atomic_json(empty_report,{'symbol':'600584.SH','target_date':'20260831','routes':[]})
    atomic_json(state/'tasks/20260831_600584.SH.json',dict(tasks[1],status='EMPTY_REQUIRES_REVIEW',report_path=str(empty_report),report_sha256=sha256_file(empty_report)))
    class Sftp(LocalSftp):
        def close(self): pass
    monkeypatch.setattr(pipeline,'config_from_environment',lambda env:SimpleNamespace(remote_root=env['QMT_SFTP_REMOTE_ROOT']))
    monkeypatch.setattr(pipeline,'connect_sftp',lambda config:(SimpleNamespace(close=lambda:None),Sftp()))
    result=pipeline.send_all(state,output,{'QMT_SFTP_REMOTE_ROOT':str(daily)})
    assert len(result['deliveries'])==1 and len(result['exceptions'])==1
    control=Path(str(daily)+'_backfill_control')/(collector.TASK_ID+'.json')
    calls=[]
    def importer(delivery,scope,env,*,execute,receipt_root,cleanup_intermediates):
        calls.append(scope)
        receipt=receipt_root/'receipt.json'
        atomic_json(receipt,{'ok':True})
        return {'status':'BACKFILL_VERIFIED','receipt_path':str(receipt),'receipt_sha256':sha256_file(receipt)}
    for _ in range(2):
        final=pipeline.import_all(control,Path(str(daily)+'_backfill'),tmp_path/'receipts',{},importer=importer)
        assert final['status']=='FINISHED_WITH_REVIEW' and final['review_count']==1
    assert len(calls)==1


def test_qmt_collector_remains_ascii_python36():
    text=Path(collector.__file__).read_bytes().decode('ascii')
    ast.parse(text,feature_version=(3,6))


def test_cleanup_refuses_live_table_and_validates_all_names_before_drop():
    from ..importer.backfill_cleanup import cleanup_verified
    commands=[]
    adapter=SimpleNamespace(scope=SimpleNamespace(trade_date='20260904',evidence=lambda:{'trade_date':'20260904'}),
        config=SimpleNamespace(database='qmt_history_dev'),
        transport=SimpleNamespace(query_rows=lambda sql,params:commands.append(sql)),
        _ledger_rows=lambda run:[{'state':'PUBLISHED','manifest_sha256':'hash'}])
    token='a'*32
    live='qmt_history_dev.qmt_kline_1m_raw'
    item={'period':'1m','live':live,'partition':'20260904','candidate':live+'_candidate_'+token,
          'delta':live+'_delta_'+token,'backup':live+'_before_'+token}
    receipt={'status':'BACKFILL_VERIFIED','audit':{'status':'PASS'},'scope':adapter.scope.evidence(),
             'run_id':'run','manifest_sha256':'hash','cleanup_partitions':[item]}
    item['backup']=live
    with pytest.raises(ValueError,match='identity'):
        cleanup_verified(adapter,receipt)
    assert commands==[]
    item['backup']=live+'_before_'+token
    assert cleanup_verified(adapter,receipt)==3
    assert all(sql != 'DROP TABLE IF EXISTS '+live for sql in commands)
