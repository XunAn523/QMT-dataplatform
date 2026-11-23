from types import SimpleNamespace
import pandas as pd
import pytest

from ..contracts.common import atomic_json,read_json,sha256_file
from ..operations.opening_comparison import comparison_activity
from ..collection import holdings_quality_retry as retry
from ..collection import holdings_backfill_collector as collector
from ..delivery.backfill_delivery_cli import prepare
from .test_backfill_pipeline import source_probe


def test_comparison_preserves_rows_and_retains_real_auction():
    frame=pd.DataFrame([dict(qmt_index='20240708093000',open=25.97,high=25.97,low=25.97,close=25.97,volume=0,amount=0),
                        dict(qmt_index='20240708093100',open=25.69,high=25.91,low=25.31,close=25.48,volume=246,amount=628408)])
    before=frame.copy(deep=True)
    result=comparison_activity(frame,'1m')
    assert result['open']==25.69 and result['high']==25.91
    pd.testing.assert_frame_equal(frame,before)
    frame.loc[0,'volume']=1
    assert comparison_activity(frame,'1m')['open']==25.97
    frame.loc[0,'volume']=0
    frame.loc[0,'amount']=1
    assert comparison_activity(frame,'1m')['open']==25.97


def test_delivery_opt_in_preserves_zero_opening_and_default_still_rejects(tmp_path):
    path=source_probe(tmp_path)
    report=read_json(path)
    for row in report['routes']:
        if row['route'].startswith('1m_'):
            csv=path.parent/row['file']
            frame=pd.read_csv(csv)
            frame.loc[0,['open','high','low','close']]=999
            frame.to_csv(csv,index=False)
            row['sha256']=sha256_file(csv)
    atomic_json(path,report)
    with pytest.raises(ValueError,match='daily comparison'):
        prepare(path,tmp_path/'default')
    ready=prepare(path,tmp_path/'corrected',zero_opening_comparison=True)
    frame=pd.read_parquet(ready/'1m_none_part_00001.parquet')
    assert len(frame)==241 and frame.iloc[0]['open']==999


def test_retry_is_finite_and_resume_skips_existing_downloads(tmp_path,monkeypatch):
    monkeypatch.setattr(retry,'STATE',str(tmp_path))
    tasks=[dict(date='20260828',symbol='600584.SH',report_path=str(tmp_path/'old.json'),report_sha256='old') for _ in range(17)]
    # Distinct keys exercise all seventeen checkpoints; no market API is involved.
    for i,t in enumerate(tasks): t['date']='202608'+str(i+1).zfill(2)
    atomic_json(tmp_path/'old.json',{'routes':[{'route':'1m_none','sha256':'old'}]})
    atomic_json(tmp_path/'plan.json',{'task_id':collector.TASK_ID+'_quality_retry_v1','tasks':tasks})
    atomic_json(tmp_path/'plan.json.seal',{'sha256':sha256_file(tmp_path/'plan.json')})
    calls=[]
    def probe_run(C):
        calls.append(probe.TARGET_DATE)
        child=tmp_path/probe.TARGET_DATE
        atomic_json(child/'report.json',dict(status='PROBE_COMPLETE_REQUIRES_REVIEW',routes=[{'route':'1m_none','sha256':'new'}]))
        return str(child)
    probe=SimpleNamespace(load_helpers=lambda:SimpleNamespace(_atomic_json=atomic_json),run_probe=probe_run,
                          review_day=lambda *args:{'needs_review':True})
    fake=SimpleNamespace(TASK_ID=collector.TASK_ID,read=read_json,digest_file=sha256_file,verify_checkpoint=lambda r:None)
    assert retry.run(None,probe,fake,None)['completed_count']==17
    result=retry.run(None,probe,fake,None)
    assert len(calls)==17 and result['status']=='RETRY_COMPLETE_REQUIRES_REVIEW'
    assert all(r['changed_routes']==['1m_none'] for r in result['runs'])
