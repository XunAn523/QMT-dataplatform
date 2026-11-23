from copy import deepcopy
import pandas as pd
import pytest

from ..contracts import source_quality_review as policy
from ..contracts.common import atomic_json,read_json,sha256_file
from ..delivery.backfill_delivery_cli import prepare, csv_comparisons
from ..delivery import holdings_discrepancy_pipeline as pipeline
from ..prototypes.backfill.PROTOTYPE_holdings_probe import inspect_activity,review_day
from .test_backfill_pipeline import source_probe
from .test_source_quality_review import evidence


def test_real_csv_discrepancy_admission_requires_exact_evidence(tmp_path,monkeypatch):
    monkeypatch.setattr(policy,'SCOPE',policy.SCOPE|{('20260828','600584.SH')})
    path=source_probe(tmp_path)
    report=read_json(path)
    reviews=[]
    for row in report['routes']:
        csv=path.parent/row['file']
        frame=pd.read_csv(csv)
        if row['route'].startswith('1m_'):
            frame.loc[1,'volume']+=60
            frame.to_csv(csv,index=False)
            row['sha256']=sha256_file(csv)
        reviews.append(dict(route=row['route'],rows=len(frame),quality={'pass':True},
                            activity=inspect_activity(frame,row['route'].split('_')[0])))
    atomic_json(path,report)
    review=evidence(date='20260828')
    review['repeat_report_sha256']=sha256_file(path)
    review['comparisons']=review_day({'routes':reviews},'600584.SH','20260828')['comparisons']
    with pytest.raises(ValueError,match='daily comparison'):
        prepare(path,tmp_path/'default')
    changed=deepcopy(review)
    changed['comparisons'][0]['minus_daily']['amount']+=1
    with pytest.raises(ValueError,match='actual CSV'):
        prepare(path,tmp_path/'wrong',source_quality_review=changed)
    ready=prepare(path,tmp_path/'approved',source_quality_review=review)
    assert pd.read_parquet(ready/'1m_none_part_00001.parquet')['volume'].sum()==300
    # Reproduce QMT's in-memory delta versus the same CSV read by pandas.
    noisy=deepcopy(review)
    noisy['comparisons'][0]['minus_daily']['close']=1.7763568394002505e-15
    with pytest.raises(ValueError,match='actual CSV'):
        prepare(path,tmp_path/'noisy',source_quality_review=noisy)
    originals={p:sha256_file(p) for p in path.parent.glob('*.csv')}
    noisy['probe_comparisons']=noisy['comparisons']
    noisy['comparisons']=csv_comparisons(path)
    fixed=prepare(path,tmp_path/'fixed',source_quality_review=noisy)
    assert noisy['probe_comparisons'][0]['minus_daily']['close']==1.7763568394002505e-15
    assert all(sha256_file(p)==sha for p,sha in originals.items())
    pd.testing.assert_frame_equal(pd.read_parquet(fixed/'1m_none_part_00001.parquet'),
                                  pd.read_parquet(ready/'1m_none_part_00001.parquet'))


def test_seventeen_receipts_keep_evidence_and_resume(tmp_path):
    entries=[]
    incoming=tmp_path/'incoming'
    for i,(date,symbol) in enumerate(sorted(pipeline.EXPECTED)):
        run='backfill_'+str(i)
        manifest=dict(task_kind='BACKFILL',target_trade_date=date,source_manifest_sha256='c'*64)
        atomic_json(incoming/run/'manifest.json',manifest)
        sha=sha256_file(incoming/run/'manifest.json')
        entries.append(dict(date=date,symbol=symbol,run_id=run,manifest_sha256=sha,
                            source_quality_review=evidence(sha,date,symbol)))
    control=tmp_path/'control.json'
    atomic_json(control,dict(task_id=pipeline.TASK,status='TRANSFER_FINISHED',deliveries=entries))
    receipts=tmp_path/'receipts'
    calls=[]
    def importer(delivery,scope,env,**kwargs):
        review=kwargs['source_quality_review']
        assert review['symbol']==scope.symbols[0] and review['date']==scope.trade_date
        calls.append(delivery.name)
        path=receipts/(delivery.name+'.json')
        atomic_json(path,dict(status='BACKFILL_VERIFIED',source_quality_review=review))
        return dict(status='BACKFILL_VERIFIED',receipt_path=str(path),receipt_sha256=sha256_file(path))
    result=pipeline.import_all(control,incoming,receipts,{},importer=importer)
    assert result['verified_count']==17 and result['status']=='DISCREPANCY_VERIFIED'
    pipeline.import_all(control,incoming,receipts,{},importer=importer)
    assert len(calls)==17
    c=read_json(control)
    c['deliveries'][0]['source_quality_review']['admission_reason']='changed'
    atomic_json(control,c)
    with pytest.raises(ValueError,match='control changed'):
        pipeline.import_all(control,incoming,receipts,{},importer=importer)
