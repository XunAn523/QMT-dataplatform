from copy import deepcopy
import pytest

from ..contracts import source_quality_review as policy
from ..contracts.common import read_json,sha256_file
from ..contracts.daily_import_contract import source_row_hash
from ..importer.linux_backfill_import_cli import run_one
from ..importer.backfill_current_state_adapter import BackfillScope
from .test_backfill_pipeline import setup
from .test_backfill_current_state_adapter import ScopedFake


def evidence(sha='a'*64,date='20240808',symbol='600584.SH'):
    comparisons=[dict(route=p+'_'+a,minus_daily=dict(open=0,high=0,low=0,close=0,volume=60 if p=='1m' else 0,amount=176346 if p=='1m' else 0))
                 for p in ('1m','5m','15m','30m','1h') for a in ('none','qfq','hfq')]
    return dict(quality_status=policy.STATUS,date=date,symbol=symbol,manifest_sha256=sha,
                original_report_sha256='b'*64,repeat_report_sha256='c'*64,changed_routes=[],
                admission_reason='User approved retaining unchanged QMT values with discrepancy label.',comparisons=comparisons)


@pytest.mark.parametrize('change',['daily','scope','hash','price','changed','missing'])
def test_admission_rejects_unapproved_evidence(change):
    manifest=dict(task_kind='BACKFILL',target_trade_date='20240808')
    review=evidence()
    if change=='daily': manifest['task_kind']='DAILY'
    if change=='scope': manifest['target_trade_date']='20240807'
    if change=='hash': review['manifest_sha256']='d'*64
    if change=='price': review['comparisons'][0]['minus_daily']['high']=0.01
    if change=='changed': review['changed_routes']=['1m_none']
    if change=='missing': review['comparisons'].pop()
    with pytest.raises(ValueError):
        policy.validate_review(review,manifest,['600584.SH'],'a'*64)


def test_marked_import_audit_replay_and_default_remains_valid(tmp_path,monkeypatch):
    ready,env=setup(tmp_path)
    # Reuse the real Parquet fixture's date; production whitelist is tested above.
    monkeypatch.setattr(policy,'SCOPE',policy.SCOPE|{('20260828','600584.SH')})
    review=evidence(sha256_file(ready/'manifest.json'),'20260828')
    fake=ScopedFake()
    opts=dict(receipt_root=tmp_path/'receipts',transport_factory=lambda _:fake,health=lambda *_:None,
              source_quality_review=review)
    scope=BackfillScope('20260828',('600584.SH',))
    result=run_one(ready,scope,env,execute=True,**opts)
    assert result['status']=='BACKFILL_VERIFIED'
    rows=[r for r in fake.raw_rows if '_raw_' not in r['__table']]
    assert rows and all(r['quality_status']==policy.STATUS for r in rows)
    assert all(r['source_row_hash']==source_row_hash(r) for r in rows)
    assert any('source_quality_review' in r['validation_details'] for rs in fake.ledger.values() for r in rs if r['state']=='PUBLISHED')
    before=deepcopy(fake.raw_rows)
    assert run_one(ready,scope,env,execute=True,**opts)['status']=='BACKFILL_VERIFIED'
    assert fake.raw_rows==before
    raw=rows[0]
    with pytest.raises(ValueError,match='suspension'):
        policy.mark_reviewed_row(dict(raw,quality_status='suspended',suspend_flag=1))
    plain=ScopedFake()
    result=run_one(ready,scope,env,execute=True,receipt_root=tmp_path/'plain',transport_factory=lambda _:plain,health=lambda *_:None)
    assert result['status']=='BACKFILL_VERIFIED'
    plainrows=[r for r in plain.raw_rows if '_raw_' not in r['__table']]
    assert all(r['quality_status']=='valid' for r in plainrows)
    fields=('open','high','low','close','volume','amount','qmt_index')
    assert [[r[k] for k in fields] for r in rows]==[[r[k] for k in fields] for r in plainrows]
