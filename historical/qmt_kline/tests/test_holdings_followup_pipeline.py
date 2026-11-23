import pytest
from ..delivery import holdings_followup_pipeline as followup
from ..contracts.common import atomic_json,read_json,sha256_file
from ..importer.clickhouse_daily_adapter import RunIdentityConflict
from .test_backfill_current_state_adapter import service,build_run


@pytest.mark.parametrize('opt_in,occupied,passes',[(False,False,False),(True,False,True),(True,True,False)])
def test_older_date_only_allowed_for_explicit_empty_scope(tmp_path,opt_in,occupied,passes):
    adapter,fake,_=service(tmp_path)
    adapter.allow_empty_scope_older_acquisition=opt_in
    original=fake.query_rows
    checked=[]
    def query(sql,params):
        if 'qmt:acquisition-watermark' in sql:
            return [{'latest':'2030-01-01T00:00:00Z'}]
        if 'qmt:empty-backfill-scope' in sql:
            checked.append(sql)
            assert params['symbols']==list(adapter.scope.symbols)
            return [{'n':1 if occupied else 0}]
        return original(sql,params)
    fake.query_rows=query
    path=build_run(tmp_path,'older')
    if passes:
        assert adapter.execute(path).ack_eligible
        assert len(checked)==6
        assert adapter.audit(path)['status']=='PASS'
    else:
        with pytest.raises(RunIdentityConflict):
            adapter.execute(path)
        assert fake.replace_count==0 and not fake.raw_rows


def test_followup_import_receipt_resume_and_control_pin(tmp_path):
    incoming=tmp_path/'incoming'
    entries=[]
    for i,(date,symbol) in enumerate(sorted(followup.EXPECTED)):
        run='backfill_'+str(i)
        atomic_json(incoming/run/'manifest.json',{'id':run})
        entries.append(dict(run_id=run,date=date,symbol=symbol,manifest_sha256=sha256_file(incoming/run/'manifest.json')))
    control=tmp_path/'control.json'
    atomic_json(control,dict(task_id=followup.TASK,status='TRANSFER_FINISHED',deliveries=entries))
    receipts=tmp_path/'receipts'
    calls=[]
    def importer(delivery,scope,env,**kwargs):
        assert kwargs['allow_empty_scope_older_acquisition']
        calls.append(delivery.name)
        path=receipts/(delivery.name+'.json')
        atomic_json(path,{'status':'BACKFILL_VERIFIED','scope':scope.evidence()})
        return dict(status='BACKFILL_VERIFIED',receipt_path=str(path),receipt_sha256=sha256_file(path))
    assert followup.import_all(control,incoming,receipts,{},importer=importer)['verified_count']==11
    assert followup.import_all(control,incoming,receipts,{},importer=importer)['status']=='FOLLOWUP_VERIFIED'
    assert len(calls)==11
    atomic_json(receipts/(entries[0]['run_id']+'.json'),{'tampered':True})
    with pytest.raises(ValueError,match='receipt changed'):
        followup.import_all(control,incoming,receipts,{},importer=importer)
    c=read_json(control)
    c['deliveries'][0]['date']='20240101'
    atomic_json(control,c)
    with pytest.raises(ValueError,match='exact eleven'):
        followup.import_all(control,incoming,receipts,{},importer=importer)
