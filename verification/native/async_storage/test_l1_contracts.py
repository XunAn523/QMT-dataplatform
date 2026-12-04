"""Run the same frozen L1 scene through old and async ports, compare every value."""
import asyncio
from dataclasses import asdict
from hashlib import sha256
import importlib
import inspect
from itertools import product
import json
import os

import pytest

from verification.native.async_storage.test_l1_storage import opened,new_wal,SessionState
from realtime.tests.runtime import test_l1_midday_baseline as fixture_module
from realtime.tests.runtime import test_l1_minute_wal as wal_module
from realtime.tests.runtime import test_l1_auction_wal_checkpoint as auction_module

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN'),reason='isolated real PostgreSQL required')


def scenes():
    result=[]
    for module_name in ('test_l1_midday_baseline','test_l1_source_sealing','test_l1_source_admission',
                        'test_l1_source_recovery','test_l1_lunch_resume'):
        module=importlib.import_module('realtime.tests.runtime.'+module_name)
        for name,fn in vars(module).items():
            if not name.startswith('test_') or not callable(fn):continue
            args=set(inspect.signature(fn).parameters)
            if 'midday_lane' not in args:continue
            parameters=[{}]
            for mark in getattr(fn,'pytestmark',[]):
                if mark.name!='parametrize':continue
                keys=mark.args[0].split(',') if isinstance(mark.args[0],str) else mark.args[0]
                additions=[dict(zip(keys,(v,) if len(keys)==1 else v)) for v in mark.args[1]]
                parameters=[dict(old,**new) for old,new in product(parameters,additions)]
            for i,values in enumerate(parameters):
                if args-{'request'}!={'midday_lane',*values}:raise ValueError('unhandled fixture in '+name)
                result.append(pytest.param(fn,values,id=module_name+'.'+name+'.'+str(i)))
    return result


def capture(fixture):
    lane,_,sent,incidents,_,storage,loss=fixture
    state=lane.state
    values=({key:json.loads(body) for key,body in state.db.execute('SELECT k,v FROM meta')}
            if hasattr(state,'db') else {key:json.loads(value[1]) for key,value in state.values.items()})
    return dict(sent=sent,incidents=incidents,state=values,pending=state.pending(),
        source=lane.source_status(),close=lane.close_status(),resume=lane.resume_status(),next=lane.next,
        loss=[asdict(v) for v in loss.rows])


def _execute(fn,values,path):
    from types import SimpleNamespace
    path.mkdir()
    finalizers=[]
    generator=fixture_module.midday_lane.__wrapped__(path)
    fixture=next(generator)
    try:
        options=dict(values)
        if 'request' in inspect.signature(fn).parameters:options['request']=SimpleNamespace(addfinalizer=finalizers.append)
        fn(midday_lane=fixture,**options)
        # Freeze before closing/reusing any mutable domain references.
        return json.dumps(capture(fixture),sort_keys=True,separators=(',',':'),allow_nan=False)
    finally:
        for finalizer in reversed(finalizers):finalizer()
        generator.close()


def execute(fn,values,path):
    from verification.native.sqlite_oracle.context import enabled
    with enabled():return _execute(fn,values,path)


@pytest.mark.parametrize('fn,values',scenes())
def test_l1_scene_exact_with_real_async_storage(tmp_path,monkeypatch,fn,values):
    expected=execute(fn,values,tmp_path/'oracle')
    async def run():
        async with opened(tmp_path/'data') as (store,c):
            with monkeypatch.context() as patch:
                patch.setattr(fixture_module,'SessionState',lambda owner,day:SessionState(store,c,owner,day))
                patch.setattr(fixture_module,'open_wal',lambda root,raw,sink,**kw:new_wal(store,c,root,raw,sink,kw.get('max_items',10)))
                actual=await c.run(execute,fn,values,tmp_path/'async')
            if json.loads(actual)!=json.loads(expected):
                (tmp_path/'expected.json').write_text(expected,encoding='utf8')
                (tmp_path/'actual.json').write_text(actual,encoding='utf8')
            assert json.loads(actual)==json.loads(expected)
            (tmp_path/'comparison.json').write_text(json.dumps(dict(status='PASS',test=fn.__name__,parameters=values,
                expected_sha256=sha256(expected.encode()).hexdigest(),actual_sha256=sha256(actual.encode()).hexdigest())),encoding='utf8')
    asyncio.run(run())


WAL_SCENES=[(wal_module,name) for name in (
    'test_durable_restart_and_confirmed_expiry','test_uncommitted_expiry_is_recorded_and_failed_report_rolls_back',
    'test_capacity_discards_oldest_only_after_loss_is_recorded','test_late_input_invalidates_previously_committed_snapshot',
    'test_capacity_evicts_previous_minute_before_current','test_cannot_reopen_an_existing_wal_for_another_source_session',
    'test_committed_eviction_is_reconciled_after_confirmation_failure')]
WAL_SCENES += [(auction_module,name) for name in (
    'test_auction_summary_recovers_from_dedicated_wal','test_auction_checkpoint_cannot_erase_recorded_extreme',
    'test_fold_retained_auction_facts_is_durable_and_rejects_unseen_old_sequence',
    'test_only_atomically_consumed_auction_facts_expire_without_loss','test_late_auction_loss_and_quality_are_committed_together')]


@pytest.mark.parametrize('module,name',WAL_SCENES,ids=[v[1] for v in WAL_SCENES])
def test_existing_wal_and_auction_boundary_contract(tmp_path,monkeypatch,module,name):
    async def run():
        async with opened(tmp_path/'data') as (store,c):
            with monkeypatch.context() as patch:
                patch.setattr(module,'open_wal',lambda root,raw,sink,**kw:new_wal(store,c,root,raw,sink,kw.get('max_items',10)))
                await c.run(getattr(module,name),tmp_path)
    asyncio.run(run())
