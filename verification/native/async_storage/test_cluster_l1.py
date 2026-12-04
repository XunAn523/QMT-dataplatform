"""RAM rebuild is private; only confirmed shared WAL grants durability."""
from copy import deepcopy
from pathlib import Path
import pytest
from realtime.cluster.worker import L1Replay,normalized_append
from realtime.cluster.wire import Conflict
from realtime.standalone.native import NativeProcess
from realtime.split_runtime.protocol import timestamp
from verification.native.p3.reference import Oracle

ROOT=Path(__file__).resolve().parents[3]
EXE=ROOT/'build/native-windows-release/Release/qmt-l1-replay.exe'
DAY='2026-11-30';SYMBOL='000001.SZ';M=60000000000
UNITS='qmt-l1-pvolume-lots-cny.v2'
IDENTITY=dict(day=DAY,session='sdk-1',generation=1,units=UNITS,symbols=[SYMBOL])


def fact(seq=2,at=None):
    return dict(symbol=SYMBOL,event_id='event-'+str(seq),event_time_ns=at or timestamp(DAY,9,30,10),
        sequence=seq,generation=1,price='10.123000000000000001',cumulative_volume='11',cumulative_amount='110.000000000000000001')


def window():
    return dict(symbol=SYMBOL,trading_date=DAY,start_ns=timestamp(DAY,9,30),end_ns=timestamp(DAY,9,31),facts=[fact()],
        baseline=dict(fact(1,timestamp(DAY,9,29,59)),cumulative_volume='10',cumulative_amount='100'),
        coverage_complete=True,unit_contract=UNITS,include_closing_instant=False)


def test_cluster_minute_business_output_equals_frozen_python_oracle(tmp_path):
    process=NativeProcess(EXE)
    try:
        replay=L1Replay(process,tmp_path/'must-not-exist.sqlite',IDENTITY)
        assert replay.execute(dict(op='store_append',facts=[fact()],minute=timestamp(DAY,9,30)//M))['result']['accepted_prefix']==[True]
        replay.execute(dict(op='clock_observe',symbol=SYMBOL,time=timestamp(DAY,9,31)))
        actual=replay.execute(dict(op='store_build',window=window()))
        expected=Oracle().step(dict(op='minute',window=window()))
        assert actual['result']==expected['result'] and actual['error']==expected['error']
        assert not list(tmp_path.rglob('*.sqlite*'))
    finally:process.close()


def test_cluster_confirmed_commands_rebuild_identical_response(tmp_path):
    inputs=[dict(op='store_append',facts=[fact()],minute=timestamp(DAY,9,30)//M),
        dict(op='clock_observe',symbol=SYMBOL,time=timestamp(DAY,9,31)),dict(op='store_build',window=window())]
    responses=[]
    for index in range(2):
        process=NativeProcess(EXE)
        try:
            replay=L1Replay(process,None,IDENTITY)
            responses.append([replay.execute(deepcopy(c)) for c in inputs])
        finally:process.close()
    assert responses[0]==responses[1]


def test_old_prefix_normalization_preserves_every_business_field():
    old=dict(result=dict(durable_prefix=[True],error=None),error=None,state={'clock':{'day':DAY}})
    new=dict(old,result=dict(accepted_prefix=[True],error=None,storage='reconstructible_ram'))
    assert normalized_append(old)==normalized_append(new)
    changed=dict(new,state={'clock':{'day':'2026-12-01'}})
    assert normalized_append(old)!=normalized_append(changed)
    with pytest.raises(Conflict):normalized_append(dict(new,result=dict(new['result'],extra=True)))


def test_ram_window_capacity_and_regressing_watermark_are_bounded():
    process=NativeProcess(EXE)
    try:
        replay=L1Replay(process,None,IDENTITY);view=replay.view;minute=timestamp(DAY,9,30)//M
        assert view.append(dict(facts=[fact()],minute=minute,max_items=1))['accepted_prefix']==[True]
        assert view.append(dict(facts=[fact(3)],minute=minute,max_items=1))['accepted_prefix']==[True]
        assert len(view.facts)==1 and next(iter(view.facts))[1]==3
        with pytest.raises(Conflict):view.append(dict(facts=[fact(4)],minute=minute-1))
        view.append(dict(facts=[fact(4,timestamp(DAY,9,32,10))],minute=minute+2))
        assert len(view.facts)==1 and next(iter(view.facts))[1]==4
    finally:process.close()
