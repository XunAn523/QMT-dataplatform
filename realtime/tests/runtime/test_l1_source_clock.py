"""ST01 SC01-SC07: source-owned progress has no processing-clock input."""
from copy import deepcopy
from dataclasses import replace
import json
import time

import pytest

from realtime.split_runtime.l1_source_clock import L1SourceClock, raw_source_time_ns
from realtime.split_runtime.protocol import timestamp
from realtime.tests.runtime.test_l1_wal_minute_build import event

DAY='2026-11-19'
IDENTITY=('source-clock-test', 7)
SYMBOLS=('688449.SH','920029.BJ')


def clock():
    return L1SourceClock(source_identity=IDENTITY, symbols=SYMBOLS)


@pytest.mark.parametrize('wall',[0,timestamp(DAY,8),timestamp(DAY,12),timestamp(DAY,16),
    timestamp('2026-11-18',12),timestamp('2026-11-20',12),timestamp(DAY,13)-1_000_000])
def test_sc01_sc02_first_source_binds_day_independent_of_wall(monkeypatch,wall):
    monkeypatch.setattr(time,'time_ns',lambda:wall)
    c=clock()
    assert c.snapshot()['phase']=='WAITING_SOURCE_TIME' and c.day is None
    assert c.observe(timestamp(DAY,13),SYMBOLS[0],serial=1)
    assert c.day==DAY and c.max_source_time_ns==timestamp(DAY,13)
    assert c.snapshot()['phase']=='PM' and not c.closed


def test_sc04_progress_is_monotonic_and_old_day_cannot_reopen():
    c=clock(); c.observe(timestamp(DAY,15,0,3),SYMBOLS[0],serial=1)
    assert c.closed
    assert c.observe(timestamp(DAY,10),SYMBOLS[0],serial=2)
    assert c.closed and c.symbol_time(SYMBOLS[0])==timestamp(DAY,15,0,3)
    assert not c.observe(timestamp('2026-11-18',13),SYMBOLS[0],serial=3)
    assert c.day==DAY
    assert c.observe(timestamp('2026-11-20',9,15),SYMBOLS[1],serial=4)
    assert c.day=='2026-11-20' and not c.closed and c.symbol_time(SYMBOLS[0]) is None


def test_sc05_identity_and_checkpoint_roundtrip_are_exact():
    c=clock(); c.observe(timestamp(DAY,11,30,3),SYMBOLS[0],serial=1)
    saved=c.snapshot(); restored=clock(); restored.restore(saved)
    assert restored.snapshot()==saved
    for key,value in [('source_identity',['foreign',7]),('closed',True),('max_source_time_ns',0)]:
        corrupt=deepcopy(saved);corrupt[key]=value
        with pytest.raises(ValueError):clock().restore(corrupt)


def test_sc06_independent_instances_and_unknown_symbol():
    first,second=clock(),clock()
    assert not first.observe(timestamp(DAY,13),'not-subscribed',serial=1)
    first.observe(timestamp(DAY,13),SYMBOLS[0],serial=2)
    assert second.day is None
    assert first.symbol_time(SYMBOLS[1]) is None


@pytest.mark.parametrize('bad',[None,True,0,-1,1.5,'1795067560000000000'])
def test_sc07_invalid_timestamp_does_not_create_progress(bad):
    c=clock();before=c.snapshot()
    assert not c.observe(bad,SYMBOLS[0],serial=1)
    assert c.snapshot()==before


def test_sc07_raw_time_matches_vendor_and_preserves_midnight_integer():
    raw=event(timestamp(DAY,13),offset_ms=1,seq=1,price=37,volume=10,amount=3700)
    assert raw_source_time_ns(raw)==timestamp(DAY,13)+1_000_000
    doc=json.loads(raw.raw_payload);doc['vendor_payload']['time']+=1
    assert raw_source_time_ns(replace(raw,raw_payload=json.dumps(doc).encode())) is None
    source=timestamp('2026-11-20',0)-1
    doc['event_time_ns']=source;doc['vendor_payload']['time']=source
    assert raw_source_time_ns(replace(raw,raw_payload=json.dumps(doc).encode()))==source
    c=clock();c.observe(source,SYMBOLS[0],serial=1)
    assert c.day==DAY


def test_checkpoint_cannot_regress_progress_or_serial():
    c=clock();c.observe(timestamp(DAY,13),SYMBOLS[0],serial=2)
    saved=c.snapshot();old=clock();old.observe(timestamp(DAY,10),SYMBOLS[0],serial=1)
    with pytest.raises(ValueError):c.restore(old.snapshot())
    assert c.snapshot()==saved
