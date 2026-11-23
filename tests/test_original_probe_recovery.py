from types import SimpleNamespace
from unittest.mock import patch
import json

from scripts.verify import monitor_split_trading_day as observer
from scripts.verify.monitor_acceptance_window import Sink
from tests.test_monitor_split_trading_day import profile


class Refused(Exception):
    def __init__(self,status=403):
        super().__init__('server rejected handshake')
        self.response=SimpleNamespace(status_code=status)


def future_profile():
    p=profile();p['trade_date']='2099-01-01';return p


def test_refusal_context_distinguishes_observed_capacity_from_unknown():
    from scripts.verify.original_probe_diagnostics import refusal_context
    p=profile()
    full=refusal_context(Refused(),p,'/ws/poller/l2/order',health_reader=lambda _:dict(
        pid=12,connections=10,max_connections=10,ready=True,secret='must not retain'))
    assert full['classification']=='HTTP_403_CAPACITY_OBSERVED'
    assert full['health']['connections']==10 and 'secret' not in full['health']
    unknown=refusal_context(Refused(),p,'/ws/poller/l2/order',health_reader=lambda _:dict(
        pid=12,connections=9,max_connections=10,ready=True))
    assert unknown['classification']=='HTTP_403_UNEXPLAINED'
    assert 'auth_failed' not in json.dumps(unknown)


def test_one_bounded_retry_preserves_failure_then_records_recovery(tmp_path):
    p=future_profile();sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB))
    instance=observer.CaptureFirstObserver(sink,observer.time.time()+100,tmp_path/'STOP',p)
    route='/ws/poller/l2/order';attempts=[];waits=[]
    def connection(*args,**kwargs):
        attempts.append(route)
        if len(attempts)==1:raise Refused()
    instance.connection=connection;instance.wait=waits.append
    instance.probe_health_reader=lambda _:dict(pid=12,connections=10,max_connections=10,ready=True)
    try:
        assert instance.original_probe(route)
        assert attempts==[route,route] and waits==[10]
        assert instance.errors[route]==1 and not instance.stop.is_set()
    finally:sink.close()
    import gzip
    records=[]
    for path in tmp_path.glob('capture-*.jsonl.gz'):
        with gzip.open(path,'rt',encoding='utf8') as f:records.extend(json.loads(line) for line in f)
    assert sum(r['kind']=='original_probe_failure' for r in records)==1
    assert any(r['kind']=='original_probe_recovered' for r in records)


def test_repeated_403_is_not_retried_forever_or_misreported_as_success(tmp_path):
    p=future_profile();sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB))
    instance=observer.CaptureFirstObserver(sink,observer.time.time()+100,tmp_path/'STOP',p)
    attempts=[];waits=[]
    def refused(*args,**kwargs):attempts.append(1);raise Refused()
    instance.connection=refused;instance.wait=waits.append
    instance.probe_health_reader=lambda _:(_ for _ in ()).throw(TimeoutError())
    try:
        assert instance.original_probe('/ws/poller/l2/transaction') is False
        assert len(attempts)==2 and waits==[10] and not instance.stop.is_set()
    finally:sink.close()


def test_authentication_denial_and_budget_failure_never_use_capacity_retry(tmp_path):
    p=future_profile();sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB))
    instance=observer.CaptureFirstObserver(sink,observer.time.time()+100,tmp_path/'STOP',p)
    instance.wait=lambda _:(_ for _ in ()).throw(AssertionError('unexpected retry'))
    instance.probe_health_reader=lambda _:(_ for _ in ()).throw(AssertionError('unexpected health'))
    try:
        instance.connection=lambda *a,**k:(_ for _ in ()).throw(Refused(401))
        assert instance.original_probe('/ws/poller/l2/order') is False
        instance.connection=lambda *a,**k:(_ for _ in ()).throw(observer.BudgetStop('local_disk_reserve'))
        import pytest
        with pytest.raises(observer.BudgetStop):instance.original_probe('/ws/poller/l2/order')
    finally:sink.close()


def test_retry_never_claims_recovery_after_the_market_capture_deadline(tmp_path):
    p=profile();now=[observer.stamp(p['trade_date'],'15:00:05')]
    sink=Sink(tmp_path,disk=lambda _:SimpleNamespace(free=100*observer.GIB));attempts=[]
    with patch.object(observer.time,'time',side_effect=lambda:now[0]):
        instance=observer.CaptureFirstObserver(sink,now[0]+100,tmp_path/'STOP',p)
        def connection(*args,**kwargs):
            attempts.append(1)
            if len(attempts)==1:raise Refused()
        instance.connection=connection
        instance.probe_health_reader=lambda _:dict(pid=1,connections=10,max_connections=10,ready=True)
        instance.wait=lambda seconds:now.__setitem__(0,now[0]+seconds)
        try:
            assert instance.original_probe('/ws/poller/l2/order') is False
            assert attempts==[1]
        finally:sink.close()
