from threading import Event
import time
import pytest

from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError,ClickHouseMinuteBackend


def test_cleanup_transport_failure_retries_with_bounded_backoff_and_retains_failure():
    from realtime.split_runtime.cleanup import retry_l1_cleanup
    class Stop:
        def is_set(self):return False
        def wait(self,seconds):clock[0]+=seconds;return False
    clock=[0.];attempts=[];observed=[]
    def action():
        attempts.append(clock[0])
        if len(attempts)<3:raise ClickHouseBackendError('private-secret',kind='transport')
        return True
    assert retry_l1_cleanup(action,stop=Stop(),observe=observed.append,clock=lambda:clock[0])
    assert attempts==[0,10,30]
    assert observed[-1]['phase']=='DONE' and observed[-1]['failures']==2
    assert 'private-secret' not in repr(observed)


def test_cleanup_retries_are_bounded_and_cannot_turn_unknown_failure_into_success():
    from realtime.split_runtime.cleanup import retry_l1_cleanup
    class Stop:
        def is_set(self):return False
        def wait(self,seconds):clock[0]+=seconds;return False
    clock=[0.];calls=[];observed=[]
    def action():
        calls.append(clock[0]);raise ClickHouseBackendError('failed',kind='timeout')
    with pytest.raises(ClickHouseBackendError):
        retry_l1_cleanup(action,stop=Stop(),observe=observed.append,clock=lambda:clock[0])
    assert calls==[0,10,30,60]
    assert observed[-1]['phase']=='EXHAUSTED' and observed[-1]['failures']==4


def test_cleanup_does_not_retry_writer_join_errors_or_permanent_credentials_failure():
    from realtime.split_runtime.cleanup import retry_l1_cleanup
    for error in (RuntimeError('writer still running'),ClickHouseBackendError('denied',kind='http',http_status=403)):
        calls=[]
        def action():calls.append(1);raise error
        with pytest.raises(type(error)):
            retry_l1_cleanup(action,stop=Event(),observe=lambda _:None)
        assert calls==[1]


def test_cleanup_backoff_stops_without_marking_cleaned():
    from realtime.split_runtime.cleanup import retry_l1_cleanup
    stop=Event();observed=[]
    def action():stop.set();raise ClickHouseBackendError('down',kind='transport')
    assert retry_l1_cleanup(action,stop=stop,observe=observed.append) is False
    assert observed[-1]['phase']=='INTERRUPTED'


def test_live_l1_worker_survives_one_cleanup_failure_without_clearing_local_state_early(tmp_path,monkeypatch):
    from realtime.split_runtime import l1_service,cleanup
    from realtime.split_runtime.infra import ProcessOwner,SessionState
    from realtime.split_runtime.protocol import timestamp
    day='2026-11-16';now=timestamp(day,16,40)
    monkeypatch.setattr(l1_service.time,'time_ns',lambda:now)
    monkeypatch.setattr(cleanup,'CLEANUP_BACKOFF_SECONDS',(.02,.02,.02))
    owner=ProcessOwner(tmp_path/'realtime-split','l1');state=SessionState(owner,day)
    state.put('sentinel',True);state.close()
    class Storage:
        calls=0
        def write(self,*args):return 'CONFIRMED'
        def clean_day(self,day,*,io_joined):
            self.calls+=1;assert io_joined
            if self.calls==1:
                with SessionRead(owner,day) as saved:assert saved.get('sentinel') and not saved.get('cleaned',False)
                raise ClickHouseBackendError('transient',kind='transport')
    class SessionRead:
        def __init__(self,owner,day):self.state=SessionState(owner,day)
        def __enter__(self):return self.state
        def __exit__(self,*args):self.state.close()
    storage=Storage();incidents=[]
    worker=l1_service.L1BarWorker({},owner,storage,lambda *args:incidents.append(args),
        clean_session=cleanup.clean_session,offer_exception=lambda *args:True)
    try:
        deadline=time.monotonic()+3
        while not worker.view().get('cleaned'):
            assert time.monotonic()<deadline,worker.view()
            assert not worker.view()['failed'],worker.view()
            time.sleep(.005)
        view=worker.view()
        assert storage.calls==2 and view['cleanup_recovery']['failures']==1
        assert view['cleanup_recovery']['phase']=='DONE' and view['persistence_healthy']
        assert not any(code=='L1_BAR_WORKER_FAILED' for code,_,_ in incidents)
        assert any(code=='L1_CLEANUP_REQUEST_RETRY' for code,_,_ in incidents)
    finally:worker.close();owner.close()


def test_http_failure_diagnostics_are_sanitized_and_classified():
    from urllib.error import HTTPError,URLError
    from io import BytesIO
    from email.message import Message
    backend=ClickHouseMinuteBackend(endpoint='http://127.0.0.1:8123',database='data_platform_realtime',
        credentials=lambda:('user','secret'),timeout_seconds=1)
    class Opener:
        def open(self,*args,**kwargs):raise URLError('private-secret')
    backend._opener=Opener()
    with pytest.raises(ClickHouseBackendError) as found:backend._query('SELECT 1')
    assert found.value.safe_details()==dict(kind='transport')
    assert 'secret' not in str(found.value)
    class HTTP:
        def open(self,*args,**kwargs):
            headers=Message();headers['X-ClickHouse-Exception-Code']='497'
            raise HTTPError('http://private',500,'private-secret',headers,BytesIO(b'private-secret'))
    backend._opener=HTTP()
    with pytest.raises(ClickHouseBackendError) as found:backend._query('SELECT 1')
    assert found.value.safe_details()==dict(kind='http',http_status=500,clickhouse_code=497)
    assert not found.value.retryable
