"""Current split topology, phase, and missing evidence never borrow legacy PASS."""
from copy import deepcopy
from io import BytesIO
import json
import urllib.error
import pytest
from realtime.split_runtime.protocol import timestamp


def sample(n=100,bad=0):
    return dict(pid=1,release='a'*40,stats=dict(fitted=n,callback_ge_1ms=bad,
        worker_ge_1ms=bad,callback_missing=0),worker_histogram=dict(count=n,
        buckets=[n,0,0,0,0,0,0]))


def test_current_single_owner_strict_window_and_equality_count():
    from realtime.split_runtime.monitor_contracts import current_latency
    a=sample(100);b=sample(200)
    assert current_latency(b,a,phase='MARKET')['worker']['status']=='PASS'
    b['stats']['worker_ge_1ms']=1
    assert current_latency(b,a,phase='MARKET')['worker']['status']=='FAIL'
    assert current_latency(b,a,phase='POSTCLOSE')['worker']['status']=='UNVERIFIED'


def test_missing_metrics_no_samples_or_restart_never_pass():
    from realtime.split_runtime.monitor_contracts import current_latency
    a=sample()
    for b in (a,dict(a,pid=2),dict(a,stats={})):
        assert current_latency(b,a,phase='MARKET')['worker']['status']=='UNVERIFIED'
    b=sample(200);b['stats']['callback_missing']=1
    assert current_latency(b,a,phase='MARKET')['callback']['status']=='FAIL'


def test_p99_is_window_histogram_proof_and_not_a_subtracted_quantile():
    from realtime.split_runtime.monitor_contracts import current_latency
    a=sample(100);b=sample(200)
    result=current_latency(b,a,phase='MARKET')['p99']
    assert result['status']=='PASS' and result['upper_exclusive_ns']==50_000
    b['worker_histogram']['buckets']=[100,0,0,0,0,100,0]
    assert current_latency(b,a,phase='MARKET')['p99']['status']=='FAIL'


def test_phase_uses_approved_calendar_instead_of_weekday_guess():
    from realtime.split_runtime.monitor_contracts import market_phase
    from tests.test_l2_session_admission import calendar
    c=calendar()
    assert market_phase(timestamp('2026-11-04',10),c)=='MARKET'
    assert market_phase(timestamp('2026-11-04',12),c)=='LUNCH'
    assert market_phase(timestamp('2026-11-04',16),c)=='POSTCLOSE'
    assert market_phase(timestamp('2026-11-04',10),None)=='UNKNOWN'


@pytest.mark.parametrize('phase,code,detail,expected',[
    ('POSTCLOSE',503,'current session recovery unavailable',True),
    ('POSTCLOSE',503,'database unavailable',False),('POSTCLOSE',500,'current session recovery unavailable',False),
    ('MARKET',503,'current session recovery unavailable',False)])
def test_only_exact_expected_postclose_503_passes_bar_route(tmp_path,monkeypatch,phase,code,detail,expected):
    from scripts.verify import monitor_realtime_production as m
    marker=tmp_path/'cold.json';marker.write_text(json.dumps(dict(port=28770,commit='a'*40)))
    monkeypatch.setattr(m,'COLD_QUERY_RELEASE_MARKER',marker)
    class Response:
        def __init__(self,value):self.value=value
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def read(self):return json.dumps(self.value).encode()
    def request(url,timeout):
        if url.endswith('/health'):return Response(dict(status='ok',release_commit='a'*40,bar_projection=dict(ready=True)))
        if '/raw/' in url:return Response(dict(events=[]))
        raise urllib.error.HTTPError(url,code,'synthetic',{},BytesIO(json.dumps(dict(detail=detail)).encode()))
    monkeypatch.setattr(m.urllib.request,'urlopen',request)
    checks,_=m.cold_query_checks(100,phase=phase)
    assert checks['cold_bar_history_bounded'] is expected
    assert checks['cold_raw_tail_bounded']


def test_monitor_calendar_does_not_import_runtime_transport_config(tmp_path,monkeypatch):
    from scripts.verify import monitor_realtime_production as m
    import realtime.streaming.trading_calendar as calendar_module
    from tests.test_l2_session_admission import calendar
    path=tmp_path/'runtime.json'
    path.write_text(json.dumps(dict(calendar_path=str(tmp_path/'calendar'),market_key='CN_A',calendar_sha256='a'*64)))
    monkeypatch.setattr(calendar_module,'load_trading_calendar_manifest',lambda *a,**k:calendar())
    assert m.approved_split_phase(timestamp('2026-11-04',16),path)=='POSTCLOSE'
    path.write_text('{}')
    assert m.approved_split_phase(timestamp('2026-11-04',16),path)=='UNKNOWN'


def test_gateway_send_is_an_independent_strict_gate_not_worker_or_cache_pass():
    from realtime.split_runtime.monitor_contracts import current_gateway_latency
    def report(count,bad=0,unknown=0):
        return dict(pid=1,release='a'*40,book_send_hotpath=dict(
            streaming=dict(count=count,ge_1ms=bad),initial_cache=dict(count=1000),unverified=unknown,trace_rejected=0))
    assert current_gateway_latency(report(200),report(100),phase='MARKET')['status']=='PASS'
    assert current_gateway_latency(report(200,1),report(100),phase='MARKET')['status']=='FAIL'
    assert current_gateway_latency(report(200,unknown=1),report(100),phase='MARKET')['status']=='FAIL'
    assert current_gateway_latency(report(100),report(100),phase='MARKET')['status']=='UNVERIFIED'
    assert current_gateway_latency(report(200),report(100),phase='POSTCLOSE')['status']=='UNVERIFIED'
