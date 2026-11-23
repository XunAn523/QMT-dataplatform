import time
from realtime.split_runtime.infra import ProcessOwner,SessionState
from realtime.split_runtime.l1_service import L1BarWorker
from realtime.split_runtime.protocol import timestamp
from realtime.intraday_quote_bars.qmt_observed_auction import POLICY
from tests.test_l2_session_admission import calendar

def test_empty_source_restart_reports_cleanup_without_source_day(tmp_path,monkeypatch):
    day='2026-11-20';now=timestamp(day,16)
    monkeypatch.setattr(time,'time_ns',lambda:now)
    monkeypatch.setenv('DATA_PLATFORM_RELEASE','a'*40)
    owner=ProcessOwner(tmp_path/'realtime-split','l1')
    state=SessionState(owner,day);state.clean();state.close()
    class Storage:
        def write(self,*args):return 'CONFIRMED'
        def clear_preopen(self,*args,**kwargs):return None
    worker=L1BarWorker(dict(l1_symbols=('600900.SH',),auction_policy=POLICY,calendar=calendar()),
        owner,Storage(),lambda *args:None,clean_session=lambda **kwargs:False,offer_exception=lambda *args:True)
    try:
        deadline=time.monotonic()+3
        while worker.view().get('housekeeping') is None:
            assert time.monotonic()<deadline,worker.view()
            time.sleep(.01)
        value=worker.view()
        assert value['day'] is None and value['epoch'] is None and value['ready'] is False
        assert value['cleaned'] and value['housekeeping']['operational_day']==day
        assert value['housekeeping']['namespace']==str(owner.root/day)
        assert value['housekeeping']['release']=='a'*40
    finally:worker.close();owner.close()
