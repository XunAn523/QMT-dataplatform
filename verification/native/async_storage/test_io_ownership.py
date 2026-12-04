"""Runtime Python audit events and direct CH calls on the actual Mock owners."""
import os
from pathlib import Path
import sys
import threading
import time
from uuid import uuid4
import pytest
from realtime.standalone.config import load
from realtime.standalone.runtime import Standalone
from realtime.fit_archive.records import canonical
from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseMinuteBackend
from verification.native.p5.test_standalone import profile
from verification.native.async_storage.test_l1_storage import DLL

pytestmark=pytest.mark.skipif('QMT_AS2_DSN' not in os.environ or 'QMT_FIT_CH_PORT' not in os.environ,
                            reason='isolated PostgreSQL and ClickHouse required')


def test_mock_compute_owners_do_not_open_files_or_issue_database_calls(tmp_path,monkeypatch):
    document=profile(tmp_path,port=int(os.environ['QMT_FIT_CH_PORT']))
    document['async_storage']=dict(enabled=True,deployment='as5_io_'+uuid4().hex,library=str(DLL))
    path=tmp_path/'profile.json';path.write_bytes(canonical(document));runtime=Standalone(load(path),
        (os.environ['QMT_FIT_CH_USER'],os.environ['QMT_FIT_CH_PASSWORD']),storage_dsn=os.environ['QMT_AS2_DSN'])
    active=[True];violations=[];observed={}
    def compute():
        name=threading.current_thread().name
        if not active[0] or not runtime.source_ready:return False
        if name=='qmt-p5-l2':return True
        c=getattr(getattr(runtime,'l1',None),'continuation',None)
        return name=='split-l1-bars' and c is not None and c.phase=='RUNNING'
    def observe(event,args):
        if event in {'open','os.mkdir','os.remove','os.rename','os.rmdir','sqlite3.connect'} and compute():
            if len(violations)<1024:
                frame=sys._getframe(1);stack=[]
                for _ in range(8):
                    if frame is None:break
                    stack.append((Path(frame.f_code.co_filename).name,frame.f_code.co_name,frame.f_lineno));frame=frame.f_back
                violations.append((threading.current_thread().name,event,str(args[0])[:256] if args else '',stack))
    sys.addaudithook(observe)
    query=ClickHouseMinuteBackend._query
    def checked(self,*args,**kwargs):
        name=threading.current_thread().name;observed[name]=observed.get(name,0)+1
        if compute():violations.append((name,'direct_clickhouse_query'))
        return query(self,*args,**kwargs)
    monkeypatch.setattr(ClickHouseMinuteBackend,'_query',checked)
    try:
        with runtime:
            deadline=time.monotonic()+25
            while not runtime.drain_complete and runtime.failure is None and time.monotonic()<deadline:time.sleep(.02)
            assert runtime.failure is None,runtime.metrics()
            assert runtime.drain_complete and runtime.stats['l2_processed']>0
    finally:active[0]=False
    (tmp_path/'io-ownership.json').write_bytes(canonical(dict(violations=violations,database_threads=observed)))
    assert observed and violations==[],dict(violations=violations,database_threads=observed)
