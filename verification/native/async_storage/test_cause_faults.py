"""Bounded counterexamples distinguishing storage waits from Book fitting faults."""
import json
import os
from pathlib import Path
from threading import Event
import time
from uuid import uuid4

import psycopg
import pytest
from realtime.async_storage.process import ProcessArchive
from realtime.fit_archive.records import ArchiveError,canonical
from realtime.standalone.config import load
from realtime.standalone.runtime import Standalone
from realtime.standalone.native import NativeFailure
from realtime.split_runtime.storage import RealtimeStorage
from verification.native.async_storage.test_async_archive import DLL,CONFIG,PROFILE,meta,fact,settings
from verification.native.p5.test_standalone import profile

pytestmark=pytest.mark.skipif(not os.environ.get('QMT_AS2_DSN') or not os.environ.get('QMT_FIT_CH_PORT'),
    reason='isolated real PostgreSQL and ClickHouse required')


def test_real_pg_lock_error_keeps_original_child_cause(tmp_path):
    dep='cause_'+uuid4().hex
    p=ProcessArchive(tmp_path/'archive',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment=dep,
        profile=PROFILE,clickhouse=settings(),native=CONFIG)
    try:
        m=meta();w=p.writer(m)
        with psycopg.connect(os.environ['QMT_AS2_DSN']) as blocker:
            blocker.execute('SELECT 1 FROM qmt_storage.deployments WHERE deployment=%s FOR UPDATE',(dep,))
            ticket=w.reserve([{'op':'mock'}]);future=w.submit(ticket,[fact(1,m)])
            with pytest.raises(ArchiveError,match='Unavailable') as error:future.result(timeout=12)
            assert p.last['error']=='Unavailable'
            assert any(f['file']=='metadata.py' for f in p.last['frames'])
            assert w.durable==0 and w.generated==1
            (tmp_path/'injected-pg-failure.json').write_bytes(canonical(dict(kind='injected_row_lock',
                failure=p.failed,frames=p.last['frames'],generated=w.generated,durable=w.durable)))
    finally:p.abort()


def test_l1_pending_causes_source_revoke_then_secondary_tail_error(tmp_path,monkeypatch):
    entered=Event();release=Event();real_write=RealtimeStorage.write
    def held(self,key,value):
        if key.startswith('bar:'):
            entered.set()
            if not release.wait(25):raise RuntimeError('test release deadline')
        return real_write(self,key,value)
    monkeypatch.setattr(RealtimeStorage,'write',held)
    document=profile(tmp_path,port=int(os.environ['QMT_FIT_CH_PORT']))
    document['async_storage']=dict(enabled=True,deployment='cause_runtime_'+uuid4().hex,library=str(DLL))
    document['local_delivery']=dict(enabled=True,backend='inproc_spsc',channel='cause.'+uuid4().hex,
        capacity=1024,archive_required=True)
    path=tmp_path/'profile.json';path.write_bytes(canonical(document))
    runtime=Standalone(load(path),(os.environ['QMT_FIT_CH_USER'],os.environ['QMT_FIT_CH_PASSWORD']),
        storage_dsn=os.environ['QMT_AS2_DSN'])
    runtime.__enter__()
    try:
        assert entered.wait(10)
        until=time.monotonic()+16
        while runtime.failure is None and time.monotonic()<until:time.sleep(.02)
        view=runtime.metrics()
        (tmp_path/'injected-drain-failure.json').write_bytes(canonical(view))
        assert view['failure']=='source:RuntimeError'
        first=view['runtime_diagnostics']['first_failure']
        assert first['drain']['blocked']==['L1_PERSISTENCE_PENDING']
        assert first['drain']['deadline_seconds']==12
        assert view['l1']['persistence_flow']['io_busy'] is True
        assert view['l1']['ch_write_work']['count']==0  # Started, not completed.
        assert view['local_delivery']['gate_state']==2
        # Compare the cut captured at the failed barrier. Revocation may already
        # have queued its additional terminal record by the time metrics() runs.
        journal=first['drain']['journal']
        assert journal['local_durable']==journal['generated']
    finally:
        release.set()
        with pytest.raises(NativeFailure,match='stream tail is unconfirmed'):runtime.__exit__(None,None,None)
    assert runtime.archive.last['kind']=='closed'
