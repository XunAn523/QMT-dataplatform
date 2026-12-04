"""Actual C++ publisher with isolated native/PG archive and one consumer."""
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import psycopg
import pytest
from realtime.async_storage.process import ProcessArchive
from realtime.async_storage.history_proxy import HistoryConnection
from realtime.fit_archive.records import canonical,digest,fit,stream
from realtime.standalone.local_delivery import SourceGate
from realtime.standalone.native import NativeProcess
from realtime.standalone.config import load
from realtime.standalone.runtime import Standalone
from verification.native.local_delivery.service_samples import policy,requests
from verification.native.local_delivery.fixtures import universe
from verification.native.p5.test_standalone import profile
from verification.native.p6.workload import DAY
from verification.native.async_storage.test_async_archive import settings,CONFIG

ROOT=Path(__file__).resolve().parents[3]
BIN=ROOT/'build/native-windows-release/Release'
DLL=ROOT/'build/native-storage-windows-release/Release/qmt-storage.dll'
pytestmark=pytest.mark.skipif('QMT_AS2_DSN' not in os.environ or 'QMT_FIT_CH_PORT' not in os.environ,
                            reason='isolated real PostgreSQL and ClickHouse required')


@pytest.mark.parametrize('backend',['inproc_spsc','win_shm_spsc'])
def test_pg_lock_does_not_hold_book_delivery(tmp_path,backend):
    stocks=universe(100);config=policy(stocks,False);channel='as3.'+uuid4().hex
    dep='as3_native_'+uuid4().hex
    storage=ProcessArchive(tmp_path/'archive',dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment=dep,
        profile=digest(config['policy']),clickhouse=settings(),native=CONFIG)
    gate=SourceGate(BIN/'qmt-source-gate.dll',channel+'.gate')
    process=consumer=None;book_values=[];expected=[]
    try:
        process=NativeProcess(BIN/'qmt-l2-local-service.exe','--backend',backend,'--channel',channel,
            '--gate',gate.name,'--capacity','1024','--timing','normal',
            on_delivery=lambda message:book_values.append(message['book']) if 'book' in message else None)
        assert gate.build==process.version['source_hash']
        if backend=='win_shm_spsc':
            consumer=subprocess.Popen([BIN/'qmt-book-local-consumer.exe','--channel',channel,'--gate',gate.name,
                '--output',str(tmp_path/'consumer.csv'),'--samples-only','true','--timing','normal'],
                stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        m=stream(uuid4().hex,'0',DAY,digest(config['policy']),process.version['source_hash'])
        writer=storage.writer(m);gate.ready()
        ticket=writer.reserve([config]);response=process.call(config);row=fit(m,1,config,response);expected.append(row)
        writer.submit(ticket,[row]).result(timeout=10)
        # A real database lock holds catalog completion. The separate C++ Book
        # consumer must still receive every fitted event while it remains held.
        with psycopg.connect(os.environ['QMT_AS2_DSN']) as blocker:
            blocker.execute('SELECT 1 FROM qmt_storage.deployments WHERE deployment=%s FOR UPDATE',(dep,))
            generated=list(requests(stocks,100))
            for start in range(0,100,10):
                group=generated[start:start+10];ticket=writer.reserve(group)
                replies=process.call_many(group)
                rows=[fit(m,start+i+2,request,response) for i,(request,response) in enumerate(zip(group,replies,strict=True))]
                expected.extend(rows);writer.submit(ticket,rows)
            assert len(book_values)==100
            assert writer.generated==101 and writer.durable==1
            ticket=writer.reserve([{'op':'end'}]);final=process.call({'op':'end'})
            row=fit(m,102,{'op':'end'},final);expected.append(row);writer.submit(ticket,[row])
            process.close()
            if consumer:
                out,err=consumer.communicate(timeout=10)
                assert consumer.returncode==0,err.decode(errors='replace')
                assert json.loads(out)['books']==100
            else:assert final['delivery']['books']==100
            assert writer.durable==1  # Business receipt precedes the blocked storage receipt.
        writer.close(timeout=12)
        storage.close(timeout=30)
        assert storage.last['metrics']['journal_rows']==102
        history=HistoryConnection(storage.root,dll=DLL,dsn=os.environ['QMT_AS2_DSN'],deployment=dep,
                                  profile=m['profile'],clickhouse=settings())
        try:
            snap=history.snapshot(profile=m['profile']);token=snap['snapshot']
            try:
                observed=[];cursor=None
                while True:
                    page=history.page(token,table='fit_records',after=cursor,limit=32)
                    observed+=page['rows'];cursor=page['after']
                    if cursor is None:break
                assert canonical(observed)==canonical(expected)
            finally:history.release(token)
        finally:history.close()
    finally:
        if not storage.closed:storage.abort()
        if process and process.child.poll() is None:process.close()
        if consumer and consumer.poll() is None:consumer.kill();consumer.communicate(timeout=5)
        gate.close()


@pytest.mark.parametrize('local_delivery',[False,True])
def test_standalone_uses_new_l2_authority(tmp_path,local_delivery):
    document=profile(tmp_path,port=int(os.environ['QMT_FIT_CH_PORT']))
    document['async_storage']=dict(enabled=True,deployment='as3_runtime_'+uuid4().hex,library=str(DLL))
    if local_delivery:
        document['local_delivery']=dict(enabled=True,backend='inproc_spsc',channel='as3.runtime.'+uuid4().hex,
                                       capacity=1024,archive_required=True)
    path=tmp_path/'profile.json';path.write_bytes(canonical(document));cfg=load(path)
    with Standalone(cfg,(os.environ['QMT_FIT_CH_USER'],os.environ['QMT_FIT_CH_PASSWORD']),
                    storage_dsn=os.environ['QMT_AS2_DSN']) as runtime:
        until=time.monotonic()+25
        while not runtime.drain_complete and runtime.failure is None and time.monotonic()<until:time.sleep(.02)
        (tmp_path/'runtime-diagnostics.json').write_bytes(canonical(runtime.metrics()))
        assert runtime.failure is None,runtime.metrics()
        assert runtime.drain_complete,runtime.metrics()
    assert runtime.archive.last['kind']=='closed'
    assert not list((cfg['root']/'l2-archive').rglob('*.sqlite*'))
    target,history=runtime.history_connection()
    try:
        snap=history.snapshot(profile=runtime.profile)
        try:
            rows=history.page(snap['snapshot'],table='fit_records',limit=100)['rows']
            assert len(rows)==runtime.stats['l2_processed']+1+int(local_delivery)
            assert rows[0]['body']['request']['op']=='configure'
            assert snap['coverage'][0]['gaps']==[]
        finally:history.release(snap['snapshot'])
    finally:target.close()
