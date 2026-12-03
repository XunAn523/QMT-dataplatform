"""Known persistence stall through the real replay barrier, with its unchanged deadline."""
import json,os
from pathlib import Path
import httpx
import pytest
from threading import Event
from threading import enumerate as live_threads
from time import monotonic,sleep
from realtime.split_runtime.l1_service import L1BarWorker
from realtime.standalone.diagnostics import thread_locations
from verification.native.p5.test_standalone import AUTH,available,launch,profile


@pytest.mark.parametrize('repeat',range(1,4))
def test_unmodified_replay_barriers(launch,tmp_path,repeat):
    config=profile(tmp_path,port=os.environ['QMT_FIT_CH_PORT'])
    config['local_delivery']={'enabled':False}
    _,base,_=launch(config);snapshots=[]
    directory=Path(os.getenv('QMT_LOCAL_REPORT',str(tmp_path)))
    try:
        with httpx.Client(base_url=base,headers=AUTH,timeout=10) as client:
            until=monotonic()+30
            while monotonic()<until:
                state=client.get('/api/v1/realtime/status').json()
                drain=state['runtime_diagnostics']['last_drain']
                if drain and drain['blocked'] and drain['elapsed_seconds']>=1:
                    snapshots.append(dict(drain=drain,threads=thread_locations({t.name:t for t in live_threads()
                        if t.name.startswith('qmt-p5-') or t.name=='split-l1-bars'})))
                if state['failure'] or state['replay_complete']:break
                sleep(.25)
            assert state['failure'] is None and state['replay_complete'],state
            assert state['l1']['processed_serial']==state['l1']['accepted_serial']==4
    finally:
        (directory/f'natural-replay-{repeat}.json').write_text(json.dumps(dict(
            scope='unmodified replay; bounded observation only',state=locals().get('state'),
            snapshots=snapshots),ensure_ascii=False,indent=2),encoding='utf-8')


@pytest.fixture
def persistence_blocker(monkeypatch):
    original=L1BarWorker.can_persist
    held=Event();held.set()
    monkeypatch.setattr(L1BarWorker,'can_persist',lambda self,value:False if held.is_set() else original(self,value))
    try:yield held
    finally:held.clear()


def test_persistence_stall_explained_and_source_revoked(launch,tmp_path,persistence_blocker):
    config=profile(tmp_path,port=os.environ['QMT_FIT_CH_PORT'])
    config['local_delivery']={'enabled':False}
    cfg,base,_=launch(config)
    with httpx.Client(base_url=base,headers=AUTH,timeout=10) as client:
        state=available(lambda:client.get('/api/v1/realtime/status').json(),
            check=lambda row:bool(row.get('failure')),seconds=35)
        first=state['runtime_diagnostics']['first_failure']
        assert state['failure']=='source:RuntimeError' and not state['source_ready'],state
        assert first['stage']=='source' and first['error_type']=='RuntimeError'
        assert 'L1_PERSISTENCE_PENDING' in first['drain']['blocked'],first
        assert first['drain']['deadline_seconds']==12
        assert first['drain']['l1_pending_minutes']>0
        assert 'l1_thread' in first['drain']['threads']
        assert first['stack'][-1]['function']=='_day_barrier'
        directory=Path(os.getenv('QMT_LOCAL_REPORT',str(tmp_path)))
        (directory/'injected-drain-timeout.json').write_text(json.dumps(dict(
            scope='intentional persistence admission stall, not the historical unexplained failure',
            state=state),ensure_ascii=False,indent=2),encoding='utf-8')
        # Restore the injected blocker for teardown; source failure stays terminal.
        persistence_blocker.clear()
