from threading import Thread,Event
import time
from realtime.split_runtime.infra import AsyncLatestIO

def test_busy_result_lock_returns_without_waiting_for_auxiliary():
    io=AsyncLatestIO(lambda *args:'CONFIRMED');held=Event();release=Event()
    def hold():
        with io._condition:held.set();release.wait(2)
    thread=Thread(target=hold);thread.start();assert held.wait(1)
    try:
        started=time.monotonic()
        assert io.results(blocking=False,limit=4)==()
        assert time.monotonic()-started<.1
    finally:release.set();thread.join();io.close()

def test_result_drain_is_bounded_without_losing_acknowledgements():
    io=AsyncLatestIO(lambda *args:'CONFIRMED')
    try:
        with io._condition:
            for i in range(9):io._results.append((str(i),'h','CONFIRMED'))
        assert len(io.results(blocking=False,limit=4))==4
        assert len(io.results(blocking=False,limit=4))==4
        assert len(io.results(blocking=False,limit=4))==1
    finally:io.close()

def test_payload_hashing_never_holds_result_condition(monkeypatch):
    import realtime.split_runtime.infra as module
    original=module.sha256;observed=[]
    io=AsyncLatestIO(lambda *args:'CONFIRMED')
    def digest(body):observed.append(io._condition._is_owned());return original(body)
    monkeypatch.setattr(module,'sha256',digest)
    try:
        assert io.offer_encoded('book',b'{"value":1}')
        until=time.monotonic()+2
        while not observed:
            assert time.monotonic()<until
            time.sleep(.005)
        assert observed==[False]
    finally:io.close()
