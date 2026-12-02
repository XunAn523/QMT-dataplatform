"""LD5 transport shutdown; failures use only children created by this module."""
import json
import subprocess
import sys
import time
from uuid import uuid4

import pytest

from realtime.standalone.local_delivery import SourceGate
from realtime.standalone.native import NativeFailure, NativeProcess
from verification.native.local_delivery.fixtures import universe
from verification.native.local_delivery.service_samples import requests, policy
from verification.native.local_delivery.test_service import BIN


@pytest.mark.parametrize("backend", ["inproc_spsc", "win_shm_spsc"])
def test_eof_drains_complete_books_and_end(tmp_path, backend):
    name="qmt.close."+uuid4().hex
    gate=SourceGate(BIN/"qmt-source-gate.dll",name+".gate")
    process=consumer=None;delivered=[]
    try:
        gate.ready()
        process=NativeProcess(BIN/"qmt-l2-local-service.exe","--backend",backend,"--channel",name,
            "--gate",gate.name,"--capacity","1024",on_delivery=delivered.append)
        if backend=="win_shm_spsc":
            consumer=subprocess.Popen([BIN/"qmt-book-local-consumer.exe","--channel",name,"--gate",gate.name,
                "--output",tmp_path/"book.jsonl"],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        stocks=universe(100);process.call(policy(stocks,False))
        rows=list(requests(stocks,300))
        for at in range(0,len(rows),16):process.call_many(rows[at:at+16])
        # No explicit end RPC: close must drain the native EOF-generated control.
        process.close();process.close()
        assert process.child.returncode==0 and not process.thread.is_alive()
        assert len(delivered)==303 and delivered[-1]["kind"]==6
        assert [r["sequence"] for r in delivered]==list(range(1,304))
        assert len([r for r in delivered if "book" in r])==300
        if consumer:
            out,err=consumer.communicate(timeout=10)
            assert consumer.returncode==0,(out,err)
            received=[json.loads(line) for line in (tmp_path/"book.jsonl").read_text().splitlines()]
            assert [r.get("book") for r in received]==[r.get("book") for r in delivered]
            assert json.loads(out)["records"]==303
        # A still-held gate cannot be silently reused for a new generation.
        with pytest.raises(RuntimeError):SourceGate(BIN/"qmt-source-gate.dll",gate.name)
    finally:
        if process and not process.closed:process.close()
        if consumer and consumer.poll() is None:consumer.kill();consumer.communicate(timeout=5)
        gate.close()


def test_dead_producer_rejects_already_queued_books(tmp_path):
    name="qmt.deadproducer."+uuid4().hex
    gate=SourceGate(BIN/"qmt-source-gate.dll",name+".gate")
    process=consumer=None
    try:
        gate.ready()
        process=NativeProcess(BIN/"qmt-l2-local-service.exe","--backend","win_shm_spsc","--channel",name,
            "--gate",gate.name,"--capacity","32",on_delivery=lambda row:None)
        stocks=universe(1);process.call(policy(stocks,False));process.call(next(requests(stocks,1)))
        ready=tmp_path/"ready.json";output=tmp_path/"book.jsonl"
        consumer=subprocess.Popen([BIN/"qmt-book-local-consumer.exe","--channel",name,"--gate",gate.name,
            "--output",output,"--ready-file",ready,"--hold-ms","1000"],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        deadline=time.monotonic()+10
        while not ready.exists() and time.monotonic()<deadline:time.sleep(.01)
        assert ready.exists()
        process.child.kill();process.child.wait(timeout=5)
        assert gate.state()==1  # Isolate producer death from source-host death.
        out,err=consumer.communicate(timeout=10)
        assert consumer.returncode!=0 and b"producer exited" in err,(out,err)
        assert not any("book" in json.loads(line) for line in output.read_text().splitlines())
        with pytest.raises(NativeFailure,match="unconfirmed"):process.close()
    finally:
        if process and not process.closed:
            try:process.close()
            except NativeFailure:pass
        if consumer and consumer.poll() is None:consumer.kill();consumer.communicate(timeout=5)
        gate.close()


@pytest.mark.parametrize("tail",["not-json", '{"unexpected":true}', '{"delivery":{"kind":2,"sequence":1}}'])
def test_close_rejects_invalid_or_unfinished_drain(tmp_path,monkeypatch,tail):
    script=tmp_path/"bad_child.py"
    script.write_text("import sys\nsys.stdin.buffer.read()\nprint("+repr(tail)+",flush=True)\n")
    monkeypatch.setattr(subprocess,"check_output",lambda *a,**kw:b'{"source_hash":"fault-fixture"}')
    process=NativeProcess(sys.executable,str(script),on_delivery=lambda row:None)
    with pytest.raises(NativeFailure,match="unconfirmed"):process.close()
    assert process.child.poll() is not None and not process.thread.is_alive()
    process.close()


def test_close_reports_delivery_callback_failure(tmp_path,monkeypatch):
    script=tmp_path/"callback_child.py"
    script.write_text('import sys\nsys.stdin.buffer.read()\nprint(\'{"delivery":{"kind":6,"sequence":1}}\',flush=True)\n')
    monkeypatch.setattr(subprocess,"check_output",lambda *a,**kw:b'{"source_hash":"fault-fixture"}')
    def broken(row):raise RuntimeError("test callback failed")
    process=NativeProcess(sys.executable,str(script),on_delivery=broken)
    with pytest.raises(NativeFailure):process.close()

