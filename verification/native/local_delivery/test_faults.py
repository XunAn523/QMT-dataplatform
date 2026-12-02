"""Destructive faults only against children created by these bounded tests."""
import ctypes
import json
from pathlib import Path
from queue import Queue
import subprocess
import sys
from threading import Thread
import time
from uuid import uuid4

import pytest

from realtime.fit_archive.records import canonical
from realtime.standalone.local_delivery import SourceGate
from realtime.standalone.native import NativeFailure, NativeProcess
from verification.native.local_delivery.test_service import BIN, ROOT
from verification.native.p6.workload import configuration, symbols, workload


def read_line(child):
    waiting=Queue()
    Thread(target=lambda:waiting.put(child.stdout.readline()),daemon=True).start()
    return json.loads(waiting.get(timeout=15))


def test_missing_required_consumer_revokes_without_reapplying():
    name="qmt.required."+uuid4().hex
    gate=SourceGate(BIN/"qmt-source-gate.dll",name+".gate")
    delivered=[]
    process=NativeProcess(BIN/"qmt-l2-local-service.exe","--backend","win_shm_spsc",
        "--channel",name,"--gate",gate.name,"--capacity","1",on_delivery=delivered.append)
    try:
        gate.ready()
        process.call(configuration(symbols(1)))
        request=next(workload(symbols(1),1))
        with pytest.raises(NativeFailure):
            process.call(request)
        assert gate.state()==2
        assert not any("book" in row for row in delivered)
        with pytest.raises(NativeFailure):
            process.call(request)
        assert process.child.wait(timeout=5)!=0
    finally:
        try:
            with pytest.raises(NativeFailure):process.close()
        finally:gate.close()


def test_source_host_death_invalidates_queued_book(tmp_path):
    config=tmp_path/"request.json"
    config.write_bytes(canonical(dict(config=configuration(symbols(1)),fact=next(workload(symbols(1),1)))))
    script=tmp_path/"host.py"
    script.write_text("""
import json,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from realtime.standalone.local_delivery import SourceGate
from realtime.standalone.native import NativeProcess
root=Path(sys.argv[1]);name=sys.argv[2]
binary=root/'build/native-windows-release/Release'
gate=SourceGate(binary/'qmt-source-gate.dll',name+'.gate')
native=NativeProcess(binary/'qmt-l2-local-service.exe','--backend','win_shm_spsc',
    '--channel',name,'--gate',gate.name,'--capacity','32',on_delivery=lambda value:None)
gate.ready()
requests=json.loads(Path(sys.argv[3]).read_text())
native.call(requests['config']);native.call(requests['fact'])
print(json.dumps(dict(native_pid=native.child.pid)),flush=True)
sys.stdin.readline()
native.close();gate.close()
""",encoding="utf-8")
    name="qmt.owner."+uuid4().hex
    host=subprocess.Popen([sys.executable,script,ROOT,name,config],stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    consumer=None;handle=None
    kernel=ctypes.WinDLL("kernel32",use_last_error=True)
    kernel.OpenProcess.argtypes=[ctypes.c_ulong,ctypes.c_int,ctypes.c_ulong]
    kernel.OpenProcess.restype=ctypes.c_void_p
    kernel.WaitForSingleObject.argtypes=[ctypes.c_void_p,ctypes.c_ulong]
    kernel.TerminateProcess.argtypes=[ctypes.c_void_p,ctypes.c_uint]
    kernel.CloseHandle.argtypes=[ctypes.c_void_p]
    try:
        report=read_line(host)
        handle=kernel.OpenProcess(0x100001,False,report["native_pid"])
        assert handle
        ready=tmp_path/"ready.json";rows=tmp_path/"frames.jsonl"
        consumer=subprocess.Popen([BIN/"qmt-book-local-consumer.exe","--channel",name,"--gate",name+".gate",
            "--output",rows,"--ready-file",ready,"--hold-ms","1000"],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        deadline=time.monotonic()+10
        while not ready.exists() and time.monotonic()<deadline:
            time.sleep(.01)
        assert ready.exists(),"consumer did not attach"
        # This PID was created above; unrelated Python/native processes are never stopped.
        host.kill();host.communicate(timeout=5)
        out,err=consumer.communicate(timeout=10)
        assert consumer.returncode!=0,(out,err)
        assert b"source revoked" in err or b"owner exited" in err
        assert not any("book" in json.loads(row) for row in rows.read_text().splitlines())
        assert kernel.WaitForSingleObject(handle,10000)==0,"native orphan failed to exit"
    finally:
        if host.poll() is None:host.kill();host.communicate(timeout=5)
        if consumer and consumer.poll() is None:consumer.kill();consumer.communicate(timeout=5)
        if handle:
            if kernel.WaitForSingleObject(handle,0)!=0:
                kernel.TerminateProcess(handle,71);kernel.WaitForSingleObject(handle,5000)
            kernel.CloseHandle(handle)


def test_sample_validator_rejects_missing_reordered_and_negative_time(tmp_path):
    from verification.native.local_delivery.service_samples import metrics
    path=tmp_path/"samples.csv"
    header="sequence,formed_ticks,ready_ticks,received_ticks,input_ordinal\n"
    path.write_text(header+"3,10,20,30,2\n4,30,40,50,3\n")
    assert metrics(path,2,1,10)[0]["p99"]==1_000_000
    for body in ("3,10,20,30,2\n","4,10,20,30,2\n3,30,40,50,3\n",
                 "3,10,20,19,2\n4,30,40,50,3\n"):
        path.write_text(header+body)
        with pytest.raises(RuntimeError):
            metrics(path,2,1,10)
