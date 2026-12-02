"""Independent Windows processes, actual mappings, and destructive child-only faults."""
import json
import os
from pathlib import Path
from queue import Queue
import subprocess
from threading import Thread
import time
from uuid import uuid4

import pytest

ROOT=Path(__file__).resolve().parents[3]
EXE=Path(os.environ.get("QMT_LOCAL_SHM_EXE",ROOT/"build/native-windows-release/Release/qmt-book-shm-probe.exe"))


@pytest.fixture
def children(tmp_path):
    values=[]
    def launch(mode,name,**kw):
        args=[str(EXE),"--mode",mode,"--name",name]
        for key,value in kw.items():args += ["--"+key.replace("_","-"),str(value)]
        p=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding="utf-8")
        values.append(p)
        return p
    yield launch
    for i,p in enumerate(values):
        if p.poll() is None:p.kill()
        out,err=p.communicate(timeout=5)
        (tmp_path/f"child-{i}.txt").write_text(out+"\n"+err,encoding="utf-8")


def ready(p):
    queue=Queue()
    Thread(target=lambda:queue.put(p.stdout.readline()),daemon=True).start()
    line=queue.get(timeout=5)
    value=json.loads(line)
    assert value.get("ready"),value
    return value


def finish(p,ok=True):
    out,err=p.communicate(timeout=12)
    assert (p.returncode==0)==ok,(p.returncode,out,err)
    return json.loads(out.splitlines()[-1]) if out.strip() else {}


def test_independent_mapping_and_borrowed_slots(children):
    name="qmt.ld2."+uuid4().hex
    producer=children("send",name,count=5000,capacity=2,address="280000000")
    a=ready(producer)
    consumer=children("receive",name,count=5000,hold_ms=40,address="180000000")
    b=ready(consumer)
    assert a["pid"]!=b["pid"] and a["address"]!=b["address"]
    assert finish(consumer)["received"]==5000
    assert finish(producer)["full_retries"]>0


def test_duplicate_owner_is_rejected(children):
    name="qmt.ld2."+uuid4().hex
    producer=children("send",name,count=100,delay_ms=1)
    ready(producer)
    duplicate=children("send",name,count=100)
    assert "already exists" in finish(duplicate,False)["reason"]
    consumer=children("receive",name,count=100,hold_ms=500)
    ready(consumer)
    duplicate=children("receive",name,count=100)
    assert "already claimed" in finish(duplicate,False)["reason"]
    assert finish(consumer)["received"]==100
    finish(producer)


@pytest.mark.parametrize("fault,maximum",[("payload_written",0),("published",1)])
def test_producer_crash_has_no_partial_book(children,fault,maximum):
    name="qmt.ld2."+uuid4().hex
    producer=children("send",name,count=100,fault=fault)
    ready(producer)
    consumer=children("receive",name,count=100)
    ready(consumer)
    producer.wait(timeout=5)
    assert producer.returncode==66
    result=finish(consumer,False)
    assert result["received"]<=maximum
    assert "peer exited" in result["reason"]


def test_dead_consumer_stops_producer(children):
    name="qmt.ld2."+uuid4().hex
    producer=children("send",name,count=10000,capacity=2)
    ready(producer)
    consumer=children("receive",name,count=10000,hold_ms=2000)
    ready(consumer)
    time.sleep(.05)
    consumer.kill();consumer.wait(timeout=3)
    result=finish(producer,False)
    assert "peer exited" in result["reason"]


def test_bad_frame_rejected_and_both_endpoints_fail(children):
    name="qmt.ld2."+uuid4().hex
    producer=children("send",name,count=100,bad="true",capacity=2)
    ready(producer)
    consumer=children("receive",name,count=100)
    ready(consumer)
    result=finish(consumer,False)
    assert result["received"]==0 and "Book ABI" in result["reason"]
    assert "peer exited" in finish(producer,False)["reason"]


def test_old_mapping_cannot_be_reinitialized_while_reader_holds_it(children):
    name="qmt.ld2."+uuid4().hex
    producer=children("send",name,count=10000,capacity=2)
    ready(producer)
    consumer=children("receive",name,count=10000,hold_ms=1500)
    ready(consumer);time.sleep(.05)
    producer.kill();producer.wait(timeout=3)
    replacement=children("send",name,count=100)
    assert "already exists" in finish(replacement,False)["reason"]
    finish(consumer,False)
