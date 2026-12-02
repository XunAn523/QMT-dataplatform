"""Actual local service processes, full-value differential, gate and required archive."""
from contextlib import contextmanager
import gzip
import json
import os
from pathlib import Path
import subprocess
from threading import Event, Thread
from uuid import uuid4

import pytest

from realtime.standalone.local_delivery import SourceGate
from realtime.standalone.native import NativeFailure, NativeProcess, l2_input
from realtime.fit_archive.writer import AsyncJournal
from realtime.fit_archive.records import ArchiveError, gap, stream
from verification.native.p6.workload import configuration
from verification.native.local_delivery.fixtures import mixed, universe

ROOT = Path(__file__).resolve().parents[3]
BIN = ROOT/"build/native-windows-release/Release"


@contextmanager
def service(tmp_path, backend="inproc_spsc", ready=True, capacity=16, copy=False):
    channel = "qmt.ld3."+uuid4().hex
    gate = SourceGate(BIN/"qmt-source-gate.dll", channel+".gate")
    received = []
    process = consumer = None
    log = tmp_path/"consumer.jsonl"
    try:
        if ready:
            gate.ready()
        process = NativeProcess(BIN/"qmt-l2-local-service.exe",
            "--backend", backend, "--channel", channel, "--gate", gate.name,
            "--capacity", str(capacity), on_delivery=received.append)
        assert gate.build == process.version["source_hash"]
        if backend == "win_shm_spsc":
            consumer = subprocess.Popen([BIN/"qmt-book-local-consumer.exe","--channel",channel,
                "--gate",gate.name,"--output",log,"--copy",str(copy).lower()], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        yield process, gate, received
        if process.child.poll() is None and gate.state() == 1:
            assert process.call({"op":"end"})["error"] is None
        if gate.state()==2:
            with pytest.raises(NativeFailure):process.close()
        else:
            process.close()
        process = None
        if consumer:
            out, err = consumer.communicate(timeout=10)
            assert consumer.returncode == 0, (out, err)
            rows = [json.loads(row) for row in log.read_text().splitlines()]
            assert [x.get("book") for x in rows] == [x.get("book") for x in received]
            assert [x["sequence"] for x in rows] == list(range(1,len(rows)+1))
    finally:
        if process:
            process.close()
        if consumer and consumer.poll() is None:
            consumer.kill()
            consumer.communicate(timeout=5)
        gate.close()


def scenes():
    path = ROOT/"verification/native/reports/20261202_ld1/p2/inputs"
    return [p for p in path.glob("*.gz")
            if json.loads(gzip.decompress(p.read_bytes()).splitlines()[0]).get("mode") == "lane"]


@pytest.mark.parametrize("path",scenes(),ids=lambda p:p.name.removesuffix(".jsonl.gz"))
def test_original_lane_boundaries(tmp_path,path):
    steps = [json.loads(row) for row in gzip.decompress(path.read_bytes()).splitlines()]
    old = NativeProcess(BIN/"qmt-l2-replay.exe","--fit-service-trace")
    try:
        with service(tmp_path) as (new,gate,delivered):
            for step in steps:
                before = len(delivered)
                expected, actual = old.call(step), new.call(step)
                assert {k:actual[k] for k in expected} == expected
                outputs = (expected["result"] or {}).get("outputs",[]) if isinstance(expected["result"],dict) else []
                assert [row["book"] for row in delivered[before:] if "book" in row] == outputs
    finally:
        old.close()


@pytest.mark.parametrize("backend,copy",[("inproc_spsc",False),("win_shm_spsc",False),("win_shm_spsc",True)])
def test_hundred_stock_batch_outputs_match_and_precede_reply(tmp_path,backend,copy):
    stocks = universe(100)
    rows = []
    for raw in mixed(stocks,0):
        input_, mapping = l2_input(raw)
        rows.append(dict(op="ingest",input=input_,mapping=mapping,now=raw.received_at_utc_ns))
    old = NativeProcess(BIN/"qmt-l2-replay.exe","--fit-service-trace")
    expected = []
    try:
        with service(tmp_path,backend,capacity=32,copy=copy) as (new,gate,delivered):
            config = configuration(stocks)
            assert old.call(config)["result"] is True
            assert new.call(config)["result"] is True
            for offset in range(0,len(rows),16):
                group = rows[offset:offset+16]
                a,b = old.call_many(group),new.call_many(group)
                assert [{k:row[k] for k in a[i]} for i,row in enumerate(b)] == a
                expected.extend(book for row in a for book in row["result"]["outputs"])
                assert [row["book"] for row in delivered if "book" in row] == expected
            assert len(expected)==300
            assert {book["symbol"] for book in expected}==set(stocks)
    finally:
        old.close()


def test_gate_starts_closed_and_cannot_reopen_after_revocation(tmp_path):
    stocks=universe(2)
    with service(tmp_path,ready=False) as (process,gate,delivered):
        assert process.call(configuration(stocks))["result"] is True
        raw=next(mixed(stocks,0));value,mapping=l2_input(raw)
        response=process.call(dict(op="ingest",input=value,mapping=mapping,now=raw.received_at_utc_ns))
        assert response["result"]["outputs"] and not any("book" in row for row in delivered)
        gate.ready()
        gate.revoke()
        assert gate.state()==2
        with pytest.raises(RuntimeError,match="revoked"):
            gate.ready()


def test_required_journal_waits_and_never_invents_a_gap():
    entered,release=Event(),Event()
    class Store:
        def __init__(self):self.rows=[]
        def append(self,rows):
            entered.set()
            assert release.wait(5)
            self.rows.extend(rows)
        def seal(self,*args):pass
    store=Store();meta=stream("ld3","0","2026-11-10","mock","native")
    writer=AsyncJournal(store,meta,capacity=1,group_seconds=.001)
    try:
        writer.offer_required(gap(meta,1,1,"first"))
        assert entered.wait(3)
        writer.offer_required(gap(meta,2,2,"second"))
        with pytest.raises(ArchiveError,match="deadline"):
            writer.offer_required(gap(meta,3,3,"third"),timeout=.05)
        assert writer.health()["generated"]==2 and writer.health()["dropped"]==0
        assert writer.health(required=True)["backpressure_count"]>0
        release.set()
        writer.offer_required(gap(meta,3,3,"third"))
        writer.close()
        assert [row["seq"] for row in store.rows]==[1,2,3]
        assert writer.health()["local_durable"]==3
    finally:
        release.set()
        if writer.thread.is_alive():writer.close()
