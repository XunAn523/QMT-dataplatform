"""100-stock standalone Mock: native consumer, HTTP/WS, journal, Parquet and ClickHouse."""
import json
import os
from pathlib import Path
import subprocess
from uuid import uuid4

import httpx
import pytest
from websockets.sync.client import connect

from realtime.fit_archive.local import LocalArchive
from realtime.fit_archive.records import canonical
from realtime.fit_archive.records import gap, stream
from realtime.fit_archive.history import ClickHouse, History
from realtime.fit_archive.writer import AsyncJournal
from realtime.standalone.archive_worker import ArchiveWorker
from realtime.runtime.fact_codec import encode_fact
from realtime.standalone.native import untagged
from verification.native.local_delivery.fixtures import mixed, universe
from verification.native.local_delivery.test_service import BIN
from verification.native.p5.test_standalone import AUTH, available, launch, profile, response


def test_archive_process_failure_restart_and_drain(tmp_path):
    settings=dict(host="127.0.0.1",port=int(os.environ["QMT_FIT_CH_PORT"]),
        username=os.environ["QMT_FIT_CH_USER"],password=os.environ["QMT_FIT_CH_PASSWORD"],timeout=8)
    local=LocalArchive(tmp_path/"isolated-archive")
    target=ClickHouse(**settings)
    history=History(local,target);generation=history.initialize()
    worker=None
    try:
        worker=ArchiveWorker(local.root,settings)
        assert worker.child.pid != os.getpid()
        assert worker.last["pid"] == worker.child.pid
        # Kill only this test-owned importer. Its failure must not look like a drain.
        worker.child.kill();worker.child.wait(timeout=5)
        with pytest.raises(RuntimeError):worker.check()
        with pytest.raises(RuntimeError):worker.close()
        meta=stream("restart-test","0","2026-11-30","profile","engine")
        journal=AsyncJournal(local,meta,capacity=16)
        for n in range(1,101):journal.offer_required(gap(meta,n,n,"EXPLICIT_TEST_GAP"))
        journal.close()
        worker=ArchiveWorker(local.root,settings)
        worker.close()
        assert worker.last["status"]=="drained"
        with local.connection() as db:
            assert db.execute("SELECT count(*) FROM batches b JOIN imports i ON b.id=i.batch "
                "WHERE i.status='QUERYABLE' AND i.generation=?",(generation,)).fetchone()[0]==len(local.batches())
        assert sum(len(local.read_parquet(batch)) for batch in local.batches())==100
    finally:
        if worker and not worker.closed:worker.abort()
        target.client.command("DROP DATABASE "+generation+" SYNC")
        target.close()


@pytest.mark.parametrize("backend",["inproc_spsc","win_shm_spsc"])
def test_full_standalone_archive_and_compatibility(launch,tmp_path,backend):
    stocks=universe(100)
    raw=list(mixed(stocks,0))
    frames=[dict(kind="wait",milliseconds=3000)]
    frames += [dict(kind="fact",fact=encode_fact(item),now_ns=item.received_at_utc_ns,
                   arrival_offset_ns=i*10_000_000) for i,item in enumerate(raw)]
    frames.append(dict(kind="barrier"))
    config=profile(tmp_path,port=os.environ["QMT_FIT_CH_PORT"],input_frames=frames)
    config.update(l2_symbols=list(stocks),queue_capacity=4096)
    config["tuning"]=dict(l2_batch_rows=16,replay_drain_seconds=45)
    config["local_delivery"]=dict(enabled=True,backend=backend,channel="qmt.it."+uuid4().hex,
                                  capacity=1024,archive_required=True,timing_profile="pinned_above_normal",archive_group_seconds=1.0)
    cfg,base,ws=launch(config)
    consumer=None
    try:
        with httpx.Client(base_url=base,headers=AUTH,timeout=10) as client:
            available(lambda:client.get("/health"),check=lambda r:r.status_code==200)
            if backend=="win_shm_spsc":
                consumer=subprocess.Popen([BIN/"qmt-book-local-consumer.exe",
                    "--channel",config["local_delivery"]["channel"],
                    "--gate",config["local_delivery"]["channel"]+".gate",
                    "--output",tmp_path/"consumer.jsonl"],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            state=available(lambda:client.get("/api/v1/realtime/status").json(),
                check=lambda x:x.get("replay_complete") or x.get("failure"),seconds=60)
            assert state["failure"] is None,state
            assert state["archive"]["dropped"]==0
            assert state["l2_queue"]["rejected_total"]==0
            assert state["counters"]["l2_processed"]==300
            assert state["counters"]["local_book_publications"]==300
            endpoint="/api/v1/realtime/l2/history/snapshots"
            expected=302
            def complete():
                value=client.post(endpoint).json()
                if value.get("coverage") and value["coverage"][0]["complete_queryable_prefix"]==expected:
                    return value
                if "snapshot" in value:client.delete(endpoint+"/"+value["snapshot"])
            snapshot=available(complete,seconds=60)
            assert not snapshot["coverage"][0]["gaps"]
            rows=[];after=None
            try:
                while True:
                    params={"table":"fit_records","limit":128}
                    if after is not None:params["after"]=json.dumps(after)
                    page=client.get(endpoint+"/"+snapshot["snapshot"],params=params).json()
                    rows.extend(page["rows"]);after=page["after"]
                    if after is None:break
            finally:
                client.delete(endpoint+"/"+snapshot["snapshot"])
            assert len(rows)==expected
            assert [r["body"]["request"]["op"] for r in rows]==["configure"]+["ingest"]*300+["end"]
            public=[o["book"] for row in rows for o in row["body"]["outputs"] if o["stage"]=="public"]
            internal=[o["book"] for row in rows for o in row["body"]["outputs"] if o["stage"]=="internal"]
            assert len(public)==len(internal)==300
            assert {b["symbol"] for b in public}==set(stocks)
            assert all("original" in row["body"]["request"]["input"] for row in rows[1:-1])
            assert all("delivery" in row["body"] for row in rows)
            if backend=="inproc_spsc":
                assert rows[-1]["body"]["delivery"]["received"]==303
                assert rows[-1]["body"]["delivery"]["books"]==300
            with connect(ws+"/ws/l2/book?symbol="+stocks[0],additional_headers=AUTH) as socket:
                book=response(socket,lambda x:x.get("event_type")=="l2.book")["payload"]
                assert book==untagged([p for p in public if p["symbol"]==stocks[0]][-1])
            archive=LocalArchive(cfg["root"]/"l2-archive")
            parquet=[row for batch in archive.batches() for row in archive.read_parquet(batch)]
            assert [row["body"] for row in parquet]==[row["body"] for row in rows]
            final=client.get("/api/v1/realtime/status").json()
            assert final["archive"]["local_durable"]==expected and final["archive"]["generated"]==expected
            consumer_result=None
            if consumer:
                out,err=consumer.communicate(timeout=10)
                assert consumer.returncode==0,(out,err)
                consumer_result=json.loads(out)
                received=[json.loads(row) for row in (tmp_path/"consumer.jsonl").read_text().splitlines()]
                assert [r["book"] for r in received if "book" in r]==public
                assert consumer_result["books"]==300
            evidence=dict(status="PASS",backend=backend,symbols=100,raw_inputs=300,
                archive_rows=expected,public_outputs=len(public),internal_outputs=len(internal),
                journal_watermark=final["archive"]["local_durable"],parquet_rows=len(parquet),
                clickhouse_rows=len(rows),consumer=consumer_result,
                archive_dropped=0,duplicate_gateway_publications=0,
                scope="current_computer_100_stock_functional_mock")
            if directory:=os.environ.get("QMT_LOCAL_REPORT"):
                target=Path(directory)
                (target/(backend+"-integration.json")).write_bytes(canonical(evidence)+b"\n")
                (target/(backend+"-replay.jsonl")).write_bytes((tmp_path/"replay.jsonl").read_bytes())
    finally:
        if consumer and consumer.poll() is None:
            consumer.kill();consumer.communicate(timeout=5)
