"""P8 end-to-end acceptance with an isolated P7 topology and independent worker processes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT), str(ROOT / "verification/native/p3")]
from confluent_kafka.admin import AdminClient, NewTopic
import pytest
from fixtures import DAY as L1_DAY, M, PRECISE, SYMBOL, fact, t, window

from realtime.cluster.__main__ import Dispatcher
from realtime.cluster.archive import Rgw, SharedArchive
from realtime.cluster.execution import ExecutionLog
from realtime.cluster.kafka import KafkaBus, LogPolicy
from realtime.cluster.l2_partition import L2Planner, L2Shard, Placement, configure
from realtime.cluster.offline import Job, Results, compute, reduce
from realtime.cluster.wire import Conflict, Origin, Route
from realtime.cluster.worker import L1Replay, Worker
from realtime.fit_archive.records import batch_identity, canonical, digest, record, stream
from realtime.split_runtime.protocol import timestamp
from realtime.standalone.native import NativeProcess
from verification.native.p6.workload import DAY, configuration, symbols, workload
from verification.native.p7.accept import initialize, object_policy
from verification.native.p7.cases import active
from verification.native.p7.lab import Lab, SYNC, wait_for
from verification.native.tools.verify import aggregate, digest as file_digest, dump

PROFILE = "a" * 64
ROUTE = Route(2, 1, PROFILE)
POLICY = LogPolicy(3, 2, 60000)
STOCKS = symbols(8)
CONFIG = configuration(STOCKS)
SCOPE = "P8 single-host isolated development with independent cluster worker processes"
CASES = ("t11", "t14", "t15", "t17")


def frozen():
    paths = [ROOT / name for name in (
        "native/qmt/l2/lane.hpp", "native/qmt/apps/l2_replay.cpp",
        "native/qmt/apps/l1_replay.cpp", "deploy/cluster/compose.lab.yml",
        "deploy/cluster/pg-init.lab.sh", "deploy/cluster/pg-replica.lab.sh",
        "deploy/ceph/bootstrap.lab.sh", "verification/native/p7/lab.py",
        "verification/native/p7/accept.py", "verification/native/p6/workload.py",
        "verification/native/reports/20261201_p7_development/P7.result.json")]
    for directory in ("realtime/cluster", "verification/native/p8"):
        paths += [path for path in (ROOT/directory).glob("*") if path.suffix in {".py", ".sql"}]
    return {path.relative_to(ROOT).as_posix(): file_digest(path) for path in paths}


def engine(stack, exe, *args):
    value = NativeProcess(exe, *args)
    stack.callback(value.close)
    return value


def l2_trace():
    facts = list(workload(STOCKS, 2))
    gap = {"op": "gap", "symbol": None, "reason": "P8_TEST_GAP", "now": facts[2]["now"]}
    next_generation = json.loads(canonical(facts[0]))
    next_generation["input"].update(source_generation=2, source_session_id="fixture-2", source_sequence=300,
                                    event_id="fixture-generation-2")
    after_close = list(workload((STOCKS[-1], STOCKS[0]), 1))
    for serial, row in enumerate(after_close, 400):
        row["input"].update(source_generation=2, source_session_id="fixture-2", source_sequence=serial,
                            event_id=f"close-{serial}", feed_sequence=99)
    after_close[0]["input"]["event"]["event_time_ns"] = timestamp(DAY, 15, 0, 3)
    order = json.loads(canonical(facts[0]))
    order["input"].update(feed_kind="l2_order", source_sequence=37, event_id="p8-order", feed_sequence=1)
    order["input"]["event"].update(kind="order", bids=[], asks=[], order_id="p8-order", direction=1,
                                   order_type=1, price=1000, quantity=20)
    trade = json.loads(canonical(order))
    trade["input"].update(feed_kind="l2_transaction", source_sequence=38, event_id="p8-trade")
    trade["input"]["event"].update(kind="transaction", order_id=None, direction=None, order_type=None,
                                   buy_order_id="p8-order", trade_flag=2, trade_type=0, quantity=5)
    return facts[:3] + [order, trade, gap] + facts[3:] + [facts[-1], next_generation, *after_close, {"op": "clear"}]


def domain(response, *, distributed=False):
    value = {k: response[k] for k in ("result", "public", "fitted", "error")}
    if distributed:
        value = json.loads(canonical(value))
        for row in (value["result"] or {}).get("outputs", []):
            row.pop("book_epoch", None)
    return value


def local_l2(exe):
    trace = l2_trace()
    with ExitStack() as stack:
        baseline = engine(stack, exe, "--fit-service-trace")
        configure(baseline, CONFIG)
        oracle = [domain(baseline.call(request)) for request in trace]
        assert not any(row["error"] for row in oracle), [(i, r["error"]) for i,r in enumerate(oracle) if r["error"]]
        for route in (Route(1, 1, PROFILE), ROUTE):
            planner = L2Planner(engine(stack, exe, "--fit-service-trace"), route, CONFIG)
            shards = {i: L2Shard(engine(stack, exe, "--fit-service-trace"), route, CONFIG, i)
                      for i in planner.active}
            replies = []
            for request in trace:
                plan, bundles = planner.plan(request)
                values = {i: shards[i].execute(entries) for i, entries in bundles.items()}
                replies.append(domain(planner.combine(plan, bundles, values)))
            for index, (expected, actual) in enumerate(zip(oracle, replies, strict=True), 1):
                assert expected == actual, (index, expected, actual)
    return trace, oracle


def topic(env, name, *, l1=False):
    env.admin.create_topics([NewTopic(name, num_partitions=1 if l1 else 2, replication_factor=3,
        config={"min.insync.replicas": "2", "cleanup.policy": "delete", "retention.ms": "600000",
                "unclean.leader.election.enable": "false"})], request_timeout=35, operation_timeout=30)[name].result(40)
    def healthy():
        parts = env.admin.list_topics(timeout=5).topics[name].partitions.values()
        return bool(parts) and all(len(part.isrs) == 3 for part in parts)
    wait_for(healthy)
    return wait_for(lambda: KafkaBus(env.lab.brokers, name, ROUTE, POLICY, l1=l1, timeout=12), seconds=75)


def cfgfile(env, out, l2, l1, topic_name):
    path = out / "worker.json"
    dump(path, {"route": asdict(ROUTE), "owners": ["node-a", "node-b"], "per_node": 2,
                "namespace": "acceptance", "etcd": env.lab.urls(), "synchronous_standbys": SYNC,
                "kafka": env.lab.brokers, "log_policy": asdict(POLICY),
                "l2": {"topic": topic_name, "native": str(l2), "l2": CONFIG, "start_offsets": [0, 0]},
                "l1": {"native": str(l1)}})
    return path


def multi_l2(env, out, exes, trace, oracle):
    bus = topic(env, "p8-l2")
    src = active(env, "l2-ingress", ttl=300)
    terms = [active(env, f"l2-{i}", owner=owner, ttl=300) for i,owner in enumerate(("node-a","node-b"))]
    with ExitStack() as stack:
        planner = L2Planner(engine(stack, exes[0], "--fit-service-trace"), ROUTE, CONFIG)
        dispatcher = Dispatcher(bus, env.store, src, planner)
        planned = [dispatcher.send(Origin("sdk", "replay", 1, DAY, "plan", i, 0), row)[:2]
                   for i,row in enumerate(trace, 1)]
        counts = [dispatcher.ordinals[i] for i in range(2)]
        config = cfgfile(env, out, *exes, bus.topic)
        variables = dict(os.environ, QMT_CLUSTER_DSN=env.store.dsn, PYTHONUTF8="1")

        def run_worker(index):
            cmd = [sys.executable, "-m", "realtime.cluster", "--config", str(config), "--lane", "l2",
                   "--node", terms[index].owner, "--partition", str(index), "worker", "--limit", str(counts[index])]
            return subprocess.run(cmd, cwd=ROOT, env=variables, check=True, capture_output=True, text=True,
                                  encoding="utf-8", timeout=170)
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(run_worker, i) for i in range(2)]
            for job in jobs:
                job.result()

        log = ExecutionLog(env.store)
        by_step = {}
        for i, term in enumerate(terms):
            head = log.head(term, 0)
            assert head.ordinal == counts[i]
            for record, response in log.replay(term, head):
                step = json.loads(record.payload)["step"]
                by_step.setdefault(step, {})[i] = response
        for i, (plan, bundles) in enumerate(planned, 1):
            combined = planner.combine(plan, bundles, by_step.get(i, {}))
            assert domain(oracle[i-1], distributed=True) == domain(combined, distributed=True), i
    return dict(steps=len(trace), accepted_partition_steps=counts, worker_processes=2,
                shared_host=True, ignored_transport_field="book_epoch",
                native_trace_sha256=digest(oracle))


def migration(env, exe):
    bus = topic(env, "p8-move")
    route = Placement(ROUTE, ("node-a", "node-b"), 2)
    target = STOCKS[0]
    i = route.route.partition(target)
    old = active(env, route.scope(i), owner=route.owners[i], ttl=300) if not env.authority.snapshot(route.scope(i)) else env.authority.snapshot(route.scope(i)).term
    # Use an independent source epoch for the migration workload and its checkpoint stream.
    def handoff(term, node, source_epoch):
        new = env.authority.prepare(term.scope, node, route_epoch=term.route_epoch, source_epoch=source_epoch,
                                     profile=PROFILE, replace=term, ttl=300)
        env.coordinator.fence(new)
        env.coordinator.activate(new)
        return new
    old = handoff(old, old.owner, 2)
    src = active(env, "move-ingress", ttl=300)
    src = handoff(src, src.owner, 2)
    initial = next(workload((target,), 1))["input"]
    with ExitStack() as stack:
        def routed(seq, kind, raw):
            values = {"step": seq, "actions": [[0, {"op":"cluster_execute","kind":kind,"input":raw}]]}
            from realtime.cluster.wire import Event
            from realtime.cluster.kafka import FencedIngress, Status
            event = Event(Origin("sdk","move",1,DAY,"plan",seq,0), None, "barrier", i,
                          seq, src.source_epoch, 1, PROFILE, canonical(values))
            ingress = FencedIngress(env.store,bus)
            wait_for(lambda: ingress.send(src,event).status is Status.CONFIRMED, seconds=36)
        first_process = engine(stack, exe, "--fit-service-trace")
        first = Worker(env.store, bus, old, i, L2Shard(first_process, ROUTE, CONFIG, i, run="old"))
        routed(1,"fit",initial)
        head = first.consume(0,limit=1,idle_seconds=12)
        first_process.child.kill()
        first_process.child.wait(timeout=12)
        moved = route.move(i,"node-c")
        assert moved.route == route.route
        new = handoff(old, "node-c", 2)
        with pytest.raises(Conflict):
            first.consume(0,limit=1)
        raw = json.loads(canonical(initial))
        raw.update(feed_kind="l2_order", source_sequence=2, feed_sequence=1, event_id="recovery-order")
        raw["event"].update(kind="order", bids=[], asks=[], order_id="before-snapshot", direction=1,
                            order_type=1, price=1000, quantity=5)
        routed(2,"fit",raw)
        routed(3,"fit",dict(initial,source_sequence=3,feed_sequence=2,event_id="fresh-snapshot"))
        next_process = engine(stack,exe,"--fit-service-trace")
        seen = []
        follower = Worker(env.store,bus,new,i,L2Shard(next_process,ROUTE,CONFIG,i,run="new"))
        final = follower.consume(0,limit=2,idle_seconds=12,on_step=lambda e,r,c:seen.append(r))
        assert final.ordinal == 3 and head.ordinal == 1
        assert not seen[0][0]["result"]["outputs"]
        assert seen[1][0]["result"]["outputs"][0]["book_epoch"] == "new"
    return dict(native_worker_killed=True, route_unchanged=True, offsets=[head.offset, final.offset],
                old_term_rejected=True, new_book_requires_baseline=True)


def l1_recovery(env, exe, out):
    bus = topic(env, "p8-l1", l1=True)
    src = active(env, "l1-ingress", ttl=300)
    term = active(env, "l1-global", ttl=300)
    identity = dict(day=L1_DAY, session="sdk-1", generation=1, units=PRECISE, symbols=[SYMBOL, "600000.SH"])
    request = window()["window"]
    inputs = [
        dict(op="store_append", facts=[fact()], minute=t(9,30)//M),
        dict(op="clock_observe", symbol=SYMBOL, time=t(9,31)),
        dict(op="store_build", window=request),
    ]
    with ExitStack() as stack:
        raw = L1Replay(engine(stack,exe), out/"l1-reference.sqlite",identity)
        expected = [raw.execute(row) for row in inputs]
        bar = expected[-1]["result"]["bar"]
        assert bar
        inputs.append(dict(op="emit",current=bar,history=[]))
        expected.append(raw.execute(inputs[-1]))
        src_port = Dispatcher(bus,env.store,src)
        for i, command in enumerate(inputs, 1):
            src_port.send(Origin("sdk","sdk-1",1,L1_DAY,"normalized",i,0), command)
        calls, steps = [], []
        def lose_reply(event, value):
            calls.append(value)
            raise RuntimeError("injected crash after reserved send")
        first = Worker(env.store,bus,term,0,L1Replay(engine(stack,exe),out/"l1-first.sqlite",identity),
                       publish=lose_reply)
        with pytest.raises(RuntimeError,match="injected"):
            first.consume(0,limit=4,idle_seconds=12)
        head = ExecutionLog(env.store).head(term,0)
        takeover = env.authority.prepare(term.scope,"node-b",route_epoch=1,source_epoch=1,
                                         profile=PROFILE,replace=term,ttl=300)
        env.coordinator.fence(takeover)
        env.coordinator.activate(takeover)
        recovered = L1Replay(engine(stack,exe),out/"l1-recovered.sqlite",identity)
        follower = Worker(env.store,bus,takeover,0,recovered,publish=lambda e,v:calls.append(v))
        resumed = follower.consume(0,limit=0,on_ready=lambda c:steps.append(c.ordinal))
        assert resumed == head and steps == [4] and len(calls) == 1
        assert [response for _,response in follower.log.replay(takeover,head)] == expected
        with pytest.raises(Conflict,match="minute fence"):
            recovered.execute(dict(op="store_build",window=window(start_ns=t(14,59),end_ns=t(15,0))["window"]))
        recovered.execute(dict(op="clock_observe",symbol=SYMBOL,time=t(15,0,3)))
        recovered.execute(dict(op="source_gap",symbol="600000.SH"))
        with pytest.raises(Conflict,match="ignore a recorded gap"):
            recovered.execute(dict(op="store_build",window=dict(request,symbol="600000.SH")))
    return dict(steps=len(inputs), attempts_after_recovery=len(calls), ready_only_after_verified_wal=True,
                closing_cutoff=True, recorded_gap_rejected=True, shared_keys=True, l1_sharding="disabled")


def offline(env):
    # Consume actual version-pinned Parquet through the P7 Ceph port.
    env.lab.start("rgw")
    s3 = wait_for(lambda: env.lab.s3(read_timeout=30))
    wait_for(lambda: s3.list_buckets(), seconds=200)
    bucket = "qmt-p8-parquet"
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    warm = s3.put_object(Bucket=bucket, Key="readiness", Body=b"ready")
    assert warm["VersionId"]
    archive = SharedArchive(env.store, Rgw(None, bucket, "p8-ceph-size1",
                                                 lambda: object_policy(env.lab), client=s3))
    term = active(env, "offline-input", ttl=300)
    dates = ("2026-11-25","2026-11-26","2026-11-27")
    universe = STOCKS[:4]
    ids = []
    for index, day in enumerate(dates):
        outputs = [dict(stage="public",book=dict(symbol=s,bids=[{"price":10+i+index}],trigger_source_time_ns=1,
                       source_generation=1,book_sequence=1)) for i,s in enumerate(universe)]
        meta = stream(f"offline-{index}","0",day,PROFILE,"p8-native")
        row = record(meta,1,1,"fit",{"origin_id":"source", "request":{}, "outputs":outputs})
        if not index:
            def fail_checkpoint(_):
                raise Conflict("checkpoint rejected")
            with pytest.raises(Conflict,match="checkpoint rejected"):
                archive.publish(term,[row],confirm=fail_checkpoint)
            assert archive.lookup(batch_identity(meta,1,1)) is None
        ids.append(archive.publish(term,[row]).batch_id)
    job = Job(tuple(ids),universe,dates[:1],dates[1:],2)
    def load(key):
        manifest = archive.lookup(key)
        return manifest, archive.read(manifest)
    a,b = job.universe[::2],job.universe[1::2]
    results = Results(env.store)
    gold = reduce(job,[compute(job,job.universe,load)])
    with results.slot("node-a",cluster_slots=2,node_slots=1):
        with pytest.raises(Conflict,match="capacity"):
            with results.slot("node-a",cluster_slots=2,node_slots=1):
                raise AssertionError("ran over node limit")
        ra = compute(job,a,load)
        receipt = results.put(job,"a",ra)
        assert results.put(job,"a",ra) == receipt
    with results.slot("node-b",cluster_slots=2,node_slots=1):
        results.put(job,"b",compute(job,b,load))
    assert reduce(job,[results.get(job,"b"),results.get(job,"a")]) == gold
    with pytest.raises(Conflict):
        reduce(job,[results.get(job,"a")])
    with pytest.raises(Conflict,match="coverage"):
        compute(job,a,lambda key:(load(key)[0],[]))
    return dict(equal_output=True, rank_sha256=digest(gold), warmup=True,
                missing_members_fail=True, idempotent_artifacts=True, capacity_guard=True,
                pinned_rgw_parquet=True, archive_and_checkpoint_rollback=True)


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--native",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--local-only",action="store_true")
    args=p.parse_args()
    out=args.output.resolve()
    out.mkdir(parents=True,exist_ok=True)
    if any(out.iterdir()):
        raise ValueError("use new report directory")
    exes = tuple(args.native.resolve()/f"qmt-{lane}-replay.exe" for lane in ("l2","l1"))
    sources = frozen()
    binaries = {p.name:file_digest(p) for p in exes}
    trace, oracle = local_l2(exes[0])
    print("local exact L2", len(trace), flush=True)
    if args.local_only:
        return
    lab = Lab()
    print(lab.project,flush=True)
    cases={}
    dump(out/"build_identity.json", {"sources":sources, "binaries":binaries, "images":lab.image_ids()})
    dump(out/"scope.json", {"scope":SCOPE,"physical_hosts":1,"worker_processes":2,
                           "physical_host_failure":"UNVERIFIED","live_sdk":"UNVERIFIED"})
    build, profile = (file_digest(out/name) for name in ("build_identity.json","scope.json"))
    with lab:
        env=initialize(lab)
        lab.start("kafka-1","kafka-2","kafka-3")
        lab.bootstrap_kafka(lab.brokers)
        env.admin=AdminClient(lab.brokers)
        for name, case in (("t11",lambda:multi_l2(env,out,exes,trace,oracle)),
                           ("t14",lambda:migration(env,exes[0])),
                           ("t15",lambda:l1_recovery(env,exes[1],out)),
                           ("t17",lambda:offline(env))):
            if name == "t17":
                lab.cmd("stop", "-t", "3", "kafka-1", "kafka-2", "kafka-3")
            payload=case()
            dump(out/(name+".json"),dict(status="PASS",candidate_build=build,profile_hash=profile,**payload))
            cases[name]=payload
            print(name,"PASS",flush=True)
    if sources != frozen() or binaries != {p.name:file_digest(p) for p in exes}:
        raise RuntimeError("candidate changed during acceptance")
    plan, evidence = out/"P8.plan.json", out/"P8.evidence.json"
    dump(plan, dict(schema="qmt.acceptance-plan.v1",stage="P8",scope=SCOPE,
                    required_cases=CASES,required_evidence=CASES,candidate_build=build,profile_hash=profile))
    dump(evidence, dict(plan_sha256=file_digest(plan),candidate_build=build,profile_hash=profile,
                        cases=[dict(id=name,report=name,status="PASS",candidate_build=build,profile_hash=profile)
                               for name in CASES],
                        files={name:dict(path=name+".json",sha256=file_digest(out/(name+".json"))) for name in CASES}))
    result = aggregate(plan,evidence,out/"P8.result.json")
    dump(out/"summary.json", dict(development=result["status"], production_hosts="UNVERIFIED"))
    if result["status"] != "PASS":
        raise SystemExit(1)


if __name__=="__main__":
    main()
