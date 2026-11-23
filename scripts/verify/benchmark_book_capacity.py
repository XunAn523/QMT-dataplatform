"""SDK-free real localhost multiprocess IPC/WS harness. Never contacts production.

Independent parent reference/input ledger, separate router, partition replicas,
and gateway processes. Strict FAIL/UNVERIFIED are persisted, never filtered.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing as mp
import os
import platform
import shutil
import socket
import tempfile
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Event as ThreadEvent
from threading import Thread
from time import monotonic, perf_counter_ns, sleep
from uuid import uuid4

from realtime.providers.qmt import normalize_qmt_raw
from realtime.runtime.book_dispatcher import BookDispatcher
from realtime.runtime.book_gateway import BookGateway
from realtime.runtime.book_ledger import BookLedger, payload_hash, stage_latencies
from realtime.runtime.book_ownership import OwnerLease
from realtime.runtime.book_partition import Packet, RouteTable
from realtime.runtime.book_partition_worker import PartitionWorker, Publication
from realtime.runtime.hot_path_gc import HotPathGcGuard
from realtime.runtime.live_stages import (
    QmtSourceLivePublisher,
    RAW_TOPIC_PREFIX,
    _decode_raw_live_message,
    stable_symbol_shard,
)
from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
from realtime.streaming import FeedKind, RawInput, StreamKind, SubscriptionRequest
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.raw_journal import raw_fact_event_id


def _cpu_core_key(cpu):
    topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
    try:
        return (int((topology / "physical_package_id").read_text()),
                int((topology / "core_id").read_text()))
    except (OSError, ValueError) as exc:
        raise ValueError("dedicated_cpu_topology") from exc


def dedicated_cpu_plan(child_count, available=None, cpus_per_child=2, topology=None):
    """Reserve one physical-core sibling pair for the generator and each child."""
    if type(child_count) is not int or child_count < 1:
        raise ValueError("dedicated_cpu_child_count")
    if type(cpus_per_child) is not int or cpus_per_child != 2:
        raise ValueError("dedicated_cpu_threads")
    if os.name != "posix" and available is None:
        raise ValueError("dedicated_cpu_linux_required")
    cpus = sorted(os.sched_getaffinity(0) if available is None else available)
    groups = {}
    for cpu in cpus:
        key = topology[cpu] if topology is not None and cpu in topology else _cpu_core_key(cpu)
        groups.setdefault(key, []).append(cpu)
    pairs = [values[:2] for _, values in sorted(groups.items(), key=lambda item: min(item[1]))
             if len(values) >= 2]
    if len(pairs) < child_count + 1:
        raise ValueError("dedicated_cpu_capacity")
    selected = pairs[:child_count + 1]
    return dict(generator=selected[0], children=selected[1:], available=cpus,
                physical_core_pairs=selected)


def _run_on_cpus(cpus, target, args):
    os.sched_setaffinity(0, cpus)
    target(*args, dedicated_cpu_pair=tuple(cpus))


@contextmanager
def dedicated_zmq_runtime(cpu_pair=None):
    """Pin the Python loop and its one private ZMQ I/O thread separately."""
    if cpu_pair is None:
        yield None, dict(pinned=False,main_cpu=None,io_cpu=None,io_threads=None)
        return
    if (os.name!="posix" or not isinstance(cpu_pair,(tuple,list)) or len(cpu_pair)!=2
            or any(type(cpu) is not int or cpu<0 for cpu in cpu_pair)
            or cpu_pair[0]==cpu_pair[1]):
        raise ValueError("dedicated_zmq_cpu_pair")
    current=set(os.sched_getaffinity(0))
    if current!=set(cpu_pair): raise ValueError("dedicated_zmq_affinity_scope")
    import zmq
    context=zmq.Context(io_threads=1)
    try:
        context.set(zmq.THREAD_AFFINITY_CPU_ADD,cpu_pair[1])
        os.sched_setaffinity(0,{cpu_pair[0]})
        yield context,dict(pinned=True,main_cpu=cpu_pair[0],io_cpu=cpu_pair[1],io_threads=1,
                           main_affinity=sorted(os.sched_getaffinity(0)))
    finally:
        os.sched_setaffinity(0,current)
        context.term()


def endpoint():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return "tcp://127.0.0.1:"+str(sock.getsockname()[1])


def local_endpoint(value):
    import re
    if not isinstance(value,str) or re.fullmatch(r"tcp://127\.0\.0\.1:[0-9]{1,5}",value) is None:
        raise ValueError("localhost_only")
    if not 1<=int(value.rsplit(":",1)[1])<=65535: raise ValueError("localhost_port")


def process_metrics():
    cpu=os.times()
    peak=None
    if os.name=="posix":
        import resource
        peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024
    return dict(pid=os.getpid(),cpu_seconds=cpu.user+cpu.system,peak_rss_bytes=peak,
                rss_scope="process_peak" if peak is not None else "UNVERIFIED")


def _wait_for_schedule_deadline(target_ns,*,clock=perf_counter_ns,sleeper=sleep,
                                spin_guard_ns=2_000_000):
    """Wait for one absolute deadline, spinning only inside a bounded guard."""
    if type(target_ns) is not int or target_ns<0 or type(spin_guard_ns) is not int or not 100_000<=spin_guard_ns<=5_000_000:
        raise ValueError("schedule_deadline")
    while True:
        now=clock();remaining=target_ns-now
        if remaining<=0: return now-target_ns
        if remaining>spin_guard_ns:
            sleeper((remaining-spin_guard_ns)/10**9)


def _representative_facts(routes, facts):
    """Choose one bounded real-shaped fact per populated partition."""
    selected={}
    for fact in facts:
        partition=routes.partition(fact.symbol)
        if partition is not None and partition not in selected:
            selected[partition]=fact
    return selected


def _prepare_dispatch_path(routes, facts):
    """Exercise dispatcher codecs on disposable state before READY."""
    selected=_representative_facts(routes,facts)
    prepared=[]
    for partition,fact in selected.items():
        dispatcher=BookDispatcher(routes,max_items=8,max_bytes=1024**2,max_age_ns=10**9)
        stamp=perf_counter_ns()
        accepted=dispatcher.offer(fact,now_ns=stamp,received_ns=stamp)
        packet=dispatcher.take(partition,now_ns=perf_counter_ns())
        if accepted!=(partition,) or packet is None or packet.fact()!=fact:
            raise RuntimeError("dispatcher_preinitialize_failed")
        # Exercise the exact private wire pair while all state remains disposable.
        if Packet.decode(packet.encode()).fact()!=fact:
            raise RuntimeError("dispatcher_preinitialize_roundtrip_failed")
        prepared.append(partition)
    return dict(protocol="derived_book_preinitialize_v1",prepared=True,
                partitions=prepared,business_state_mutated=False)


def _raw_topic(fact):
    shard="all" if getattr(fact,"symbol",None) is None else f"s{stable_symbol_shard(fact.symbol,1)}"
    return f"{RAW_TOPIC_PREFIX}{shard}.{fact.feed_kind.value}"


def _shadow_worker_outputs(routes,partition,fact):
    stamp=perf_counter_ns()
    packet=Packet.from_fact(fact,route=routes.sha256,partition=partition,
                            dispatch_sequence=1,e0=stamp)
    worker=PartitionWorker(routes,partition=partition,replica="r0",mode="off")
    outputs=worker.process(Packet.decode(packet.encode()))
    for output in outputs: Publication.decode(output.encode())
    if worker.cursor!=1 or worker.failure is not None:
        raise RuntimeError("worker_preinitialize_failed")
    return packet,outputs


def _prepare_worker_path(routes,partition,fact):
    """Exercise worker normalize/fit/encode on a disposable worker."""
    if fact is None:
        return dict(protocol="derived_book_preinitialize_v1",prepared=True,
                    partition=partition,outputs=0,business_state_mutated=False)
    _,outputs=_shadow_worker_outputs(routes,partition,fact)
    return dict(protocol="derived_book_preinitialize_v1",prepared=True,
                partition=partition,outputs=len(outputs),business_state_mutated=False)


def _prepare_router_transport(routes,facts,subscriber,publishers):
    selected=_representative_facts(routes,facts);topics=set()
    for fact in facts:
        topic=_raw_topic(fact)
        if topic in topics: continue
        packet=Packet.from_fact(fact,route=routes.sha256,partition=routes.partition(fact.symbol),
                                dispatch_sequence=1,e0=perf_counter_ns())
        subscriber.prepare_binary(topic,sequence=1,header=packet.header,payload=packet.payload)
        topics.add(topic)
    for partition,fact in selected.items():
        packet=Packet.from_fact(fact,route=routes.sha256,partition=partition,
                                dispatch_sequence=1,e0=perf_counter_ns())
        publishers[partition].prepare_binary("book.input",sequence=1,header=b"BKP1",payload=packet.encode())
    return dict(subscriber_topics=len(topics),publishers=len(selected),business_state_mutated=False)


def _prepare_worker_transport(routes,partition,fact,direct,subscriber,publisher):
    if fact is None:
        return dict(subscriber_topics=0,publisher_frames=0,business_state_mutated=False)
    packet,outputs=_shadow_worker_outputs(routes,partition,fact)
    if direct:
        subscriber.prepare_binary(_raw_topic(fact),sequence=1,
                                  header=packet.header,payload=packet.payload)
    else:
        subscriber.prepare_binary("book.input",sequence=1,header=b"BKP1",payload=packet.encode())
    for output in outputs:
        publisher.prepare_binary("book.output",sequence=1,header=b"BKO2",payload=output.encode())
    return dict(subscriber_topics=1,publisher_frames=len(outputs),business_state_mutated=False)


def _prepare_gateway_transport(routes,facts,subscriber):
    prepared=0
    for partition,fact in _representative_facts(routes,facts).items():
        _,outputs=_shadow_worker_outputs(routes,partition,fact)
        for output in outputs:
            subscriber.prepare_binary("book.output",sequence=1,header=b"BKO2",payload=output.encode())
            prepared+=1
    if not prepared: raise RuntimeError("gateway_transport_preinitialize_no_output")
    return dict(subscriber_frames=prepared,business_state_mutated=False)


def _prepare_gateway_path(routes,facts):
    """Exercise acceptance, queue projection, and public encoding on shadow state."""
    from realtime.ws_gateway.app import _encode_outbound
    selected=_representative_facts(routes,facts)
    gateway=BookGateway(routes,max_connections=1,max_items=16,max_bytes=2*1024**2,
                        max_age_ns=10**9)
    for partition in range(routes.partitions): gateway.activate(partition,"r0",1)
    request=SubscriptionRequest(source_id="qmt",stream=StreamKind.L2_BOOK,
                                symbols=tuple(sorted(routes.assignment)),depth=10)
    subscription=gateway.subscribe(request)
    rendered=0
    for partition,fact in selected.items():
        stamp=perf_counter_ns()
        packet=Packet.from_fact(fact,route=routes.sha256,partition=partition,
                                dispatch_sequence=1,e0=stamp)
        worker=PartitionWorker(routes,partition=partition,replica="r0",mode="off")
        for output in worker.process(packet):
            publication=replace(Publication.decode(output.encode()),authoritative=True)
            if not gateway.accept(publication,received_ns=perf_counter_ns()):
                raise RuntimeError("gateway_preinitialize_accept_failed")
            event=subscription.try_next_message()
            if event is None or event.get("event_type")!="l2.book":
                raise RuntimeError("gateway_preinitialize_queue_failed")
            encoded=_encode_outbound(event,request)
            if not isinstance(encoded,str) or not encoded:
                raise RuntimeError("gateway_preinitialize_encode_failed")
            rendered+=1
    gateway.unsubscribe(subscription.subscription_id)
    if not rendered:
        raise RuntimeError("gateway_preinitialize_no_output")
    return dict(protocol="derived_book_preinitialize_v1",prepared=True,
                rendered=rendered,business_state_mutated=False)


def _router(pipe,stop,raw_endpoint,partition_endpoints,document,replicas,prime_facts,seconds,*,dedicated_cpu_pair=None):
    publishers=[]
    try:
        routes=RouteTable(**document)
        dispatch=BookDispatcher(routes,max_items=1024,max_bytes=8*1024**2,max_age_ns=999999)
        initialization=_prepare_dispatch_path(routes,prime_facts)
        with dedicated_zmq_runtime(dedicated_cpu_pair) as (context,thread_plan), ExitStack() as publisher_stack, \
             ZmqLiveSubscriber((raw_endpoint,),topics=("raw.qmt.",),high_watermark=1024,
                               observe_receive_time=True,context=context) as sub:
            for address in partition_endpoints:
                publisher=publisher_stack.enter_context(ZmqLivePublisher(
                    address,high_watermark=1024,observe_subscriptions=True,
                    max_binary_payload_bytes=2*1024**2,context=context))
                import zmq
                publisher._socket.setsockopt(zmq.XPUB_VERBOSE,1)  # Private test barrier counts both replica subscribers.
                publishers.append(publisher)
            for publisher in publishers:
                for _ in range(replicas): publisher.wait_for_test_subscription("book.input",timeout_ms=15000)
            initialization["transport"]=_prepare_router_transport(
                routes,prime_facts,sub,publishers)
            with HotPathGcGuard() as gc_guard:
                pipe.send(("ready",dict(pid=os.getpid(),initialization=initialization)))
                deadline=monotonic()+seconds
                while not stop.is_set() and monotonic()<deadline:
                    for message in sub.iter_poll(max_messages=64,timeout_ms=1):
                        if message.gap_start is not None: raise RuntimeError("router_input_transport_gap")
                        fact=_decode_raw_live_message(message)
                        dispatch.offer(fact,now_ns=perf_counter_ns(),received_ns=message.received_mono_ns)
                        for p in range(routes.partitions):
                            while (packet:=dispatch.take(p,now_ns=perf_counter_ns())) is not None:
                                if not publishers[p].try_publish_binary("book.input",sequence=packet.dispatch_sequence,
                                                                       header=b"BKP1",payload=packet.encode()):
                                    dispatch.queues[p].fail("private_transport_full")
                pipe.send(("final",dict(metrics=process_metrics(),gc=gc_guard.snapshot(),thread_plan=thread_plan,
                    initialization=initialization,
                    input_count=dispatch.input_count,
                    queues={p:q.snapshot(now_ns=perf_counter_ns()) for p,q in dispatch.queues.items()})))
    except BaseException as error: pipe.send(("error","router:"+repr(error)))
    finally: pipe.close()


def _worker(pipe,stop,input_endpoint,output_endpoint,document,partition,replica,root,mode,prime_fact,seconds,direct=False,
            *,dedicated_cpu_pair=None):
    lease=None
    try:
        routes=RouteTable(**document)
        initialization=_prepare_worker_path(routes,partition,prime_fact)
        if replica=="r0":
            lease=OwnerLease(Path(root)/str(partition),partition=partition,owner=replica,route=routes.sha256,
                             expected_previous_epoch=0,recovered_cursor=0,required_cursor=0)
        worker=PartitionWorker(routes,partition=partition,replica=replica,lease=lease,mode=mode)
        with dedicated_zmq_runtime(dedicated_cpu_pair) as (context,thread_plan), \
             ZmqLiveSubscriber((input_endpoint,),topics=("raw.qmt." if direct else "book.input",),high_watermark=1024,
                               max_binary_payload_bytes=2*1024**2,observe_receive_time=direct,context=context) as sub, \
             ZmqLivePublisher(output_endpoint,high_watermark=1024,observe_subscriptions=True,
                              max_binary_payload_bytes=2*1024**2,compact_binary=True,context=context) as publisher:
            publisher.wait_for_test_subscription("book.output",timeout_ms=15000)
            initialization["transport"]=_prepare_worker_transport(
                routes,partition,prime_fact,direct,sub,publisher)
            with HotPathGcGuard() as gc_guard:
                pipe.send(("ready",dict(pid=os.getpid(),initialization=initialization)))
                sequence=0;deadline=monotonic()+seconds
                while not stop.is_set() and monotonic()<deadline:
                    for message in sub.iter_poll(max_messages=64,timeout_ms=1):
                        if message.gap_start is not None: raise RuntimeError("partition_transport_gap")
                        packet=(Packet(routes.sha256,partition,worker.cursor+1,message.received_mono_ns,
                                       message.binary_header,message.binary_payload) if direct else Packet.decode(message.binary_payload))
                        for output in worker.process(packet):
                            sequence+=1
                            if not publisher.try_publish_binary("book.output",sequence=sequence,header=b"BKO2",payload=output.encode()):
                                raise RuntimeError("partition_output_transport_full")
                pipe.send(("final",dict(metrics=process_metrics(),gc=gc_guard.snapshot(),thread_plan=thread_plan,
                                        initialization=initialization,
                                        worker=worker.snapshot())))
    except BaseException as error: pipe.send(("error","worker:"+repr(error)))
    finally:
        if lease is not None: lease.close()
        pipe.close()


def _gateway(pipe,stop,addresses,document,port,boot_id,prime_facts,seconds,*,dedicated_cpu_pair=None):
    try:
        import uvicorn

        from realtime.poller_owner.runtime_mode import RuntimeMode
        from realtime.ws_gateway import create_app
        routes=RouteTable(**document)
        gateway=BookGateway(routes,max_connections=4,max_items=1024,max_bytes=8*1024**2,max_age_ns=999999)
        initialization=_prepare_gateway_path(routes,prime_facts)
        for partition in range(routes.partitions): gateway.activate(partition,"r0",1)
        records=[]; lost=0;stage_stats={};slow_stages=[];invalid_stages=0
        def before_send(event,stamp):
            nonlocal lost,invalid_stages
            context=event.get("_book_context")
            if not context: lost+=1;return
            if len(records)>=100000: lost+=1;return
            records.append(dict(key=context["key"],connection=event["subscription_id"],
                replica=context["replica"],epoch=context["epoch"],route=context["route"],
                boot_id=boot_id,e0=context["e0"],t9=stamp,payload_sha256=payload_hash(event["payload"])))
            try:
                points={**context["stages"],"T9":stamp}
                measured=stage_latencies(points)
                for name,value in measured.items():
                    item=stage_stats.setdefault(name,dict(samples=0,ge_1ms=0,max_ns=0))
                    item["samples"]+=1;item["ge_1ms"]+=int(value>=1000000);item["max_ns"]=max(item["max_ns"],value)
                if stamp-context["e0"]>=1000000:
                    slow_stages.append(dict(key=context["key"],replica=context["replica"],symbol=event["payload"].get("symbol"),
                        feed=event["payload"].get("trigger_feed"),source_sequence=event["payload"].get("source_sequence"),
                        stages_ns=measured,total_ns=stamp-context["e0"]))
                    if len(slow_stages)>128: del slow_stages[0]
            except ValueError: invalid_stages+=1
        app=create_app(gateway,runtime_mode=RuntimeMode.REPLAY,stream_route="/ws/l2-book",book_send_observer=before_send)
        runtime=dedicated_zmq_runtime(dedicated_cpu_pair)
        context,thread_plan=runtime.__enter__()
        subscriber=ZmqLiveSubscriber(tuple(addresses),topics=("book.output",),high_watermark=1024,
                                     max_binary_payload_bytes=2*1024**2,observe_receive_time=True,
                                     compact_binary=True,context=context)
        initialization["transport"]=_prepare_gateway_transport(routes,prime_facts,subscriber)
        server=uvicorn.Server(uvicorn.Config(app,host="127.0.0.1",port=port,log_level="error",access_log=False))
        async def pump():
            deadline=monotonic()+seconds
            while not stop.is_set() and monotonic()<deadline:
                for message in subscriber.iter_poll(max_messages=64,timeout_ms=0):
                    if message.gap_start is not None: raise RuntimeError("gateway_transport_gap")
                    gateway.accept(Publication.decode(message.binary_payload),received_ns=message.received_mono_ns)
                await asyncio.sleep(0)
            server.should_exit=True
        task=None
        async def startup():
            nonlocal task
            task=asyncio.create_task(pump())
            pipe.send(("ready",dict(pid=os.getpid(),initialization=initialization)))
        async def shutdown():
            if task is not None:
                task.cancel()
                try: await task
                except asyncio.CancelledError: pass
        from contextlib import asynccontextmanager
        previous_lifespan=app.router.lifespan_context
        @asynccontextmanager
        async def lifespan(application):
            async with previous_lifespan(application):
                await startup()
                try: yield
                finally: await shutdown()
        app.router.lifespan_context=lifespan
        # Lifespan startup runs before Uvicorn normally binds its TCP listener.
        # Bind first so the startup acknowledgement cannot race connect().
        with HotPathGcGuard() as gc_guard, socket.socket(socket.AF_INET,socket.SOCK_STREAM) as listener:
            listener.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            listener.bind(("127.0.0.1",port))
            listener.listen(128)
            server.run(sockets=[listener])
            gc_snapshot=gc_guard.snapshot()
        subscriber.close()
        pipe.send(("final",dict(metrics=process_metrics(),gc=gc_snapshot,thread_plan=thread_plan,
                                initialization=initialization,
                                gateway=gateway.snapshot(),records=records,evidence_lost=lost,
                                stage_stats=stage_stats,slow_stages=slow_stages,invalid_stages=invalid_stages)))
    except BaseException as error: pipe.send(("error","gateway:"+repr(error)))
    finally:
        if "subscriber" in locals(): subscriber.close()
        if "runtime" in locals(): runtime.__exit__(None,None,None)
        pipe.close()


def synthetic_facts(stocks=1,cycles=1):
    if type(stocks) is not int or not 1<=stocks<=1000 or type(cycles) is not int or not 1<=cycles<=10 or stocks*cycles*3>10000:
        raise ValueError("synthetic_budget")
    result=[];sequence=0
    for cycle in range(cycles):
        for index in range(stocks):
            symbol=f"{600000+index:06d}.SH"
            for feed in (FeedKind.L2_QUOTE,FeedKind.L2_ORDER,FeedKind.L2_TRANSACTION):
                sequence+=1
                base=dict(feed_kind=feed.value,event_time_ns=1792545300000000000+sequence)
                if feed is FeedKind.L2_QUOTE:
                    base.update(operation="snapshot",bids=[dict(price=10,quantity=100)],asks=[dict(price=11,quantity=100)])
                elif feed is FeedKind.L2_ORDER:
                    base.update(vendor_payload=dict(entrustNo=f"order-{index}-{cycle}",entrustDirection=1,
                                                   entrustType=1,price=10,volume=20))
                else:
                    base.update(vendor_payload=dict(buyNo=f"order-{index}-{cycle}",sellNo=0,
                                                   price=10,volume=1,amount=10,tradeFlag=2,tradeType=0))
                result.append(RawInput(source_id="qmt",source_session_id="synthetic-book-capacity",source_generation=1,
                    source_sequence=sequence,feed_sequence=cycle+1,feed_kind=feed,symbol=symbol,exchange="SH",
                    received_at_utc_ns=1792545300000000000+sequence,payload_encoding="qmt-json-lossless",
                    raw_payload=json.dumps(base,separators=(",",":")).encode(),source_sdk_release="offline-no-sdk",
                    source_field_schema_revision="offline-constructed-callback-envelope"))
    return result


def run_case(facts,*,partitions=1,replicas=2,mode="counter",interval_ns=1000000,max_seconds=30,
             offsets_ns=None,transport="tcp",routing_mode="dispatcher",dedicated_cpus=False):
    if not 1<=len(facts)<=10000 or type(partitions) is not int or not 1<=partitions<=8 or type(replicas) is not int or replicas not in (1,2):
        raise ValueError("capacity_case_budget")
    if mode not in ("off","counter","trace") or type(max_seconds) is not int or not 5<=max_seconds<=1800:
        raise ValueError("capacity_case_budget")
    if type(interval_ns) is not int or not 0<=interval_ns<=10**9: raise ValueError("interval_budget")
    if transport not in ("tcp","ipc") or (transport=="ipc" and os.name!="posix"):
        raise ValueError("local_transport_not_supported")
    if routing_mode not in ("dispatcher","single_partition_direct") or (routing_mode=="single_partition_direct" and partitions!=1):
        raise ValueError("direct_mode_requires_one_partition")
    if type(dedicated_cpus) is not bool: raise ValueError("dedicated_cpu_flag")
    if offsets_ns is None: offsets_ns=[i*interval_ns for i in range(len(facts))]
    if (len(offsets_ns)!=len(facts) or any(type(n) is not int or n<0 for n in offsets_ns)
        or any(a>b for a,b in zip(offsets_ns,offsets_ns[1:])) or offsets_ns[-1]>max_seconds*10**9-5*10**9):
        raise ValueError("schedule_budget")
    symbols=sorted({fact.symbol for fact in facts})
    routes=RouteTable(1,{symbol:i%partitions for i,symbol in enumerate(symbols)},partitions=partitions)
    prime_facts=tuple(facts)
    representative=_representative_facts(routes,prime_facts)
    # Independent reference before timed execution. No queue/WS timing signed by this pass.
    fitter=L2Fitter(max_depth=10,checkpoint_writes_enabled=False)
    expected=[]
    for fact in facts:
        normalized,gap=normalize_qmt_raw(fact)
        if gap is not None: raise ValueError("fixture_normalization_gap_requires_explicit_expected_ledger")
        payload=fitter.apply(normalized)
        expected.append((raw_fact_event_id(fact),payload_hash(payload) if payload is not None else None))
    ws_port=int(endpoint().rsplit(":",1)[1])
    boot_id="same-host-test-tree-"+uuid4().hex
    context=mp.get_context("spawn");stop=context.Event();children=[];pipes=[]
    errors=[];finals=[];received=[];reader=None;cleanup=[];reader_stop=ThreadEvent()
    child_count=(1 if routing_mode=="dispatcher" else 0)+partitions*replicas+1
    affinity=dedicated_cpu_plan(child_count) if dedicated_cpus else None
    original_affinity=set(os.sched_getaffinity(0)) if affinity is not None else None
    if affinity is not None: os.sched_setaffinity(0,affinity["generator"])
    hard_deadline=monotonic()+max_seconds
    with tempfile.TemporaryDirectory(prefix="book-capacity-offline-") as root:
        if transport=="ipc":
            def private_endpoint(name): return "ipc://"+str(Path(root)/name)
            raw_endpoint=private_endpoint("raw.sock")
            inputs=[private_endpoint(f"input-{p}.sock") for p in range(partitions)]
            outputs=[private_endpoint(f"output-{p}.sock") for p in range(partitions*replicas)]
        else:
            raw_endpoint=endpoint();inputs=[endpoint() for _ in range(partitions)]
            outputs=[endpoint() for _ in range(partitions*replicas)]
            for address in [raw_endpoint,*inputs,*outputs]: local_endpoint(address)
        def start(target,*args):
            parent,child=context.Pipe()
            if affinity is None:
                process=context.Process(target=target,args=(child,stop,*args),daemon=True)
            else:
                cpus=affinity["children"][len(children)]
                process=context.Process(target=_run_on_cpus,args=(cpus,target,(child,stop,*args)),daemon=True)
            process.start();child.close();children.append(process);pipes.append(parent)
        generator_pair=affinity["generator"] if affinity is not None else None
        with dedicated_zmq_runtime(generator_pair) as (source_context,generator_thread_plan), \
             ZmqLivePublisher(raw_endpoint,high_watermark=1024,observe_subscriptions=True,
                              context=source_context) as publisher:
            try:
                if routing_mode=="dispatcher": start(_router,raw_endpoint,inputs,routes.document(),replicas,prime_facts,max_seconds)
                else:
                    import zmq
                    publisher._socket.setsockopt(zmq.XPUB_VERBOSE,1)
                for partition in range(partitions):
                    for replica in range(replicas):
                        start(_worker,raw_endpoint if routing_mode=="single_partition_direct" else inputs[partition],
                              outputs[partition*replicas+replica],routes.document(),partition,"r"+str(replica),root,mode,
                              representative.get(partition),max_seconds,routing_mode=="single_partition_direct")
                start(_gateway,outputs,routes.document(),ws_port,boot_id,prime_facts,max_seconds)
                startup_deadline=monotonic()+min(30,max_seconds)
                readiness=[]
                for pipe in pipes:
                    if not pipe.poll(max(0,startup_deadline-monotonic())): raise TimeoutError("child_startup_deadline")
                    kind,value=pipe.recv()
                    if kind!="ready":
                        other=[]
                        for pending in pipes:
                            if pending is not pipe and pending.poll():
                                try: other.append(pending.recv())
                                except EOFError: pass
                        raise RuntimeError("child_startup:"+str(value)+"; other="+repr(other))
                    if (not isinstance(value,dict) or not value.get("initialization",{}).get("prepared")
                            or value["initialization"].get("business_state_mutated") is not False):
                        raise RuntimeError("child_preinitialize_receipt_invalid")
                    readiness.append(value)
                for _ in range(replicas if routing_mode=="single_partition_direct" else 1):
                    publisher.wait_for_test_subscription("raw.qmt.")
                from websockets.sync.client import connect
                address=f"ws://127.0.0.1:{ws_port}/ws/l2-book"
                with connect(address,proxy=None,open_timeout=5,close_timeout=1,max_size=2*1024**2,max_queue=1024) as socket_:
                    socket_.send(json.dumps(dict(op="subscribe",source_id="qmt",stream="l2-book",symbols=symbols,depth=10)))
                    acknowledgement=json.loads(socket_.recv(timeout=5))
                    if acknowledgement.get("event_type")!="control.subscribed": raise RuntimeError("business_subscription_rejected")
                    connection=acknowledgement["subscription_id"]
                    ledger=BookLedger()
                    for key,hashed in expected:
                        ledger.expect(key,hashed,(connection,) if hashed else (),route=routes.sha256,epoch=1,boot_id=boot_id)
                    def consume():
                        try:
                            while not stop.is_set() and not reader_stop.is_set():
                                try: body=json.loads(socket_.recv(timeout=.1))
                                except TimeoutError: continue
                                if len(received)>=10000: raise RuntimeError("consumer_evidence_budget")
                                received.append(body)
                        except Exception as error:
                            if not stop.is_set(): errors.append("consumer:"+repr(error))
                    reader=Thread(target=consume,daemon=True);reader.start()
                    source=QmtSourceLivePublisher(publisher)
                    source_initialization=source.prepare(prime_facts)
                    schedule_origin=perf_counter_ns()+10**7
                    late=maximum_late=0;actual=[];late_events=[]
                    for ordinal,(fact,offset) in enumerate(zip(facts,offsets_ns),1):
                        if monotonic()>=hard_deadline: raise TimeoutError("case_hard_deadline")
                        target=schedule_origin+offset
                        lateness=_wait_for_schedule_deadline(target)
                        now=target+lateness
                        actual.append(now);maximum_late=max(maximum_late,lateness);late+=int(lateness>100000)
                        if lateness>100000:
                            late_events.append(dict(ordinal=ordinal,source_sequence=fact.source_sequence,
                                                    lateness_ns=lateness))
                        if not source.publish(fact): errors.append("source_send_rejected")
                    drain_deadline=monotonic()+min(5,max_seconds)
                    expected_count=sum(hashed is not None for _,hashed in expected)
                    while len([r for r in received if r.get("event_type")=="l2.book"])<expected_count and monotonic()<drain_deadline:
                        if errors: break
                        sleep(.005)
                    reader_stop.set()
                    if reader: reader.join(timeout=1)
                # Finish the client close handshake before asking Uvicorn to
                # close its connections; otherwise two concurrent closes race.
                stop.set()
                for pipe in pipes:
                    if pipe.poll(10):
                        kind,value=pipe.recv()
                        if kind=="final": finals.append(value)
                        else: errors.append(str(value))
                    else: errors.append("child_final_missing")
                gateway_final=next((f for f in finals if "records" in f),None)
                for final in finals:
                    if final.get("worker",{}).get("failure"): errors.append("worker_failed")
                    if any(q["failure"] for q in final.get("queues",{}).values()): errors.append("router_queue_failed")
                    if final.get("gateway",{}).get("failed_partitions"): errors.append("replica_conflict")
                if gateway_final:
                    for record in gateway_final["records"]: ledger.sent(record)
                integrity=ledger.finish(generator_late=late,evidence_lost=(gateway_final or {}).get("evidence_lost",1))
                if any(row.get("event_type")=="control.resync_required" for row in received): errors.append("consumer_resync")
                business=[row for row in received if row.get("event_type")=="l2.book"]
                expected_hashes=[hashed for _,hashed in expected if hashed]
                actual_hashes=[payload_hash(row["payload"]) for row in business]
                # Cross-partition ordering is intentionally not a global ordering contract.
                functional=sorted(expected_hashes)==sorted(actual_hashes) and not errors
                return dict(schema="book-capacity-result.v1",scope="actual_localhost_multiprocess_IPC_and_public_WS",
                    market_correctness="UNVERIFIED",production_operations="none",runtime_activation_allowed=False,
                    functional_verdict="PASS" if functional else "FAIL",ledger=integrity,
                    strict_verdict=integrity["strict_verdict"] if not errors else "FAIL",
                    errors=errors,inputs=len(facts),received_books=len(business),stocks=len(symbols),partitions=partitions,
                    replicas=replicas,mode=mode,generator_late=late,generator_late_threshold_ns=100000,
                    transport=transport,private_book_transport="compact_binary_single_frame_v1",
                    routing_mode=routing_mode,
                    readiness=dict(protocol="derived_book_preinitialize_v1",
                                   all_children_prepared_before_input=len(readiness)==len(children),
                                   first_real_source_sequence=facts[0].source_sequence,
                                   unmeasured_business_frames=0),
                    source_initialization=source_initialization,
                    generator_thread_plan=generator_thread_plan,
                    cpu_affinity=(dict(generator=affinity["generator"],children=affinity["children"])
                                  if affinity is not None else None),
                    generator_max_late_ns=maximum_late,child_pids=[p.pid for p in children],
                    generator_late_events=late_events,
                    processes=finals,process_cleanup=cleanup,actual_source_span_ns=actual[-1]-actual[0] if actual else None,
                    limitations=["No independent market initial state or quantity-unit oracle",
                        "Synthetic order references are internally consistent, not an independent vendor/unit oracle",
                        "Single-host test tree; no cross-machine clock qualification",
                        "A single run is not a five-round capacity matrix"])
            finally:
                stop.set()
                for process in children:
                    process.join(timeout=2)
                    terminated=process.is_alive()
                    if terminated: process.terminate();process.join(timeout=2)
                    cleanup.append(dict(pid=process.pid,exited=not process.is_alive(),terminated=terminated,exitcode=process.exitcode))
                for pipe in pipes: pipe.close()
                if original_affinity is not None: os.sched_setaffinity(0,original_affinity)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--stocks",type=int,default=1)
    parser.add_argument("--cycles",type=int,default=1)
    parser.add_argument("--partitions",type=int,default=1)
    parser.add_argument("--replicas",type=int,choices=(1,2),default=2)
    parser.add_argument("--mode",choices=("off","counter","trace"),default="counter")
    parser.add_argument("--transport",choices=("tcp","ipc"),default="ipc" if os.name=="posix" else "tcp")
    parser.add_argument("--routing-mode",choices=("dispatcher","single_partition_direct"),default="dispatcher")
    parser.add_argument("--interval-ns",type=int,default=1000000)
    parser.add_argument("--max-seconds",type=int,default=30)
    parser.add_argument("--dedicated-cpus",action="store_true")
    parser.add_argument("--capture",type=Path)
    parser.add_argument("--sha256")
    args=parser.parse_args(argv)
    if args.output.exists() or not args.output.parent.is_dir(): raise ValueError("new_output_required")
    if shutil.disk_usage(args.output.parent).free<5*1024**3: raise ValueError("disk_reserve_5GiB")
    from scripts.verify.freeze_l2_hotpath_baseline import git
    root=Path(__file__).resolve().parents[2]
    sha=git(root,"rev-parse","HEAD")
    if git(root,"status","--porcelain"): raise ValueError("fixed_clean_candidate_required")
    offsets=None
    if args.capture:
        from scripts.verify.replay_l2_hotpath_capture import load_capture
        rows=load_capture(args.capture,args.sha256)
        facts=[row[0] for row in rows]
        stamps=[f.metadata.get("received_at_mono_ns") for f in facts]
        if any(type(s) is not int for s in stamps): raise ValueError("capture_clock_missing")
        offsets=[s-stamps[0] for s in stamps]
    else: facts=synthetic_facts(args.stocks,args.cycles)
    try:
        report=run_case(facts,partitions=args.partitions,replicas=args.replicas,mode=args.mode,
                       interval_ns=args.interval_ns,max_seconds=args.max_seconds,offsets_ns=offsets,
                       transport=args.transport,routing_mode=args.routing_mode,dedicated_cpus=args.dedicated_cpus)
    except Exception as error:
        report=dict(schema="book-capacity-result.v1",functional_verdict="FAIL",strict_verdict="UNVERIFIED",
                    production_operations="none",errors=[repr(error)],inputs=len(facts),received_books=0,
                    runtime_activation_allowed=False)
    report.update(candidate_commit=sha,platform=platform.platform(),fixture_kind="capture" if args.capture else "synthetic")
    with args.output.open("x",encoding="utf-8") as handle: json.dump(report,handle,ensure_ascii=False,indent=2)
    print(json.dumps({key:report[key] for key in ("candidate_commit","functional_verdict","strict_verdict","inputs","received_books","errors")}))
    return 0 if report["functional_verdict"]==report["strict_verdict"]=="PASS" else 1


if __name__=="__main__": raise SystemExit(main())
