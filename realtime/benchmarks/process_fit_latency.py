"""Separate-process fitting measurement: no source/worker shared Python GIL.

No SDK or public WebSocket is used. Run on an isolated network namespace for
target-host acceptance. Loopback transport is included; consumer scheduling is not.
"""
from array import array
import multiprocessing as mp
import socket
import os
import tempfile
import platform
from time import perf_counter, perf_counter_ns, sleep, thread_time_ns

from realtime.benchmarks.live_fit_latency import (
    _callback, _symbol, _summary, _measure_pure_fitter,
    INTERNAL_FIT_P99_LIMIT_NS, INTERNAL_FIT_P999_LIMIT_NS,
    INTERNAL_FIT_MAX_LIMIT_NS, CALLBACK_TO_RAW_MAX_LIMIT_NS,
    WORKER_STAGE_MAX_LIMIT_NS,
)

STAGES = ('raw_queue_wait_ns', 'raw_decode_ns', 'normalize_ns', 'fit_ns', 'output_publish_ns', 'total_ns')
STRIDE = len(STAGES) + 2


def _endpoint():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return f'tcp://127.0.0.1:{sock.getsockname()[1]}'


def _gc_delta(before, after):
    return {
        'automatic_cyclic_gc_disabled': before['gc_automatic_enabled'] == after['gc_automatic_enabled'] == 0,
        **{f'generation_{g}_collections_during_measurement': after[f'gc_generation_{g}_collections_total']-before[f'gc_generation_{g}_collections_total'] for g in range(3)},
    }


def _worker(raw_endpoint, fitted_endpoint, values, count, stop, ready, result):
    from realtime.runtime.hot_path_gc import HotPathGcGuard
    from realtime.runtime.live_stages import L2LiveWorker
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
    from realtime.streaming.l2_fit import L2Fitter
    index = 0
    previous_cpu = thread_time_ns()
    def observe(sample):
        nonlocal index, previous_cpu
        cpu = thread_time_ns()
        offset = index * STRIDE
        for j, name in enumerate(STAGES):
            values[offset+j] = sample[name]
        values[offset+len(STAGES)] = sample['fit_send_completed_mono_ns']
        values[offset+len(STAGES)+1] = cpu-previous_cpu
        previous_cpu=cpu
        index += 1
        # Synchronizes measurement visibility after publication. This is a
        # benchmark-only fence, outside the measured worker interval.
        with count.get_lock():
            count.value = index
    try:
        with ZmqLiveSubscriber((raw_endpoint,), topics=('raw.qmt.',), high_watermark=65536) as sub, ZmqLivePublisher(fitted_endpoint, high_watermark=65536,observe_subscriptions=True) as pub:
            pub.wait_for_test_subscription('public.l2')
            worker=L2LiveWorker(subscriber=sub,publisher=pub,fitter=L2Fitter(max_depth=10,checkpoint_writes_enabled=False),latency_observer=observe)
            with HotPathGcGuard() as guard:
                before=guard.snapshot();ready.set()
                while not stop.is_set():
                    worker.pump(max_messages=256,timeout_ms=20)
                policy=_gc_delta(before,guard.snapshot())
            result.put({'gc_policy':policy,'metrics':worker.snapshot(),'errors':[],'pid':os.getpid()})
    except BaseException as exc:
        result.put({'errors':[type(exc).__name__+': '+str(exc)[:200]]})
        ready.set()


def run_process_fit_latency(*, samples=24000, warmup=1000, symbols=6000, transport='tcp'):
    from realtime.providers import QmtCallbackAdapter
    from realtime.runtime.hot_path_gc import HotPathGcGuard
    from realtime.runtime.live_stages import QmtSourceLivePublisher, _decode_public_live_message
    from realtime.runtime.zmq_live_bus import ZmqLivePublisher, ZmqLiveSubscriber
    if not 1<=samples<=100000 or not 0<=warmup<=10000 or not 1<=symbols<=min(samples,10000):
        raise ValueError('bounded sample, warmup and symbol counts required')
    if transport not in ('tcp', 'ipc') or (transport == 'ipc' and os.name != 'posix'):
        raise ValueError('transport must be tcp, or ipc on POSIX')
    pure=_measure_pure_fitter(samples=samples,warmup=warmup,symbols=symbols)
    ctx=mp.get_context('spawn');stop=ctx.Event();ready=ctx.Event();result=ctx.Queue(maxsize=1)
    values=ctx.RawArray('Q',(samples+warmup)*STRIDE);count=ctx.Value('Q',0)
    temporary = tempfile.TemporaryDirectory(prefix='fit-latency-') if transport == 'ipc' else None
    if temporary:
        raw_endpoint=f'ipc://{temporary.name}/raw.sock';fitted_endpoint=f'ipc://{temporary.name}/fit.sock'
    else:
        raw_endpoint=_endpoint();fitted_endpoint=_endpoint()
        while raw_endpoint==fitted_endpoint:fitted_endpoint=_endpoint()
    child=ctx.Process(target=_worker,args=(raw_endpoint,fitted_endpoint,values,count,stop,ready,result))
    ingress=array('Q');latencies=array('Q');source_cpu=array('Q');started_at=0.;ended_at=0.
    try:
        with ZmqLivePublisher(raw_endpoint,high_watermark=65536,observe_subscriptions=True) as pub, ZmqLiveSubscriber((fitted_endpoint,),topics=('public.l2',),high_watermark=65536) as sub:
            child.start()
            pub.wait_for_test_subscription('raw.qmt.')
            if not ready.wait(15):raise RuntimeError('fitting process startup timed out')
            source=QmtSourceLivePublisher(pub);adapter=QmtCallbackAdapter(bridge=source)
            session=adapter.activate_session(source_session_id='process-fit-session',source_generation=1,source_sdk_release='ws-source-replacement',source_field_schema_revision='qmt-callback-envelope-v1',activation_reason='sdk_connect')
            with HotPathGcGuard() as guard:
                before=guard.snapshot()
                for sequence in range(1,samples+warmup+1):
                    callback=_callback(session.source_session_id,sequence,symbol=_symbol((sequence-1)%symbols),feed_sequence=(sequence-1)//symbols+1)
                    if sequence==warmup+1:started_at=perf_counter()
                    cpu_begin=thread_time_ns()
                    begin=perf_counter_ns();adapter.emit_source_callback(callback);enqueued=perf_counter_ns()
                    cpu_elapsed=thread_time_ns()-cpu_begin
                    messages=sub.poll(max_messages=1,timeout_ms=1000)
                    if len(messages)!=1 or _decode_public_live_message(messages[0])['payload']['input_sequence']!=sequence:
                        raise AssertionError('separate-process output sequence missing or incorrect')
                    deadline=perf_counter()+1
                    while count.value<sequence:
                        if perf_counter()>deadline:raise AssertionError('worker timing publication missing')
                        sleep(0)
                    if sequence>warmup:
                        ingress.append(enqueued-begin)
                        source_cpu.append(cpu_elapsed)
                        latencies.append(values[(sequence-1)*STRIDE+len(STAGES)]-begin)
                ended_at=perf_counter();source_gc=_gc_delta(before,guard.snapshot())
            stop.set();worker=result.get(timeout=10);child.join(timeout=5)
            if child.is_alive() or child.exitcode!=0 or worker['errors']:raise RuntimeError('fitting process did not exit cleanly')
            transports=[pub.snapshot(),sub.snapshot()]
        stages={name:_summary(array('Q',(values[i*STRIDE+j] for i in range(warmup,samples+warmup)))) for j,name in enumerate(STAGES)}
        gc_policy={'automatic_cyclic_gc_disabled':source_gc['automatic_cyclic_gc_disabled'] and worker['gc_policy']['automatic_cyclic_gc_disabled'],
                   **{f'generation_{g}_collections_during_measurement':source_gc[f'generation_{g}_collections_during_measurement']+worker['gc_policy'][f'generation_{g}_collections_during_measurement'] for g in range(3)}}
        live=_summary(latencies);raw=_summary(ingress)
        gap=worker['metrics']['input_gap_total']+sum(s.gap_total for s in transports)
        blocked=worker['metrics']['output_would_block_total']+sum(s.would_block_total for s in transports)
        passed=(live['p99_ns']<=INTERNAL_FIT_P99_LIMIT_NS and live['p999_ns']<=INTERNAL_FIT_P999_LIMIT_NS and live['max_ns']<=INTERNAL_FIT_MAX_LIMIT_NS
                and raw['max_ns']<=CALLBACK_TO_RAW_MAX_LIMIT_NS and stages['total_ns']['max_ns']<=WORKER_STAGE_MAX_LIMIT_NS
                and gap==blocked==0 and gc_policy['automatic_cyclic_gc_disabled'] and all(gc_policy[f'generation_{g}_collections_during_measurement']==0 for g in range(3)))
        worst=[]
        for i in sorted(range(samples),key=lambda i:latencies[i],reverse=True)[:20]:
            offset=(warmup+i)*STRIDE
            worst.append({'sequence':warmup+i+1,'end_to_end_ns':latencies[i],
                          'callback_started_mono_ns':values[offset+len(STAGES)]-latencies[i],
                          'fit_send_completed_mono_ns':values[offset+len(STAGES)],
                          'source_enqueue_wall_ns':ingress[i],'source_enqueue_cpu_ns':source_cpu[i],
                          'worker_cpu_since_previous_observation_ns':values[offset+len(STAGES)+1],
                          **{name:values[offset+j] for j,name in enumerate(STAGES)}})
        return {'benchmark':'qmt-internal-process-fit-latency','execution_model':'separate_process_ipc' if transport == 'ipc' else 'separate_process_loopback',
                'environment': {'platform':platform.platform(),'python':platform.python_version(),
                                'source_pid':os.getpid(),'worker_pid':worker['pid'],
                                'transport':transport,'hwm':65536,'pump_batch':256,'pump_timeout_ms':20,
                                'allowed_cpus':sorted(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None},
                'sdk_invoked':False,'public_websocket_included':False,'samples':samples,'warmup':warmup,'symbols':symbols,
                'measured_callbacks_per_second':int(samples/(ended_at-started_at)), 'pure_l2_fitter_apply':pure,
                'callback_raw_zmq_normalize_fit_l2_zmq':live,'callback_to_raw_enqueued':raw,'worker_stage_latency':stages,
                'gc_policy':gc_policy,'integrity':{'outputs':len(latencies),'sequence_errors':gap,'worker_errors':[],'output_would_block_total':blocked},
                'worst_samples':worst,'cpu_diagnostic_scope':'worker CPU includes previous observer/poll overhead and current frame: an upper bound on current worker CPU, not exclusive fit CPU',
                'pass':passed,'scope':f'separate source/fit processes; {transport} raw transport included; consumer receive scheduling, SDK/public WS and storage excluded; serialized latency test, NOT capacity evidence'}
    finally:
        stop.set()
        if child.pid is not None:
            child.join(timeout=2)
            if child.is_alive():child.terminate();child.join(timeout=2)
        result.close();result.join_thread()
        if temporary:temporary.cleanup()
