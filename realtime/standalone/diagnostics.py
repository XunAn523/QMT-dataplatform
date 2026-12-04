"""Bounded runtime diagnostics: counters and stack locations, never raw payloads."""
from pathlib import Path
import sys


def drain_state(l1,l2,outgoing,accepted,processed,starting,now,seconds,durable):
    blocked=[]
    if l1['processed_serial']!=l1['accepted_serial']:blocked.append('L1_INPUT_PENDING')
    if processed!=accepted:blocked.append('L2_INPUT_PENDING')
    if l2['items']:blocked.append('L2_QUEUE_PENDING')
    if outgoing['items']:blocked.append('L1_PUBLICATION_PENDING')
    if l1.get('sampled_mono_ns',0)<starting:blocked.append('L1_VIEW_NOT_REFRESHED')
    if durable and l1.get('pending_minutes',{}).get('items',0):blocked.append('L1_PERSISTENCE_PENDING')
    return dict(blocked=blocked,elapsed_seconds=max(0,(now-starting)/1e9),deadline_seconds=seconds,
        durable_required=durable,l1_accepted=l1['accepted_serial'],l1_processed=l1['processed_serial'],
        l2_accepted=accepted,l2_processed=processed,l2_queue_items=l2['items'],
        l1_output_items=outgoing['items'],l1_pending_minutes=l1.get('pending_minutes',{}).get('items',0),
        l1_failed=l1.get('failed',False),l1_stopped=l1.get('stopped',False),
        l1_view_age_seconds=max(0,(now-l1.get('sampled_mono_ns',0))/1e9))


def failure_state(stage,exc,drain):
    frames=[];trace=exc.__traceback__
    while trace is not None:
        frame=trace.tb_frame
        frames.append(dict(file=Path(frame.f_code.co_filename).name,function=frame.f_code.co_name,line=trace.tb_lineno))
        trace=trace.tb_next
    return dict(stage=stage,error_type=type(exc).__name__,
        stack=frames[-8:],
        drain=drain)


def thread_locations(workers):
    frames=sys._current_frames()
    result={}
    for name,worker in list(workers.items())[:8]:
        if worker is None:continue
        frame=frames.get(worker.ident)
        stack=[]
        while frame is not None and len(stack)<8:
            stack.append(dict(file=Path(frame.f_code.co_filename).name,function=frame.f_code.co_name,line=frame.f_lineno))
            frame=frame.f_back
        result[name]=dict(alive=worker.is_alive(),stack=list(reversed(stack)))
    return result
