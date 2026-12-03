"""Bounded runtime diagnostics: counters and stack locations, never raw payloads."""
from pathlib import Path
import traceback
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
    frames=traceback.extract_tb(exc.__traceback__)[-8:]
    return dict(stage=stage,error_type=type(exc).__name__,
        stack=[dict(file=Path(f.filename).name,function=f.name,line=f.lineno) for f in frames],
        drain=drain)


def thread_locations(workers):
    frames=sys._current_frames()
    result={}
    for name,worker in list(workers.items())[:8]:
        if worker is None:continue
        frame=frames.get(worker.ident)
        result[name]=dict(alive=worker.is_alive(),stack=[dict(file=Path(f.filename).name,
            function=f.name,line=f.lineno) for f in traceback.extract_stack(frame,limit=8)] if frame else [])
    return result
