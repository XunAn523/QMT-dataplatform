"""Opt-in process GC overlap counters; correlation is not scheduler causation."""
import gc
import time
from threading import get_native_id


class GcObservation:
    def __init__(self,clock=time.monotonic_ns,thread_id=get_native_id):
        self.clock=clock;self.started=None;self.total_ns=0;self.collections=0
        self.thread_id=thread_id;self.threads={};self.active_thread=None;self.generation=None
        self.thread_omitted=0

    def callback(self,phase,info):
        now=self.clock()
        if phase=='start':
            self.started=now;self.active_thread=self.thread_id();self.generation=info.get('generation')
            if self.active_thread not in self.threads:
                if len(self.threads)<8:self.threads[self.active_thread]=[0,0,0,0,0]
                else:self.thread_omitted+=1
        elif phase=='stop' and self.started is not None:
            elapsed=max(0,now-self.started)
            self.total_ns+=elapsed;self.collections+=1
            values=self.threads.get(self.active_thread)
            if values is not None:
                values[0]+=1;values[1]+=elapsed
                if self.generation in (0,1,2):values[2+self.generation]+=1
            self.started=None;self.active_thread=None

    def snapshot(self):
        return (self.collections,self.total_ns+(max(0,self.clock()-self.started) if self.started is not None else 0))

    def thread_snapshot(self,thread=None):
        thread=self.thread_id() if thread is None else thread
        count,total,g0,g1,g2=self.threads.get(thread,(0,0,0,0,0))
        if self.started is not None and self.active_thread==thread:total+=max(0,self.clock()-self.started)
        return count,total,g0,g1,g2


_observer=None


def process_observer():
    global _observer
    if _observer is None:
        _observer=GcObservation();gc.callbacks.append(_observer.callback)
    return _observer
