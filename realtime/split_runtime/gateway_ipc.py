"""Opt-in readiness-driven gateway input; no change to synchronous subscribers."""
import asyncio
import time
from realtime.split_runtime.hotpath import empty_histogram, observe
from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber, ZmqLiveBusError


class L2BookSubscriber(ZmqLiveSubscriber):
    """Derived Book only: one poller registration per reader lifetime."""
    def __init__(self,*args,**kwargs):
        if kwargs.get('topics')!=('split.l2',):raise ValueError('private L2 function topic required')
        super().__init__(*args,**kwargs)
        import zmq
        from zmq.asyncio import Poller
        self._readiness_poller=Poller()
        self._readiness_poller.register(self._socket,zmq.POLLIN)
        self._readiness_future=None
        self._readiness_loop=None
        self.activity=None
        self._readiness_observed_ns=None
        from realtime.split_runtime.book_ipc import BookReplayCache
        self.book_replay_cache=BookReplayCache()

    def _decode(self,frames,**kwargs):
        from realtime.split_runtime.book_ipc import decode_book,BookLiveMessage
        activity=getattr(self,'activity',None)
        token=activity.begin('envelope_book_decode') if activity is not None else None
        try:
            message=super()._decode(frames,**kwargs)
            if message is None:return None
            ready=getattr(self,'_readiness_observed_ns',None)
            self._readiness_observed_ns=None
            if message.binary_header is not None:
                return decode_book(message,decode_observation=token,readiness_observed_mono_ns=ready,
                    cache=getattr(self,'book_replay_cache',None))
            return BookLiveMessage(**dict(message.__dict__,decode_observation=token,
                readiness_observed_mono_ns=ready,decode_completed_mono_ns=time.monotonic_ns()))
        finally:
            if token is not None:activity.finish(token)

    async def wait_readable(self,*,timeout_ms=1000):
        if not 0<timeout_ms<=60000:raise ZmqLiveBusError('async readiness timeout must be within 1..60000 ms')
        loop=asyncio.get_running_loop()
        if self._readiness_future is not None:raise RuntimeError('single Book reader required')
        if self._readiness_loop is not None and loop is not self._readiness_loop:
            raise RuntimeError('Book reader event loop changed')
        self._readiness_loop=loop
        self._readiness_future=self._readiness_poller.poll(timeout_ms)
        try:
            ready=bool(await self._readiness_future)
            self._readiness_observed_ns=time.monotonic_ns() if ready else None
            return ready
        finally:self._readiness_future=None

    def close(self):
        cache=getattr(self,'book_replay_cache',None)
        if cache is not None:cache.clear()
        future=getattr(self,'_readiness_future',None)
        if future is not None:future.cancel()
        poller=getattr(self,'_readiness_poller',None)
        if poller is not None:
            poller.unregister(self._socket)
            self._readiness_poller=None
        super().close()


class GatewayIpcPump:
    def __init__(self, subscriber, deliver, maintain, *, max_messages=64,
                 max_ns=250_000, maintenance_seconds=.02, clock=time.monotonic_ns):
        if max_messages <= 0 or max_ns <= 0 or maintenance_seconds <= 0:
            raise ValueError('positive gateway scheduling bounds required')
        self.subscriber, self.deliver, self.maintain = subscriber, deliver, maintain
        self.max_messages, self.max_ns = max_messages, max_ns
        self.maintenance_seconds, self.clock = maintenance_seconds, clock
        self._metrics = dict(messages=0, batches=0, largest_batch=0,
                             batch_max_ns=0, over_budget_batches=0, maintenance_runs=0)
        self._metrics.update(readiness_resumes=0,
            readiness_scope='batch_resume_not_per_frame_kernel_arrival')
        self._batch_schedule = empty_histogram()
        self._maintenance_lag = empty_histogram()
        self.activity=getattr(subscriber,'activity',None)

    def metrics(self):
        cache=getattr(self.subscriber,'book_replay_cache',None)
        return dict(self._metrics,latest_slots=self.subscriber.slot_metrics() if hasattr(self.subscriber,'slot_metrics') else {},
            book_replay_cache=cache.metrics() if cache is not None else {},batch_schedule=dict(self._batch_schedule,
            buckets=list(self._batch_schedule['buckets'])),maintenance_lag=dict(self._maintenance_lag,
            buckets=list(self._maintenance_lag['buckets'])))

    async def run(self, stop):
        due = 0
        ready_at = None
        while not stop.is_set():
            started = self.clock()
            if ready_at is not None:
                observe(self._batch_schedule, max(0, started-ready_at))
                ready_at = None
            count = 0
            batch_token=self.activity.begin('ipc_batch_decode_deliver') if self.activity else None
            # iter_poll yields before the next envelope is decoded. Leaving
            # the iterator early leaves unread frames on the original socket.
            for message in self.subscriber.iter_poll(max_messages=self.max_messages, timeout_ms=0):
                if self.activity:self.activity.call('deliver_and_pool',self.deliver,message)
                else:self.deliver(message)
                count += 1
                if stop.is_set() or self.clock() - started >= self.max_ns:
                    break
            elapsed = self.clock() - started
            if batch_token is not None:self.activity.finish(batch_token)
            if count:
                self._metrics['messages'] += count
                self._metrics['batches'] += 1
                self._metrics['largest_batch'] = max(count, self._metrics['largest_batch'])
                self._metrics['batch_max_ns'] = max(elapsed, self._metrics['batch_max_ns'])
                self._metrics['over_budget_batches'] += int(elapsed >= self.max_ns)
            now = self.clock()
            if now >= due:
                if due:observe(self._maintenance_lag,now-due)
                if self.activity:self.activity.call('gateway_maintenance',self.maintain)
                else:self.maintain()
                self._metrics['maintenance_runs'] += 1
                due = now + int(self.maintenance_seconds * 1e9)
            if count:
                # Fairness under a permanently readable socket; no 10 ms wait.
                await asyncio.sleep(0)
            elif not stop.is_set():
                remaining_ms = max(1, (due - self.clock()) // 1_000_000)
                if await self.subscriber.wait_readable(timeout_ms=remaining_ms):
                    ready_at = self.clock()
                    self._metrics['readiness_resumes'] += 1
