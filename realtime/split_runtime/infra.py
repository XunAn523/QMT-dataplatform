"""Local single-owner state and bounded asynchronous latest-state I/O.

Only dedicated split-runtime directories are accepted. Exception records live
in a separate database and are never included in normal session cleanup.
"""
from contextlib import contextmanager
from collections import deque
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
from threading import Condition, Thread, Lock
from uuid import uuid4
import time

class _TryLock:
    __slots__=('lock','acquired')
    def __init__(self,lock):self.lock=lock
    def __enter__(self):self.acquired=self.lock.acquire(blocking=False);return self.acquired
    def __exit__(self,*error):
        if self.acquired:self.lock.release()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                      allow_nan=False).encode('utf8')


class ProcessOwner:
    def __init__(self, root: Path, lane: str):
        if lane not in {'l1', 'l2', 'gateway'}:
            raise ValueError('invalid split role')
        root = Path(root).absolute()
        if root.name != 'realtime-split' or root.is_symlink() or any(p.is_symlink() for p in root.parents):
            raise ValueError('dedicated realtime-split root required')
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        if os.name == 'posix' and (root.stat().st_uid != os.geteuid() or stat.S_IMODE(root.stat().st_mode) & 0o077):
            raise ValueError('private split root required')
        self.root, self.lane, self.pid = root, lane, os.getpid()
        fd = os.open(root / (lane + '.lock'), os.O_RDWR | os.O_CREAT | getattr(os, 'O_NOFOLLOW', 0), 0o600)
        self._file = os.fdopen(fd, 'r+b')
        try:
            if os.name == 'posix':
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:
                import msvcrt
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except BaseException:
            self._file.close()
            raise

    def guard(self):
        if self.pid != os.getpid() or self._file.closed:
            raise RuntimeError('split role fenced')

    @contextmanager
    def hold(self):
        self.guard()
        yield

    def close(self):
        self._file.close()


class SessionState:
    """Compatibility name; production owners must use the async storage port."""
    def __new__(cls,*args,**kwargs):
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('SessionState',*args,**kwargs)


class AsyncLatestIO:
    """One worker, bounded keys/bytes; in-flight old acknowledgements cannot erase new work."""
    def __init__(self, operation, *, max_items=256, max_bytes=8 * 1024 * 1024, finalizer=None,encoded_operation=False,
                 failure_observer=None,reserve_inflight=False):
        self._operation, self._items, self._bytes = operation, {}, 0
        self._encoded_operation=encoded_operation
        self._max_items, self._max_bytes = max_items, max_bytes
        self._condition, self._closing, self._busy = Condition(), False, False
        self._results, self.failures = deque(), 0
        self._timing = dict(count=0,total_ns=0,max_ns=0)
        self._finalizer = finalizer
        self._failure_observer=failure_observer
        self._reserve_inflight=reserve_inflight
        self._inflight_bytes=self._recovery_bytes=self._recovery_items=0
        self._retained_bytes=self._retained_items=0
        self._activity=None
        self._thread = Thread(target=self._run, name='split-bounded-io', daemon=True)
        self._thread.start()

    def attach_activity(self,activity):
        from threading import get_ident
        self._activity,self._activity_owner=activity,get_ident()
        return self

    def _guard(self,lock=None,*,blocking=True):
        from threading import get_ident
        lock=self._condition if lock is None else lock
        return (self._activity.locked(lock,blocking=blocking)
            if self._activity is not None and get_ident()==self._activity_owner else lock if blocking else _TryLock(lock))

    def offer(self, key, value):
        return self.offer_encoded(key,encode(value))

    def offer_encoded(self,key,body,*,blocking=True):
        if not isinstance(body,bytes) or not body:
            raise ValueError('immutable encoded JSON bytes required')
        with self._guard(blocking=blocking) as acquired:
            if not acquired:return False
            old = self._items.get(key)
            reserved=self._recovery_items+self._retained_items+int(self._reserve_inflight and self._busy)
            if self._closing or (old is None and len(self._items)+reserved >= self._max_items):
                return False
            size = self._bytes - (len(old) if old else 0) + len(body)
            if size+self._inflight_bytes+self._recovery_bytes+self._retained_bytes > self._max_bytes:
                return False
            self._items[key], self._bytes = body, size
            self._condition.notify_all()
            return True

    def results(self,*,blocking=True,limit=None):
        if limit is not None and (type(limit) is not int or limit<=0):raise ValueError('positive result budget required')
        with self._guard(blocking=blocking) as acquired:
            if not acquired:return ()
            count=len(self._results) if limit is None else min(limit,len(self._results))
            result=[self._results.popleft() for _ in range(count)]
            self._condition.notify_all()
            return result

    def timing_metrics(self):
        with self._guard():
            return dict(self._timing, scope='async_operation_including_decode', failures=self.failures)

    def _run(self):
        try:
            self._loop()
        finally:
            if self._finalizer is not None:
                self._finalizer()

    def _loop(self):
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._closing or (self._items and len(self._results) < self._max_items))
                if self._closing and not self._items:
                    return
                if len(self._results) >= self._max_items:
                    if self._closing:
                        return
                    continue
                key = next(iter(self._items))
                body = self._items.pop(key)
                self._bytes -= len(body)
                self._busy = True
                if self._reserve_inflight:self._inflight_bytes=len(body)
            started = time.monotonic_ns()
            error=None
            try:
                result = self._operation(key,body if self._encoded_operation else json.loads(body))
            except Exception as caught:
                error=caught
                result = 'UNCERTAIN'
                self.failures += 1
            if self._failure_observer is not None:self._failure_observer.observe(key,body,result,error)
            digest=sha256(body).hexdigest()
            with self._condition:
                elapsed = time.monotonic_ns() - started
                self._timing['count'] += 1
                self._timing['total_ns'] += elapsed
                self._timing['max_ns'] = max(self._timing['max_ns'], elapsed)
                self._results.append((key, digest, result))
                self._busy = False
                self._inflight_bytes=0
                self._condition.notify_all()

    def close(self, timeout=35):
        with self._condition:
            self._closing = True
            self._condition.notify_all()
        self._thread.join(timeout)
        if self._thread.is_alive():
            raise RuntimeError('I/O still in flight; cleanup forbidden')
        with self._condition:
            if self._items:
                raise RuntimeError('I/O stopped with pending items; cleanup forbidden')


class CoalescingExceptionIO(AsyncLatestIO):
    """Count repeated causes in bounded minute groups, retaining first/last evidence.

    Pending versions carry cumulative counts; a slow writer can replace an older
    pending version without losing its occurrences. Loss-spool rows retain their
    independent original identities. No disk or network operation runs in offer.
    """
    def __init__(self, *args, retain_rejection_refs=False, max_rejection_refs=64,
                 rejection_reference_bytes=512*1024, rotate_rejection_segments=False, **kwargs):
        if (type(retain_rejection_refs) is not bool or type(max_rejection_refs) is not int
                or type(rotate_rejection_segments) is not bool
                or not 1 <= max_rejection_refs <= 64 or type(rejection_reference_bytes) is not int
                or not 1 <= rejection_reference_bytes <= 512*1024):
            raise ValueError('invalid rejection evidence bounds')
        self._aggregate_lock, self._groups = Lock(), {}
        self._aggregation_epoch = uuid4().hex
        self._group_sizes, self._group_bytes, self._minute = {}, 0, None
        self.rejected = 0
        self._retain_rejection_refs = retain_rejection_refs
        self._rotate_rejection_segments = rotate_rejection_segments
        self._segments = {}
        self._segments_sealed = self._refs_accepted = 0
        self._max_rejection_refs = max_rejection_refs
        self._max_reference_bytes = rejection_reference_bytes
        self._reference_sizes = {}
        self._reference_bytes = self._reference_count = self._reference_omitted = 0
        super().__init__(*args, **kwargs)

    def offer(self, key, value):
        if not key.startswith('exception:'):
            return super().offer(key, value)
        now = time.time_ns()
        minute = now // 60_000_000_000
        identity = (value['day'], value['code'], value['symbol'], minute)
        with self._aggregate_lock:
            if self._minute != minute:
                for k in tuple(self._groups):
                    if k[-1] < minute - 1:
                        del self._groups[k]
                        self._group_bytes -= self._group_sizes.pop(k)
                        size, count = self._reference_sizes.pop(k, (0, 0))
                        self._reference_bytes -= size
                        self._reference_count -= count
                        self._segments.pop(k, None)
                self._minute = minute
            previous = self._groups.get(identity)
            if previous is None and len(self._groups) >= self._max_items - 1:
                self.rejected += 1
                return False
            aggregate = dict(previous) if previous else dict(occurrences=0, first_at_utc_ns=now,
                first_details=dict(value['details']))
            aggregate.update(occurrences=aggregate['occurrences'] + 1, last_at_utc_ns=now,
                             last_details=dict(value['details']))
            reference_size = 0
            reference_omitted = False
            rotated = False
            segment = self._segments.get(identity, 0)
            if self._retain_rejection_refs and value['code'] == 'L2_SOURCE_TIME_OR_LATE_INPUT_REJECTED':
                refs = aggregate.get('rejection_refs', [])
                reference_size = len(encode(value['details']))
                used, _ = self._reference_sizes.get(identity, (0, 0))
                if (self._rotate_rejection_segments and refs and reference_size <= 2048
                        and (len(refs) >= self._max_rejection_refs or used + reference_size > 8192
                             or self._reference_bytes + reference_size > self._max_reference_bytes)):
                    # The old immutable version is already in-flight or pending
                    # under its own key. Seal it, never replace it with the next
                    # segment. Keep only the active segment in the group cache.
                    rotated = True
                    segment += 1
                    refs = []
                    aggregate = dict(occurrences=1, first_at_utc_ns=now, last_at_utc_ns=now,
                                     first_details=dict(value['details']), last_details=dict(value['details']))
                effective_used = 0 if rotated else used
                effective_global = self._reference_bytes - (used if rotated else 0)
                if (len(refs) >= self._max_rejection_refs or reference_size > 2048
                        or effective_used + reference_size > 8192
                        or effective_global + reference_size > self._max_reference_bytes):
                    reference_size = 0
                    reference_omitted = True
                    aggregate['rejection_refs'] = refs
                else:
                    # A busy writer may still own the prior version's list.
                    aggregate['rejection_refs'] = refs + [dict(value['details'])]
                aggregate['rejection_refs_omitted'] = aggregate.get('rejection_refs_omitted', 0) + int(reference_omitted)
                if self._rotate_rejection_segments:
                    aggregate['rejection_segment'] = segment
            size = len(encode(aggregate))
            group_bytes = self._group_bytes - self._group_sizes.get(identity, 0) + size
            if group_bytes > self._max_bytes:
                self.rejected += 1
                return False
            stable_identity = (identity, segment) if 'rejection_segment' in aggregate else identity
            stable = 'exception:' + sha256(encode((self._aggregation_epoch, stable_identity))).hexdigest()
            accepted = super().offer(stable, dict(day=value['day'], code=value['code'],
                symbol=value['symbol'], aggregate=aggregate))
            if accepted:
                if rotated:
                    old_size, old_count = self._reference_sizes.pop(identity, (0, 0))
                    self._reference_bytes -= old_size
                    self._reference_count -= old_count
                    self._segments_sealed += 1
                if 'rejection_segment' in aggregate:
                    self._segments[identity] = segment
                self._groups[identity] = aggregate
                self._group_sizes[identity], self._group_bytes = size, group_bytes
                if reference_size:
                    previous_size, count = self._reference_sizes.get(identity, (0, 0))
                    self._reference_sizes[identity] = previous_size + reference_size, count + 1
                    self._reference_bytes += reference_size
                    self._reference_count += 1
                    self._refs_accepted += 1
                if reference_omitted:
                    # Occurrence counts/first/last still persist, but the
                    # producer must fail evidence readiness for lost locators.
                    self._reference_omitted += 1
                    self.rejected += 1
            else:
                self.rejected += 1
            return accepted and not reference_omitted

    def metrics(self,*,blocking=True):
        if not self._aggregate_lock.acquire(blocking=blocking):
            return dict(snapshot_contended=True,metrics_consistent=False)
        try:
            if not self._condition.acquire(blocking=blocking):
                return dict(snapshot_contended=True,metrics_consistent=False)
            try:return dict(snapshot_contended=False,metrics_consistent=True,
                pending_keys=len(self._items), pending_bytes=self._bytes,
                group_cache_bytes=self._group_bytes, rejected_total=self.rejected,
                operation_failures=self.failures,
                **(dict(rejection_refs_retained=self._reference_count,
                        rejection_reference_bytes=self._reference_bytes,
                        rejection_refs_omitted_total=self._reference_omitted)
                   if self._retain_rejection_refs else {}),
                **(dict(rejection_segments_sealed_total=self._segments_sealed,
                        rejection_refs_accepted_total=self._refs_accepted)
                   if self._rotate_rejection_segments else {}))
            finally:self._condition.release()
        finally:self._aggregate_lock.release()
