from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from historical.hikyuu.ingest.daily_market_coordination import ParallelWriterScope
from historical.hikyuu.ingest.daily_parallel_receiver import bounded_results, receive_parallel


class ParallelTests(unittest.TestCase):
    def test_stopping_drains_write_without_progress_log_flood(self):
        stop=threading.Event()
        @contextmanager
        def global_lock(*args): yield
        class DB:
            def __init__(self,auth): pass
        def run(db,plan,calendar,folder,digest,*args):
            stop.set()
            time.sleep(0.85)
            return dict(status='SYMBOL_VERIFIED',code='600519.SH',delivery_replay=False)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve()
            queue=[dict(code='600519.SH',folder=root/'sample',bundle_sha256='a'*64)]
            args=SimpleNamespace(workers=2,phase='remaining',mode='execute',poll_seconds=1,plan_sha256='plan')
            output=io.StringIO()
            with patch('historical.hikyuu.ingest.daily_market_coordination.writer_lock',global_lock), redirect_stdout(output):
                receive_parallel(db_class=DB,auth={},plan={},calendar={},incoming=root,
                    acknowledgements=root,control=root,minute_lock=root/'minute',args=args,
                    stopped=stop.is_set,pending=lambda _,__,seen:[x for x in queue if x['folder'].name not in seen],
                    select_batch=lambda q,*_:q,run=run,notice=lambda result,*_:result,
                    activity=lambda _: {},atomic_notice=lambda *args:None)
        events=[json.loads(line) for line in output.getvalue().splitlines()]
        progress=[x for x in events if x.get('event')=='DAILY_RECEIVER_PROGRESS']
        self.assertLessEqual(len(progress),2)
        self.assertEqual((progress[-1]['active'],progress[-1]['completed']),(0,1))
        self.assertEqual(sum(x.get('event')=='DAILY_SYMBOL_RESULT' for x in events),1)

    def test_failed_preparation_never_calls_publisher_or_ack(self):
        stop=threading.Event()
        @contextmanager
        def global_lock(*args): yield
        class DB:
            def __init__(self,auth): pass
        def prepare(item):
            stop.set()
            raise ValueError('Invalid packed source')
        def forbidden(*args): self.fail('Invalid source reached publisher or ACK')
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve()
            queue=[dict(code='000001.SH',folder=root/'sample',bundle_sha256='a'*64)]
            args=SimpleNamespace(workers=2,phase='remaining',mode='execute',poll_seconds=1,plan_sha256='plan')
            with patch('historical.hikyuu.ingest.daily_market_coordination.writer_lock',global_lock):
                receive_parallel(db_class=DB,auth={},plan={},calendar={},incoming=root,
                    acknowledgements=root,control=root,minute_lock=root/'minute',args=args,
                    stopped=stop.is_set,pending=lambda *a:queue,select_batch=lambda q,*_:q,
                    run=forbidden,notice=forbidden,activity=forbidden,atomic_notice=forbidden,prepare=prepare)

    def test_rolling_refill_passes_batch_boundary_while_first_job_still_running(self):
        stop=threading.Event()
        beyond_batch=threading.Event()
        acks=[]
        deadline=time.monotonic()+6
        @contextmanager
        def global_lock(*args): yield
        class DB:
            def __init__(self,auth): pass
        def run(db,plan,calendar,folder,digest,*args):
            if digest=='0':
                if not beyond_batch.wait(4): raise AssertionError('Batch barrier still exists')
            return dict(status='SYMBOL_VERIFIED',code=digest,delivery_replay=False)
        def acknowledge(root,digest,result):
            acks.append(digest)
            # Release the slow worker only after the coordinator publishes ACK 33.
            # Worker completion alone does not order iteration over done futures.
            if digest=='33': beyond_batch.set()
            if len(acks)==40: stop.set()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve()
            queue=[dict(code=str(i),folder=root/str(i),bundle_sha256=str(i)) for i in range(40)]
            args=SimpleNamespace(workers=2,phase='remaining',mode='execute',poll_seconds=1,plan_sha256='plan')
            def discover(incoming,plan,seen):
                return [item for item in queue if item['folder'].name not in seen]
            with patch('historical.hikyuu.ingest.daily_market_coordination.writer_lock',global_lock):
                receive_parallel(db_class=DB,auth={},plan={},calendar={},incoming=root,
                    acknowledgements=root,control=root,minute_lock=root/'minute',args=args,
                    stopped=lambda:stop.is_set() or time.monotonic()>deadline,pending=discover,select_batch=lambda q,*_:q[:32],
                    run=run,notice=lambda result,*_:result,activity=lambda _: {},atomic_notice=acknowledge)
        self.assertTrue(beyond_batch.is_set())
        self.assertEqual(len(set(acks)),40)
        self.assertLess(acks.index('33'),acks.index('0'))

    def test_same_symbol_bundles_are_serialized_and_tick_runs_during_slow_job(self):
        stop=threading.Event()
        ticked=threading.Event()
        inside=threading.Event()
        acks=[]
        deadline=time.monotonic()+6
        @contextmanager
        def global_lock(*args): yield
        class DB:
            def __init__(self,auth): pass
        def run(db,plan,calendar,folder,digest,*args):
            if inside.is_set(): raise AssertionError('Same symbol raced')
            inside.set()
            try:
                if digest=='a' and not ticked.wait(2): raise AssertionError('No coordinator tick')
                return dict(status='SYMBOL_VERIFIED',code='same',delivery_replay=False)
            finally: inside.clear()
        def tick():
            if inside.is_set(): ticked.set()
        def ack(root,digest,result):
            acks.append(digest)
            if len(acks)==2: stop.set()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve()
            queue=[dict(code='same',folder=root/x,bundle_sha256=x) for x in ('a','b')]
            args=SimpleNamespace(workers=2,phase='remaining',mode='execute',poll_seconds=1,plan_sha256='plan')
            with patch('historical.hikyuu.ingest.daily_market_coordination.writer_lock',global_lock):
                receive_parallel(db_class=DB,auth={},plan={},calendar={},incoming=root,
                    acknowledgements=root,control=root,minute_lock=root/'minute',args=args,
                    stopped=lambda:stop.is_set() or time.monotonic()>deadline,pending=lambda _,__,seen:[q for q in queue if q['folder'].name not in seen],
                    select_batch=lambda q,*_:q,run=run,notice=lambda r,*_:r,activity=lambda _: {},
                    atomic_notice=ack,tick=tick)
        self.assertEqual(acks,['a','b'])

    def test_receiver_independent_clients_acknowledges_and_drains(self):
        stop = threading.Event()
        barrier = threading.Barrier(2)
        clients, acks = [], []
        @contextmanager
        def global_lock(*args): yield
        class DB:
            def __init__(self, auth): clients.append(self)
        def run(db, plan, calendar, folder, digest, mode, control, minute_lock):
            barrier.wait(timeout=5)
            with db.parallel_writer_scope.table_lock('week_k', control/'daily-writer.lock', minute_lock):
                return dict(status='SYMBOL_VERIFIED', code=folder.name, delivery_replay=False)
        def acknowledge(root, digest, result):
            acks.append(digest)
            stop.set()  # second already running must still be acknowledged
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            queue = [dict(code=str(i), folder=root/str(i), bundle_sha256=str(i)) for i in range(4)]
            args = SimpleNamespace(workers=2, phase='remaining', mode='execute', poll_seconds=1, plan_sha256='plan')
            with patch('historical.hikyuu.ingest.daily_market_coordination.writer_lock', global_lock):
                receive_parallel(db_class=DB, auth={}, plan={}, calendar={}, incoming=root,
                    acknowledgements=root, control=root, minute_lock=root/'minute', args=args,
                    stopped=stop.is_set, pending=lambda *a: queue, select_batch=lambda *a: queue,
                    run=run, notice=lambda result,*a: result, activity=lambda result: {},
                    atomic_notice=acknowledge)
        self.assertEqual(sorted(acks), ['0','1'])
        self.assertEqual(len(clients), 2)
        self.assertIsNot(clients[0].transport.__self__, clients[1].transport.__self__)

    def test_stop_drains_started_work_without_starting_next_item(self):
        stop = threading.Event()
        barrier = threading.Barrier(3)
        calls = []
        def work(item):
            calls.append(item)
            barrier.wait(timeout=5)
            return item
        with ThreadPoolExecutor(max_workers=2) as executor:
            rows = []
            def consume():
                rows.extend(bounded_results(executor, range(10), work, 2, stop.is_set))
            thread = threading.Thread(target=consume)
            thread.start()
            while len(calls) < 2: time.sleep(.001)
            stop.set()
            barrier.wait(timeout=5)
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
        self.assertEqual(sorted(calls), [0, 1])
        self.assertEqual(sorted(rows), [(0, 0), (1, 1)])

    def test_table_serialization_and_cross_table_overlap(self):
        global_held = []
        @contextmanager
        def global_lock(*args):
            global_held.append(True)
            try: yield
            finally: global_held.pop()
        scope = ParallelWriterScope('daily', 'minute')
        barrier = threading.Barrier(2)
        def distinct(table):
            with scope.table_lock(table, 'daily', 'minute'):
                self.assertTrue(global_held)
                barrier.wait(timeout=5)
        with patch('historical.hikyuu.ingest.daily_market_coordination.writer_lock', global_lock):
            with scope.hold(), ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(distinct, table) for table in ('week_k','month_k')]
                for future in futures: future.result(timeout=5)
                entered = threading.Event()
                def same():
                    with scope.table_lock('week_k', 'daily', 'minute'): entered.set()
                with scope.table_lock('week_k', 'daily', 'minute'):
                    future = executor.submit(same)
                    self.assertFalse(entered.wait(.05))
                future.result(timeout=5)
                self.assertTrue(entered.is_set())
        with self.assertRaises(ValueError):
            with scope.table_lock('week_k', 'daily', 'minute'): pass

    @unittest.skipUnless(os.name == 'posix', 'Linux production flock integration')
    def test_real_global_and_history_locks(self):
        import fcntl
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            daily, minute = root/'daily.lock', root/'minute.lock'
            scope = ParallelWriterScope(daily, minute)
            with scope.hold():
                with daily.open('a+b') as contender:
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with scope.table_lock('min_k', daily, minute):
                    with minute.open('a+b') as contender:
                        with self.assertRaises(BlockingIOError):
                            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with minute.open('a+b') as contender:
                    fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    fcntl.flock(contender, fcntl.LOCK_UN)
            with daily.open('a+b') as contender:
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)


if __name__ == '__main__': unittest.main()
