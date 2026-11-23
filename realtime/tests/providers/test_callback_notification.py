from types import SimpleNamespace
from threading import Thread,Event
import queue

import pytest
from realtime.providers.qmt.split_callback_queue import SplitCallbackQueue
from realtime.streaming.contracts import FeedKind


def test_empty_waiter_wakes_and_preserves_the_exact_callback_object():
    lane=SplitCallbackQueue(l1_capacity=2,l2_capacity=2,native=False,max_gap_keys=4)
    started=Event();seen=[]
    def consume():
        started.set();seen.append(lane.get(timeout=2));lane.task_done()
    thread=Thread(target=consume);thread.start();assert started.wait(1)
    item=SimpleNamespace(target=SimpleNamespace(feed=FeedKind.L2_QUOTE,symbol='600900.SH'),feed_sequence=1)
    lane.put_nowait(item);thread.join(1)
    assert not thread.is_alive() and seen==[item] and seen[0] is item
    lane.close()
    with pytest.raises(queue.Empty):lane.get(timeout=10)


def test_interleaved_l1_l2_order_is_unchanged_without_polling(monkeypatch):
    import realtime.providers.qmt.split_callback_queue as module
    monkeypatch.setattr(module.time,'sleep',lambda *_:(_ for _ in ()).throw(AssertionError('polling sleep')))
    lane=SplitCallbackQueue(l1_capacity=2,l2_capacity=2,native=False,max_gap_keys=4)
    items=[SimpleNamespace(target=SimpleNamespace(feed=feed,symbol='600900.SH'),feed_sequence=n+1)
        for n,feed in enumerate((FeedKind.L2_QUOTE,FeedKind.L1_TICK))]
    for item in items:lane.put_nowait(item)
    seen=[]
    for _ in items:seen.append(lane.get(timeout=.1));lane.task_done()
    assert seen==[items[1],items[0]]
    lane.close()
