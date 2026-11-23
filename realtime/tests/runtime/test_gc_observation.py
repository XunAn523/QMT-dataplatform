from realtime.split_runtime.gc_observation import GcObservation


def test_gc_overlap_counter_includes_partial_collection_and_stays_bounded():
    now=[1];probe=GcObservation(clock=lambda:now[0])
    assert probe.snapshot()==(0,0)
    probe.callback('start',{});now[0]=11
    assert probe.snapshot()==(0,10)
    probe.callback('stop',{});now[0]=21
    assert probe.snapshot()==(1,10)
    for _ in range(10000):
        probe.callback('start',{});now[0]+=1;probe.callback('stop',{})
    assert probe.snapshot()==(10001,10010)
    assert len(probe.threads) <= 8


def test_gc_thread_generation_and_active_overlap_are_separate():
    now = [10]
    probe = GcObservation(clock=lambda: now[0], thread_id=lambda: 7)
    before = probe.thread_snapshot()
    probe.callback('start', {'generation': 2})
    now[0] = 30
    assert probe.thread_snapshot() == (0, 20, 0, 0, 0)
    assert probe.thread_snapshot(8) == (0, 0, 0, 0, 0)
    probe.callback('stop', {'generation': 2})
    assert probe.thread_snapshot() == (1, 20, 0, 0, 1)
    assert before == (0, 0, 0, 0, 0)
