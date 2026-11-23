from bisect import bisect_left
from realtime.runtime.live_stages import _LatencyHistogram


def test_histogram_exact_boundaries_and_overflow_match_legacy():
    h=_LatencyHistogram()
    bounds=h._BOUNDS
    values=[0,*[x+d for x in bounds for d in (-1,0,1)],10**18]
    expected=[0]*(len(bounds)+1)
    for value in values:
        h.observe(value)
        expected[bisect_left(bounds,value)] += 1
    assert h._counts == expected
    assert h.summary()["samples_total"] == len(values)
    assert h.summary()["max_ns"] == 10**18


def test_observation_does_not_walk_python_bounds():
    class NoIteration(tuple):
        def __iter__(self): raise AssertionError("linear Python histogram search")
    h=_LatencyHistogram()
    h._BOUNDS=NoIteration(h._BOUNDS)
    h.observe(300000)
    assert sum(h._counts) == 1
