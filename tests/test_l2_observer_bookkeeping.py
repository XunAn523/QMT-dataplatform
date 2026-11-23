from pathlib import Path
import time
import pytest

from scripts.verify.benchmark_l2_observer_bookkeeping import benchmark


@pytest.mark.skipif(time.get_clock_info('monotonic').implementation !=
                    time.get_clock_info('perf_counter').implementation,
                    reason='Production attribution requires compatible clocks; executed on Linux')
def test_small_local_comparison_keeps_complete_counters_and_trace_body():
    root = Path(__file__).resolve().parents[1]
    report = benchmark(root, root, samples=70, warmup=0, rounds=1)
    assert report['equivalent_counters_and_trace_body']
    assert len(report['cases']) == 6
    assert all(row['wall']['samples'] == 70 for row in report['cases'])
    assert report['deployment_allowed'] is False
    assert report['public_hotpath'] == 'UNVERIFIED'


@pytest.mark.parametrize('kwargs', [dict(samples=0), dict(samples=10001), dict(rounds=6),
                                    dict(warmup=-1), dict(max_seconds=601)])
def test_invalid_budgets_reject_before_loading_or_running(kwargs):
    with pytest.raises(ValueError, match='bookkeeping_budget'):
        benchmark(Path('absent'), Path('absent'), **kwargs)
