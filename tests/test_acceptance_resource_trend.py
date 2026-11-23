import os
import pytest


def test_current_resident_memory_is_not_peak_or_virtual_memory():
    from scripts.verify.acceptance_resources import resident_bytes
    value=resident_bytes()
    assert type(value) is int and value>1024*1024
    assert resident_bytes(os.getpid())>1024*1024


def test_flat_and_bounded_noisy_resources_pass_but_missing_cycles_fail():
    from scripts.verify.acceptance_resources import resource_trend
    rows=[dict(cycle=i,rss_bytes=40*1024**2+(i%3)*32768,pending_items=0,pending_bytes=0,
        live_children=0,retained_operations=0,gc_uncollectable=0) for i in range(20)]
    result=resource_trend(rows)
    assert result['pass'] and result['observed_cycles']==20 and result['evaluated_cycles']==15
    with pytest.raises(ValueError):resource_trend(rows[:-1])


@pytest.mark.parametrize('kind',['rss_growth','rss_slope','pending_items','pending_bytes','live_children','retained_operations','gc_uncollectable'])
def test_resource_assertion_rejects_growth_and_unreleased_state(kind):
    from scripts.verify.acceptance_resources import resource_trend
    rows=[dict(cycle=i,rss_bytes=40*1024**2,pending_items=0,pending_bytes=0,
        live_children=0,retained_operations=0,gc_uncollectable=0) for i in range(20)]
    if kind=='rss_growth':
        for row in rows:row['rss_bytes']+=row['cycle']*1024**2
    elif kind=='rss_slope':
        # Below the 8MiB absolute allowance but steadily rising each cycle.
        for row in rows:row['rss_bytes']+=row['cycle']*300*1024
    else:rows[10][kind]=1
    result=resource_trend(rows)
    assert not result['pass'] and kind in result['failures']
