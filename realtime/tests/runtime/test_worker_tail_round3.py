import pytest


def test_cached_price_levels_are_immutable_bounded_and_invalidated_on_every_mutation():
    from realtime.split_runtime.safe_l2_fitter import _CachedPriceBook
    book=_CachedPriceBook({10:100,11:200})
    a=book.top(10,reverse=True)
    assert isinstance(a,tuple) and a is book.top(10,reverse=True)
    assert a==((11,200),(10,100))
    book[11]=201
    assert book.top(10,reverse=True)==((11,201),(10,100)) and a==((11,200),(10,100))
    del book[10];assert book.top(10,reverse=False)==((11,201),)
    for n in range(1,100):book.top(n,reverse=False)
    assert len(book._top_cache)<=2
    book.clear();assert book.top(10,reverse=True)==()


def test_fit_switch_observation_reports_counts_without_claiming_a_cause():
    from realtime.split_runtime.thread_switches import ThreadSwitchObservation
    observer=ThreadSwitchObservation(reader=lambda:(3,7))
    first=observer.sample();observer.reader=lambda:(4,9)
    result=observer.delta(first,observer.sample())
    assert result['voluntary_context_switches']==1 and result['involuntary_context_switches']==2
    assert result['cause']=='UNVERIFIED'
    assert observer.delta((4,9),(3,7))['valid'] is False
