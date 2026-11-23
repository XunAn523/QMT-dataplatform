from realtime.streaming import StreamKind, SubscriptionRequest
from realtime.streaming.hub import RealtimeHub
from realtime.streaming.l2_fit import L2Fitter, _BookState


def test_top_depth_matches_full_sort_and_preserves_partial_evidence():
    fitter = L2Fitter(max_depth=10)
    state = _BookState(source_id='qmt', source_session_id='fixture', symbol='688008.SH',
                       exchange='SH', generation=1, field_schema_revision='fixture')
    state.bids = {float(i): float(i + 1) for i in range(1, 301)}
    state.asks = {float(i): float(i + 1) for i in range(301, 601)}
    state.quality_state = 'PARTIAL'
    state.quality_reasons.add('unmatched_cancel_reference')
    result = fitter._snapshot(state)
    assert [(x['price'], x['quantity']) for x in result['bids']] == sorted(state.bids.items(), reverse=True)[:10]
    assert [(x['price'], x['quantity']) for x in result['asks']] == sorted(state.asks.items())[:10]
    assert result['quality'] == 'PARTIAL'
    assert 'unmatched_cancel_reference' in result['quality_reasons']


def test_burst_slow_subscriber_does_not_drop_fast_subscriber_final():
    hub = RealtimeHub(subscription_capacity=8)
    request = SubscriptionRequest('qmt', StreamKind.BARS, ('688008.SH',), periods=('1m',))
    slow, fast = hub.subscribe(request), hub.subscribe(request)
    # Local fixture only: never run this producer against a production socket.
    for i in range(1222):
        event = 'bar.final' if i == 1221 else 'bar.update'
        hub.publish(source_id='qmt', stream=StreamKind.BARS, event_type=event,
                    payload={'symbol': '688008.SH', 'period': '1m', 'revision': i}, published_at_utc_ns=i+1)
        received = fast.try_next_message()
        assert received['event_type'] == event and received['payload']['revision'] == i
    stats = hub.snapshot()
    assert slow.needs_resync and not fast.needs_resync
    assert stats['consumer_queue_peak'] == 8
    assert stats['consumer_queue_published_active_total'] == 1230
    assert stats['consumer_queue_consumed_active_total'] == 1222
    assert stats['consumer_queue_overflow_active_total'] == 1
    assert stats['consumer_resync_total'] == 1
    assert slow.try_next_message()['payload']['reason'] == 'consumer_queue_full'
    hub.unsubscribe(slow.subscription_id)
    hub.unsubscribe(fast.subscription_id)
    closed_stats = hub.snapshot()
    assert closed_stats['consumer_queue_peak'] == 8
    assert closed_stats['consumer_queue_depth'] == 0
    assert closed_stats['consumer_queue_capacity'] == 0


def test_bounded_bar_mailbox_absorbs_observed_auction_burst():
    hub = RealtimeHub(subscription_capacity=4096)
    request = SubscriptionRequest('qmt', StreamKind.BARS, ('601318.SH',),
                                  periods=('1m', '5m', '15m', '30m', '60m'))
    subscriber = hub.subscribe(request)

    # Production evidence on 2026-10-15 proved a lower bound above 2,008
    # messages in one auction burst. Keep a deterministic margin without
    # making the queue unbounded or changing bar event semantics.
    for i in range(2500):
        hub.publish(source_id='qmt', stream=StreamKind.BARS,
                    event_type='bar.update',
                    payload={'symbol': '601318.SH',
                             'period': request.periods[i % len(request.periods)],
                             'revision': 1},
                    published_at_utc_ns=i + 1)

    assert not subscriber.needs_resync
    assert hub.snapshot()['consumer_queue_peak'] == 2500
    assert sum(subscriber.try_next_message() is not None for _ in range(2500)) == 2500
