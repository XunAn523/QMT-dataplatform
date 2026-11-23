from dataclasses import replace
from datetime import date
import json

from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.contracts import FeedKind, L2BookEvent, PriceLevel
from realtime.streaming.l2_session_admission import L2SessionAdmission
from realtime.tests.streaming.test_l2_book import _raw
from tests.test_l2_session_admission import calendar


def test_function_only_books_equal_legacy_without_raw_projection(monkeypatch):
    day = '2026-11-02'
    def make(**options):
        messages = []
        lane = L2Lane(day=day, symbols=('600000.SH',),
            admission=L2SessionAdmission(day=date.fromisoformat(day), calendar=calendar()),
            emit=lambda stream, value: messages.append((stream, value)) or True,
            persist=lambda *args: True, incident=lambda *args: None, **options)
        return lane, messages
    with monkeypatch.context() as clock:
        clock.setattr('realtime.split_runtime.l2.time.monotonic_ns',lambda:100)
        legacy, old = make()
        clock.setattr('realtime.split_runtime.l2.time.monotonic_ns',lambda:200)
        lean, new = make(publish_raw_latest=False)
    def forbidden(*args, **kwargs):
        raise AssertionError('raw projection must not run on the Book-only lane')
    lean.raw.accept = forbidden
    for sequence in range(1, 41):
        moment = timestamp(day, 13) + sequence * 1_000_000
        fact = replace(_raw(sequence, sequence, FeedKind.L2_QUOTE,
            L2BookEvent(event_time_ns=moment, kind='quote',
                bids=(PriceLevel(10, sequence),), asks=(PriceLevel(11, 100),))),
            received_at_utc_ns=moment,
            raw_payload=json.dumps({'vendor_payload': {'time': moment // 1_000_000}}).encode())
        legacy.ingest(fact, moment)
        lean.ingest(fact, moment)
    assert len(old) == 80
    assert len(new) == 40
    old_books=[value for stream,value in old if stream=='l2_book']
    new_books=[value for _,value in new]
    assert legacy.book_epoch!=lean.book_epoch
    assert all(value['book_epoch']==legacy.book_epoch for value in old_books)
    assert all(value['book_epoch']==lean.book_epoch for value in new_books)
    # Independent owners have independent volatile identities; all business
    # fields must still be identical, including source epoch and Book sequence.
    assert [{k:v for k,v in value.items() if k!='book_epoch'} for value in old_books] == [
        {k:v for k,v in value.items() if k!='book_epoch'} for value in new_books]
    assert legacy.stats['fitted'] == lean.stats['fitted'] == 40
    assert lean.raw.latest_bytes == lean.raw.bytes == 0
    assert all(stream == 'l2_book' for stream, _ in new)
    frozen = new[0][1]['bids'][0].copy()
    assert new[0][1]['bids'][0] == frozen
