from copy import deepcopy

import pytest

from realtime.runtime.book_ledger import BookLedger


def sent(ns=999999, **changes):
    row = dict(key="event-1", connection="c1", replica="r0", epoch=1,
               route="a" * 64, boot_id="same-host", e0=100, t9=100 + ns,
               payload_sha256="b" * 64)
    row.update(changes)
    return row


def ledger():
    value = BookLedger(max_events=10, max_bytes=10000)
    value.expect("event-1", "b" * 64, ("c1",), route="a" * 64, epoch=1, boot_id="same-host")
    return value


@pytest.mark.parametrize("ns,result", [(999999,"PASS"),(1000000,"FAIL"),(1000001,"FAIL")])
def test_exact_boundary_and_closed_population(ns, result):
    value = ledger()
    value.sent(sent(ns))
    report = value.finish(generator_late=0, evidence_lost=0)
    assert report["strict_verdict"] == result
    assert report["ge_1ms"] == int(ns >= 1000000)
    assert report["integrity_verdict"] == "PASS"


@pytest.mark.parametrize("changes", [dict(boot_id="other"),dict(epoch=2),dict(route="c"*64),dict(e0=0),dict(t9=True)])
def test_invalid_identity_or_clock_cannot_pass(changes):
    value = ledger()
    value.sent(sent(**changes))
    assert value.finish()["strict_verdict"] != "PASS"


def test_missing_duplicate_conflict_and_generator_lateness():
    assert ledger().finish()["integrity_verdict"] == "FAIL"
    value = ledger(); value.sent(sent()); value.sent(sent())
    assert value.finish()["duplicates"] == 1
    value = ledger(); value.sent(sent(payload_sha256="f"*64))
    assert value.finish()["conflicts"] == 1
    value = ledger(); value.sent(sent())
    assert value.finish(generator_late=1)["strict_verdict"] == "UNVERIFIED"


def test_bounded_retention_and_no_output_disposition():
    value = BookLedger(max_events=1, max_bytes=10000)
    value.expect("e", None, (), route="a"*64, epoch=1, boot_id="host")
    with pytest.raises(ValueError, match="budget"):
        value.expect("e2", None, (), route="a"*64, epoch=1, boot_id="host")
    assert value.finish()["integrity_verdict"] == "PASS"
    assert value.finish()["strict_verdict"] == "UNVERIFIED"


def test_snapshot_and_wrong_connection_are_not_accepted():
    value = ledger()
    row = sent(connection="unsubscribed")
    original = deepcopy(row)
    value.sent(row)
    assert row == original
    assert value.finish()["unexpected"] == 1


def test_stage_sum_covers_total_and_missing_points_are_not_filled():
    from realtime.runtime.book_ledger import stage_latencies
    points=dict(E0=1,T0=10,T2=20,T3=30,T5=50,T6=60,T8=80,T9=100)
    assert sum(stage_latencies(points).values())==99
    del points["T8"]
    with pytest.raises(ValueError): stage_latencies(points)
