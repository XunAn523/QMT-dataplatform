from __future__ import annotations

import pytest

from scripts.verify.consumer_realtime_acceptance import _validate_event


def test_bar_quarantine_requires_a_machine_readable_reason() -> None:
    _validate_event(
        "bars",
        {
            "event_type": "bar.quarantined",
            "payload": {"reason": "event_outside_approved_trading_session"},
        },
    )
    with pytest.raises(ValueError, match="reason is missing"):
        _validate_event("bars", {"event_type": "bar.quarantined", "payload": {}})


def test_complete_crossed_book_is_rejected_by_consumer_probe() -> None:
    event = {
        "event_type": "l2.book",
        "payload": {
            "bids": [{"price": 10.2, "quantity": 1}]
            + [{"price": 0, "quantity": 0}] * 9,
            "asks": [{"price": 10.1, "quantity": 1}]
            + [{"price": 0, "quantity": 0}] * 9,
            "quality_state": "READY",
            "quality": "COMPLETE",
        },
    }
    with pytest.raises(ValueError, match="incorrectly marked complete"):
        _validate_event("l2-book", event)
