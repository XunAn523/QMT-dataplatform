from types import SimpleNamespace

import pytest

from scripts.verify.analyze_book_workload import describe_workload


def facts(stamps=(1, 100001, 100002, 200001)):
    return [(SimpleNamespace(symbol="600900.SH", source_id="qmt", source_session_id="test",
                             source_generation=1, source_sequence=index + 1,
                             feed_kind=SimpleNamespace(value=("l2_quote", "l2_order", "l2_transaction")[index % 3]),
                             raw_payload=b"{}", metadata={"received_at_mono_ns":stamp,
                                 "native_callback_seq":index // 2, "native_batch_record_count":2}),
             dict(line=index + 1)) for index, stamp in enumerate(stamps)]


def test_half_open_sliding_window_and_missing_resource_evidence():
    report = describe_workload(facts())
    assert report["observed"]["events_100us"] == 2
    assert report["observed"]["events_1ms"] == 4
    assert report["observed"]["callback_records_observed"] == 2
    assert "rss_peak_bytes" in report["unmeasured_metrics"]
    assert "rss_peak_bytes" not in report["observed"]
    assert report["input_completeness"] == "UNVERIFIED"
    assert report["market_capacity_verdict"] == "UNVERIFIED"
    assert report["runtime_activation_allowed"] is False


@pytest.mark.parametrize("stamps", [(), (2, 1), (0, 1), (True, 2), (1, 300000000002)])
def test_invalid_or_more_than_five_minute_window(stamps):
    with pytest.raises(ValueError):
        describe_workload(facts(stamps))


def test_mixed_generation_and_sequence_reversal():
    rows = facts()
    rows[1][0].source_generation = 2
    with pytest.raises(ValueError, match="source_identity"):
        describe_workload(rows)
    rows = facts()
    rows[2][0].source_sequence = 1
    with pytest.raises(ValueError, match="source_sequence"):
        describe_workload(rows)


def test_callback_metadata_missing_is_not_filled():
    rows = facts()
    rows[0][0].metadata.pop("native_callback_seq")
    report = describe_workload(rows)
    assert report["observed"]["callback_records_observed"] is None
    assert "callback_records" in report["unmeasured_metrics"]
