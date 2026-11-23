import json

import pytest

from scripts.verify.analyze_l2_focus import analyze


def test_offline_focus_includes_denominator_and_labels_biased_sample(tmp_path):
    path = tmp_path / "focus.jsonl"
    events = []
    for seq, quality in enumerate(("PARTIAL", "COMPLETE", "PARTIAL"), 1):
        events.append(dict(recv_at=f"2026-10-08T05:15:0{seq}+00:00",
            event_type="l2.book", payload=dict(source_id="qmt", symbol="688008.SH",
            source_generation=169, source_sequence=seq, received_at_utc_ns=seq,
            quality=quality, quality_reasons=[] if quality == "COMPLETE" else ["missing_ref"],
            bids=[dict(price=10, quantity=1)], asks=[dict(price=11, quantity=1)])))
    path.write_text("\n".join(json.dumps(x) for x in events), encoding="utf-8")
    report = analyze(path, sampling="full-window")
    assert report["counts"] == {"PARTIAL": 2, "COMPLETE": 1}
    assert report["book_frames"] == 3
    assert report["observed_complete_frame_ratio"] == 1/3
    assert report["partial_segments"][-1]["right_censored"]
    assert report["evidence_complete"]
    assert not analyze(path, sampling="selected-sample")["population_ratio_verified"]
    with pytest.raises(ValueError):
        analyze(path, sampling="full-window", max_lines=2)
    with pytest.raises(ValueError):
        analyze(path, sampling="full-window", max_bytes=10)
