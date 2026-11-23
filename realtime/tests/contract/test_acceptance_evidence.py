from realtime.consumer.acceptance_evidence import AcceptanceEvidence


def event(kind="l2.book", seq=1, generation=1, received=200, quality="PARTIAL"):
    return dict(event_type=kind, source_id="qmt", event_id=f"{generation}-{seq}",
                published_at_utc_ns=received, payload=dict(symbol="688008.SH",
                source_generation=generation, source_sequence=seq, book_sequence=seq,
                received_at_utc_ns=received, quality=quality, quality_reasons=["missing_ref"],
                trigger_feed="l2_order", market_phase="continuous"))


def test_controls_gaps_quarantine_and_cache_are_not_live():
    tracker = AcceptanceEvidence(started_ns=100)
    for kind in ("control.heartbeat", "raw.gap", "bar.gap", "bar.quarantined"):
        assert tracker.observe(event(kind), observed_ns=200) != "live"
    assert tracker.observe(event(received=50), observed_ns=200) == "cached"
    assert tracker.report(300)["live_count"] == 0
    assert len(tracker.report(300)["gap_evidence"]) == 2


def test_generation_changes_never_compare_sequence_across_namespaces():
    tracker = AcceptanceEvidence(started_ns=100)
    assert tracker.observe(event(seq=99), observed_ns=200) == "baseline"
    assert tracker.observe(event(seq=100), observed_ns=210) == "live"
    assert tracker.observe(event(seq=1, generation=2), observed_ns=220) == "baseline"
    assert tracker.observe(event(seq=2, generation=2), observed_ns=230) == "live"
    assert tracker.observe(event(seq=2, generation=2), observed_ns=240) == "duplicate_or_stale"
    assert tracker.report(250)["live_count"] == 2


def test_l2_denominator_partial_duration_and_open_tail_are_explicit():
    tracker = AcceptanceEvidence(started_ns=100)
    tracker.observe(event(seq=1), observed_ns=200)
    tracker.observe(event(seq=2), observed_ns=220)
    tracker.observe(event(seq=3, quality="COMPLETE"), observed_ns=250)
    tracker.observe(event(seq=4), observed_ns=270)
    report = tracker.report(300)
    quality = report["l2_quality"][0]
    assert quality["frame_count"] == 4
    assert quality["complete_count"] == 1
    assert quality["partial_count"] == 3
    assert quality["complete_frame_ratio"] == .25
    assert report["partial_segments"][0]["observed_span_ns"] == 50
    assert report["partial_segments"][1]["right_censored"]
    assert report["partial_segments"][1]["last_observed_ns"] == 270
    assert "complete_time_ratio" not in quality


def test_evidence_budget_fails_closed():
    tracker = AcceptanceEvidence(started_ns=100, max_keys=1)
    tracker.observe(event(), observed_ns=200)
    other = event(generation=2)
    assert tracker.observe(other, observed_ns=201) == "capacity_exhausted"
    assert tracker.report(300)["evidence_complete"] is False


def test_reduced_tester_envelope_uses_payload_source_without_merging_sources():
    tracker = AcceptanceEvidence(started_ns=100)
    first = event()
    del first["source_id"]
    first["payload"]["source_id"] = "qmt"
    assert tracker.observe(first, observed_ns=200) == "baseline"
    second = event(seq=2)
    second["payload"]["source_id"] = "different-source"
    assert tracker.observe(second, observed_ns=210) == "unverified_identity"
    del first["payload"]["source_id"]
    assert tracker.observe(first, observed_ns=220) == "unverified_identity"
