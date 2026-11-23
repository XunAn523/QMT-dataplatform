import base64
import gzip
import hashlib
import json
from dataclasses import replace
from types import SimpleNamespace
from time import monotonic
import pytest
from scripts.verify.replay_l2_hotpath_capture import load_capture,arrival_envelope,queue_model,replay
from realtime.streaming.l2_fit import L2Fitter
from realtime.tests.runtime.test_live_stages import fact


def test_arrival_peaks_are_sliding_not_fixed_bucket_and_batch_visible():
    facts=[(replace(fact(),metadata={"received_at_mono_ns":v,"native_callback_seq":7,"native_batch_record_count":8}),{})
           for v in (99999,100001,150000)]
    result=arrival_envelope(facts)
    assert result["sliding_window_peak_counts"]["100000"] == 3
    assert result["observed_callback_max"] == 3
    assert result["declared_batch_record_max"] == 8
    assert "UNVERIFIED" in result["callback_completeness"]
    model=queue_model(facts,[100000]*3,1)
    assert model["maximum_wait_ns"]>0
    assert "modeled" in model["scope"]


def test_missing_or_regressing_clock_not_zero_queue():
    facts=[(replace(fact(),metadata={}),{})]
    assert arrival_envelope(facts)["source_clock_monotonic"] is False
    assert queue_model(facts,[1],1)["verdict"] == "UNVERIFIED"


def test_capture_sha_and_uncompressed_budget(tmp_path):
    p=tmp_path/"sealed.gz"
    with gzip.open(p,"wb") as handle: handle.write(b'{}\n'*5)
    with pytest.raises(ValueError,match="sha256"): load_capture(p,"0"*64)
    sha=hashlib.sha256(p.read_bytes()).hexdigest()
    with pytest.raises(ValueError,match="decode_budget"): load_capture(p,sha,max_bytes=2)
    with pytest.raises(ValueError,match="no_l2"): load_capture(p,sha)


def test_deadline_is_not_ignored():
    with pytest.raises(TimeoutError): replay(L2Fitter,[(fact(),{})],0)
