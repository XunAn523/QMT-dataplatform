from copy import deepcopy

import pytest

from realtime.runtime.book_capacity import METRICS, assess_capacity


def inputs():
    identity = dict(candidate_commit="a" * 40, hardware_sha256="b" * 64,
                    topology_sha256="c" * 64, route_sha256="d" * 64,
                    fixture_sha256="e" * 64)
    profile = dict(schema="book-capacity-profile.v1", **identity,
                   issued_at_utc_ns=1, valid_until_utc_ns=100,
                   symbols=["600900.SH"], limits=dict.fromkeys(METRICS, 100))
    demand = dict(symbols=["600900.SH"], metrics=dict.fromkeys(METRICS, 50),
                  input_complete=True, evidence_kind="measured")
    return profile, demand, identity


def test_bounded_policy_never_activates_runtime():
    profile, demand, identity = inputs()
    result = assess_capacity(profile, demand, identity, now_utc_ns=50)
    assert result["within_profile"]
    assert result["runtime_activation_allowed"] is False
    assert result["capacity_qualification"] == "REQUIRES_INDEPENDENT_C10_C11_RECEIPTS"
    assert demand == inputs()[1]


@pytest.mark.parametrize("metric", METRICS)
def test_each_load_dimension_checked_independently(metric):
    profile, demand, identity = inputs()
    demand["metrics"][metric] = 101
    result = assess_capacity(profile, demand, identity, now_utc_ns=50)
    assert not result["within_profile"]
    assert result["reasons"] == ["limit:" + metric]


def test_limit_equality_and_expiry_equality():
    profile, demand, identity = inputs()
    demand["metrics"] = deepcopy(profile["limits"])
    assert assess_capacity(profile, demand, identity, now_utc_ns=99)["within_profile"]
    assert not assess_capacity(profile, demand, identity, now_utc_ns=100)["within_profile"]


@pytest.mark.parametrize("field", ["candidate_commit", "hardware_sha256", "topology_sha256", "route_sha256", "fixture_sha256"])
def test_identity_binding(field):
    profile, demand, identity = inputs()
    identity[field] = "f" * len(identity[field])
    assert not assess_capacity(profile, demand, identity, now_utc_ns=50)["within_profile"]


@pytest.mark.parametrize("value", [True, -1, float("nan"), float("inf"), "50", None])
def test_invalid_metric_rejected(value):
    profile, demand, identity = inputs()
    demand["metrics"][METRICS[0]] = value
    with pytest.raises(ValueError):
        assess_capacity(profile, demand, identity, now_utc_ns=50)


def test_missing_metric_unknown_symbol_and_incomplete_input():
    profile, demand, identity = inputs()
    del demand["metrics"][METRICS[0]]
    with pytest.raises(ValueError, match="metrics"):
        assess_capacity(profile, demand, identity, now_utc_ns=50)
    profile, demand, identity = inputs()
    demand["symbols"] = ["000333.SZ"]
    demand["input_complete"] = False
    result = assess_capacity(profile, demand, identity, now_utc_ns=50)
    assert not result["within_profile"]
    assert set(result["reasons"]) == {"unknown_symbols", "incomplete_input"}


def test_synthetic_is_offline_only():
    profile, demand, identity = inputs()
    demand["evidence_kind"] = "synthetic"
    result = assess_capacity(profile, demand, identity, now_utc_ns=50)
    assert result["within_profile"]
    assert result["market_capacity_verdict"] == "UNVERIFIED"
    assert result["runtime_activation_allowed"] is False


def test_invalid_profile_and_unknown_keys():
    profile, demand, identity = inputs()
    profile["limits"][METRICS[0]] = 0
    with pytest.raises(ValueError):
        assess_capacity(profile, demand, identity, now_utc_ns=50)
    profile, demand, identity = inputs()
    profile["allow_production"] = True
    with pytest.raises(ValueError, match="profile_fields"):
        assess_capacity(profile, demand, identity, now_utc_ns=50)
