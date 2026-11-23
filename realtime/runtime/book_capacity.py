"""Pure offline capacity-policy assessment; never activates production roles.

Passing arithmetic limits is not a performance qualification. C10/C11 receipts,
ownership and deployment gates remain external prerequisites.
"""
from __future__ import annotations

import re


METRICS = (
    "events_100us", "events_1ms", "events_10ms", "events_1s",
    "l2_quote_1s", "l2_order_1s", "l2_transaction_1s",
    "max_symbol_events_1ms", "max_symbol_events_1s", "callback_records",
    "orders_per_symbol", "levels_per_side", "recent_bytes_per_symbol", "snapshot_bytes",
    "connections", "subscribed_symbol_connections", "rss_peak_bytes",
    "recovery_peak_bytes", "network_bytes_per_second",
)
IDENTITIES = ("candidate_commit", "hardware_sha256", "topology_sha256", "route_sha256", "fixture_sha256")


def integer(value, name, *, minimum=0):
    if type(value) is not int or not minimum <= value <= 2**63 - 1:
        raise ValueError("invalid_integer:" + name)
    return value


def symbols(value):
    if not isinstance(value, list) or not 1 <= len(value) <= 100000:
        raise ValueError("symbols_bounds")
    if any(not isinstance(item, str) or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", item) is None for item in value):
        raise ValueError("symbol_identity")
    if len(set(value)) != len(value):
        raise ValueError("duplicate_symbols")
    return set(value)


def identity_fields(value):
    if not isinstance(value, dict) or set(value) != set(IDENTITIES):
        raise ValueError("identity_fields")
    for key in IDENTITIES:
        size = 40 if key == "candidate_commit" else 64
        if not isinstance(value[key], str) or re.fullmatch(r"[a-f0-9]{" + str(size) + "}", value[key]) is None:
            raise ValueError("identity_hash:" + key)


def metrics(value, *, minimum):
    if not isinstance(value, dict) or set(value) != set(METRICS):
        raise ValueError("complete_metrics_required")
    for name, number in value.items():
        integer(number, name, minimum=minimum)


def assess_capacity(profile, demand, identity, *, now_utc_ns):
    """Reject missing, stale or excessive demand without allocating book state."""
    required = {*IDENTITIES, "schema", "issued_at_utc_ns", "valid_until_utc_ns", "symbols", "limits"}
    if not isinstance(profile, dict) or set(profile) != required or profile["schema"] != "book-capacity-profile.v1":
        raise ValueError("profile_fields")
    identity_fields({name: profile[name] for name in IDENTITIES})
    identity_fields(identity)
    issued = integer(profile["issued_at_utc_ns"], "issued_at", minimum=1)
    expires = integer(profile["valid_until_utc_ns"], "valid_until", minimum=1)
    now = integer(now_utc_ns, "now", minimum=1)
    if expires <= issued:
        raise ValueError("profile_validity")
    approved = symbols(profile["symbols"])
    metrics(profile["limits"], minimum=1)
    if not isinstance(demand, dict) or set(demand) != {"symbols", "metrics", "input_complete", "evidence_kind"}:
        raise ValueError("demand_fields")
    requested = symbols(demand["symbols"])
    metrics(demand["metrics"], minimum=0)
    if type(demand["input_complete"]) is not bool or demand["evidence_kind"] not in ("measured", "synthetic"):
        raise ValueError("demand_evidence")
    reasons = []
    if not issued <= now < expires:
        reasons.append("profile_not_current")
    reasons.extend("identity:" + key for key in IDENTITIES if identity[key] != profile[key])
    if not requested <= approved:
        reasons.append("unknown_symbols")
    if not demand["input_complete"]:
        reasons.append("incomplete_input")
    reasons.extend("limit:" + name for name in METRICS if demand["metrics"][name] > profile["limits"][name])
    return dict(schema="book-capacity-assessment.v1", within_profile=not reasons, reasons=reasons,
                runtime_activation_allowed=False, market_capacity_verdict="UNVERIFIED",
                capacity_qualification="REQUIRES_INDEPENDENT_C10_C11_RECEIPTS",
                evidence_kind=demand["evidence_kind"])
