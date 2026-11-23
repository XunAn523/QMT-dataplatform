import hashlib
import json
from pathlib import Path

import pytest

from deploy.realtime.linux import replace_subscriptions_20261012 as previous_tool
from deploy.realtime.linux import subscription_watchlist_20261019 as watchlist
from realtime.poller_owner.replay_callback_adapter import validate_subscription_parity_manifest


def previous_manifest():
    fixture = Path(__file__).parents[1] / "fixtures/replay/sealed/subscription_parity_manifest.json"
    return json.loads(previous_tool.make_manifest(json.loads(fixture.read_text())))


def test_final_table_l1_twenty_l2_fifteen():
    document = json.loads(watchlist.make_manifest(previous_manifest(), approved_at_utc="2026-10-19T08:00:00Z"))
    lanes = {item["lane"]: item for item in document["subscriptions"]}
    assert watchlist.REQUESTED_L2 == (
        '600900.SH', '603601.SH', '688126.SH', '688449.SH',
        '688981.SH', '600519.SH', '600938.SH', '600941.SH', '601088.SH',
        '300342.SZ', '000333.SZ', '000538.SZ', '000651.SZ', '000858.SZ',
        '002032.SZ',
    )
    assert len(set(watchlist.REQUESTED_L2)) == 15
    assert '601318.SH' in watchlist.TARGET_L1
    assert '601318.SH' not in watchlist.REQUESTED_L2
    assert tuple(lanes["l1tick"]["symbols"]) == watchlist.TARGET_L1
    assert len(watchlist.TARGET_L1) == 20
    for lane in ("l2quote", "l2order", "l2transaction"):
        assert tuple(lanes[lane]["symbols"]) == watchlist.REQUESTED_L2
    assert sum(len(item["symbols"]) for item in lanes.values()) == 65
    assert watchlist.TARGET_LOGICAL_SUBSCRIPTIONS == 65
    assert 1 + sum(len(lanes[lane]["symbols"]) for lane in ("l2quote", "l2order", "l2transaction")) == 46
    assert watchlist.TARGET_SDK_HANDLES == 46
    assert validate_subscription_parity_manifest(document) == []


def test_lane_contracts_unchanged():
    old = previous_manifest()
    new = json.loads(watchlist.make_manifest(old, approved_at_utc="2026-10-19T08:00:00Z"))
    for old_item, new_item in zip(old["subscriptions"], new["subscriptions"]):
        for key in ("lane", "period", "options", "subscription_id"):
            assert new_item[key] == old_item[key]


def test_scope_drift_rejected():
    old = previous_manifest()
    old["subscriptions"][0]["symbols"].append("000001.SZ")
    with pytest.raises(ValueError):
        watchlist.make_manifest(old, approved_at_utc="2026-10-19T08:00:00Z")


def test_hash_bound_files_replaced_exactly(monkeypatch):
    old = previous_manifest()
    raw = (json.dumps(old) + "\n").encode()
    old_hash = hashlib.sha256(raw).hexdigest()
    monkeypatch.setattr(watchlist, "OLD_MANIFEST_SHA256", old_hash)
    saved = {"qmt-subscriptions.json": raw}
    saved.update({name: ("prefix " + old_hash + " suffix\n").encode() for name in watchlist.HASH_BOUND_FILES})
    updated, new_hash = watchlist.prepare_config(saved, approved_at_utc="2026-10-19T08:00:00Z")
    assert hashlib.sha256(updated["qmt-subscriptions.json"]).hexdigest() == new_hash
    for name in watchlist.HASH_BOUND_FILES:
        assert updated[name] == saved[name].replace(old_hash.encode(), new_hash.encode())


def test_duplicate_or_missing_hash_rejected(monkeypatch):
    old = previous_manifest()
    raw = (json.dumps(old) + "\n").encode()
    old_hash = hashlib.sha256(raw).hexdigest()
    monkeypatch.setattr(watchlist, "OLD_MANIFEST_SHA256", old_hash)
    saved = {"qmt-subscriptions.json": raw}
    saved.update({name: old_hash.encode() for name in watchlist.HASH_BOUND_FILES})
    saved["qmt.env"] += old_hash.encode()
    with pytest.raises(ValueError):
        watchlist.prepare_config(saved, approved_at_utc="2026-10-19T08:00:00Z")
