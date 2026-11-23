from __future__ import annotations

import hashlib
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
MANIFEST = (
    ROOT
    / "realtime"
    / "tests"
    / "fixtures"
    / "qmt_sdk_contract"
    / "contract_manifest.json"
)


def _manifest() -> dict[str, object]:
    return json.loads(MANIFEST.read_text(encoding="utf-8"))


def test_contract_freezes_real_sdk_lifecycle_and_legacy_order() -> None:
    document = _manifest()
    assert document["version"] == "qmt_sdk_contract.v1"
    market_data = document["market_data"]
    assert isinstance(market_data, dict)
    assert [item["name"] for item in market_data["calls"]] == [
        "connect",
        "run",
        "subscribe_whole_quote",
        "subscribe_quote",
        "unsubscribe_quote",
        "disconnect",
    ]
    assert market_data["run_requirement"].startswith("run() is a blocking")
    assert market_data["forbidden_subscription_calls"] == ["subscribe_quote_async"]
    legacy = document["legacy_runtime"]
    assert isinstance(legacy, dict)
    assert legacy["startup_order"].index("xtdata.run_thread_start") < legacy[
        "startup_order"
    ].index("xtdata.subscribe_quote")
    assert legacy["periods"] == [
        "tick",
        "l2quote",
        "l2order",
        "l2transaction",
    ]


def test_sealed_fixture_hashes_sizes_and_record_counts_are_reproducible() -> None:
    fixtures = _manifest()["sealed_fixtures"]
    assert isinstance(fixtures, list)
    assert {item["lane"] for item in fixtures} == {
        "l1tick",
        "l2quote",
        "l2order",
        "l2transaction",
    }
    for item in fixtures:
        path = ROOT / item["path"]
        payload = path.read_bytes().replace(b"\r\n", b"\n")
        assert len(payload) == item["size"]
        assert hashlib.sha256(payload).hexdigest() == item["sha256"]
        assert sum(bool(line) for line in payload.splitlines()) == item["records"]


def test_contract_contains_no_secret_values_or_inline_fixture_capture() -> None:
    document = _manifest()
    text = MANIFEST.read_text(encoding="utf-8").lower()
    assert "no fixture write is permitted in the sdk callback" in text
    for forbidden in document["forbidden_material"]:
        assert f'"{forbidden}":' not in text
        assert f'={forbidden}' not in text
