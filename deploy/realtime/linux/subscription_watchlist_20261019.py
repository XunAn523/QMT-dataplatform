"""Approved 2026-10-19 QMT watchlist transform; no SDK or service calls.

The production source must be stopped under the deployment lock before the
resulting manifest and its four hash-bound configuration files are installed.
"""

from copy import deepcopy
import hashlib
import json

from realtime.poller_owner.replay_callback_adapter import (
    subscription_config_hash,
    validate_subscription_parity_manifest,
)


OLD_MANIFEST_SHA256 = "24a3c433d613d5c7cdb397f1ee232f1e3f84e88b99faa7f56d31df7751ce852a"
OLD_L1 = (
    "601318.SH", "600900.SH", "920189.BJ", "603601.SH", "300342.SZ",
    "920029.BJ", "920181.BJ", "920161.BJ", "688126.SH", "688449.SH",
    "688981.SH",
)
OLD_L2 = tuple(symbol for symbol in OLD_L1 if not symbol.endswith(".BJ"))
TARGET_L1 = (
    "601318.SH", "600900.SH", "603601.SH", "688126.SH", "688449.SH",
    "688981.SH", "600519.SH", "600938.SH", "600941.SH", "601088.SH",
    "300342.SZ", "000333.SZ", "000538.SZ", "000651.SZ", "000858.SZ",
    "002032.SZ", "920189.BJ", "920029.BJ", "920181.BJ", "920161.BJ",
)
REQUESTED_L2 = TARGET_L1[1:16]
TARGET_LOGICAL_SUBSCRIPTIONS = len(TARGET_L1) + 3 * len(REQUESTED_L2)
TARGET_SDK_HANDLES = 1 + 3 * len(REQUESTED_L2)
HASH_BOUND_FILES = (
    "qmt.env", "legacy-source-approved", "qmt-production-enabled",
    "qmt-production-enabled-native",
)


def _digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def make_manifest(previous: dict, *, approved_at_utc: str) -> bytes:
    """Preserve the four lane contracts while replacing only their symbol scope."""
    if validate_subscription_parity_manifest(previous):
        raise ValueError("invalid previous subscription manifest")
    lanes = {item["lane"]: tuple(item["symbols"]) for item in previous["subscriptions"]}
    if lanes.get("l1tick") != OLD_L1 or any(
        lanes.get(lane) != OLD_L2 for lane in ("l2quote", "l2order", "l2transaction")
    ):
        raise ValueError("production subscription scope differs from verified baseline")
    document = deepcopy(previous)
    document.update(
        manifest_id="qmt-linux-watchlist-20261019-v3",
        approval_reference="conversation-20261019-final-l1-20-l2-15-table",
        approved_at_utc=approved_at_utc,
    )
    for item in document["subscriptions"]:
        symbols = TARGET_L1 if item["lane"] == "l1tick" else REQUESTED_L2
        item["symbols"] = list(symbols)
        item["markets"] = sorted({symbol.rsplit(".", 1)[1] for symbol in symbols})
    document["source_config_export_sha256"] = _digest(json.dumps(
        {"l1": TARGET_L1, "l2": REQUESTED_L2},
        sort_keys=True, separators=(",", ":"),
    ).encode())
    document["subscription_config_hash"] = subscription_config_hash(document)
    if validate_subscription_parity_manifest(document):
        raise ValueError("new subscription manifest violates the frozen contract")
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()


def prepare_config(saved: dict[str, bytes], *, approved_at_utc: str) -> tuple[dict[str, bytes], str]:
    expected = {"qmt-subscriptions.json", *HASH_BOUND_FILES}
    if set(saved) != expected or _digest(saved["qmt-subscriptions.json"]) != OLD_MANIFEST_SHA256:
        raise ValueError("production configuration differs from verified baseline")
    previous = json.loads(saved["qmt-subscriptions.json"])
    manifest = make_manifest(previous, approved_at_utc=approved_at_utc)
    new_hash = _digest(manifest)
    updated = {"qmt-subscriptions.json": manifest}
    for name in HASH_BOUND_FILES:
        if saved[name].count(OLD_MANIFEST_SHA256.encode()) != 1:
            raise ValueError(f"missing or duplicate old manifest hash in {name}")
        updated[name] = saved[name].replace(
            OLD_MANIFEST_SHA256.encode(), new_hash.encode()
        )
    return updated, new_hash
