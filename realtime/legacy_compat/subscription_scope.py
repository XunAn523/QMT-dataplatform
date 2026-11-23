"""Fail-closed projection of the active QMT subscription scope.

The public API must not expose a static manifest as if it were current runtime
state.  This module therefore binds the manifest to a deployment-approved
SHA-256 and verifies the live source counters before returning symbol lists.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any


MAX_MANIFEST_BYTES = 64 * 1024
LANES = ("l1tick", "l2quote", "l2order", "l2transaction")
_L2_LANES = LANES[1:]
_SHA256 = re.compile(r"[0-9a-f]{64}")
_SYMBOL = re.compile(r"[0-9]{6}\.(?:SH|SZ|BJ)")
_METRIC_IDENTITY = '{role="qmt-source",replica="owner"}'
_METRIC_PREFIX = "data_platform_realtime_"
_REQUIRED_METRICS = frozenset(
    {
        "role_up",
        "telemetry_age_seconds",
        "active_subscription_count",
        "sdk_subscription_handle_count",
    }
)


class SubscriptionScopeError(RuntimeError):
    """The configured scope cannot be proven to be active."""


@dataclass(frozen=True)
class VerifiedSubscriptionScope:
    l1: tuple[str, ...]
    l2: tuple[str, ...]
    manifest_sha256: str

    def public_document(self) -> dict[str, list[str]]:
        return {"l1": list(self.l1), "l2": list(self.l2)}


def load_verified_subscription_scope(
    manifest_path: Path,
    expected_sha256: str,
    metrics_text: str,
    *,
    maximum_telemetry_age_seconds: float = 15.0,
) -> VerifiedSubscriptionScope:
    """Return only the L1/L2 projection after all runtime gates pass."""
    if not _SHA256.fullmatch(expected_sha256):
        raise SubscriptionScopeError("approved manifest SHA-256 is missing or invalid")

    raw = _read_regular_file(manifest_path)
    actual_sha256 = hashlib.sha256(raw).hexdigest()
    if not hmac.compare_digest(actual_sha256, expected_sha256):
        raise SubscriptionScopeError("subscription manifest SHA-256 mismatch")

    document = _load_json_without_duplicate_keys(raw)
    symbols_by_lane = _validate_manifest(document)
    expected_logical_subscriptions = sum(len(symbols_by_lane[lane]) for lane in LANES)
    expected_sdk_handles = (1 if symbols_by_lane["l1tick"] else 0) + sum(
        len(symbols_by_lane[lane]) for lane in _L2_LANES
    )
    _verify_source_metrics(
        metrics_text,
        expected_logical_subscriptions=expected_logical_subscriptions,
        expected_sdk_handles=expected_sdk_handles,
        maximum_telemetry_age_seconds=maximum_telemetry_age_seconds,
    )
    return VerifiedSubscriptionScope(
        l1=symbols_by_lane["l1tick"],
        l2=symbols_by_lane["l2quote"],
        manifest_sha256=actual_sha256,
    )


def _read_regular_file(path: Path) -> bytes:
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as error:
        raise SubscriptionScopeError("subscription manifest is unavailable") from error
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode):
            raise SubscriptionScopeError("subscription manifest is not a regular file")
        if metadata.st_size <= 0 or metadata.st_size > MAX_MANIFEST_BYTES:
            raise SubscriptionScopeError("subscription manifest size is invalid")
        raw = bytearray()
        while len(raw) <= MAX_MANIFEST_BYTES:
            chunk = os.read(descriptor, min(8192, MAX_MANIFEST_BYTES + 1 - len(raw)))
            if not chunk:
                break
            raw.extend(chunk)
        if len(raw) != metadata.st_size or len(raw) > MAX_MANIFEST_BYTES:
            raise SubscriptionScopeError("subscription manifest changed while reading")
        return bytes(raw)
    finally:
        os.close(descriptor)


def _load_json_without_duplicate_keys(raw: bytes) -> dict[str, Any]:
    def reject_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise SubscriptionScopeError("subscription manifest has duplicate keys")
            result[key] = value
        return result

    try:
        decoded = raw.decode("utf-8")
        document = json.loads(decoded, object_pairs_hook=reject_duplicates)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise SubscriptionScopeError("subscription manifest is not valid UTF-8 JSON") from error
    if not isinstance(document, dict):
        raise SubscriptionScopeError("subscription manifest root must be an object")
    return document


def _validate_manifest(document: dict[str, Any]) -> dict[str, tuple[str, ...]]:
    if document.get("contract_version") != "subscription_parity_manifest.v1":
        raise SubscriptionScopeError("unsupported subscription manifest contract")
    subscriptions = document.get("subscriptions")
    if not isinstance(subscriptions, list):
        raise SubscriptionScopeError("subscription manifest has no subscriptions")

    symbols_by_lane: dict[str, tuple[str, ...]] = {}
    for item in subscriptions:
        if not isinstance(item, dict):
            raise SubscriptionScopeError("subscription entry must be an object")
        lane = item.get("lane")
        if lane not in LANES or lane in symbols_by_lane:
            raise SubscriptionScopeError("subscription lanes must be unique and complete")
        symbols = item.get("symbols")
        if not isinstance(symbols, list) or not symbols:
            raise SubscriptionScopeError("subscription symbols must be a non-empty list")
        normalized: list[str] = []
        for symbol in symbols:
            if not isinstance(symbol, str) or not _SYMBOL.fullmatch(symbol):
                raise SubscriptionScopeError("subscription symbol is invalid")
            if symbol in normalized:
                raise SubscriptionScopeError("subscription symbols must be unique")
            normalized.append(symbol)
        symbols_by_lane[lane] = tuple(normalized)

    if set(symbols_by_lane) != set(LANES):
        raise SubscriptionScopeError("subscription lanes must be unique and complete")
    l2_scope = symbols_by_lane["l2quote"]
    if any(symbols_by_lane[lane] != l2_scope for lane in _L2_LANES):
        raise SubscriptionScopeError("L2 subscription lanes do not share one scope")
    return symbols_by_lane


def _verify_source_metrics(
    metrics_text: str,
    *,
    expected_logical_subscriptions: int,
    expected_sdk_handles: int,
    maximum_telemetry_age_seconds: float,
) -> None:
    values: dict[str, float] = {}
    for line in metrics_text.splitlines():
        if not line.startswith(_METRIC_PREFIX):
            continue
        name, separator, raw_value = line.partition(_METRIC_IDENTITY + " ")
        if not separator:
            continue
        metric = name.removeprefix(_METRIC_PREFIX)
        if metric not in _REQUIRED_METRICS:
            continue
        if metric in values:
            raise SubscriptionScopeError("source metrics contain duplicate samples")
        value_token = raw_value.split(maxsplit=1)[0]
        try:
            number = float(value_token)
        except ValueError as error:
            raise SubscriptionScopeError("source metrics contain an invalid value") from error
        if not math.isfinite(number):
            raise SubscriptionScopeError("source metrics contain a non-finite value")
        values[metric] = number

    if set(values) != _REQUIRED_METRICS:
        raise SubscriptionScopeError("required source metrics are unavailable")
    if values["role_up"] != 1:
        raise SubscriptionScopeError("QMT source is not active")
    telemetry_age = values["telemetry_age_seconds"]
    if not 0 <= telemetry_age <= maximum_telemetry_age_seconds:
        raise SubscriptionScopeError("QMT source telemetry is stale")
    if values["active_subscription_count"] != expected_logical_subscriptions:
        raise SubscriptionScopeError("active subscription count does not match the manifest")
    if values["sdk_subscription_handle_count"] != expected_sdk_handles:
        raise SubscriptionScopeError("SDK subscription handle count does not match the manifest")


__all__ = [
    "SubscriptionScopeError",
    "VerifiedSubscriptionScope",
    "load_verified_subscription_scope",
]
