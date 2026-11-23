"""Explicit, side-effect-free runtime-mode policy for the realtime owner domain."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Mapping


class RuntimeMode(StrEnum):
    DISABLED = "disabled"
    REPLAY = "replay"
    PRODUCTION = "production"


class RuntimeModeViolation(ValueError):
    """Raised before a forbidden runtime capability is activated."""


@dataclass(frozen=True)
class RuntimeCapabilities:
    qmt_sdk_allowed: bool
    production_listener_allowed: bool
    production_cold_write_allowed: bool
    test_source_ws_allowed: bool


@dataclass(frozen=True)
class StartRequest:
    mode: RuntimeMode
    requests_qmt_sdk: bool = False
    requests_production_listener: bool = False
    requests_production_cold_write: bool = False
    requests_test_source_ws: bool = False
    owner_guard_passed: bool = False


CAPABILITIES = {
    RuntimeMode.DISABLED: RuntimeCapabilities(False, False, False, False),
    RuntimeMode.REPLAY: RuntimeCapabilities(False, False, False, True),
    RuntimeMode.PRODUCTION: RuntimeCapabilities(True, True, True, False),
}


def parse_runtime_mode(config: Mapping[str, str]) -> RuntimeMode:
    """Read one explicit mode key; missing configuration safely defaults to disabled."""
    value = config.get("DATA_PLATFORM_RUNTIME_MODE", RuntimeMode.DISABLED.value).strip().lower()
    try:
        return RuntimeMode(value)
    except ValueError as error:
        allowed = ", ".join(mode.value for mode in RuntimeMode)
        raise RuntimeModeViolation(f"invalid runtime mode {value!r}; expected one of {allowed}") from error


def validate_start_request(request: StartRequest) -> RuntimeCapabilities:
    """Validate capability intent without loading SDKs, opening listeners, or touching cold storage."""
    capabilities = CAPABILITIES[request.mode]
    requested = (
        ("QMT SDK", request.requests_qmt_sdk, capabilities.qmt_sdk_allowed),
        ("production listener", request.requests_production_listener, capabilities.production_listener_allowed),
        (
            "production cold write",
            request.requests_production_cold_write,
            capabilities.production_cold_write_allowed,
        ),
        ("test source WebSocket", request.requests_test_source_ws, capabilities.test_source_ws_allowed),
    )
    forbidden = [name for name, requested_flag, allowed in requested if requested_flag and not allowed]
    if forbidden:
        raise RuntimeModeViolation(
            f"mode={request.mode.value} forbids: {', '.join(forbidden)}"
        )
    if request.mode is RuntimeMode.PRODUCTION and not request.owner_guard_passed:
        raise RuntimeModeViolation("production mode requires a passing owner guard")
    return capabilities
