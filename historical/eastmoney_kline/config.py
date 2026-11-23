"""Side-effect-free configuration for the default-disabled Eastmoney K-line domain."""

from __future__ import annotations

import os
from dataclasses import dataclass


_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"", "0", "false", "no", "off"})
ENABLED_ENV = "DATA_PLATFORM_HISTORICAL_EASTMONEY_ENABLED"


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in _TRUE_VALUES:
        return True
    if normalized in _FALSE_VALUES:
        return False
    raise ValueError(f"{name} must be one of: 1/0, true/false, yes/no, on/off")


@dataclass(frozen=True)
class EastmoneyKlineSettings:
    """Configuration is inert until a caller explicitly reads and applies it."""

    enabled: bool = False

    @classmethod
    def from_env(cls) -> "EastmoneyKlineSettings":
        return cls(enabled=_env_bool(ENABLED_ENV, False))
