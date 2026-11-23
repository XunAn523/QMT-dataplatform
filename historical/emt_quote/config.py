"""Fail-closed configuration for the local EMT Quote capability probe."""

from __future__ import annotations

import os
from dataclasses import dataclass


_REQUIRED_ENV = (
    "DATA_PLATFORM_EMT_QUOTE_HOST",
    "DATA_PLATFORM_EMT_QUOTE_PORT",
    "DATA_PLATFORM_EMT_QUOTE_USER",
    "DATA_PLATFORM_EMT_QUOTE_PASSWORD",
)


@dataclass(frozen=True)
class QuoteConnectionSettings:
    host: str
    port: int
    username: str
    password: str
    client_id: int = 101

    @classmethod
    def from_env(cls) -> "QuoteConnectionSettings":
        missing = [name for name in _REQUIRED_ENV if not os.getenv(name, "").strip()]
        if missing:
            raise ValueError(f"missing required EMT Quote settings: {', '.join(missing)}")

        try:
            port = int(os.environ["DATA_PLATFORM_EMT_QUOTE_PORT"])
            client_id = int(os.getenv("DATA_PLATFORM_EMT_QUOTE_CLIENT_ID", "101"))
        except ValueError as exc:
            raise ValueError("EMT Quote port and client ID must be integers") from exc
        if not 1 <= port <= 65535:
            raise ValueError("EMT Quote port must be in 1..65535")
        if client_id < 1:
            raise ValueError("EMT Quote client ID must be positive")

        return cls(
            host=os.environ["DATA_PLATFORM_EMT_QUOTE_HOST"].strip(),
            port=port,
            username=os.environ["DATA_PLATFORM_EMT_QUOTE_USER"].strip(),
            password=os.environ["DATA_PLATFORM_EMT_QUOTE_PASSWORD"],
            client_id=client_id,
        )
