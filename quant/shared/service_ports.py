"""Business service ports shared by command-line entry points and clients."""

from __future__ import annotations

import os
from typing import Final


_ENV_ALIASES: Final = {
    "dev": "dev",
    "development": "dev",
    "prod": "prod",
    "production": "prod",
    "main": "prod",
    "master": "prod",
}

SERVICE_NUMBERS: Final = {
    "auth": 0,
    "data": 1,
    "factor": 2,
    "strategy": 3,
    "backtest": 4,
    "trading": 5,
    "risk": 6,
    "operations": 7,
    "bff": 8,
    "ai_control": 9,
    "review": 10,
}

SERVICE_PORT_ENV_VARS: Final = {
    "auth": "AUTH_SERVICE_PORT",
    "data": "DATA_SERVICE_PORT",
    "factor": "FACTOR_SERVICE_PORT",
    "strategy": "STRATEGY_SERVICE_PORT",
    "backtest": "BACKTEST_SERVICE_PORT",
    "trading": "TRADING_SERVICE_PORT",
    "risk": "RISK_SERVICE_PORT",
    "operations": "OPERATIONS_SERVICE_PORT",
    "bff": "BFF_SERVICE_PORT",
    "ai_control": "AI_CONTROL_SERVICE_PORT",
    "review": "REVIEW_SERVICE_PORT",
}


def runtime_environment(value: str | None = None) -> str:
    """Return the canonical runtime environment (``dev`` or ``prod``)."""
    raw = str(value or os.getenv("QUANT_ENV", "dev")).strip().lower()
    try:
        return _ENV_ALIASES[raw]
    except KeyError as exc:
        raise ValueError(
            f"QUANT_ENV must be dev or prod, got {raw!r}"
        ) from exc


def service_port(service: str, env: str | None = None) -> int:
    """Resolve a service port, preferring its explicit environment override."""
    name = str(service).strip().lower()
    if name not in SERVICE_NUMBERS:
        raise ValueError(f"unknown service: {service!r}")

    override_name = SERVICE_PORT_ENV_VARS[name]
    override = str(os.getenv(override_name, "")).strip()
    if override:
        try:
            port = int(override)
        except ValueError as exc:
            raise ValueError(f"{override_name} must be an integer") from exc
        if not 1 <= port <= 65535:
            raise ValueError(f"{override_name} must be between 1 and 65535")
        return port

    base = 16000 if runtime_environment(env) == "prod" else 26000
    return base + SERVICE_NUMBERS[name]


def service_url(
    service: str,
    *,
    env: str | None = None,
    host: str = "127.0.0.1",
    scheme: str = "http",
) -> str:
    """Build the default URL for a business service."""
    return f"{scheme}://{host}:{service_port(service, env)}"
