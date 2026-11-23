"""M0 liveness and dependency-aware readiness endpoints."""

from __future__ import annotations

import logging

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from quant.auth_platform.database import check_database
from quant.auth_platform.runtime import (
    AUTH_CONTRACT_VERSION,
    AUTH_REQUIRED_TOKEN_CLAIMS,
    auth_contract_metadata,
)
logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])


@router.get("/live")
def live() -> dict:
    """Process-only liveness; dependency outages must not trigger restarts."""

    return {"status": "ok", "module": "auth"}


async def readiness_response() -> dict | JSONResponse:
    checks: dict[str, object] = {
        "postgres": {"status": "checking"},
        "auth_contract": {"status": "checking"},
    }
    try:
        await check_database()
        checks["postgres"] = {"status": "ok"}
    except Exception as exc:
        error_kind = type(exc).__name__
        logger.warning("M0 readiness PostgreSQL check failed: %s", error_kind)
        checks["postgres"] = {"status": "error", "error": error_kind}

    try:
        metadata = auth_contract_metadata()
        valid_contract = (
            metadata.get("auth_contract_version") == AUTH_CONTRACT_VERSION
            and set(metadata.get("required_token_claims") or ())
            == set(AUTH_REQUIRED_TOKEN_CLAIMS)
            and bool(metadata.get("auth_key_fingerprint"))
        )
        if not valid_contract:
            raise RuntimeError("authentication contract metadata is incomplete")
        checks["auth_contract"] = {"status": "ok"}
    except Exception as exc:
        error_kind = type(exc).__name__
        logger.warning("M0 readiness auth contract check failed: %s", error_kind)
        checks["auth_contract"] = {"status": "error", "error": error_kind}
        metadata = {}

    ready = all(check.get("status") == "ok" for check in checks.values())
    payload = {
        "status": "ok" if ready else "not_ready",
        "module": "auth",
        "checks": checks,
        **metadata,
    }
    return payload if ready else JSONResponse(status_code=503, content=payload)


@router.get("/ready")
async def ready():
    return await readiness_response()


@router.get("/health")
async def health():
    """Backward-compatible health contract, now backed by real readiness."""

    return await readiness_response()
