from datetime import datetime, timedelta

import jwt
from fastapi import Request, Response

from quant.auth_platform.runtime import (
    AUTH_CONTRACT_VERSION,
    AUTH_REQUIRED_TOKEN_CLAIMS,
    get_auth_secret_key,
)
from quant.auth_platform.roles import ADMIN_PORTAL_ROLES

ALGORITHM = "HS256"
TOKEN_EXPIRE_HOURS = 8
COOKIE_NAME = "token"


class AuthTokenContractError(jwt.InvalidTokenError):
    """The signature is valid, but the token uses an obsolete claim contract."""


def create_token(
    username: str,
    role: str,
    realname: str = "",
    *,
    portal: str | None = None,
    session_version: int = 1,
) -> str:
    """Create an M0 session token for exactly one product portal.

    The default preserves the safe role-to-portal mapping for internal callers.
    Public login never relies on this default: it validates ``login_scope`` first.
    """
    portal = str(portal or ("admin" if role in ADMIN_PORTAL_ROLES else "user")).strip()
    payload = {
        "sub": username,
        "role": role,
        "realname": str(realname or username).strip(),
        "portal": portal,
        "session_version": int(session_version),
        "auth_version": AUTH_CONTRACT_VERSION,
        "exp": datetime.utcnow() + timedelta(hours=TOKEN_EXPIRE_HOURS),
    }
    return jwt.encode(payload, get_auth_secret_key(), algorithm=ALGORITHM)


def verify_token(token: str) -> dict:
    try:
        return jwt.decode(
            token,
            get_auth_secret_key(),
            algorithms=[ALGORITHM],
            options={"require": list(AUTH_REQUIRED_TOKEN_CLAIMS)},
        )
    except jwt.MissingRequiredClaimError as exc:
        raise AuthTokenContractError(f"token is missing required claim: {exc.claim}") from exc


def validate_token_contract(payload: dict) -> dict:
    for claim in AUTH_REQUIRED_TOKEN_CLAIMS:
        value = payload.get(claim)
        if value is None or (isinstance(value, str) and not value.strip()):
            raise AuthTokenContractError(f"token claim is empty: {claim}")
    if payload.get("auth_version") != AUTH_CONTRACT_VERSION:
        raise AuthTokenContractError("token contract version is obsolete")
    username = str(payload.get("sub") or "").strip()
    role = str(payload.get("role") or "").strip()
    realname = str(payload.get("realname") or "").strip()
    portal = str(payload.get("portal") or "").strip()
    try:
        session_version = int(payload.get("session_version"))
    except (TypeError, ValueError) as exc:
        raise AuthTokenContractError("token session version is invalid") from exc
    if not username or not role or not realname:
        raise AuthTokenContractError("token is missing signed identity claims")
    if portal not in {"user", "admin"}:
        raise AuthTokenContractError("token portal is invalid")
    if session_version < 1:
        raise AuthTokenContractError("token session version is invalid")
    normalized = dict(payload)
    normalized["sub"] = username
    normalized["role"] = role
    normalized["realname"] = realname
    normalized["portal"] = portal
    normalized["session_version"] = session_version
    return normalized


def set_auth_cookie(response: Response, token: str) -> None:
    response.set_cookie(
        key=COOKIE_NAME,
        value=token,
        httponly=True,
        secure=False,
        samesite="lax",
        max_age=TOKEN_EXPIRE_HOURS * 3600,
    )


def clear_auth_cookie(response: Response) -> None:
    response.delete_cookie(key=COOKIE_NAME)


def get_token_from_cookie(request: Request) -> str:
    token = request.cookies.get(COOKIE_NAME)
    if not token:
        from fastapi import HTTPException
        raise HTTPException(status_code=401, detail="未登录")
    return token
