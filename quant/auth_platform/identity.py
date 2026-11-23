"""Lightweight authenticated identity helpers shared by trading routes."""

from fastapi import HTTPException, Request


def get_authenticated_trader_identity(request: Request) -> dict:
    """Return the identity already verified by AuthMiddleware."""
    user = getattr(request.state, "user", None)
    if not isinstance(user, dict):
        return {}
    username = str(user.get("username") or "").strip()
    realname = str(user.get("realname") or "").strip()
    if username and not realname:
        raise HTTPException(status_code=401, detail="登录身份已升级，请重新登录")
    return {
        "username": username,
        "realname": realname,
        "trader_name": realname,
    }
