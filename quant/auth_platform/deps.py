import jwt
from fastapi import Request, HTTPException, Depends

from quant.auth_platform.database import get_db
from quant.auth_platform.jwt import (
    AuthTokenContractError,
    get_token_from_cookie,
    validate_token_contract,
    verify_token,
)
from quant.auth_platform.permissions import get_user_permissions
from quant.auth_platform.repository import UserRepository


async def get_current_user(request: Request) -> dict:
    token = get_token_from_cookie(request)
    try:
        payload = validate_token_contract(verify_token(token))
        realname = str(payload["realname"]).strip()
        return {
            "username": payload["sub"],
            "role": payload.get("role", "normal"),
            "realname": realname,
            "portal": payload["portal"],
            "session_version": payload["session_version"],
        }
    except AuthTokenContractError:
        raise HTTPException(status_code=401, detail="登录令牌版本过旧，请重新登录")
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="令牌已过期")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="令牌无效")


def require_role(*roles: str):
    async def checker(user: dict = Depends(get_current_user)):
        if user["role"] not in roles:
            raise HTTPException(status_code=403, detail="权限不足")
        return user
    return checker


def _account_status(user) -> str:
    """Handle rows created before the status migration during the rollout."""
    status = str(getattr(user, "status", "") or "").strip().lower()
    if status:
        return status
    return "pending" if getattr(user, "role", "normal") == "normal" else "active"


async def get_active_user(
    user: dict = Depends(get_current_user),
    session=Depends(get_db),
) -> dict:
    """Revalidate mutable account state for every M0 protected operation."""
    target = await UserRepository(session).get_by_username(user["username"])
    if not target or _account_status(target) != "active":
        raise HTTPException(status_code=401, detail="账号已停用或尚未启用，请重新登录")
    if int(getattr(target, "session_version", 1) or 1) != user["session_version"]:
        raise HTTPException(status_code=401, detail="登录会话已失效，请重新登录")
    if target.role != user["role"]:
        raise HTTPException(status_code=401, detail="账号角色已变更，请重新登录")
    return {
        **user,
        "realname": str(target.realname or target.username).strip(),
    }


def require_portal(portal: str):
    async def checker(user: dict = Depends(get_active_user)):
        if user["portal"] != portal:
            raise HTTPException(status_code=403, detail="当前登录入口无权访问此资源")
        return user
    return checker


async def require_admin_access(
    user: dict = Depends(get_active_user),
    session=Depends(get_db),
) -> dict:
    """Require the admin portal and the dedicated account-management permission."""
    if user["portal"] != "admin":
        raise HTTPException(status_code=403, detail="请从管理员入口登录后访问账号管理")
    permissions = await get_user_permissions(user["username"], session, role=user["role"])
    if "admin" not in permissions:
        raise HTTPException(status_code=403, detail="权限不足")
    return user


def require_permission(permission: str):
    async def checker(user: dict = Depends(get_current_user)):
        async for session in get_db():
            perms = await get_user_permissions(user["username"], session)
            if permission not in perms:
                raise HTTPException(status_code=403, detail="权限不足")
            break
        return user
    return checker
