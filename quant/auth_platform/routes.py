import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from quant.auth_platform.database import get_db
from quant.auth_platform.deps import _account_status, get_active_user, require_admin_access
from quant.auth_platform.hash import hash_password, verify_password
from quant.auth_platform.jwt import clear_auth_cookie, create_token, set_auth_cookie
from quant.auth_platform.models import User
from quant.auth_platform.permissions import ALL_PERMISSIONS, ROLE_DEFAULT_PERMISSIONS, get_user_permissions
from quant.auth_platform.repository import PermissionRepository, UserRepository
from quant.auth_platform.roles import (
    ADMIN_PORTAL_ROLES,
    ALL_ACCOUNT_ROLES,
    FULL_ACCESS_ROLES,
    NORMAL_ROLE,
    SUPER_ADMIN_ROLE,
    USER_ROLES,
)
from quant.auth_platform.schema import (
    CreateUserBody,
    LoginBody,
    RegisterBody,
    ResetPasswordBody,
    UpdateAccountBody,
    UpdatePermissionsBody,
    UpdateRealnameBody,
    UpdateRoleBody,
)

router = APIRouter(prefix="/api")

ACCOUNT_STATUSES = {"pending", "active", "disabled"}
PERM_COLUMNS = ["trading", "strategies", "factors", "backtest", "m1_cold_download", "admin"]


def _account_summary(account: User) -> dict:
    """Return only fields that are safe to expose in account-management APIs."""
    return {
        "id": account.id,
        "username": account.username,
        "realname": account.realname,
        "role": account.role,
        "status": _account_status(account),
        "created_at": str(account.created_at or ""),
        "updated_at": str(getattr(account, "updated_at", "") or ""),
        "protected": account.role == SUPER_ADMIN_ROLE,
    }


def _active_session_version(account: User) -> int:
    return int(getattr(account, "session_version", 1) or 1)


async def _get_mutable_user(username: str, session: AsyncSession) -> User:
    target = await UserRepository(session).get_by_username(username)
    if not target:
        raise HTTPException(status_code=404, detail="用户不存在")
    if target.role == SUPER_ADMIN_ROLE:
        raise HTTPException(status_code=403, detail="超级管理员账号受保护，不能在此处修改")
    return target


def _ensure_not_self(username: str, admin: dict) -> None:
    if username == admin["username"]:
        raise HTTPException(status_code=403, detail="不能修改自己的管理员账号")


def _ensure_can_assign_role(role: str | None, admin: dict) -> None:
    if role == SUPER_ADMIN_ROLE and admin["role"] != SUPER_ADMIN_ROLE:
        raise HTTPException(status_code=403, detail="只有超级管理员可以分配超级管理员角色")


# ── Public endpoints ──

@router.post("/register", status_code=201)
async def register(body: RegisterBody, session: AsyncSession = Depends(get_db)):
    user_repo = UserRepository(session)
    if await user_repo.get_by_username(body.username):
        raise HTTPException(status_code=409, detail="用户名已存在")

    user = User(
        id=str(uuid.uuid4()),
        username=body.username,
        realname=body.realname,
        password_hash=hash_password(body.password),
        role=NORMAL_ROLE,
        status="pending",
    )
    await user_repo.create(user)
    await PermissionRepository(session).get_or_create(body.username)
    return {
        "ok": True,
        "message": "注册成功，请等待管理员启用并分配业务角色",
        "username": body.username,
        "realname": body.realname,
        "role": NORMAL_ROLE,
        "status": "pending",
    }


@router.post("/login")
async def login(body: LoginBody, response: Response, session: AsyncSession = Depends(get_db)):
    user = await UserRepository(session).get_by_username(body.username)
    if not user or not verify_password(body.password, user.password_hash):
        raise HTTPException(status_code=401, detail="用户名或密码错误")

    status = _account_status(user)
    if status == "pending" or user.role == NORMAL_ROLE:
        raise HTTPException(status_code=403, detail="账户尚未启用，请联系管理员分配角色后登录")
    if status == "disabled":
        raise HTTPException(status_code=403, detail="账户已停用，请联系管理员")

    if body.login_scope == "admin" and user.role not in ADMIN_PORTAL_ROLES:
        raise HTTPException(status_code=403, detail="该账号不是管理员账号，请从用户入口登录")
    if body.login_scope == "user" and user.role == SUPER_ADMIN_ROLE:
        raise HTTPException(status_code=403, detail="超级管理员账号请从管理员入口登录")

    realname = str(user.realname or user.username).strip()
    token = create_token(
        user.username,
        user.role,
        realname,
        portal=body.login_scope,
        session_version=_active_session_version(user),
    )
    set_auth_cookie(response, token)
    return {
        "ok": True,
        "message": "登录成功",
        "username": user.username,
        "realname": realname,
        "role": user.role,
        "portal": body.login_scope,
    }


@router.post("/logout")
async def logout(response: Response):
    clear_auth_cookie(response)
    return {"ok": True, "message": "已登出"}


@router.get("/me")
async def me(user: dict = Depends(get_active_user), session: AsyncSession = Depends(get_db)):
    permissions = await get_user_permissions(user["username"], session, role=user["role"])
    defaults = ROLE_DEFAULT_PERMISSIONS.get(user["role"], [])
    return {
        "ok": True,
        "username": user["username"],
        "realname": user["realname"],
        "role": user["role"],
        "portal": user["portal"],
        "permissions": permissions,
        "has_overrides": set(permissions) != set(defaults),
    }


# ── Account-management endpoints.  /admin/users remains as a compatibility alias. ──

@router.get("/admin/accounts")
@router.get("/admin/users", include_in_schema=False)
async def list_accounts(
    keyword: str = Query(default="", max_length=50),
    status: str = Query(default=""),
    role: str = Query(default=""),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    accounts = await UserRepository(session).get_all()
    keyword = keyword.strip().lower()
    if keyword:
        accounts = [
            account for account in accounts
            if keyword in account.username.lower() or keyword in str(account.realname or "").lower()
        ]
    if status in ACCOUNT_STATUSES:
        accounts = [account for account in accounts if _account_status(account) == status]
    if role in ALL_ACCOUNT_ROLES:
        accounts = [account for account in accounts if account.role == role]

    total = len(accounts)
    start = (page - 1) * page_size
    payload = [_account_summary(account) for account in accounts[start:start + page_size]]
    return {
        "ok": True,
        "accounts": payload,
        # Kept for the existing AdminView and API consumers during migration.
        "users": payload,
        "pagination": {"page": page, "page_size": page_size, "total": total},
    }


@router.post("/admin/accounts", status_code=201)
@router.post("/admin/users", status_code=201, include_in_schema=False)
async def create_account(
    body: CreateUserBody,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_can_assign_role(body.role, _admin)
    user_repo = UserRepository(session)
    if await user_repo.get_by_username(body.username):
        raise HTTPException(status_code=409, detail="用户名已存在")
    user = User(
        id=str(uuid.uuid4()),
        username=body.username,
        realname=body.realname,
        password_hash=hash_password(body.password),
        role=body.role,
        status=body.status,
    )
    await user_repo.create(user)
    await PermissionRepository(session).get_or_create(body.username)
    summary = _account_summary(user)
    return {"ok": True, "message": f"用户 {body.username} 已创建", "account": summary, **summary}


@router.patch("/admin/accounts/{username}")
async def update_account(
    username: str,
    body: UpdateAccountBody,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_not_self(username, _admin)
    _ensure_can_assign_role(body.role, _admin)
    target = await _get_mutable_user(username, session)
    if body.role is None and body.status is None and body.realname is None:
        raise HTTPException(status_code=422, detail="至少提供一个需要修改的字段")
    updated = await UserRepository(session).update_account(
        username,
        realname=body.realname,
        role=body.role,
        status=body.status,
    )
    assert updated is not None
    if body.role is not None or body.status == "disabled":
        await UserRepository(session).revoke_sessions(username)
        updated = await UserRepository(session).get_by_username(username)
        assert updated is not None
    return {"ok": True, "message": f"用户 {username} 已更新", "account": _account_summary(updated)}


@router.put("/admin/accounts/{username}/password")
async def reset_account_password(
    username: str,
    body: ResetPasswordBody,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_not_self(username, _admin)
    await _get_mutable_user(username, session)
    account = await UserRepository(session).reset_password(username, hash_password(body.password))
    assert account is not None
    return {"ok": True, "message": f"用户 {username} 的密码已重置", "account": _account_summary(account)}


@router.post("/admin/accounts/{username}/revoke-sessions")
async def revoke_account_sessions(
    username: str,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_not_self(username, _admin)
    await _get_mutable_user(username, session)
    account = await UserRepository(session).revoke_sessions(username)
    assert account is not None
    return {"ok": True, "message": f"用户 {username} 的登录会话已撤销", "account": _account_summary(account)}


@router.delete("/admin/accounts/{username}")
@router.delete("/admin/users/{username}", include_in_schema=False)
async def delete_account(
    username: str,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_not_self(username, _admin)
    await _get_mutable_user(username, session)
    perm_repo = PermissionRepository(session)
    await perm_repo.delete(username)
    await UserRepository(session).delete(username)
    return {"ok": True, "message": f"用户 {username} 已删除"}


# Legacy granular endpoints are retained for existing callers while the account
# page migrates to PATCH /admin/accounts/{username}.
@router.put("/admin/users/{username}/role", include_in_schema=False)
async def update_user_role(
    username: str,
    body: UpdateRoleBody,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_not_self(username, _admin)
    if body.role not in ALL_ACCOUNT_ROLES:
        raise HTTPException(status_code=400, detail="无效的角色")
    _ensure_can_assign_role(body.role, _admin)
    await _get_mutable_user(username, session)
    account = await UserRepository(session).update_account(username, role=body.role)
    assert account is not None
    await UserRepository(session).revoke_sessions(username)
    return {"ok": True, "message": f"用户 {username} 角色已更新为 {body.role}"}


@router.put("/admin/users/{username}/realname", include_in_schema=False)
async def update_user_realname(
    username: str,
    body: UpdateRealnameBody,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_not_self(username, _admin)
    await _get_mutable_user(username, session)
    await UserRepository(session).update_realname(username, body.realname)
    return {"ok": True, "message": f"用户 {username} 真实姓名已更新", "realname": body.realname}


@router.get("/admin/accounts/{username}/permissions")
@router.get("/admin/users/{username}/permissions", include_in_schema=False)
async def get_account_permission_overrides(
    username: str,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    target = await UserRepository(session).get_by_username(username)
    if not target:
        raise HTTPException(status_code=404, detail="用户不存在")
    override = await PermissionRepository(session).get(username)
    override_map = {}
    if override:
        for permission in PERM_COLUMNS:
            value = getattr(override, permission)
            if value is not None:
                override_map[permission] = value
    return {
        "ok": True,
        "username": username,
        "role": target.role,
        "role_defaults": ROLE_DEFAULT_PERMISSIONS.get(target.role, []),
        "overrides": override_map,
        "locked": target.role in FULL_ACCESS_ROLES,
    }


@router.put("/admin/accounts/{username}/permissions")
@router.put("/admin/users/{username}/permissions", include_in_schema=False)
async def update_account_permissions(
    username: str,
    body: UpdatePermissionsBody,
    _admin: dict = Depends(require_admin_access),
    session: AsyncSession = Depends(get_db),
):
    _ensure_not_self(username, _admin)
    if body.permission not in ALL_PERMISSIONS or body.permission == "admin":
        raise HTTPException(status_code=400, detail="无效的权限标识")
    target = await _get_mutable_user(username, session)
    if target.role in FULL_ACCESS_ROLES:
        raise HTTPException(status_code=403, detail="开发主管和超级管理员固定拥有全部权限，不能单独修改")
    defaults = ROLE_DEFAULT_PERMISSIONS.get(target.role, [])
    repo = PermissionRepository(session)
    if body.enabled is None or ((body.permission in defaults) == body.enabled):
        await repo.reset_override(username, body.permission)
        message = f"已恢复 {username} 的 {body.permission} 为角色默认"
    else:
        await repo.update_override(username, body.permission, body.enabled)
        message = f"已设置 {username} 的 {body.permission} 为 {'开' if body.enabled else '关'}"
    return {"ok": True, "message": message}
