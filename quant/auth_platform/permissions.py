from quant.auth_platform.roles import (
    ADMINISTRATIVE_ROLE,
    DEVELOPER_ROLE,
    FULL_ACCESS_ROLES,
    GENERAL_MANAGER_ROLE,
    NORMAL_ROLE,
    RESEARCHER_ROLE,
    SUPER_ADMIN_ROLE,
    SUPERVISOR_ROLE,
)


ALL_PERMISSIONS = ["trading", "strategies", "factors", "backtest", "m1_cold_download", "admin"]

ROLE_DEFAULT_PERMISSIONS = {
    NORMAL_ROLE: [],
    # 行政人员不默认进入任何业务或账号管理权限域。
    ADMINISTRATIVE_ROLE: [],
    # 开发员负责程序、策略、因子与回测开发；不默认拥有实盘交易权限。
    DEVELOPER_ROLE: ["strategies", "factors", "backtest"],
    # 研究员在开发能力外可读取 M1 冷盘，用于量化策略研究。
    RESEARCHER_ROLE: ["strategies", "factors", "backtest", "m1_cold_download"],
    # 总经理拥有全部业务权限；账号管理保留给开发主管与超级管理员。
    GENERAL_MANAGER_ROLE: ["trading", "strategies", "factors", "backtest", "m1_cold_download"],
    # 开发主管与超级管理员是固定的全权限角色，不能被个人覆盖降权。
    SUPERVISOR_ROLE: ALL_PERMISSIONS,
    SUPER_ADMIN_ROLE: ALL_PERMISSIONS,
}


async def get_user_permissions(username: str, session, *, role: str | None = None) -> list[str]:
    from sqlalchemy import select
    from quant.auth_platform.models import User, UserPermissionOverride

    if role is None:
        result = await session.execute(select(User).where(User.username == username))
        user = result.scalar_one_or_none()
        role = user.role if user else NORMAL_ROLE

    has_fixed_full_access = role in FULL_ACCESS_ROLES
    perms = set(ALL_PERMISSIONS if has_fixed_full_access else ROLE_DEFAULT_PERMISSIONS.get(role, []))

    result = await session.execute(
        select(UserPermissionOverride).where(UserPermissionOverride.username == username)
    )
    ov = result.scalar_one_or_none()

    if ov and not has_fixed_full_access:
        for perm in ALL_PERMISSIONS:
            # Older override rows (and rollout-time mocks) do not yet contain
            # every newly introduced permission column.
            val = getattr(ov, perm, None)
            if val is True:
                perms.add(perm)
            elif val is False:
                perms.discard(perm)

    return sorted(perms)
