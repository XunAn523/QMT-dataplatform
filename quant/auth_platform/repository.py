from datetime import datetime, timezone

from sqlalchemy import select, delete as sa_delete
from sqlalchemy.ext.asyncio import AsyncSession

from quant.auth_platform.models import User, UserPermissionOverride


class UserRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_by_username(self, username: str) -> User | None:
        result = await self.session.execute(select(User).where(User.username == username))
        return result.scalar_one_or_none()

    async def create(self, user: User) -> User:
        self.session.add(user)
        await self.session.commit()
        return user

    async def get_all(self) -> list[User]:
        result = await self.session.execute(select(User).order_by(User.created_at.desc()))
        return list(result.scalars().all())

    async def update_role(self, username: str, role: str) -> None:
        user = await self.get_by_username(username)
        if user:
            user.role = role
            user.updated_at = datetime.now(timezone.utc)
            await self.session.commit()

    async def update_realname(self, username: str, realname: str) -> None:
        user = await self.get_by_username(username)
        if user:
            user.realname = realname
            user.updated_at = datetime.now(timezone.utc)
            await self.session.commit()

    async def update_account(
        self,
        username: str,
        *,
        realname: str | None = None,
        role: str | None = None,
        status: str | None = None,
    ) -> User | None:
        user = await self.get_by_username(username)
        if not user:
            return None
        if realname is not None:
            user.realname = realname
        if role is not None:
            user.role = role
        if status is not None:
            user.status = status
        user.updated_at = datetime.now(timezone.utc)
        await self.session.commit()
        return user

    async def reset_password(self, username: str, password_hash: str) -> User | None:
        user = await self.get_by_username(username)
        if not user:
            return None
        now = datetime.now(timezone.utc)
        user.password_hash = password_hash
        user.password_changed_at = now
        user.updated_at = now
        user.session_version = int(getattr(user, "session_version", 1) or 1) + 1
        await self.session.commit()
        return user

    async def revoke_sessions(self, username: str) -> User | None:
        user = await self.get_by_username(username)
        if not user:
            return None
        user.session_version = int(getattr(user, "session_version", 1) or 1) + 1
        user.updated_at = datetime.now(timezone.utc)
        await self.session.commit()
        return user

    async def delete(self, username: str) -> None:
        await self.session.execute(sa_delete(User).where(User.username == username))
        await self.session.commit()


class PermissionRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def _get(self, username: str) -> UserPermissionOverride | None:
        result = await self.session.execute(
            select(UserPermissionOverride).where(UserPermissionOverride.username == username)
        )
        return result.scalar_one_or_none()

    async def get_or_create(self, username: str) -> UserPermissionOverride:
        ov = await self._get(username)
        if ov is None:
            ov = UserPermissionOverride(username=username)
            self.session.add(ov)
            await self.session.commit()
        return ov

    async def get(self, username: str) -> UserPermissionOverride | None:
        return await self._get(username)

    async def update_override(self, username: str, permission: str, enabled: bool) -> None:
        ov = await self.get_or_create(username)
        setattr(ov, permission, enabled)
        await self.session.commit()

    async def reset_override(self, username: str, permission: str) -> None:
        ov = await self.get_or_create(username)
        setattr(ov, permission, None)
        await self.session.commit()

    async def delete(self, username: str) -> None:
        await self.session.execute(
            sa_delete(UserPermissionOverride).where(UserPermissionOverride.username == username)
        )
        await self.session.commit()
