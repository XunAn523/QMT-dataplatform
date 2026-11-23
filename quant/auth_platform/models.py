from datetime import datetime

from sqlalchemy import DateTime, Integer, String, Boolean, text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    username: Mapped[str] = mapped_column(String, unique=True, nullable=False)
    realname: Mapped[str | None] = mapped_column(String(50), nullable=True, default=None)
    password_hash: Mapped[str] = mapped_column(String, nullable=False)
    role: Mapped[str] = mapped_column(String, nullable=False, default="normal")
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="pending", server_default=text("'pending'")
    )
    session_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    created_at: Mapped[datetime] = mapped_column(server_default=text("NOW()"))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("NOW()"), onupdate=datetime.utcnow
    )
    password_changed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class UserPermissionOverride(Base):
    __tablename__ = "user_permission_overrides"

    username: Mapped[str] = mapped_column(String, primary_key=True)
    trading: Mapped[bool | None] = mapped_column(Boolean, default=None)
    strategies: Mapped[bool | None] = mapped_column(Boolean, default=None)
    factors: Mapped[bool | None] = mapped_column(Boolean, default=None)
    backtest: Mapped[bool | None] = mapped_column(Boolean, default=None)
    m1_cold_download: Mapped[bool | None] = mapped_column(Boolean, default=None)
    admin: Mapped[bool | None] = mapped_column(Boolean, default=None)
