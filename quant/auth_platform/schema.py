import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator


class RegisterBody(BaseModel):
    username: str = Field(..., min_length=3, max_length=20)
    password: str = Field(..., min_length=8, max_length=128)
    realname: str = Field(default="", max_length=50)

    @field_validator("username")
    @classmethod
    def username_valid(cls, v: str) -> str:
        if not re.match(r"^[a-zA-Z0-9_]+$", v):
            raise ValueError("用户名只能包含字母、数字和下划线")
        return v

    @field_validator("password")
    @classmethod
    def password_valid(cls, v: str) -> str:
        if not re.search(r"[a-zA-Z]", v):
            raise ValueError("必须包含字母")
        if not re.search(r"[0-9]", v):
            raise ValueError("必须包含数字")
        return v


class LoginBody(BaseModel):
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)
    # 旧前端在升级窗口内按用户入口处理；新版登录页始终显式传递该字段。
    login_scope: Literal["user", "admin"] = "user"


class UpdateRoleBody(BaseModel):
    role: str


class CreateUserBody(BaseModel):
    username: str = Field(..., min_length=3, max_length=20)
    password: str = Field(..., min_length=8, max_length=128)
    realname: str = Field(default="", max_length=50)
    role: Literal["normal", "administrative", "developer", "researcher", "general_manager", "supervisor", "super_admin"] = "normal"
    status: Literal["pending", "active", "disabled"] = "pending"

    @field_validator("username")
    @classmethod
    def username_valid(cls, v: str) -> str:
        if not re.match(r"^[a-zA-Z0-9_]+$", v):
            raise ValueError("用户名只能包含字母、数字和下划线")
        return v

    @field_validator("password")
    @classmethod
    def password_valid(cls, v: str) -> str:
        if not re.search(r"[a-zA-Z]", v):
            raise ValueError("必须包含字母")
        if not re.search(r"[0-9]", v):
            raise ValueError("必须包含数字")
        return v


class UpdatePermissionsBody(BaseModel):
    permission: str
    enabled: bool | None


class UpdateRealnameBody(BaseModel):
    realname: str = Field(..., max_length=50)


class UpdateAccountBody(BaseModel):
    realname: str | None = Field(default=None, max_length=50)
    role: Literal["normal", "administrative", "developer", "researcher", "general_manager", "supervisor", "super_admin"] | None = None
    status: Literal["pending", "active", "disabled"] | None = None


class ResetPasswordBody(BaseModel):
    password: str = Field(..., min_length=8, max_length=128)

    @field_validator("password")
    @classmethod
    def password_valid(cls, v: str) -> str:
        if not re.search(r"[a-zA-Z]", v):
            raise ValueError("必须包含字母")
        if not re.search(r"[0-9]", v):
            raise ValueError("必须包含数字")
        return v
