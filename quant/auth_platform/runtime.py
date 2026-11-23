"""Shared runtime contract for the M0 auth and M5 trading services."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from dotenv import dotenv_values


AUTH_CONTRACT_VERSION = 4
DEFAULT_AUTH_SECRET_KEY = "dev-secret-key-change-in-production"
MIN_AUTH_SECRET_BYTES = 32
AUTH_REQUIRED_TOKEN_CLAIMS = (
    "sub",
    "role",
    "realname",
    "portal",
    "session_version",
    "auth_version",
    "exp",
)
SHARED_AUTH_ENV_PATH = Path(__file__).resolve().parent / "config" / ".env"


def load_shared_auth_secret(env_path: Path = SHARED_AUTH_ENV_PATH) -> str:
    """Load only AUTH_SECRET_KEY from M0's canonical env file.

    Process-level environment variables keep highest priority. Loading only the
    secret avoids leaking M0 database settings into the M5 process.
    """
    current = str(os.getenv("AUTH_SECRET_KEY") or "").strip()
    if current:
        return "process environment"

    if env_path.is_file():
        value = str(dotenv_values(env_path).get("AUTH_SECRET_KEY") or "").strip()
        if value:
            os.environ["AUTH_SECRET_KEY"] = value
            return str(env_path)
    return ""


def get_auth_secret_key() -> str:
    return str(os.getenv("AUTH_SECRET_KEY") or DEFAULT_AUTH_SECRET_KEY).strip()


def require_secure_auth_secret(service_name: str) -> str:
    secret = get_auth_secret_key()
    if not secret or secret == DEFAULT_AUTH_SECRET_KEY:
        raise RuntimeError(
            f"{service_name}: AUTH_SECRET_KEY 未配置或仍为开发默认值；"
            f"请在 {SHARED_AUTH_ENV_PATH} 配置同一高强度密钥后再启动"
        )
    secret_bytes = len(secret.encode("utf-8"))
    if secret_bytes < MIN_AUTH_SECRET_BYTES:
        raise RuntimeError(
            f"{service_name}: AUTH_SECRET_KEY 强度不足（当前 {secret_bytes} UTF-8 字节，"
            f"至少需要 {MIN_AUTH_SECRET_BYTES} 字节）"
        )
    return secret


def auth_key_fingerprint(secret: str | None = None) -> str:
    value = secret if secret is not None else get_auth_secret_key()
    return f"sha256:{hashlib.sha256(value.encode('utf-8')).hexdigest()[:12]}"


def auth_contract_metadata() -> dict:
    return {
        "auth_contract_version": AUTH_CONTRACT_VERSION,
        "auth_key_fingerprint": auth_key_fingerprint(),
        "required_token_claims": list(AUTH_REQUIRED_TOKEN_CLAIMS),
    }


def auth_enabled() -> bool:
    return os.getenv("AUTH_ENABLED", "true").lower() in ("true", "1", "yes")


def verify_remote_auth_contract(
    base_url: str,
    *,
    timeout: float = 2.0,
    max_attempts: int = 3,
    retry_backoff: float = 0.2,
    opener=urlopen,
    sleeper=time.sleep,
) -> dict:
    """Verify M0 before M5 startup, with a short bounded retry window."""
    health_url = f"{base_url.rstrip('/')}/health"
    attempts = max(1, int(max_attempts))
    backoff = max(0.0, float(retry_backoff))
    last_error: RuntimeError | None = None

    for attempt in range(1, attempts + 1):
        try:
            try:
                with opener(health_url, timeout=timeout) as response:
                    payload = json.loads(response.read().decode("utf-8"))
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, json.JSONDecodeError) as exc:
                raise RuntimeError(f"无法校验认证服务 {health_url}: {exc}") from exc

            if (
                not isinstance(payload, dict)
                or payload.get("status") != "ok"
                or payload.get("module") != "auth"
            ):
                raise RuntimeError(f"认证服务健康检查响应无效: {health_url}")

            remote_version = payload.get("auth_contract_version")
            if remote_version != AUTH_CONTRACT_VERSION:
                raise RuntimeError(
                    "认证服务契约版本不一致："
                    f"M0={remote_version!r}, M5要求={AUTH_CONTRACT_VERSION}；"
                    "请先更新并重启当前环境的 M0 认证服务"
                )

            remote_claims = payload.get("required_token_claims")
            if (
                not isinstance(remote_claims, list)
                or set(map(str, remote_claims)) != set(AUTH_REQUIRED_TOKEN_CLAIMS)
            ):
                raise RuntimeError(
                    "认证服务令牌字段契约不一致："
                    f"M0={remote_claims!r}, M5要求={list(AUTH_REQUIRED_TOKEN_CLAIMS)!r}"
                )

            local_fingerprint = auth_key_fingerprint()
            remote_fingerprint = str(payload.get("auth_key_fingerprint") or "")
            if not remote_fingerprint or not hmac.compare_digest(remote_fingerprint, local_fingerprint):
                raise RuntimeError(
                    "认证服务与交易服务 AUTH_SECRET_KEY 不一致："
                    f"M0={remote_fingerprint or '<missing>'}, M5={local_fingerprint}"
                )
            return payload
        except RuntimeError as exc:
            last_error = exc
            if attempt < attempts:
                sleeper(backoff * attempt)

    assert last_error is not None
    raise RuntimeError(f"{last_error}（已尝试 {attempts} 次）") from last_error
