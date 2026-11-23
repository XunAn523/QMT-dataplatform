"""共享依赖注入：配置单例 + 客户端工厂 + iFinD 服务 HTTP 客户端。"""

import httpx
from pathlib import Path

from quant.shared.config import get_config, PlatformConfig
from quant.data_platform.client import DataClient

_config: PlatformConfig | None = None
_ifind: httpx.Client | None = None
_SERVER_CONFIG_DIR = Path("/opt/quant-platform/config")


def get_config_singleton(
    env: str = "", config_dir: str | None = None
) -> PlatformConfig:
    """env="" 时自动读 QUANT_ENV 环境变量，默认 dev。

    config_dir=None 时先读 QUANT_CONFIG_DIR 环境变量，
    再回退项目本地 config/ 目录，最后 /opt/quant-platform/config/（服务器路径）。
    """
    import os
    global _config
    if _config is None:
        env_name = env or os.environ.get("QUANT_ENV", "dev")
        config_dir = config_dir or os.environ.get("QUANT_CONFIG_DIR", "")
        if config_dir:
            _config = get_config(env_name, config_dir=config_dir)
        elif (_SERVER_CONFIG_DIR / f"quant_platform_{env_name}.yaml").exists():
            _config = get_config(env_name, config_dir=str(_SERVER_CONFIG_DIR))
        else:
            _config = get_config(env_name, config_dir=None)
    return _config


def get_client(env: str = "") -> DataClient:
    config = get_config_singleton(env)
    return DataClient(config)


def get_ifind() -> httpx.Client:
    global _ifind
    if _ifind is None:
        _ifind = httpx.Client(base_url="http://127.0.0.1:18001", timeout=60)
    return _ifind


def get_redis(timeout_seconds: float | None = None):
    """Redis 连接（环境自适应）。供 WS 和 HTTP 端点共用。"""
    import redis as rd
    config = get_config_singleton()
    kwargs = dict(
        host=config.redis.host, port=config.redis.port,
        password=config.redis.password, db=config.redis.db,
        decode_responses=True,
    )
    if config.redis.username:
        kwargs["username"] = config.redis.username
    if timeout_seconds is not None:
        timeout = max(0.1, float(timeout_seconds))
        kwargs["socket_connect_timeout"] = timeout
        kwargs["socket_timeout"] = timeout
    return rd.Redis(**kwargs)


def _env_timeout(name: str, default: float) -> float:
    import os

    try:
        return max(0.05, float(os.getenv(name, str(default))))
    except (TypeError, ValueError):
        return default


def get_quote_redis(*, pubsub: bool = False):
    """Return a Redis client dedicated to the realtime quote transport.

    Command clients always have finite connect/read deadlines. Pub/Sub uses a
    separate connection pool and leaves the socket read timeout to
    ``get_message(timeout=...)`` while retaining a finite connect deadline.
    """
    import redis as rd

    config = get_config_singleton()
    kwargs = dict(
        host=config.redis.host,
        port=config.redis.port,
        password=config.redis.password,
        db=config.redis.db,
        decode_responses=True,
        socket_connect_timeout=_env_timeout(
            "QUOTE_REDIS_CONNECT_TIMEOUT_SECONDS", 0.5
        ),
        health_check_interval=15,
    )
    if not pubsub:
        kwargs["socket_timeout"] = _env_timeout(
            "QUOTE_REDIS_SOCKET_TIMEOUT_SECONDS", 0.2
        )
    if config.redis.username:
        kwargs["username"] = config.redis.username
    return rd.Redis(**kwargs)


__all__ = [
    "get_client",
    "get_config_singleton",
    "get_ifind",
    "get_quote_redis",
    "get_redis",
]
