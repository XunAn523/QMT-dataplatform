"""YAML 配置加载 + Pydantic 类型化 + 环境变量覆盖密码。

Usage:
    from quant.shared.config import get_config
    config = get_config("dev")       # 加载 DEV 配置
    config = get_config()            # 读取 QUANT_ENV 环境变量，默认 "dev"
    print(config.clickhouse.host)    # "192.168.251.1" (DEV) 或 "clickhouse" (Docker)
"""

import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel


# ── 子配置模型 ──


class DataSourceConfig(BaseModel):
    """数据源配置：iFinD（盘后批量） + QMT（盘中实时）"""

    primary: str = "ifind"
    realtime: str = ""  # 盘中实时数据源，如 "qmt"
    ifind_username: str = ""
    ifind_password: str = ""
    ifind_refresh_token: str = ""  # 长期有效，用于换取 access_token
    ifind_access_token: str = ""   # 7 天有效，直接调用 API，优先使用
    qmt_sdk_path: str = ""  # xtquant SDK 路径，如 /opt/projects/quant/dev/infrastructure/qmt_sdk
    qmt_token: str = ""  # dict.thinktrader.net 获取的行情 token，无需账号密码
    qmt_watchlist: list = []  # QMT L1 轮询观察池，≤100只


class ClickHouseConfig(BaseModel):
    host: str
    port: int = 8123
    user: str
    password: str
    database: str


class KafkaConfig(BaseModel):
    bootstrap_servers: str
    topic_prefix: str = ""
    consumer_group_prefix: str = ""


class RedisConfig(BaseModel):
    host: str
    port: int = 6379
    username: str = ""
    password: str
    db: int = 0


class PostgresConfig(BaseModel):
    host: str
    port: int = 5432
    user: str
    password: str
    database: str


class MinioConfig(BaseModel):
    endpoint: str
    access_key: str
    secret_key: str
    bucket: str


class IcebergConfig(BaseModel):
    rest_uri: str


class SparkConfig(BaseModel):
    master: str
    driver_memory: str
    executor_memory: str
    executor_cores: int
    max_executors: int


class FlinkConfig(BaseModel):
    rest: str


class AirflowConfig(BaseModel):
    url: str
    username: str
    password: str = ""
    dag_folder: str


# ── 顶层配置 ──


class PlatformConfig(BaseModel):
    environment: Literal["prod", "dev"]
    data_source: DataSourceConfig = DataSourceConfig()
    clickhouse: ClickHouseConfig
    kafka: KafkaConfig
    redis: RedisConfig
    postgres: PostgresConfig
    minio: MinioConfig
    iceberg: IcebergConfig
    spark: SparkConfig
    flink: FlinkConfig
    airflow: AirflowConfig
# ── 配置加载 ──


def _project_root() -> Path:
    """从当前文件向上查找 pyproject.toml，确定项目根目录。"""
    current = Path(__file__).resolve().parent
    for parent in current.parents:
        if (parent / "pyproject.toml").exists():
            return parent
    # fallback: quant/shared/ → 上溯 2 层
    return current.parent.parent


def _env_override(value: str, env_var: str) -> str:
    """环境变量优先，值为空则用 YAML 的 value。"""
    env_val = os.environ.get(env_var, "")
    return env_val if env_val else value


def get_config(env: str | None = None, config_dir: str | None = None) -> PlatformConfig:
    """加载指定环境的配置文件。

    Args:
        env: "prod" 或 "dev"。为 None 时读环境变量 QUANT_ENV，默认 "dev"
        config_dir: 配置文件目录。为 None 时自动查找项目根下的 config/
    """
    env = env or os.environ.get("QUANT_ENV", "dev")
    if env not in ("prod", "dev"):
        raise ValueError(f"环境名必须是 'prod' 或 'dev'，当前: {env}")

    if config_dir:
        config_path = Path(config_dir) / f"quant_platform_{env}.yaml"
    else:
        config_path = _project_root() / "config" / f"quant_platform_{env}.yaml"

    if not config_path.exists():
        raise FileNotFoundError(
            f"配置文件不存在: {config_path}\n"
            f"请从 config/quant_platform_{env}.yaml.example 复制并填入密码"
        )

    with open(config_path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    # 数据源密码优先用环境变量
    ds = raw.setdefault("data_source", {})
    ds["ifind_username"] = _env_override(ds.get("ifind_username", ""), "IFIND_USERNAME")
    ds["ifind_password"] = _env_override(ds.get("ifind_password", ""), "IFIND_PASSWORD")
    ds["ifind_refresh_token"] = _env_override(
        ds.get("ifind_refresh_token", ""), "IFIND_REFRESH_TOKEN"
    )
    ds["ifind_access_token"] = _env_override(
        ds.get("ifind_access_token", ""), "IFIND_ACCESS_TOKEN"
    )
    ds["qmt_token"] = _env_override(ds.get("qmt_token", ""), "QMT_TOKEN")

    # 基础设施密码优先用环境变量
    for key, env_var in [
        ("clickhouse", "CH_PASSWORD"),
        ("redis", "REDIS_PASSWORD"),
        ("postgres", "PG_PASSWORD"),
    ]:
        if key in raw:
            raw[key]["password"] = _env_override(raw[key].get("password", ""), env_var)
            if key == "redis":
                raw[key]["username"] = _env_override(raw[key].get("username", ""), "REDIS_USERNAME")

    return PlatformConfig(**raw)
