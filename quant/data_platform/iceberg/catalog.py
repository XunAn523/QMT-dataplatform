"""Iceberg REST Catalog 客户端 — 湖仓一体核心。

基于 PyIceberg，连接 Docker 中的 Iceberg REST Catalog (端口 8181)。
支持：namespace管理、建表、数据追加、时间旅行查询。

用法:
    # 连通性验证
    python quant/data_platform/iceberg/catalog.py --env dev --verify

    # 创建 namespace + 建表
    python quant/data_platform/iceberg/catalog.py --env dev --init-tables

    # 列出所有表
    python quant/data_platform/iceberg/catalog.py --env dev --list-tables quant_dev
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date, datetime
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

# ── A 股 Iceberg 表 Schema ──

_MARKET_BARS_SCHEMA = {
    "type": "struct",
    "fields": [
        {"id": 1,  "name": "symbol",    "type": "string", "required": True},
        {"id": 2,  "name": "exchange",  "type": "string", "required": False},
        {"id": 3,  "name": "date",      "type": "date",   "required": True},
        {"id": 4,  "name": "interval",  "type": "string", "required": True},
        {"id": 5,  "name": "open",      "type": "double", "required": True},
        {"id": 6,  "name": "high",      "type": "double", "required": True},
        {"id": 7,  "name": "low",       "type": "double", "required": True},
        {"id": 8,  "name": "close",     "type": "double", "required": True},
        {"id": 9,  "name": "volume",    "type": "double", "required": False},
        {"id": 10, "name": "amount",    "type": "double", "required": False},
        {"id": 11, "name": "turnover",  "type": "double", "required": False},
        {"id": 12, "name": "adj_factor", "type": "double", "required": False},
        {"id": 13, "name": "ingested_at", "type": "timestamptz", "required": False},
    ],
}

_FACTOR_VALUES_SCHEMA = {
    "type": "struct",
    "fields": [
        {"id": 1, "name": "date",        "type": "date",   "required": True},
        {"id": 2, "name": "symbol",      "type": "string", "required": True},
        {"id": 3, "name": "factor_name", "type": "string", "required": True},
        {"id": 4, "name": "factor_value","type": "double", "required": True},
        {"id": 5, "name": "ingested_at", "type": "timestamptz", "required": False},
    ],
}

_FUNDAMENTALS_SCHEMA = {
    "type": "struct",
    "fields": [
        {"id": 1,  "name": "symbol",       "type": "string", "required": True},
        {"id": 2,  "name": "report_date",  "type": "date",   "required": True},
        {"id": 3,  "name": "pe_ttm",       "type": "double", "required": False},
        {"id": 4,  "name": "pb",           "type": "double", "required": False},
        {"id": 5,  "name": "roe",          "type": "double", "required": False},
        {"id": 6,  "name": "roa",          "type": "double", "required": False},
        {"id": 7,  "name": "market_cap",   "type": "double", "required": False},
        {"id": 8,  "name": "revenue_yoy",  "type": "double", "required": False},
        {"id": 9,  "name": "profit_yoy",   "type": "double", "required": False},
        {"id": 10, "name": "gross_margin", "type": "double", "required": False},
        {"id": 11, "name": "net_margin",   "type": "double", "required": False},
        {"id": 12, "name": "debt_ratio",   "type": "double", "required": False},
        {"id": 13, "name": "dividend_yield","type": "double","required": False},
        {"id": 14, "name": "ingested_at",  "type": "timestamptz", "required": False},
    ],
}

_A_SHARE_TABLES = {
    "market_bars":    {"schema": _MARKET_BARS_SCHEMA,    "partition": "days(date)"},
    "factor_values":  {"schema": _FACTOR_VALUES_SCHEMA,  "partition": "days(date)"},
    "fundamentals":   {"schema": _FUNDAMENTALS_SCHEMA,   "partition": "days(report_date)"},
}


class IcebergClient:
    """PyIceberg REST Catalog 客户端。

    封装 namespace 管理、建表、数据追加、时间旅行查询。
    """

    def __init__(self, rest_uri: str, warehouse: str = "s3://warehouse/"):
        self._uri = rest_uri
        self._warehouse = warehouse
        self._catalog = None

    @property
    def catalog(self):
        if self._catalog is None:
            from pyiceberg.catalog.rest import RestCatalog
            # MinIO S3 兼容存储配置（无需真实 AWS region）
            props = {
                "s3.endpoint": os.getenv(
                    "MINIO_S3_ENDPOINT", "http://192.168.251.1:9001"
                ),
                "s3.region": "us-east-1",
                "s3.access-key-id": "minioadmin",
                "s3.secret-access-key": "MINIO_ADMIN_CHANGE_ME",
                "s3.path-style-access": "true",
            }
            try:
                self._catalog = RestCatalog(
                    "quant_catalog",
                    uri=self._uri,
                    warehouse=self._warehouse,
                    **props,
                )
            except TypeError:
                # 旧版 PyIceberg 不支持直接传 props
                self._catalog = RestCatalog(
                    "quant_catalog",
                    uri=self._uri,
                    warehouse=self._warehouse,
                )
            logger.info("Iceberg REST Catalog 已连接: %s", self._uri)
        return self._catalog

    # ── Namespace ──

    def list_namespaces(self) -> list[str]:
        try:
            return [str(ns) for ns in self.catalog.list_namespaces()]
        except Exception as e:
            logger.warning("list_namespaces 失败: %s", e)
            return []

    def namespace_exists(self, namespace: str) -> bool:
        try:
            return self.catalog.namespace_exists(namespace)
        except Exception:
            return False

    def create_namespace(self, namespace: str) -> bool:
        if self.namespace_exists(namespace):
            logger.info("Namespace 已存在: %s", namespace)
            return True
        try:
            self.catalog.create_namespace(namespace)
            logger.info("Namespace 已创建: %s", namespace)
            return True
        except Exception as e:
            logger.warning("create_namespace 失败: %s", e)
            return False

    # ── 表管理 ──

    def list_tables(self, namespace: str) -> list[str]:
        try:
            return [str(t) for t in self.catalog.list_tables(namespace)]
        except Exception as e:
            logger.warning("list_tables 失败: %s", e)
            return []

    def table_exists(self, namespace: str, table_name: str) -> bool:
        try:
            self.catalog.load_table(f"{namespace}.{table_name}")
            return True
        except Exception:
            return False

    def create_table(
        self, namespace: str, table_name: str,
        schema_def: dict, partition_spec: str = "",
    ) -> bool:
        """创建 Iceberg 表（使用 PyIceberg 公共 API）。"""
        full_name = f"{namespace}.{table_name}"
        if self.table_exists(namespace, table_name):
            logger.info("表已存在: %s", full_name)
            return True
        try:
            from pyiceberg.schema import Schema
            from pyiceberg.partitioning import PartitionSpec, PartitionField, DayTransform
            from pyiceberg.types import (
                NestedField, StringType, DateType, DoubleType,
                TimestamptzType, IntegerType,
            )

            # 类型映射
            TYPE_MAP = {
                "string": StringType(), "date": DateType(), "double": DoubleType(),
                "timestamptz": TimestamptzType(), "int": IntegerType(),
            }

            fields = []
            for f in schema_def.get("fields", []):
                ft = TYPE_MAP.get(f["type"], StringType())
                fields.append(NestedField(
                    f["id"], f["name"], ft,
                    required=f.get("required", False),
                ))

            iceberg_schema = Schema(*fields)

            # 分区：解析 "days(date)" 格式
            part_spec = PartitionSpec()
            if partition_spec:
                # 简单处理 "days(col)" 格式
                import re
                m = re.match(r"(days|months|years)\((\w+)\)", partition_spec)
                if m:
                    transform_name, col = m.group(1), m.group(2)
                    # 找到对应字段的 field_id
                    for f in fields:
                        if f.name == col:
                            if transform_name == "days":
                                part_spec = PartitionSpec(
                                    PartitionField(
                                        source_id=f.field_id, field_id=1000,
                                        transform=DayTransform(), name=f"{col}_day",
                                    )
                                )
                            break

            # PyIceberg 公共 API
            self.catalog.create_table(
                identifier=f"{namespace}.{table_name}",
                schema=iceberg_schema,
                partition_spec=part_spec if part_spec.fields else None,
            )
            logger.info("表已创建: %s", full_name)
            return True
        except Exception as e:
            logger.warning("建表失败 %s: %s", full_name, e)
            return False

    def init_all_tables(self, namespace: str) -> dict:
        """一键创建所有 A 股 Iceberg 表。"""
        self.create_namespace(namespace)
        results = {}
        for table_name, config in _A_SHARE_TABLES.items():
            ok = self.create_table(namespace, table_name, config["schema"], config["partition"])
            results[table_name] = ok
        return results

    def append_data(
        self, namespace: str, table_name: str, df,
    ) -> int:
        """向 Iceberg 表追加数据（通过 polars DataFrame → PyArrow → Iceberg）。"""
        full_name = f"{namespace}.{table_name}"
        try:
            table = self.catalog.load_table(full_name)
            arrow_table = df.to_arrow()
            table.append(arrow_table)
            return len(df)
        except Exception as e:
            logger.warning("数据追加失败 %s: %s", full_name, e)
            return 0

    # ── 查询 ──

    def query_as_of(
        self, namespace: str, table_name: str, as_of: str,
    ) -> Optional[Any]:
        """时间旅行查询 — 读取某个历史快照的数据。

        as_of 格式: "2024-01-01" 或 snapshot_id
        """
        full_name = f"{namespace}.{table_name}"
        try:
            import polars as pl
            table = self.catalog.load_table(full_name)
            snapshot = table.snapshot_as_of(as_of)
            if snapshot:
                scan = table.scan(snapshot_id=snapshot.snapshot_id)
                return pl.from_arrow(scan.to_arrow())
            return None
        except Exception as e:
            logger.warning("时间旅行查询失败: %s", e)
            return None

    def verify_connectivity(self) -> bool:
        try:
            nss = self.list_namespaces()
            logger.info("Iceberg 连通验证成功: %d namespaces", len(nss))
            return True
        except Exception:
            logger.warning("Iceberg 连通验证失败", exc_info=True)
            return False


# ── 顶层函数 ──

def verify(env: str = "dev", config_dir: Optional[str] = None) -> dict:
    """执行 Iceberg 完整连通验证。"""
    from quant.shared.config import get_config
    config = get_config(env, config_dir)
    ic = config.iceberg
    client = IcebergClient(rest_uri=ic.rest_uri)
    result = {"connected": False, "namespaces": [], "error": None}
    try:
        import pyiceberg  # noqa: F401
        result["connected"] = client.verify_connectivity()
        if result["connected"]:
            result["namespaces"] = client.list_namespaces()
        else:
            result["error"] = f"无法连接: {ic.rest_uri}"
    except ImportError:
        result["error"] = "pyiceberg 未安装"
    except Exception as e:
        result["error"] = str(e)
    return result


def get_client(env: str = "dev", config_dir: str = "/opt/quant-platform/config") -> IcebergClient:
    """获取 IcebergClient 实例。"""
    from quant.shared.config import get_config
    config = get_config(env, config_dir)
    ic = config.iceberg
    warehouse = getattr(ic, "warehouse", "s3://warehouse/")
    return IcebergClient(rest_uri=ic.rest_uri, warehouse=warehouse)


# ── CLI ──

def main():
    parser = argparse.ArgumentParser(description="Iceberg REST Catalog 工具")
    parser.add_argument("--env", default="dev", help="环境: dev/prod")
    parser.add_argument("--config-dir", default="/opt/quant-platform/config", help="配置文件目录")
    parser.add_argument("--verify", action="store_true", help="连通性验证")
    parser.add_argument("--init-tables", action="store_true", help="创建 namespace + 所有 A 股表")
    parser.add_argument("--create-ns", default=None, help="创建 namespace")
    parser.add_argument("--list-tables", default=None, help="列出表 (需指定 namespace)")
    parser.add_argument("--ns", default="quant_dev", help="namespace 名称 (默认: quant_dev)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    client = get_client(args.env, args.config_dir)
    ns = args.ns

    if args.verify:
        ok = client.verify_connectivity()
        print(f"\nIceberg REST: {client._uri}")
        print(f"连通状态: {'✓ 正常' if ok else '✗ 失败'}")
        if ok:
            print(f"Namespaces: {client.list_namespaces()}")

    elif args.init_tables:
        print(f"\n初始化 Iceberg 表 (namespace={ns})...")
        results = client.init_all_tables(ns)
        for name, ok in results.items():
            print(f"  {name}: {'✓' if ok else '✗'}")

    elif args.create_ns:
        client.create_namespace(args.create_ns)

    elif args.list_tables:
        print(f"Tables in {args.list_tables}: {client.list_tables(args.list_tables)}")

    else:
        print("请指定 --verify / --init-tables / --create-ns / --list-tables")


if __name__ == "__main__":
    main()
