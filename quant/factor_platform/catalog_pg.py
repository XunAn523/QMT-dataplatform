"""FactorCatalog PostgreSQL 持久化 — 启动加载 + 运行时同步。

FactorCatalogPG 将 FactorMeta 元信息读写到 PG factor_catalog 表。
启动时 PG 优先加载；PG 为空时回退 _CATALOG_ENTRIES 硬编码数据。
"""

import logging

from quant.factor_platform.catalog import FactorCatalog, FactorMeta

logger = logging.getLogger(__name__)


class FactorCatalogPG:
    """FactorCatalog 与 PostgreSQL 的双向同步。

    通过 DataClient 的 PG 连接读写 factor_catalog 表。
    表 DDL 在首次写入时自动创建（幂等）。
    """

    @staticmethod
    def ensure_table(client) -> None:
        """创建 factor_catalog 表（幂等）。"""
        try:
            client._pg_execute("""
                CREATE TABLE IF NOT EXISTS factor_catalog (
                    name VARCHAR(128) PRIMARY KEY,
                    category VARCHAR(64) NOT NULL,
                    display_name VARCHAR(256) DEFAULT '',
                    description TEXT DEFAULT '',
                    academic_ref VARCHAR(256) DEFAULT '',
                    version INTEGER DEFAULT 1,
                    status VARCHAR(32) DEFAULT 'active',
                    min_periods INTEGER DEFAULT 1,
                    eval_params JSONB DEFAULT '{}',
                    updated_at TIMESTAMP DEFAULT NOW()
                )
            """)
        except Exception as e:
            logger.warning("factor_catalog 表创建失败: %s", e)

    @staticmethod
    def load_from_pg(client) -> list[FactorMeta]:
        """从 PG 加载所有因子元信息。

        Returns:
            [FactorMeta, ...]  PG 中所有因子条目
        """
        FactorCatalogPG.ensure_table(client)
        try:
            df = client._pg_query(
                "SELECT name, category, display_name, description, "
                "academic_ref, version, status, min_periods "
                "FROM factor_catalog ORDER BY name"
            )
            if df.is_empty():
                return []
            metas = []
            for row in df.iter_rows(named=True):
                metas.append(FactorMeta(
                    name=row["name"],
                    category=row["category"],
                    display_name=row.get("display_name", ""),
                    description=row.get("description", ""),
                    academic_ref=row.get("academic_ref", ""),
                    version=row.get("version", 1),
                    status=row.get("status", "active"),
                    min_periods=row.get("min_periods", 1),
                ))
            return metas
        except Exception as e:
            logger.warning("PG 目录加载失败，回退硬编码数据: %s", e)
            return []

    @staticmethod
    def upsert_factor(client, meta: FactorMeta) -> bool:
        """写入单个因子元信息到 PG（UPSERT）。

        Returns:
            True: 写入成功
        """
        FactorCatalogPG.ensure_table(client)
        try:
            client._pg_execute(
                "INSERT INTO factor_catalog "
                "(name, category, display_name, description, academic_ref, "
                "version, status, min_periods, updated_at) "
                "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NOW()) "
                "ON CONFLICT(name) DO UPDATE SET "
                "category=EXCLUDED.category, display_name=EXCLUDED.display_name, "
                "description=EXCLUDED.description, academic_ref=EXCLUDED.academic_ref, "
                "version=EXCLUDED.version, status=EXCLUDED.status, "
                "min_periods=EXCLUDED.min_periods, updated_at=NOW()",
                (meta.name, meta.category, meta.display_name, meta.description,
                 meta.academic_ref, meta.version, meta.status, meta.min_periods),
            )
            return True
        except Exception as e:
            logger.warning("因子 %s PG 写入失败: %s", meta.name, e)
            return False

    @staticmethod
    def upsert_batch(client, metas: list[FactorMeta]) -> int:
        """批量写入因子到 PG。

        Returns:
            int: 成功写入的数量
        """
        count = 0
        for m in metas:
            if FactorCatalogPG.upsert_factor(client, m):
                count += 1
        return count

    @staticmethod
    def update_status(client, name: str, status: str) -> bool:
        """更新单个因子的状态字段。

        Returns:
            True: 更新成功
        """
        try:
            rows = client._pg_execute(
                "UPDATE factor_catalog SET status=$1, updated_at=NOW() WHERE name=$2",
                (status, name),
            )
            return rows > 0
        except Exception as e:
            logger.warning("因子 %s 状态更新失败: %s", name, e)
            return False


# ── 启动加载辅助 ──


def load_catalog_from_pg(client) -> int:
    """从 PG 加载因子目录到内存 FactorCatalog。

    如果 PG 无数据，从 catalog_data._CATALOG_ENTRIES 初始化并写入 PG。

    Returns:
        int: 注册的因子数
    """
    from quant.factor_platform.catalog_data import _CATALOG_ENTRIES

    pg_metas = FactorCatalogPG.load_from_pg(client)
    if pg_metas:
        FactorCatalog.register_batch(pg_metas)
        return len(pg_metas)

    # PG 为空 → 从硬编码数据初始化
    FactorCatalog.register_batch(_CATALOG_ENTRIES)
    FactorCatalogPG.upsert_batch(client, _CATALOG_ENTRIES)
    return len(_CATALOG_ENTRIES)
