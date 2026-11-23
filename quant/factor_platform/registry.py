"""因子注册表 — 兼容 00_总体任务.md 接口约定。

底层复用 FactorCatalog + compute.py，提供文档要求的 API 签名:
  from quant.factor_platform.registry import FactorRegistry, FactorDef

FactorRegistry 是 FactorCatalog 的薄包装层，追加了 fn（可调用因子函数）字段。
双向同步：FactorRegistry.register() 同时写入 FactorCatalog，
FactorRegistry 初始化时从 catalog_data._CATALOG_ENTRIES 加载目录。
"""

from collections.abc import Callable
from dataclasses import dataclass

from quant.factor_platform.catalog import FactorCatalog, FactorMeta


@dataclass
class FactorDef:
    """因子定义 — 元信息 + 可选计算函数。

    对应 00_总体任务.md 中的 FactorDef，追加了 academic_ref 和 status 字段。
    """

    name: str                             # 因子唯一标识，如 "momentum_20d"
    category: str                         # 因子分类，如 "momentum"
    display_name: str = ""                # 中文显示名，如 "20日动量"
    description: str = ""                 # 计算公式简述
    fn: Callable | None = None         # 计算函数: (bars, fundamentals) → pl.Series
    min_periods: int = 1                  # 最少数据行数
    academic_ref: str = ""                # 学术来源
    status: str = "active"                # active / deprecated / retired


# ── 模块级内存注册表 ──

_registry: dict[str, FactorDef] = {}


class FactorRegistry:
    """因子注册表 — M2 对外统一接口。

    对应 00_总体任务.md 中的 FactorRegistry API。
    与 FactorCatalog 双向同步，所有方法均为 @staticmethod。
    """

    @staticmethod
    def register(def_: FactorDef) -> None:
        """注册一个因子。同名后注册覆盖前注册。

        双向同步：同时写入 FactorCatalog。
        如果新注册的 display_name 为空，保留已有值（幂等安全）。
        """
        existing = _registry.get(def_.name)
        if existing is not None and not def_.display_name:
            # 保留已有的 display_name（通常来自 catalog_data._CATALOG_ENTRIES）
            display_name = existing.display_name or def_.description
        else:
            display_name = def_.display_name or def_.description

        _registry[def_.name] = def_
        if not def_.display_name:
            def_.display_name = display_name  # 回填
        # 同步到 FactorCatalog
        FactorCatalog.register(FactorMeta(
            name=def_.name,
            category=def_.category,
            display_name=display_name,
            description=def_.description,
            academic_ref=def_.academic_ref,
            status=def_.status,
            min_periods=def_.min_periods,
        ))

    @staticmethod
    def register_batch(defs: list[FactorDef]) -> None:
        """批量注册因子。"""
        for d in defs:
            FactorRegistry.register(d)

    @staticmethod
    def get(name: str) -> FactorDef:
        """获取单个因子的定义。

        Raises:
            KeyError: 因子名不在注册表中
        """
        d = _registry.get(name)
        if d is None:
            raise KeyError(f"因子不在注册表中: {name}")
        return d

    @staticmethod
    def list_all() -> list[FactorDef]:
        """返回所有因子定义。"""
        return list(_registry.values())

    @staticmethod
    def list_active() -> list[FactorDef]:
        """返回所有活跃因子（status='active'）。"""
        return [d for d in _registry.values() if d.status == "active"]

    @staticmethod
    def list_by_category(category: str) -> list[FactorDef]:
        """按分类筛选因子。"""
        return [d for d in _registry.values() if d.category == category]

    @staticmethod
    def categories() -> list[str]:
        """返回所有不重复的分类名。"""
        return sorted({d.category for d in _registry.values()})

    @staticmethod
    def count() -> int:
        """返回注册表中因子总数。"""
        return len(_registry)

    @staticmethod
    def clear() -> None:
        """清空注册表（测试用）。"""
        _registry.clear()


# ── 初始化 ──

def init_registry() -> None:
    """从 catalog_data._CATALOG_ENTRIES 同步到 FactorRegistry。幂等。

    将 FactorCatalog 中已有的 FactorMeta 转换为 FactorDef 注册。
    fn 字段为 None — 计算函数由 factors/*.py 注册时填充。
    """
    from quant.factor_platform.catalog_data import _CATALOG_ENTRIES

    for meta in _CATALOG_ENTRIES:
        if meta.name not in _registry:
            FactorRegistry.register(FactorDef(
                name=meta.name,
                category=meta.category,
                display_name=meta.display_name,
                description=meta.description,
                fn=None,  # 计算函数由 factors/*.py 单独注册
                min_periods=meta.min_periods,
                academic_ref=meta.academic_ref,
                status=meta.status,
            ))
