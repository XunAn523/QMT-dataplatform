"""因子目录 — M2 业务层因子元信息管理。

FactorCatalog 维护业务层元信息（分类/评估参数/生命周期），
通过因子名与 ClickHouse factor_values 表关联。
因子值由 compute.py 从 M1 原始数据计算并写入。
"""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class FactorMeta:
    """因子业务元信息 — M2 因子目录的核心数据结构。

    与 M1 的关系：
      - M1 通过因子名（如 "momentum_20d"）产出因子值到 ClickHouse
      - M2 通过因子名关联，维护业务层元信息
      - 同一个因子名在 M1 和 M2 之间形成契约
    """

    name: str                          # 因子唯一标识，如 "momentum_20d"
    category: str                      # 因子分类，如 "momentum"
    display_name: str = ""             # 中文显示名，如 "20日动量"
    description: str = ""              # 计算公式简述
    academic_ref: str = ""             # 学术来源
    version: int = 1                   # 版本号
    status: str = "active"             # active / deprecated / retired
    min_periods: int = 1               # 最少数据行数（评估时用于过滤）

    # 评估参数预留
    eval_params: dict = field(default_factory=dict)


# ── 模块级内存目录 ──

_catalog: dict[str, FactorMeta] = {}


class FactorCatalog:
    """因子目录 — M2 业务层因子元信息的唯一真相源。

    所有方法均为 @staticmethod，无需实例化。
    import quant.factor_platform 时自动加载 __init__.py 中的目录条目。
    """

    @staticmethod
    def register(meta: FactorMeta) -> None:
        """注册一个因子到目录。同名后注册覆盖前注册。"""
        _catalog[meta.name] = meta

    @staticmethod
    def register_batch(metas: list[FactorMeta]) -> None:
        """批量注册因子。"""
        for m in metas:
            _catalog[m.name] = m

    @staticmethod
    def get(name: str) -> FactorMeta:
        """获取单个因子的元信息。

        Raises:
            KeyError: 因子名不在目录中
        """
        meta = _catalog.get(name)
        if meta is None:
            raise KeyError(f"因子不在目录中: {name}")
        return meta

    @staticmethod
    def list_names() -> list[str]:
        """返回所有因子名（按字母排序）。"""
        return sorted(_catalog.keys())

    @staticmethod
    def list_active() -> list[FactorMeta]:
        """返回所有活跃因子（status='active'）。"""
        return [m for m in _catalog.values() if m.status == "active"]

    @staticmethod
    def list_all() -> list[FactorMeta]:
        """返回所有因子元信息（含 deprecated/retired）。"""
        return list(_catalog.values())

    @staticmethod
    def list_by_category(category: str) -> list[str]:
        """按分类筛选因子名。"""
        return sorted(
            name for name, meta in _catalog.items()
            if meta.category == category
        )

    @staticmethod
    def categories() -> list[str]:
        """返回所有不重复的分类名（按字母排序）。"""
        return sorted({m.category for m in _catalog.values()})

    @staticmethod
    def count() -> int:
        """返回目录中因子总数。"""
        return len(_catalog)

    @staticmethod
    def clear() -> None:
        """清空内存目录（测试用）。"""
        _catalog.clear()
