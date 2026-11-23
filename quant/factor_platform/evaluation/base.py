"""评估引擎基础类型 — 数据类 + 统计工具函数。

纯函数，无外部依赖，可被 evaluation/ analysis/ selection/ 等所有层引用。
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class FactorEvalResult:
    """单因子完整评估结果。"""
    factor_name: str
    category: str
    start_date: str
    end_date: str

    # IC 统计
    ic_mean: float = 0.0
    ic_std: float = 0.0
    icir: float = 0.0
    rank_ic_mean: float = 0.0
    rank_icir: float = 0.0
    ic_positive_ratio: float = 0.0

    # 分层回测
    long_ann_return: float = 0.0
    short_ann_return: float = 0.0
    spread_ann_return: float = 0.0
    max_drawdown: float = 0.0

    # 覆盖
    coverage_mean: float = 0.0

    # 明细序列
    ic_series: list = field(default_factory=list)       # [{date, ic, rank_ic}, ...]
    layer_nav: list = field(default_factory=list)        # [{date, L1, L2, L3, L4, L5}, ...]
    decay_series: list = field(default_factory=list)     # [{lag, ic_mean, icir}, ...]


# ── 统计工具函数 ──

def pearson_corr(x: list[float], y: list[float]) -> float:
    """Pearson 相关系数。"""
    import math
    import statistics

    # NaN/Inf 检测 — 静默传播会污染 IC 计算结果
    if any(math.isnan(v) for v in x) or any(math.isnan(v) for v in y):
        raise ValueError("输入含 NaN，无法计算相关系数")
    if any(math.isinf(v) for v in x) or any(math.isinf(v) for v in y):
        raise ValueError("输入含 Inf，无法计算相关系数")

    n = len(x)
    mx = statistics.mean(x)
    my = statistics.mean(y)
    sx = statistics.stdev(x)
    sy = statistics.stdev(y)
    if sx == 0 or sy == 0:
        return 0.0
    cov = sum((xi - mx) * (yi - my) for xi, yi in zip(x, y, strict=True)) / (n - 1)
    return cov / (sx * sy)


def spearman_corr(x: list[float], y: list[float]) -> float:
    """Spearman Rank 相关系数。"""
    import math

    # NaN/Inf 检测在排名前执行 — 排名会将 Inf 转换为有限排名值，掩盖问题
    if any(math.isnan(v) for v in x) or any(math.isnan(v) for v in y):
        raise ValueError("输入含 NaN，无法计算相关系数")
    if any(math.isinf(v) for v in x) or any(math.isinf(v) for v in y):
        raise ValueError("输入含 Inf，无法计算相关系数")

    def rank(vals: list[float]) -> list[float]:
        sorted_idx = sorted(range(len(vals)), key=lambda i: vals[i])
        ranks = [0.0] * len(vals)
        for r, idx in enumerate(sorted_idx):
            ranks[idx] = float(r + 1)
        # 处理并列值：使用平均排名
        uniq = sorted(set(vals))
        if len(uniq) < len(vals):
            for u in uniq:
                idxs = [i for i, v in enumerate(vals) if v == u]
                avg = sum(float(sorted_idx.index(i) + 1) for i in idxs) / len(idxs)
                for i in idxs:
                    ranks[i] = avg
        return ranks

    return pearson_corr(rank(x), rank(y))
