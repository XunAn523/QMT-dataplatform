"""M2 因子实现 — 7 分类 25 因子。

每个模块导入时自动注册因子到 FactorRegistry（含计算函数 fn）。
import quant.factor_platform.factors 后，FactorRegistry.get(name).fn 即可调用。
"""

from quant.factor_platform.factors import (  # noqa: F401 — 导入即注册（副作用导入）
    momentum,
    quality,
    risk,
    size,
    turnover,
    value,
    volatility,
)
