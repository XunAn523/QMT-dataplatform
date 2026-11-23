"""波动类因子 — 年化波动率。

对应 compute.py 的 compute_volatility。
"""

import polars as pl

from quant.factor_platform.compute import compute_volatility
from quant.factor_platform.registry import FactorDef, FactorRegistry


def volatility_20d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_volatility(bars, 20)


def volatility_60d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_volatility(bars, 60)


FactorRegistry.register(FactorDef(
    name="volatility_20d", category="volatility",
    description="std(log_return, 20) * sqrt(252)",
    fn=volatility_20d, min_periods=21,
    academic_ref="Ang et al. (2006)",
))

FactorRegistry.register(FactorDef(
    name="volatility_60d", category="volatility",
    description="std(log_return, 60) * sqrt(252)",
    fn=volatility_60d, min_periods=61,
    academic_ref="Ang et al. (2006)",
))
