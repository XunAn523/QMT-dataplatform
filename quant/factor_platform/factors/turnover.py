"""换手/流动性类因子 — 平均换手/成交量 + 换手波动 + 非流动性。

对应 compute.py 的 compute_avg_turnover / compute_avg_volume / compute_turnover_vol / compute_illiquidity。
"""

import polars as pl

from quant.factor_platform.compute import (
    compute_avg_turnover,
    compute_avg_volume,
    compute_illiquidity,
    compute_turnover_vol,
)
from quant.factor_platform.registry import FactorDef, FactorRegistry


def avg_turnover_20d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_avg_turnover(bars, 20)


def avg_volume_20d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_avg_volume(bars, 20)


def turnover_vol_20d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_turnover_vol(bars, 20)


def illiquidity_20d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_illiquidity(bars, 20)


FactorRegistry.register(FactorDef(
    name="avg_turnover_20d", category="turnover",
    description="turnover.rolling_mean(20)",
    fn=avg_turnover_20d, min_periods=21,
    academic_ref="Datar et al. (1998)",
))

FactorRegistry.register(FactorDef(
    name="avg_volume_20d", category="turnover",
    description="volume.rolling_mean(20)",
    fn=avg_volume_20d, min_periods=21,
    academic_ref="Lo & Wang (2000)",
))

FactorRegistry.register(FactorDef(
    name="turnover_vol_20d", category="turnover",
    description="turnover.rolling_std(20)",
    fn=turnover_vol_20d, min_periods=21,
    academic_ref="Chordia et al. (2001)",
))

FactorRegistry.register(FactorDef(
    name="illiquidity_20d", category="turnover",
    description="|ret| / amount.rolling_mean(20) * 10^8",
    fn=illiquidity_20d, min_periods=21,
    academic_ref="Amihud (2002)",
))
