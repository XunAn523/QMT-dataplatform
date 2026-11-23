"""风险/形态类因子 — 回撤 + 偏度 + 峰度 + Beta + Alpha。

对应 compute.py 的 compute_max_drawdown / compute_skewness / compute_kurtosis / compute_beta / compute_alpha。
"""

import polars as pl

from quant.factor_platform.compute import (
    compute_alpha,
    compute_beta,
    compute_kurtosis,
    compute_max_drawdown,
    compute_skewness,
)
from quant.factor_platform.registry import FactorDef, FactorRegistry


def max_drawdown_60d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_max_drawdown(bars, 60)


def skewness_60d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_skewness(bars, 60)


def kurtosis_60d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_kurtosis(bars, 60)


def beta_60d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_beta(bars, 60)


def alpha_60d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_alpha(bars, 60)


FactorRegistry.register(FactorDef(
    name="max_drawdown_60d", category="risk",
    description="close / close.rolling_max(60) - 1",
    fn=max_drawdown_60d, min_periods=61,
    academic_ref="Grossman & Zhou (1993)",
))

FactorRegistry.register(FactorDef(
    name="skewness_60d", category="risk",
    description="log_return.rolling_skew(60)",
    fn=skewness_60d, min_periods=61,
    academic_ref="Harvey & Siddique (2000)",
))

FactorRegistry.register(FactorDef(
    name="kurtosis_60d", category="risk",
    description="log_return.rolling_kurt(60)",
    fn=kurtosis_60d, min_periods=61,
    academic_ref="Fang & Lai (1997)",
))

FactorRegistry.register(FactorDef(
    name="beta_60d", category="risk",
    description="cov(ri, rm) / var(rm)，等权市场",
    fn=beta_60d, min_periods=61,
    academic_ref="Sharpe (1964)",
))

FactorRegistry.register(FactorDef(
    name="alpha_60d", category="risk",
    description="mean(ri) - beta * mean(rm)，年化×252",
    fn=alpha_60d, min_periods=61,
    academic_ref="Jensen (1968)",
))
