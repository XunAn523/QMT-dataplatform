"""动量类因子 — momentum + RSI。

对应 compute.py 的 compute_momentum / compute_rsi。
"""

import polars as pl

from quant.factor_platform.compute import compute_momentum, compute_rsi
from quant.factor_platform.registry import FactorDef, FactorRegistry


def momentum_20d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_momentum(bars, 20)


def momentum_60d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_momentum(bars, 60)


def momentum_120d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_momentum(bars, 120)


def rsi_14d(bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None) -> pl.DataFrame:
    return compute_rsi(bars, 14)


FactorRegistry.register(FactorDef(
    name="momentum_20d", category="momentum",
    description="(close / close_20d_ago - 1)",
    fn=momentum_20d, min_periods=21,
    academic_ref="Jegadeesh & Titman (1993)",
))

FactorRegistry.register(FactorDef(
    name="momentum_60d", category="momentum",
    description="(close / close_60d_ago - 1)",
    fn=momentum_60d, min_periods=61,
    academic_ref="Jegadeesh & Titman (1993)",
))

FactorRegistry.register(FactorDef(
    name="momentum_120d", category="momentum",
    description="(close / close_120d_ago - 1)",
    fn=momentum_120d, min_periods=121,
    academic_ref="Jegadeesh & Titman (1993)",
))

FactorRegistry.register(FactorDef(
    name="rsi_14d", category="momentum",
    description="100 - 100/(1 + avg_gain/avg_loss)",
    fn=rsi_14d, min_periods=15,
    academic_ref="Wilder (1978)",
))
