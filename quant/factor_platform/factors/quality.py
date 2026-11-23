"""质量类因子 — 盈利/效率/杠杆指标。

对应 compute.py 的 compute_roe / compute_roa / compute_gross_margin / compute_net_margin / compute_debt_ratio。
"""

import polars as pl

from quant.factor_platform.compute import (
    compute_debt_ratio,
    compute_gross_margin,
    compute_net_margin,
    compute_roa,
    compute_roe,
)
from quant.factor_platform.registry import FactorDef, FactorRegistry


def roe(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_roe(fundamentals)


def roa(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_roa(fundamentals)


def gross_margin(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_gross_margin(fundamentals)


def net_margin(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_net_margin(fundamentals)


def debt_ratio(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_debt_ratio(fundamentals)


FactorRegistry.register(FactorDef(
    name="roe", category="quality",
    description="roe（来自 fundamental_daily）",
    fn=roe, min_periods=1,
    academic_ref="Piotroski (2000)",
))

FactorRegistry.register(FactorDef(
    name="roa", category="quality",
    description="roa（来自 fundamental_daily，iFinD 已计算）",
    fn=roa, min_periods=1,
    academic_ref="Piotroski (2000)",
))

FactorRegistry.register(FactorDef(
    name="gross_margin", category="quality",
    description="gross_margin（来自 fundamental_daily，iFinD 已计算）",
    fn=gross_margin, min_periods=1,
    academic_ref="Novy-Marx (2013)",
))

FactorRegistry.register(FactorDef(
    name="net_margin", category="quality",
    description="net_margin（来自 fundamental_daily，iFinD 已计算）",
    fn=net_margin, min_periods=1,
    academic_ref="Piotroski (2000)",
))

FactorRegistry.register(FactorDef(
    name="debt_ratio", category="quality",
    description="total_liability / total_assets",
    fn=debt_ratio, min_periods=1,
    academic_ref="Fama & French (1992)",
))
