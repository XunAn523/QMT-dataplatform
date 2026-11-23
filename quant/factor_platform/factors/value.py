"""价值类因子 — 估值倒数 + 股息率。

对应 compute.py 的 compute_ep_ttm / compute_bp / compute_sp / compute_dividend_yield。
"""

import polars as pl

from quant.factor_platform.compute import (
    compute_bp,
    compute_dividend_yield,
    compute_ep_ttm,
    compute_sp,
)
from quant.factor_platform.registry import FactorDef, FactorRegistry


def ep_ttm(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_ep_ttm(fundamentals)


def bp(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_bp(fundamentals)


def sp(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_sp(fundamentals)


def dividend_yield(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_dividend_yield(fundamentals)


FactorRegistry.register(FactorDef(
    name="ep_ttm", category="value",
    description="1 / pe_ttm",
    fn=ep_ttm, min_periods=1,
    academic_ref="Basu (1977)",
))

FactorRegistry.register(FactorDef(
    name="bp", category="value",
    description="1 / pb",
    fn=bp, min_periods=1,
    academic_ref="Fama & French (1992)",
))

FactorRegistry.register(FactorDef(
    name="sp", category="value",
    description="1 / ps",
    fn=sp, min_periods=1,
    academic_ref="O'Shaughnessy (2011)",
))

FactorRegistry.register(FactorDef(
    name="dividend_yield", category="value",
    description="dividend_yield（来自 fundamental_daily）",
    fn=dividend_yield, min_periods=1,
    academic_ref="Litzenberger & Ramaswamy (1979)",
))
