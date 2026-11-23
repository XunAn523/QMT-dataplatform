"""规模类因子 — 对数市值。

对应 compute.py 的 compute_ln_market_cap。
"""

import polars as pl

from quant.factor_platform.compute import compute_ln_market_cap
from quant.factor_platform.registry import FactorDef, FactorRegistry


def ln_market_cap(bars: pl.DataFrame | None, fundamentals: pl.DataFrame) -> pl.DataFrame:
    return compute_ln_market_cap(fundamentals)


FactorRegistry.register(FactorDef(
    name="ln_market_cap", category="size",
    description="ln(total_mv)",
    fn=ln_market_cap, min_periods=1,
    academic_ref="Fama & French (1992)",
))
