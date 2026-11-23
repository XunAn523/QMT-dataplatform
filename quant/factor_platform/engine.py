"""因子计算引擎 — M2 对外统一入口。

对应 00_总体任务.md:
  from quant.factor_platform.engine import compute_factors, compute_single_factor

底层复用 compute.py 的 compute_all_factors，提供文档约定的函数签名。
"""

from datetime import date

import polars as pl

from quant.factor_platform.compute import compute_all_factors


def compute_factors(
    client,
    symbols: list[str],
    start_date: date,
    end_date: date,
    factor_names: list[str] | None = None,
    report_date: date | None = None,
) -> pl.DataFrame:
    """计算指定因子列表的值。

    对应 00_总体任务.md 中的 compute_factors() 签名。
    返回长表: date, symbol, factor_name, factor_value
    """
    return compute_all_factors(
        client, symbols, start_date, end_date,
        factor_names=factor_names,
        report_date=report_date,
    )


def compute_single_factor(
    client,
    symbols: list[str],
    start_date: date,
    end_date: date,
    factor_name: str,
    report_date: date | None = None,
) -> pl.DataFrame:
    """计算单个因子值。

    对应 00_总体任务.md 中的 compute_single_factor() 签名。
    返回长表: date, symbol, factor_name, factor_value
    """
    return compute_all_factors(
        client, symbols, start_date, end_date,
        factor_names=[factor_name],
        report_date=report_date,
    )
