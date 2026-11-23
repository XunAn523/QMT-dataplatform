"""因子值计算引擎 — 从 M1 原始数据计算因子值。

数据来源对齐《数据中台接口使用手册 v2.0》(2026-06-05):
  market_bars      → OHLCV + turnover + volume（动量/波动/换手/流动性）
  fundamental_daily → PE/PB/PS/市值/股息率/ROE/ROA/毛利率/净利率/负债率（价值/规模/质量）

25 个因子（全用 polars 表达式）：
  动量: momentum_20d/60d/120d         — close / close.shift(N) - 1
  波动: volatility_20d/60d            — log_return.rolling_std(N) * sqrt(252)
  流动性: avg_turnover_20d / avg_volume_20d / turnover_vol_20d / illiquidity_20d
  价值: ep_ttm / bp / sp / dividend_yield — 1/PE / 1/PB / 1/PS / 股息率
  规模: ln_market_cap                  — ln(total_mv)
  质量: roe / roa / gross_margin / net_margin / debt_ratio
  风险: beta_60d / alpha_60d / max_drawdown_60d / skewness_60d / kurtosis_60d / rsi_14d

Usage:
    client = DataClient(config)  # or M1HttpClient() for the current environment
    df = compute_all_factors(client, symbols, start_date, end_date)
    client.write_factors(df)
"""

import logging
from datetime import date, timedelta

import polars as pl

logger = logging.getLogger(__name__)


def _safe_append(frames: list, name: str, fn, *args):
    """安全调用因子计算函数，单个失败不影响其他因子。"""
    try:
        result = fn(*args)
        if not result.is_empty():
            frames.append(result)
    except Exception:
        logger.warning("因子 %s 计算失败，跳过", name, exc_info=True)


def _safe_append_value(frames: list, name: str, result: pl.DataFrame):
    """安全添加已计算的因子结果（用于 inline 调用）。"""
    try:
        if not result.is_empty():
            frames.append(result)
    except Exception:
        logger.warning("因子 %s 结果添加失败，跳过", name, exc_info=True)


def compute_momentum(bars: pl.DataFrame, window: int) -> pl.DataFrame:
    """动量因子 = close / close_N_days_ago - 1。

    bars: (date × symbol) 宽表，含 close 列，按 date 和 symbol 排序
    返回长表: date, symbol, factor_name, factor_value
    """
    name = f"momentum_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(window) - 1.0).alias("factor_value")
        )
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_volatility(bars: pl.DataFrame, window: int) -> pl.DataFrame:
    """波动率因子 = 日对数收益率 N 日滚动标准差 * sqrt(252)。

    bars: 含 close 列，按 date 和 symbol 排序
    返回长表: date, symbol, factor_name, factor_value
    """
    name = f"volatility_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1)).log().alias("log_return")
        )
        .with_columns(
            (pl.col("log_return").rolling_std(window) * (252**0.5)).alias("factor_value")
        )
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_ep_ttm(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """市盈率倒数 = 1.0 / pe_ttm。

    fundamentals: 含 symbol, report_date, pe_ttm
    pe_ttm 为 NULL 或 <= 0 时跳过
    返回长表: report_date AS date, symbol, factor_name, factor_value
    """
    return (
        fundamentals
        .filter(pl.col("pe_ttm").is_not_null() & (pl.col("pe_ttm") > 0))
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("ep_ttm").alias("factor_name"),
            (1.0 / pl.col("pe_ttm")).alias("factor_value"),
        ])
    )


def compute_bp(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """市净率倒数 = 1.0 / pb。"""
    return (
        fundamentals
        .filter(pl.col("pb").is_not_null() & (pl.col("pb") > 0))
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("bp").alias("factor_name"),
            (1.0 / pl.col("pb")).alias("factor_value"),
        ])
    )


def compute_sp(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """市销率倒数 = 1.0 / ps。"""
    return (
        fundamentals
        .filter(pl.col("ps").is_not_null() & (pl.col("ps") > 0))
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("sp").alias("factor_name"),
            (1.0 / pl.col("ps")).alias("factor_value"),
        ])
    )


def compute_dividend_yield(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """股息率 — fundamental_daily.dividend_yield 直出。"""
    return (
        fundamentals
        .filter(pl.col("dividend_yield").is_not_null())
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("dividend_yield").alias("factor_name"),
            pl.col("dividend_yield").alias("factor_value"),
        ])
    )


def compute_ln_market_cap(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """对数市值 = ln(total_mv)。total_mv <= 0 或 NULL 时跳过。"""
    return (
        fundamentals
        .filter(pl.col("total_mv").is_not_null() & (pl.col("total_mv") > 0))
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("ln_market_cap").alias("factor_name"),
            pl.col("total_mv").log().alias("factor_value"),
        ])
    )


def compute_roe(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """净资产收益率 — fundamental_daily.roe 直出。"""
    return (
        fundamentals
        .filter(pl.col("roe").is_not_null())
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("roe").alias("factor_name"),
            pl.col("roe").alias("factor_value"),
        ])
    )


def compute_roa(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """总资产收益率 — fundamental_daily.roa 直出（iFinD 已计算）。"""
    return (
        fundamentals
        .filter(pl.col("roa").is_not_null())
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("roa").alias("factor_name"),
            pl.col("roa").alias("factor_value"),
        ])
    )


def compute_gross_margin(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """毛利率 — fundamental_daily.gross_margin 直出（iFinD 已计算）。"""
    return (
        fundamentals
        .filter(pl.col("gross_margin").is_not_null())
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("gross_margin").alias("factor_name"),
            pl.col("gross_margin").alias("factor_value"),
        ])
    )


def compute_net_margin(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """净利率 — fundamental_daily.net_margin 直出（iFinD 已计算）。"""
    return (
        fundamentals
        .filter(pl.col("net_margin").is_not_null())
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("net_margin").alias("factor_name"),
            pl.col("net_margin").alias("factor_value"),
        ])
    )


def compute_debt_ratio(fundamentals: pl.DataFrame) -> pl.DataFrame:
    """资产负债率 = total_liability / total_assets。

    fundamental_daily 需含 total_liability 和 total_assets 列。
    若列不存在返回空 DataFrame。
    """
    need = {"total_liability", "total_assets"}
    if not need.issubset(set(fundamentals.columns)):
        return pl.DataFrame()
    return (
        fundamentals
        .filter(
            pl.col("total_liability").is_not_null()
            & pl.col("total_assets").is_not_null()
            & (pl.col("total_assets") > 0)
        )
        .select([
            pl.col("report_date").alias("date"),
            "symbol",
            pl.lit("debt_ratio").alias("factor_name"),
            (pl.col("total_liability") / pl.col("total_assets")).alias("factor_value"),
        ])
    )


def _ensure_turnover(
    bars: pl.DataFrame, fundamentals: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """确保 bars 有有效的 turnover 列。

    CH market_bars.turnover 列在某些数据源下全为 0（iFinD 试用账号限制）。
    此时用 volume / total_shares 计算近似的换手率作为 fallback。

    total_shares 来自 fundamental_daily（iFinD THS_BS 接口）。
    """
    if "turnover" in bars.columns:
        tv = bars["turnover"].drop_nulls()
        if len(tv) > 0 and tv.max() > 0:
            return bars  # 有有效数据，直接返回

    # Fallback: volume / total_shares
    if fundamentals is None or fundamentals.is_empty():
        return bars  # 无基本面数据，保持原样
    if "total_shares" not in fundamentals.columns:
        return bars
    if "volume" not in bars.columns:
        return bars

    shares = fundamentals.select(["symbol", "total_shares"]).unique(subset=["symbol"])
    return bars.join(shares, on="symbol", how="left").with_columns(
        (pl.col("volume") / pl.col("total_shares")).alias("turnover")
    )


def compute_turnover_vol(
    bars: pl.DataFrame, window: int = 20,
    fundamentals: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """换手率波动 = turnover.rolling_std(window)。

    bars: 含 turnover 列，按 date 和 symbol 排序
    fundamentals: 可选，用于 turnover=0 时的 fallback 计算
    """
    bars = _ensure_turnover(bars, fundamentals)
    if "turnover" not in bars.columns:
        return pl.DataFrame()
    name = f"turnover_vol_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(pl.col("turnover").cast(pl.Float64).rolling_std(window).alias("factor_value"))
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_illiquidity(bars: pl.DataFrame, window: int = 20) -> pl.DataFrame:
    """Amihud 非流动性 = |日收益率| / 成交额.rolling_mean(window) * 10^8。

    量纲缩放 10^8 使值域在 0.01-1 范围。
    bars: 含 close 和 amount 列
    """
    if "close" not in bars.columns or "amount" not in bars.columns:
        return pl.DataFrame()
    name = f"illiquidity_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1) - 1.0).abs().alias("abs_ret")
        )
        .with_columns(
            pl.when(pl.col("amount").rolling_mean(window) > 0)
            .then(pl.col("abs_ret") / pl.col("amount").rolling_mean(window) * 1e8)
            .otherwise(None)
            .alias("factor_value")
        )
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_max_drawdown(bars: pl.DataFrame, window: int = 60) -> pl.DataFrame:
    """最大回撤 = close / close.rolling_max(window) - 1。

    值域 [-1, 0]，越接近 0 表示越接近近期高点。
    """
    if "close" not in bars.columns:
        return pl.DataFrame()
    name = f"max_drawdown_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").rolling_max(window) - 1.0).alias("factor_value")
        )
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_skewness(bars: pl.DataFrame, window: int = 60) -> pl.DataFrame:
    """收益率偏度 = log_return.rolling_skew(window)。

    正偏 → 右尾厚（大涨概率高），负偏 → 左尾厚（大跌风险高）。
    """
    if "close" not in bars.columns:
        return pl.DataFrame()
    name = f"skewness_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1)).log().alias("log_return")
        )
        .with_columns(pl.col("log_return").rolling_skew(window).alias("factor_value"))
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_kurtosis(bars: pl.DataFrame, window: int = 60) -> pl.DataFrame:
    """收益率峰度 = 手动计算 excess kurtosis: E[(x-μ)^4] / σ^4 - 3。

    polars 无内置 rolling_kurt，用 rolling_mean/rolling_std 组合实现。
    高峰 → 厚尾（极端值频发），低峰 → 薄尾（分布集中）。
    """
    if "close" not in bars.columns:
        return pl.DataFrame()
    name = f"kurtosis_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1)).log().alias("log_return")
        )
        .with_columns(
            pl.col("log_return").rolling_mean(window).alias("mu"),
            pl.col("log_return").rolling_std(window).alias("sigma"),
        )
        .with_columns(
            pl.when(pl.col("sigma") > 1e-10)
            .then(
                (pl.col("log_return") - pl.col("mu")).pow(4).rolling_mean(window)
                / pl.col("sigma").pow(4) - 3.0
            )
            .otherwise(None)
            .alias("factor_value")
        )
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def _calc_market_return(bars: pl.DataFrame) -> pl.DataFrame:
    """计算等权市场收益率 = 所有 symbol 每日收益率的均值。"""
    return (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1)).log().alias("ret")
        )
        .group_by("date")
        .agg(pl.col("ret").mean().alias("mkt_ret"))
        .sort("date")
    )


def compute_beta(bars: pl.DataFrame, window: int = 60) -> pl.DataFrame:
    """Beta 系数 = cov(ri, rm) / var(rm)。

    先计算个股日收益率 + 等权市场收益率，然后 rolling 窗口计算 Beta。
    """
    if "close" not in bars.columns:
        return pl.DataFrame()
    name = f"beta_{window}d"

    mkt = _calc_market_return(bars)
    df = (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1)).log().alias("ret")
        )
        .join(mkt, on="date", how="left")
        .sort(["symbol", "date"])
    )
    # rolling cov(ri, rm) / rolling var(rm)
    df = df.with_columns(
        (pl.col("ret") * pl.col("mkt_ret")).rolling_mean(window).alias("cov_proxy")
    )
    df = df.with_columns(
        pl.col("ret").rolling_mean(window).alias("ret_mean"),
        pl.col("mkt_ret").rolling_mean(window).alias("mkt_mean"),
    )
    df = df.with_columns(
        (pl.col("cov_proxy") - pl.col("ret_mean") * pl.col("mkt_mean")).alias("cov_"),
        (pl.col("mkt_ret") - pl.col("mkt_mean")).pow(2).rolling_mean(window).alias("var_mkt"),
    )
    return (
        df.filter(pl.col("var_mkt") > 0)
        .with_columns((pl.col("cov_") / pl.col("var_mkt")).alias("factor_value"))
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_alpha(bars: pl.DataFrame, window: int = 60) -> pl.DataFrame:
    """Jensen's Alpha = mean(ri) - beta * mean(rm)（年化 ×252）。

    依赖 compute_beta 的输出逻辑，这里内联计算。
    """
    if "close" not in bars.columns:
        return pl.DataFrame()
    name = f"alpha_{window}d"

    mkt = _calc_market_return(bars)
    df = (
        bars.sort(["symbol", "date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1)).log().alias("ret")
        )
        .join(mkt, on="date", how="left")
        .sort(["symbol", "date"])
    )
    df = df.with_columns(
        (pl.col("ret") * pl.col("mkt_ret")).rolling_mean(window).alias("cov_proxy"),
        pl.col("ret").rolling_mean(window).alias("ret_mean"),
        pl.col("mkt_ret").rolling_mean(window).alias("mkt_mean"),
    )
    df = df.with_columns(
        (pl.col("cov_proxy") - pl.col("ret_mean") * pl.col("mkt_mean")).alias("cov_"),
        (pl.col("mkt_ret") - pl.col("mkt_mean")).pow(2).rolling_mean(window).alias("var_mkt"),
    )
    df = df.filter(pl.col("var_mkt") > 0).with_columns(
        (pl.col("cov_") / pl.col("var_mkt")).alias("beta")
    )
    return (
        df.with_columns(
            ((pl.col("ret_mean") - pl.col("beta") * pl.col("mkt_mean")) * 252).alias("factor_value")
        )
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_rsi(bars: pl.DataFrame, window: int = 14) -> pl.DataFrame:
    """RSI = 100 - 100 / (1 + avg_gain / avg_loss)。

    使用 close.diff() 分离涨跌，rolling_mean 平滑。
    avg_loss == 0 时 RSI = 100（纯上涨无回撤）。
    """
    if "close" not in bars.columns:
        return pl.DataFrame()
    name = f"rsi_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(pl.col("close").diff().alias("delta"))
        .with_columns(
            pl.when(pl.col("delta") > 0).then(pl.col("delta")).otherwise(0.0).alias("gain"),
            pl.when(pl.col("delta") < 0).then(-pl.col("delta")).otherwise(0.0).alias("loss"),
        )
        .with_columns(
            pl.col("gain").rolling_mean(window).alias("avg_gain"),
            pl.col("loss").rolling_mean(window).alias("avg_loss"),
        )
        .with_columns(
            pl.when(pl.col("avg_loss") == 0.0)
            .then(100.0)
            .when(pl.col("avg_gain") == 0.0)
            .then(50.0)  # 完全无波动 → RSI=50（中性）
            .otherwise(100.0 - 100.0 / (1.0 + pl.col("avg_gain") / pl.col("avg_loss")))
            .alias("factor_value")
        )
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_avg_turnover(
    bars: pl.DataFrame, window: int = 20,
    fundamentals: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """平均换手率 = turnover.rolling_mean(window)。

    bars: 含 turnover 列，按 date 和 symbol 排序
    fundamentals: 可选，用于 turnover=0 时的 fallback 计算 (volume / total_shares)
    """
    name = f"avg_turnover_{window}d"
    bars = _ensure_turnover(bars, fundamentals)
    if "turnover" not in bars.columns:
        return pl.DataFrame()
    return (
        bars.sort(["symbol", "date"])
        .with_columns(pl.col("turnover").cast(pl.Float64).rolling_mean(window).alias("factor_value"))
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


def compute_avg_volume(bars: pl.DataFrame, window: int = 20) -> pl.DataFrame:
    """平均成交量 = volume.rolling_mean(window)。"""
    if "volume" not in bars.columns:
        return pl.DataFrame()
    name = f"avg_volume_{window}d"
    return (
        bars.sort(["symbol", "date"])
        .with_columns(pl.col("volume").cast(pl.Float64).rolling_mean(window).alias("factor_value"))
        .drop_nulls(subset=["factor_value"])
        .select(["date", "symbol", pl.lit(name).alias("factor_name"), "factor_value"])
    )


# ── 主入口 ──

def compute_all_factors(
    client,
    symbols: list[str],
    start_date: date,
    end_date: date,
    factor_names: list[str] | None = None,
    report_date: date | None = None,
) -> pl.DataFrame:
    """从 M1 原始数据计算所有可用因子，返回写入就绪的长表。

    Args:
        client: DataClient 实例
        symbols: 股票列表（如 ["688981.SH", "688449.SH"]）
        start_date: 计算起始日（多取 window+5 天防止边界不足）
        end_date: 计算截止日
        factor_names: 要计算的因子名列表，None = 全部 25 个
        report_date: 基本面报告期，None = 默认 date(2026, 3, 31)

    Returns:
        polars.DataFrame: date, symbol, factor_name, factor_value
    """
    # 多取 70 天窗口（60 日动量 + 5 天余量）
    fetch_start = start_date - timedelta(days=70)
    bars = client.get_bars(symbols, fetch_start, end_date, interval="1d")

    frames: list[pl.DataFrame] = []
    need_turnover = False  # 延迟到基本面加载后计算
    names = set(factor_names or [
        "momentum_20d", "momentum_60d", "momentum_120d",
        "volatility_20d", "volatility_60d",
        "avg_turnover_20d", "avg_volume_20d",
        "turnover_vol_20d", "illiquidity_20d",
        "ep_ttm", "bp", "sp", "dividend_yield",
        "ln_market_cap", "roe",
        "roa", "gross_margin", "net_margin", "debt_ratio",
        "max_drawdown_60d", "skewness_60d", "kurtosis_60d",
        "beta_60d", "alpha_60d", "rsi_14d",
    ])

    # ── 动量 + 波动 + 换手/流动性（从 market_bars）──
    if not bars.is_empty():
        bar_cols = bars.columns
        if "close" in bar_cols:
            if "momentum_20d" in names:
                _safe_append(frames, "momentum_20d", compute_momentum, bars, 20)
            if "momentum_60d" in names:
                _safe_append(frames, "momentum_60d", compute_momentum, bars, 60)
            if "momentum_120d" in names:
                _safe_append(frames, "momentum_120d", compute_momentum, bars, 120)
            if "volatility_20d" in names:
                _safe_append(frames, "volatility_20d", compute_volatility, bars, 20)
            if "volatility_60d" in names:
                _safe_append(frames, "volatility_60d", compute_volatility, bars, 60)
        if "volume" in bar_cols and "avg_volume_20d" in names:
            _safe_append(frames, "avg_volume_20d", compute_avg_volume, bars, 20)
        # ── 换手因子延迟到基本面加载后（需要 total_shares fallback）──
        need_turnover = (
            ("avg_turnover_20d" in names and "turnover" in bar_cols)
            or ("turnover_vol_20d" in names and "turnover" in bar_cols)
        )
        if "close" in bar_cols and "amount" in bar_cols and "illiquidity_20d" in names:
            _safe_append(frames, "illiquidity_20d", compute_illiquidity, bars, 20)
        # ── 回撤 / 偏度 / 峰度 / RSI ──
        if "close" in bar_cols:
            if "max_drawdown_60d" in names:
                _safe_append(frames, "max_drawdown_60d", compute_max_drawdown, bars, 60)
            if "skewness_60d" in names:
                _safe_append(frames, "skewness_60d", compute_skewness, bars, 60)
            if "kurtosis_60d" in names:
                _safe_append(frames, "kurtosis_60d", compute_kurtosis, bars, 60)
            if "rsi_14d" in names:
                _safe_append(frames, "rsi_14d", compute_rsi, bars, 14)
        # ── Beta / Alpha ──
        if "close" in bar_cols:
            if "beta_60d" in names:
                _safe_append(frames, "beta_60d", compute_beta, bars, 60)
            if "alpha_60d" in names:
                _safe_append(frames, "alpha_60d", compute_alpha, bars, 60)

    # ── 价值/规模/质量（从 fundamental_daily）──
    need_fund = any(n in names for n in [
        "ep_ttm", "bp", "sp", "dividend_yield", "ln_market_cap", "roe",
        "roa", "gross_margin", "net_margin", "debt_ratio",
    ]) or need_turnover
    fundamentals = pl.DataFrame()
    if need_fund:
        rd = report_date or date(2026, 3, 31)
        fundamentals = client.get_fundamentals(symbols, report_date=rd)
        if not fundamentals.is_empty():
            fund_cols = set(fundamentals.columns)
            if "pe_ttm" in fund_cols and "ep_ttm" in names:
                _safe_append(frames, "ep_ttm", compute_ep_ttm, fundamentals)
            if "pb" in fund_cols and "bp" in names:
                _safe_append(frames, "bp", compute_bp, fundamentals)
            # CH 列名为 ps_ttm / dividend_yield_ttm
            if ("ps_ttm" in fund_cols or "ps" in fund_cols) and "sp" in names:
                fm = fundamentals
                if "ps_ttm" in fund_cols:
                    if "ps" in fund_cols:  # 避免 rename 冲突
                        fm = fm.drop("ps")
                    fm = fm.rename({"ps_ttm": "ps"})
                _safe_append(frames, "sp", compute_sp, fm)
            if ("dividend_yield_ttm" in fund_cols or "dividend_yield" in fund_cols) and "dividend_yield" in names:
                fm = fundamentals
                if "dividend_yield_ttm" in fund_cols:
                    if "dividend_yield" in fund_cols:  # 避免 rename 冲突
                        fm = fm.drop("dividend_yield")
                    fm = fm.rename({"dividend_yield_ttm": "dividend_yield"})
                _safe_append(frames, "dividend_yield", compute_dividend_yield, fm)
            if "total_mv" in fund_cols and "ln_market_cap" in names:
                _safe_append(frames, "ln_market_cap", compute_ln_market_cap, fundamentals)
            if "roe" in fund_cols and "roe" in names:
                _safe_append(frames, "roe", compute_roe, fundamentals)
            if "roa" in fund_cols and "roa" in names:
                _safe_append(frames, "roa", compute_roa, fundamentals)
            if "gross_margin" in fund_cols and "gross_margin" in names:
                _safe_append(frames, "gross_margin", compute_gross_margin, fundamentals)
            if "net_margin" in fund_cols and "net_margin" in names:
                _safe_append(frames, "net_margin", compute_net_margin, fundamentals)
            if "debt_ratio" in names:
                _safe_append(frames, "debt_ratio", compute_debt_ratio, fundamentals)

    # ── 换手因子（fundamentals 加载后，有 total_shares fallback）──
    if need_turnover and not bars.is_empty():
        if "avg_turnover_20d" in names:
            _safe_append(frames, "avg_turnover_20d", compute_avg_turnover, bars, 20, fundamentals)
        if "turnover_vol_20d" in names:
            _safe_append(frames, "turnover_vol_20d", compute_turnover_vol, bars, 20, fundamentals)

    if not frames:
        return pl.DataFrame()

    # 统一 date 类型（fundamentals 的 report_date 可能是 String）
    casted_frames = []
    for f in frames:
        if f.is_empty():
            continue  # 跳过空帧（如 debt_ratio 缺列时返回空）
        if "date" in f.columns and f["date"].dtype != pl.Date:
            f = f.with_columns(pl.col("date").cast(pl.Date))
        casted_frames.append(f)

    df = pl.concat(casted_frames)
    # 裁剪到请求的日期范围
    return df.filter(pl.col("date").is_between(start_date, end_date))
