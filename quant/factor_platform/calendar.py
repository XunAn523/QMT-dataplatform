"""因子事件日历 — IPO/ST/停牌/财报日等特殊日期处理。

用于因子评估和回测时的股票过滤：
  - IPO < 60 日剔除（新股波动异常）
  - ST 股票剔除
  - 长期停牌股票剔除
  - 财报公布日前后 N 日跳过（信息冲击）
"""

from datetime import date, timedelta

import polars as pl


class FactorCalendar:
    """因子事件日历。

    提供股票在特定日期是否应被排除的判定方法。
    所有方法均为 @staticmethod。
    """

    @staticmethod
    def is_ipo_blackout(
        eval_date: date, list_date: date, min_days: int = 60
    ) -> bool:
        """IPO 后未满 min_days 个自然日，应剔除。"""
        return (eval_date - list_date).days < min_days

    @staticmethod
    def is_st(stock_status: str) -> bool:
        """是否为 ST / *ST 股票。"""
        return "ST" in stock_status.upper()

    @staticmethod
    def is_suspended(
        bar_date: date, last_trade_date: date, max_gap: int = 5
    ) -> bool:
        """长期停牌：最近交易日距 bar_date 超过 max_gap 天。"""
        return (bar_date - last_trade_date).days > max_gap

    @staticmethod
    def is_earnings_window(
        eval_date: date, earnings_date: date, window: int = 1
    ) -> bool:
        """是否在财报公布日 ±window 日窗口内。"""
        delta = abs((eval_date - earnings_date).days)
        return delta <= window

    # ── 批量过滤 ──

    @staticmethod
    def filter_valid_stocks(
        eval_date: date,
        instruments: pl.DataFrame,
        last_trade_dates: dict | None = None,
        earnings_dates: dict | None = None,
        ipo_min_days: int = 60,
        suspend_max_gap: int = 5,
        earnings_window: int = 1,
    ) -> pl.DataFrame:
        """过滤截面股票列表，剔除 IPO 新股/ST/停牌/财报窗口。

        四道过滤流水线：
          1. IPO 黑名单 — 上市 < ipo_min_days 自然日
          2. ST 股票 — status 含 "ST"
          3. 长期停牌 — 最后交易日距 eval_date > suspend_max_gap
          4. 财报窗口 — 财报公布日 ± earnings_window 日

        Args:
            eval_date: 评估截面日期
            instruments: polars DataFrame，需含 symbol / list_date / status 列
            last_trade_dates: {symbol: last_trade_date}，None = 跳过停牌过滤
            earnings_dates: {symbol: earnings_date}，None = 跳过财报窗口过滤
            ipo_min_days: IPO 最小自然日数
            suspend_max_gap: 停牌最大间隔
            earnings_window: 财报窗口天数

        Returns:
            过滤后的 instruments DataFrame
        """
        df = instruments.clone()

        # 1. IPO 黑名单
        if "list_date" in df.columns:
            cutoff = eval_date - timedelta(days=ipo_min_days)
            df = df.filter(pl.col("list_date") <= cutoff)

        # 2. ST 股票
        if "status" in df.columns:
            df = df.filter(~pl.col("status").str.to_uppercase().str.contains("ST"))

        # 3. 长期停牌
        if last_trade_dates and "symbol" in df.columns:
            allowed = [
                s for s, t in last_trade_dates.items()
                if (eval_date - t).days <= suspend_max_gap
            ]
            if allowed:
                df = df.filter(pl.col("symbol").is_in(allowed))

        # 4. 财报窗口
        if earnings_dates and "symbol" in df.columns:
            allowed = [
                s for s, t in earnings_dates.items()
                if abs((eval_date - t).days) > earnings_window
            ]
            if allowed:
                df = df.filter(pl.col("symbol").is_in(allowed))

        return df
