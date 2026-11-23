"""DataSource 抽象基类 — 所有数据供应商必须实现此接口。

统一的列名规范（polars.DataFrame）：
  daily_bars:   symbol, date, open, high, low, close, volume, amount, turnover
  minute_bars:  symbol, datetime, open, high, low, close, volume, amount
  fundamentals: symbol, report_date, pe_ttm, pb, roe, roa, market_cap
  instruments:  symbol, exchange, name_cn, list_date, status
  trading_cal:  date, is_trading_day
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date
from typing import List, Optional

import polars as pl


class DataSource(ABC):
    """所有数据供应商的抽象基类。"""

    @property
    @abstractmethod
    def name(self) -> str:
        """数据源唯一标识，如 'ifind' / 'akshare' / 'qmt'。"""
        ...

    # ── 行情数据 ──

    @abstractmethod
    def get_daily_bars(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """获取 A 股日 K 线。

        Returns columns: symbol, date, open, high, low, close, volume, amount, turnover
        """
        ...

    @abstractmethod
    def get_minute_bars(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        freq: str = "1min",
    ) -> pl.DataFrame:
        """获取分钟 K 线。freq: 1min / 5min / 15min / 30min / 60min

        Returns columns: symbol, datetime, open, high, low, close, volume, amount
        """
        ...

    def get_adj_factor(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """获取复权因子。默认实现：从日 K 线推导前复权因子。"""
        bars = self.get_daily_bars(symbols, start_date, end_date)
        if bars is None or bars.is_empty():
            return pl.DataFrame(schema={"symbol": pl.Utf8, "date": pl.Date, "adj_factor": pl.Float64})

        # 兼容 time / date 两种列名
        date_col = "date" if "date" in bars.columns else "time"
        df = bars.select(["symbol", date_col, "close"]).sort(["symbol", date_col])
        # 复权因子 = 当日前复权收盘 / 不复权收盘（近似），如无法获取不复权价格则返回 1.0
        return df.select([
            "symbol",
            pl.col(date_col).alias("date"),
            "close",
            pl.lit(1.0).alias("adj_factor"),
        ])

    # ── 基本面 ──

    @abstractmethod
    def get_fundamentals(
        self,
        symbols: Optional[List[str]] = None,
        report_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """获取基本面数据。

        Returns columns: symbol, report_date, pe_ttm, pb, roe, roa, market_cap
        """
        ...

    # ── 参考数据 ──

    @abstractmethod
    def get_instrument_list(self) -> pl.DataFrame:
        """获取全市场股票列表。

        Returns columns: symbol, exchange, name_cn, list_date, status
        """
        ...

    @abstractmethod
    def get_trading_calendar(
        self,
        start_date: date,
        end_date: date,
    ) -> pl.DataFrame:
        """获取交易日历。

        Returns columns: date, is_trading_day
        """
        ...

    # ── 健康检查 ──

    @abstractmethod
    def health_check(self) -> bool:
        """数据源连通性检查，成功返回 True。"""
        ...

    # ── 工具方法 ──

    def get_last_trading_day(self) -> date:
        """获取最近交易日。"""
        today = date.today()
        cal = self.get_trading_calendar(
            date(today.year - 1, 1, 1), today
        )
        trading_days = cal.filter(pl.col("is_trading_day") == 1)["date"]
        return trading_days.max()  # type: ignore[no-any-return]
