"""QMT 实时行情数据源适配器。

Linux only：xtdatacenter token 模式（无需账号密码）。
Mac 本地开发：RuntimeError。

接口清单（16 个）见 docs/M1_数据中台/06_数据接口开发文档.md

Usage:
    adapter = QMTAdapter(
        sdk_path="/opt/projects/quant/dev/infrastructure/qmt_sdk",
        token="cf310b69f2a9f595d449fa762e9d6c6c3952eac5",
    )
    ob = adapter.get_orderbook_snapshot(["000001.SZ"])
    adapter.close()
"""

from __future__ import annotations

import hashlib
import logging
import platform
import sys
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime
from numbers import Integral
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import polars as pl

from .base import DataSource

logger = logging.getLogger(__name__)

_IS_LINUX = platform.system() == "Linux"

# ── L2 逐笔成交字段（官方 xtdata 文档） ──
_L2_TRANSACTION_FIELDS = [
    "symbol", "side", "price", "volume", "exec_type",
    "exec_index", "ask_order_index", "bid_order_index", "created_at",
]

# ── L2 逐笔委托字段（官方 xtdata 文档） ──
_L2_ORDER_FIELDS = [
    "symbol", "side", "price", "volume", "order_type",
    "order_index", "created_at",
]

# ── 常用指数代码 ──
_INDEX_CODES = {
    "000001.SH": "上证综指", "000300.SH": "沪深300", "000016.SH": "上证50",
    "000905.SH": "中证500", "000852.SH": "中证1000", "399001.SZ": "深证成指",
    "399006.SZ": "创业板指", "399005.SZ": "中小板指", "000688.SH": "科创50",
}


class QMTSubscriptionError(RuntimeError):
    """Raised when QMT rejects a quote subscription."""


class QMTSubscriptionBackoffError(QMTSubscriptionError):
    """Raised while a failed subscription is in retry backoff/circuit cooldown."""


@dataclass
class _SubscriptionFailure:
    attempts: int
    retry_at: float
    circuit_open: bool


class QMTAdapter(DataSource):
    """QMT L2 实时行情数据源适配器，Linux-only。"""

    def __init__(
        self,
        sdk_path: str = "",
        token: str = "",
        subscription_retry_base_seconds: float = 1.0,
        subscription_retry_max_seconds: float = 30.0,
        subscription_circuit_failures: int = 5,
        subscription_circuit_cooldown_seconds: float = 300.0,
    ):
        if not _IS_LINUX:
            raise RuntimeError(
                "QMT SDK 仅支持 Linux。请在服务器上运行，"
                "或使用 python -c 'import qmt_adapter' 仅做语法检查"
            )

        if sdk_path and sdk_path not in sys.path:
            sys.path.insert(0, sdk_path)

        self._token = token
        self._xtdc = None
        self._xtdata = None
        self._connected = False
        self._subscribed: Set[Tuple[str, str]] = set()  # (symbol, period)
        self._subscription_ids: Dict[Tuple[str, str], int] = {}
        self._subscription_callbacks: Dict[Tuple[str, str], object] = {}
        self._subscription_failures: Dict[Tuple[str, str], _SubscriptionFailure] = {}
        self._subscription_lock = threading.RLock()
        self._subscription_retry_base_seconds = max(0.1, subscription_retry_base_seconds)
        self._subscription_retry_max_seconds = max(
            self._subscription_retry_base_seconds,
            subscription_retry_max_seconds,
        )
        self._subscription_circuit_failures = max(1, subscription_circuit_failures)
        self._subscription_circuit_cooldown_seconds = max(
            self._subscription_retry_max_seconds,
            subscription_circuit_cooldown_seconds,
        )
        self._run_thread: Optional[threading.Thread] = None
        try:
            self._init_sdk()
        except BaseException:
            self.close()
            raise

    # === DataSource 接口 ===
    # 每个方法标注: 数据源 | 底层API | 数据类型

    @property
    def name(self) -> str:
        return "qmt"

    @property
    def sdk_identity(self) -> dict:
        """Identity of the exact SDK decoder that precedes project callbacks."""

        xtdata = self._xtdata
        path_value = getattr(xtdata, "__file__", None) if xtdata is not None else None
        resolved_path = "unknown"
        digest = "unknown"
        if path_value:
            try:
                path = Path(path_value).resolve()
                resolved_path = str(path)
                hasher = hashlib.sha256()
                with path.open("rb") as handle:
                    for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                        hasher.update(chunk)
                digest = hasher.hexdigest()
            except (OSError, ValueError):
                logger.warning("[QMT] cannot hash loaded xtdata module: %s", path_value)

        version = "unknown"
        try:
            import xtquant

            version = str(getattr(xtquant, "__version__", None) or "unknown")
        except Exception:
            logger.debug("[QMT] cannot resolve xtquant version", exc_info=True)
        return {
            "version": version,
            "xtdata_path": resolved_path,
            "xtdata_sha256": digest,
        }

    # ── 数据源: iFinD（历史K线请用 iFinD，QMT 仅提供 L2 实时数据）──
    def get_daily_bars(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        logger.warning("QMT 不提供历史K线，请使用 iFinD 数据源")
        return pl.DataFrame()

    # ── 数据源: iFinD（历史分钟K请用 iFinD）──
    def get_minute_bars(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        freq: str = "1min",
    ) -> pl.DataFrame:
        logger.warning("QMT 不提供历史分钟K，请使用 iFinD 数据源")
        return pl.DataFrame()

    # ── 数据源: QMT | N/A（QMT 不支持，请用 iFinD）| 基本面 ──
    def get_fundamentals(
        self,
        symbols: Optional[List[str]] = None,
        report_date: Optional[date] = None,
    ) -> pl.DataFrame:
        logger.warning("QMT 不支持基本面数据，请使用 iFinD 数据源")
        return pl.DataFrame(
            schema={"symbol": pl.Utf8, "report_date": pl.Date,
                    "pe_ttm": pl.Float64, "pb": pl.Float64, "roe": pl.Float64,
                    "roa": pl.Float64, "market_cap": pl.Float64}
        )

    # ── 数据源: iFinD（股票列表请用 iFinD THS_DP）──
    def get_instrument_list(self) -> pl.DataFrame:
        logger.warning("QMT 不提供股票列表，请使用 iFinD 数据源")
        return pl.DataFrame(
            schema={"symbol": pl.Utf8, "exchange": pl.Utf8, "name_cn": pl.Utf8,
                    "list_date": pl.Date, "status": pl.Utf8}
        )

    # ── 数据源: iFinD（交易日历请用 iFinD THS_Date_Query）──
    def get_trading_calendar(
        self, start_date: date, end_date: date
    ) -> pl.DataFrame:
        logger.warning("QMT 不提供交易日历，请使用 iFinD 数据源")
        return pl.DataFrame(schema={"date": pl.Date, "is_trading_day": pl.Int8})

    # ── 数据源: QMT | xtdata.get_stock_list_in_sector | 连通性检查 ──
    def health_check(self) -> bool:
        if not self._connected:
            return False
        try:
            self._xtdata.get_stock_list_in_sector("沪深A股")
            return True
        except Exception:
            logger.warning("QMT health_check 失败", exc_info=True)
            return False

    # === QMT L2 专属方法 ===
    # 每个方法标注: 数据源 | 底层API | 数据类型

    def get_l2_native_raw(
        self,
        symbol: str,
        period: str,
        *,
        start_time: str = "",
        end_time: str = "",
        count: int = 100,
    ):
        """Return the SDK ndarray unchanged for an explicit ``capture_mode=poll`` writer.

        The normal poller does not archive this result.  This method exists so
        a future, separately partitioned polling stream never has to pass
        through ``_ndarray_to_rows`` or Polars.
        """

        getters = {
            "l2quote": self._xtdata.get_l2_quote,
            "l2transaction": self._xtdata.get_l2_transaction,
            "l2order": self._xtdata.get_l2_order,
        }
        getter = getters.get(period)
        if getter is None:
            raise ValueError(f"unsupported QMT L2 raw period: {period}")
        self._ensure_subscribed(symbol, period)
        return getter(
            stock_code=symbol,
            field_list=[],
            start_time=start_time,
            end_time=end_time,
            count=count,
        )

    # ── 数据源: QMT | xtdata.subscribe_quote + get_l2_quote | L2 十档盘口快照 ──
    def get_orderbook_snapshot(
        self,
        symbols: List[str],
        count: int = 1,
    ) -> pl.DataFrame:
        """获取 L2 十档盘口快照。

        调用 subscribe_quote(stock, 'l2quote') 后取最新 count 条快照。

        Returns: symbol, datetime, bid1_price, bid1_vol, ..., ask10_price, ask10_vol
        """
        period = "l2quote"
        all_rows = []
        for s in symbols:
            self._ensure_subscribed(s, period)
            arr = self._xtdata.get_l2_quote(
                stock_code=s, field_list=[], start_time="", end_time="", count=count,
            )
            rows = _ndarray_to_rows(arr, symbol=s)
            all_rows.extend(rows)
        if not all_rows:
            return pl.DataFrame()
        return pl.DataFrame(all_rows)

    # ── 数据源: QMT | xtdata.subscribe_quote + get_l2_transaction | L2 逐笔成交 ──
    def get_tick_transactions(
        self,
        symbols: List[str],
        start_time: str = "",
        end_time: str = "",
        count: int = 100,
    ) -> pl.DataFrame:
        """获取 L2 逐笔成交数据。

        start_time/end_time: 'YYYYMMDDHHMMSS' 或 'YYYYMMDD'
        Returns: symbol, side, price, volume, exec_type, exec_index,
                 ask_order_index, bid_order_index, created_at
        """
        period = "l2transaction"
        all_rows = []
        for s in symbols:
            self._ensure_subscribed(s, period)
            arr = self._xtdata.get_l2_transaction(
                stock_code=s, field_list=[], start_time=start_time,
                end_time=end_time, count=count,
            )
            rows = _ndarray_to_rows(arr, symbol=s)
            all_rows.extend(rows)
        if not all_rows:
            return pl.DataFrame(schema={f: pl.Float64 for f in _L2_TRANSACTION_FIELDS})
        return pl.DataFrame(all_rows)

    # ── 数据源: QMT | xtdata.subscribe_quote + get_l2_order | L2 逐笔委托 ──
    def get_tick_orders(
        self,
        symbols: List[str],
        start_time: str = "",
        end_time: str = "",
        count: int = 100,
    ) -> pl.DataFrame:
        """获取 L2 逐笔委托数据。

        Returns: symbol, side, price, volume, order_type, order_index, created_at
        """
        period = "l2order"
        all_rows = []
        for s in symbols:
            self._ensure_subscribed(s, period)
            arr = self._xtdata.get_l2_order(
                stock_code=s, field_list=[], start_time=start_time,
                end_time=end_time, count=count,
            )
            rows = _ndarray_to_rows(arr, symbol=s)
            all_rows.extend(rows)
        if not all_rows:
            return pl.DataFrame(schema={f: pl.Float64 for f in _L2_ORDER_FIELDS})
        return pl.DataFrame(all_rows)

    # ── 数据源: QMT | xtdata.get_full_tick (指数代码) | 实时指数行情 ──
    def get_index_realtime(
        self,
        index_codes: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """获取实时指数行情（通过无需额外订阅的全推快照）。

        常用代码: 000300.SH(沪深300), 000016.SH(上证50), 000905.SH(中证500),
                 399001.SZ(深证成指), 399006.SZ(创业板指)

        Returns: symbol, time, open, high, low, close, pre_close, volume, amount
        """
        codes = index_codes or list(_INDEX_CODES.keys())
        return self.get_full_tick(codes)

    # ── 数据源: QMT | get_market_data_ex('l2orderqueue') | L2 委托队列 ──
    def get_order_queue(
        self,
        symbols: List[str],
        count: int = 50,
    ) -> pl.DataFrame:
        """L2 委买委卖队列。get_market_data_ex 同步查询，无需 subscribe_quote。

        权限: LV2大单统计。period='l2orderqueue' 需盘中验证。
        如果 period 不支持，回退到 get_l2_quote() 提取十档盘口。
        """
        result = self._xtdata.get_market_data_ex(
            field_list=[], stock_list=symbols, period="l2orderqueue",
            start_time="", end_time="", count=count,
        )
        return _market_data_to_polars(result, is_daily=False)

    # ── 数据源: QMT | get_market_data_ex('l2transactioncount') | L2 大单统计 ──
    def get_big_order_stats(
        self,
        symbols: List[str],
        count: int = 100,
    ) -> pl.DataFrame:
        """L2 大单统计。get_market_data_ex 同步查询，无需 subscribe_quote。

        权限: LV2大单统计。period='l2transactioncount' 需盘中验证。
        如果 period 不支持，回退到 get_tick_transactions() + 阈值筛选。
        """
        result = self._xtdata.get_market_data_ex(
            field_list=[], stock_list=symbols, period="l2transactioncount",
            start_time="", end_time="", count=count,
        )
        return _market_data_to_polars(result, is_daily=False)

    # ── L2 批量订阅（公开方法，供 qmt_poller 调用）──
    def subscribe_l2(
        self, symbols: List[str],
        cb_l2quote=None, cb_l2order=None, cb_l2transaction=None,
    ) -> int:
        """批量订阅 L2 实时数据。每 period 可选独立回调。返回成功订阅数。"""
        callbacks = {
            "l2quote": cb_l2quote, "l2order": cb_l2order, "l2transaction": cb_l2transaction,
        }
        cnt = 0
        for s in symbols:
            for period in ["l2quote", "l2transaction", "l2order"]:
                cb = callbacks.get(period)
                if cb is None:
                    continue
                try:
                    self._subscribe_quote(s, period, callback=cb)
                    cnt += 1
                except QMTSubscriptionError as exc:
                    logger.warning("L2 订阅失败: %s %s: %s", s, period, exc)
        return cnt

    def subscribe_l1(self, symbols: List[str], callback) -> int:
        """Subscribe QMT native ``tick`` pushes for the L1 fallback source.

        L1 is deliberately callback-driven.  It is not implemented with
        ``get_full_tick`` polling, so an L1 problem cannot block or pace L2.
        """
        if callback is None:
            raise ValueError("native L1 subscription requires a callback")
        count = 0
        for symbol in symbols:
            try:
                self._subscribe_quote(symbol, "tick", callback=callback)
                count += 1
            except QMTSubscriptionError as exc:
                logger.warning("L1 native subscription failed: %s: %s", symbol, exc)
        return count

    # ── QMT P0 基础行情 ──

    # ── 数据源: QMT | xtdata.get_full_tick | L1 全速快照 ──
    def get_full_tick(self, symbols: List[str]) -> pl.DataFrame:
        """L1 全速快照：最新价/买卖五档/涨跌停/昨收/总成交。

        Returns: symbol, last_price, open, high, low, close, pre_close,
                 up_limit, down_limit, volume, amount, time,
                 bid1-bid5(price+vol), ask1-ask5(price+vol)
        """
        raw = self._xtdata.get_full_tick(symbols)
        return _full_tick_to_polars(raw)

    # ── 数据源: QMT | xtdata.get_market_data_ex('1m')+当日过滤 | 当日分时K线 ──
    def get_intraday_bars(
        self,
        symbols: List[str],
        freq: str = "1m",
        *,
        download_history: bool = False,
    ) -> pl.DataFrame:
        """当日分时K线。freq: 1m/5m。

        Live callers read the existing QMT cache by default.  Native history
        download is explicit because it may block and must run in an isolated
        maintenance worker, never on the realtime L1/L2 path.

        Returns: symbol, datetime, open, high, low, close, volume, amount
        """
        today = date.today().strftime("%Y%m%d")
        if download_history:
            self.download_intraday_history(symbols, freq, today, today)
        result = self._xtdata.get_market_data_ex(
            field_list=["open", "high", "low", "close", "volume", "amount"],
            stock_list=symbols, period=freq,
            start_time=today + "093000", end_time=today + "150000",
        )
        return _market_data_to_polars(result, is_daily=False)

    def download_intraday_history(
        self,
        symbols: List[str],
        period: str,
        start: str,
        end: str,
    ) -> None:
        """Explicit blocking history download for an isolated worker only."""
        self._download_history(symbols, period, start, end)

    # ── 数据源: QMT | get_full_tick → 提取 up_limit/down_limit | 涨跌停价 ──
    def get_limit_prices(self, symbols: List[str]) -> pl.DataFrame:
        """实时涨跌停价格。从 get_full_tick 提取。

        Returns: symbol, up_limit, down_limit, last_price
        """
        tick = self.get_full_tick(symbols)
        cols = {"symbol", "up_limit", "down_limit", "last_price"}
        if tick.is_empty() or not cols.issubset(tick.columns):
            return pl.DataFrame()
        return tick.select(list(cols))

    # ── 数据源: QMT | get_full_tick + get_instrument_detail | 股票状态 ──
    def get_stock_status(self, symbols: List[str]) -> pl.DataFrame:
        """股票实时状态：交易状态/ST标志。

        Returns: symbol, name_cn, is_st, status
        """
        rows = []
        for s in symbols:
            try:
                info = self._xtdata.get_instrument_detail(s)
                status = "active"
                name = ""
                if info:
                    name = info.get("InstrumentName", "")
                    if info.get("IsST", 0):
                        status = "st"
                rows.append({"symbol": s, "name_cn": name, "status": status})
            except Exception:
                rows.append({"symbol": s, "name_cn": "", "status": "unknown"})
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(rows)

    # ── QMT P1 板块与因子 ──

    # ── 数据源: QMT | xtdata.subscribe_whole_quote | 批量订阅板块 ──
    def subscribe_whole_quote(
        self, sector_codes: List[str] = None
    ) -> List[str]:
        """批量订阅板块实时行情。返回成功订阅的板块列表。

        sector_codes: ['沪深300', '上证50', '中证500']，默认沪深300
        """
        codes = sector_codes or ["沪深300"]
        result = []
        for code in codes:
            try:
                self._xtdata.subscribe_whole_quote([code])
                result.append(code)
            except Exception:
                logger.warning("板块订阅失败: %s", code)
        return result

    def get_sector_stocks(self, sector_code: str) -> list:
        """获取板块成分股列表（不触发 subscribe_whole_quote）。"""
        try:
            return self._xtdata.get_stock_list_in_sector(sector_code)
        except Exception:
            logger.warning("获取板块成分股失败: %s", sector_code)
            return []

    # ── 数据源: QMT | xtdata.get_divid_factors | 除权除息 ──
    def get_divid_factors(
        self, symbol: str, target_date: Optional[date] = None
    ) -> dict:
        """除权除息信息。返回除权除息日/送转比例/分红金额。

        Returns: {symbol, ex_date, cash_div, share_div_ratio, share_trans_ratio}
        """
        td = target_date or date.today()
        try:
            result = self._xtdata.get_divid_factors(symbol, td.strftime("%Y%m%d"))
            if result is not None and not (hasattr(result, "empty") and result.empty):
                return {
                    "symbol": symbol,
                    "ex_date": str(result.get("exDiviDate", "")),
                    "cash_div": result.get("cashDivi", 0),
                    "share_div_ratio": result.get("shareDiviRatio", 0),
                    "share_trans_ratio": result.get("shareTransRatio", 0),
                }
            logger.warning("除权除息无数据: %s", symbol)
        except AttributeError:
            logger.warning("xtdata 未提供 get_divid_factors: %s", symbol)
        except Exception:
            logger.warning("除权除息失败: %s", symbol, exc_info=True)
        return {"symbol": symbol, "ex_date": "", "cash_div": 0, "share_div_ratio": 0, "share_trans_ratio": 0}

    # ── 数据源: QMT | subscribe_whole_quote + 板块聚合 | 板块实时行情 ──
    def get_sector_realtime(
        self, sector_code: str = "沪深300"
    ) -> pl.DataFrame:
        """板块实时行情摘要：涨跌幅/领涨领跌/资金流向。

        sector_code: 沪深300 / 上证50 / 中证500 等
        Returns: symbol, name_cn, sector_code, status
        """
        try:
            stocks = self._xtdata.get_stock_list_in_sector(sector_code)
        except Exception:
            logger.warning("获取板块成分股失败: %s", sector_code)
            return pl.DataFrame()
        if not stocks:
            return pl.DataFrame()
        self.subscribe_whole_quote([sector_code])
        return pl.DataFrame([
            {"symbol": s, "name_cn": "", "sector_code": sector_code, "status": "active"}
            for s in stocks
        ])

    # ── QMT P2 ──

    # ── 数据源: QMT | get_full_tick 全市场统计 | 市场总貌 ──
    def get_market_breadth(self) -> dict:
        """市场总貌：上涨/下跌/平盘家数。P2 需全市场订阅。
        当前仅返回沪深300样本统计。
        """
        try:
            stocks = self._xtdata.get_stock_list_in_sector("沪深300")
        except Exception:
            return {"up": 0, "down": 0, "flat": 0, "total": 0}
        if not stocks:
            return {"up": 0, "down": 0, "flat": 0, "total": 0}
        ticks = self._xtdata.get_full_tick(stocks)
        up = down = flat = 0
        for s, t in ticks.items():
            if not t:
                continue
            last = t.get("lastPrice", 0)
            pre = t.get("lastSettlementPrice", 0) or t.get("lastClose", 0)
            if pre <= 0:
                flat += 1
            elif last > pre:
                up += 1
            elif last < pre:
                down += 1
            else:
                flat += 1
        return {"up": up, "down": down, "flat": flat, "total": up + down + flat}

    # ── 数据源: iFinD（QMT 无大宗交易接口）──
    def get_block_trade(
        self, symbols: List[str], start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """大宗交易明细。QMT 不支持，请使用 iFinD 数据源。"""
        raise NotImplementedError(
            "QMT SDK 不提供大宗交易接口。请使用 iFinD 数据源获取大宗交易数据"
        )

    # ── 连接管理 ──

    def close(self) -> bool:
        """断开 QMT 连接，释放资源。"""
        clean = True
        xtdata = self._xtdata
        xtdc = self._xtdc
        run_thread = self._run_thread
        subscription_ids = list(self._subscription_ids.items())
        self._xtdata = None
        self._xtdc = None
        self._run_thread = None
        self._connected = False
        self._subscribed.clear()
        self._subscription_ids.clear()
        self._subscription_callbacks.clear()
        self._subscription_failures.clear()

        if xtdata is not None:
            unsubscribe = getattr(xtdata, "unsubscribe_quote", None)
            if callable(unsubscribe):
                for (symbol, period), subscription_id in subscription_ids:
                    try:
                        unsubscribe(subscription_id)
                    except Exception:
                        clean = False
                        logger.warning(
                            "[QMT] unsubscribe_quote failed: %s %s id=%s",
                            symbol,
                            period,
                            subscription_id,
                            exc_info=True,
                        )
            try:
                # 即使 connect() 中途失败，也尝试释放可能已建立的本地连接。
                xtdata.disconnect()
            except Exception:
                clean = False
                logger.warning("[QMT] xtdata.disconnect() failed", exc_info=True)

        if xtdc is not None:
            try:
                shutdown = getattr(xtdc, "shutdown", None)
                if callable(shutdown):
                    shutdown()
                    logger.info("[QMT] xtdatacenter.shutdown() 完成")
                else:
                    clean = False
                    logger.warning("[QMT] 当前 SDK 不提供 xtdatacenter.shutdown()")
            except Exception:
                clean = False
                logger.warning("[QMT] xtdatacenter.shutdown() failed", exc_info=True)

        if run_thread and run_thread is not threading.current_thread():
            try:
                if run_thread.ident is not None:
                    run_thread.join(timeout=5)
            except Exception:
                clean = False
                logger.warning("[QMT] xtdata.run() thread join failed", exc_info=True)
            if run_thread.is_alive():
                clean = False
                logger.warning("[QMT] xtdata.run() thread did not stop within 5s")
        return clean

    @staticmethod
    def exit_clean() -> None:
        """绕过 QMT C 扩展 atexit 钩子导致的退出 segfault。

        仅用于一次性脚本：close() 完成后调用，数据已安全写入。
        长期运行的服务（Web/Airflow）不应调用此方法。
        """
        import os
        os._exit(0)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    # ── 内部方法 ──

    def _init_sdk(self) -> None:
        try:
            from xtquant import xtdatacenter as xtdc
            from xtquant import xtdata
        except ImportError:
            raise ImportError(
                "无法导入 xtquant。请确认 SDK 已安装且 sdk_path 配置正确。"
                f"当前 sys.path: {sys.path[:3]}..."
            )

        # 在任何原生初始化调用前保存句柄，确保构造中途失败也能 shutdown。
        self._xtdc = xtdc
        self._xtdata = xtdata

        if self._token:
            xtdc.set_token(self._token)
        xtdc.set_index_mirror_enabled(True)

        logger.info("[QMT] xtdc.init() 开始...")
        try:
            xtdc.init()
        except OSError as exc:
            if "58609" in str(exc):
                raise RuntimeError(
                    "QMT SDK 初始化端口 127.0.0.1:58609 已占用；"
                    "已有 qmt_poller/xtdatacenter 时禁止重复启动"
                ) from exc
            raise
        logger.info("[QMT] xtdc.init() 完成")

        logger.info("[QMT] xtdc.listen(58620-58650)...")
        port = xtdc.listen(port=(58620, 58650))[1]
        logger.info("[QMT] port=%d", port)

        xtdata.enable_hello = False
        logger.info("[QMT] xtdata.connect(port=%d)...", port)
        xtdata.connect(port=port)
        self._xtdata = xtdata
        self._connected = True
        logger.info("[QMT] 连接成功 (port=%d)", port)

    def _start_run_thread(self) -> None:
        """启动 xtdata.run() 后台线程（首次 L2 订阅时触发）。"""
        if self._run_thread and self._run_thread.is_alive():
            return
        self._run_thread = threading.Thread(target=self._xtdata.run, daemon=True)
        self._run_thread.start()
        time.sleep(0.3)

    def _download_history(
        self, symbols: List[str], period: str, start: str, end: str
    ) -> None:
        """下载历史数据到本地缓存。

        xtdata.download_history_data 官方签名仅支持单股票。
        服务器上可尝试 dir(xtdata.download_history_data) 确认是否支持 list 参数。
        """
        for s in symbols:
            try:
                self._xtdata.download_history_data(s, period, start, end)
            except Exception:
                logger.debug("下载历史数据失败: %s period=%s", s, period)

    def _subscription_retry_delay(self, attempts: int) -> tuple[float, bool]:
        if attempts >= self._subscription_circuit_failures:
            return self._subscription_circuit_cooldown_seconds, True
        delay = self._subscription_retry_base_seconds * (2 ** max(0, attempts - 1))
        return min(delay, self._subscription_retry_max_seconds), False

    def _record_subscription_failure(self, key: Tuple[str, str]) -> _SubscriptionFailure:
        previous = self._subscription_failures.get(key)
        attempts = 1 if previous is None else previous.attempts + 1
        delay, circuit_open = self._subscription_retry_delay(attempts)
        failure = _SubscriptionFailure(
            attempts=attempts,
            retry_at=time.monotonic() + delay,
            circuit_open=circuit_open,
        )
        self._subscription_failures[key] = failure
        level = logging.ERROR if circuit_open else logging.WARNING
        logger.log(
            level,
            "QMT 订阅%s: %s %s attempts=%d retry_in=%.1fs",
            "熔断" if circuit_open else "退避",
            key[0],
            key[1],
            attempts,
            delay,
        )
        return failure

    def subscription_health_snapshot(self) -> dict:
        """Return bounded circuit state without exposing callbacks or credentials."""

        now = time.monotonic()
        with self._subscription_lock:
            failures = [
                {
                    "symbol": symbol,
                    "period": period,
                    "attempts": failure.attempts,
                    "circuit_open": failure.circuit_open,
                    "retry_in_seconds": round(max(0.0, failure.retry_at - now), 3),
                }
                for (symbol, period), failure in sorted(self._subscription_failures.items())
            ]
            return {
                "subscribed_count": len(self._subscribed),
                "failure_count": len(failures),
                "circuit_open_count": sum(
                    1 for failure in failures if failure["circuit_open"]
                ),
                "failures": failures,
            }

    def _subscribe_quote(self, symbol: str, period: str, callback=None) -> int:
        key = (symbol, period)
        with self._subscription_lock:
            existing = self._subscription_ids.get(key)
            if key in self._subscribed and existing is not None:
                existing_callback = self._subscription_callbacks.get(key)
                if existing_callback is callback or callback is None:
                    return existing
                # A subscription made without a callback must never mask a
                # later native-push consumer. Replace it atomically.
                unsubscribe = getattr(self._xtdata, "unsubscribe_quote", None)
                if callable(unsubscribe):
                    unsubscribe(existing)
                self._subscribed.discard(key)
                self._subscription_ids.pop(key, None)
                self._subscription_callbacks.pop(key, None)

            failure = self._subscription_failures.get(key)
            now = time.monotonic()
            if failure is not None and now < failure.retry_at:
                state = "circuit open" if failure.circuit_open else "backoff"
                raise QMTSubscriptionBackoffError(
                    f"QMT subscription {state}: {symbol} {period}; "
                    f"retry_in={failure.retry_at - now:.1f}s"
                )

            # L2 实时数据需要 xtdata.run() 后台接收。持有锁避免多线程重复订阅。
            self._start_run_thread()
            try:
                if callback is None:
                    subscription_id = self._xtdata.subscribe_quote(symbol, period)
                else:
                    subscription_id = self._xtdata.subscribe_quote(
                        symbol,
                        period,
                        callback=callback,
                    )
                if (
                    isinstance(subscription_id, bool)
                    or not isinstance(subscription_id, Integral)
                    or subscription_id <= 0
                ):
                    raise QMTSubscriptionError(
                        f"QMT subscribe_quote returned invalid id={subscription_id!r}: "
                        f"{symbol} {period}"
                    )
            except QMTSubscriptionBackoffError:
                raise
            except Exception as exc:
                self._record_subscription_failure(key)
                if isinstance(exc, QMTSubscriptionError):
                    raise
                raise QMTSubscriptionError(
                    f"QMT subscribe_quote failed: {symbol} {period}: {exc}"
                ) from exc

            normalized_id = int(subscription_id)
            self._subscription_ids[key] = normalized_id
            self._subscription_callbacks[key] = callback
            self._subscribed.add(key)
            self._subscription_failures.pop(key, None)
            return normalized_id

    def _ensure_subscribed(self, symbol: str, period: str) -> None:
        self._subscribe_quote(symbol, period)


# ── 工具函数 ──


def _market_data_to_polars(result: Dict, is_daily: bool) -> pl.DataFrame:
    """将 xtdata.get_market_data_ex 返回值转为 polars DataFrame。

    官方返回格式: {symbol: pd.DataFrame}, DataFrame index=时间, columns=field_list。
    tick 周期时返回 {symbol: np.ndarray}。
    """
    if not result:
        return pl.DataFrame()

    all_rows: list = []
    time_key = "date" if is_daily else "datetime"

    for symbol, data in result.items():
        if data is None:
            continue
        if hasattr(data, "empty") and data.empty:
            continue

        # pandas DataFrame: index=time, columns=requested fields
        if hasattr(data, "reset_index") and hasattr(data, "columns"):
            pdf = data.reset_index()  # time index → "index" column
            if len(pdf.columns) == len(data.columns) + 1:
                pdf.columns = [time_key] + list(data.columns)
            for _, row in pdf.iterrows():
                r = {"symbol": symbol}
                for col in pdf.columns:
                    val = row[col]
                    if col == time_key:
                        try:
                            ts_str = str(int(val)) if isinstance(val, (int, float)) else str(val)
                            r[time_key] = datetime.strptime(ts_str, "%Y%m%d").date() if is_daily else datetime.strptime(ts_str, "%Y%m%d%H%M%S")
                        except (ValueError, TypeError):
                            r[time_key] = str(val)
                    else:
                        r[col] = val
                all_rows.append(r)
            continue

        # np.ndarray (tick 周期)
        rows = _ndarray_to_rows(data, symbol=symbol)
        all_rows.extend(rows)

    if not all_rows:
        return pl.DataFrame()
    return pl.DataFrame(all_rows)


def _ndarray_to_rows(arr, symbol: str = "") -> list:
    """将 numpy 结构化数组转为 dict list。"""
    if arr is None or (hasattr(arr, "__len__") and len(arr) == 0):
        return []
    import numpy as np

    if hasattr(arr, "dtype") and arr.dtype.names:
        rows = []
        for rec in arr:
            row = dict(zip(arr.dtype.names, rec.tolist() if hasattr(rec, "tolist") else rec))
            if symbol:
                row["symbol"] = symbol
            rows.append(row)
        return rows

    # 普通 ndarray
    rows = []
    for i, rec in enumerate(arr):
        row = {}
        if hasattr(rec, "dtype") and rec.dtype.names:
            row = dict(zip(rec.dtype.names, rec.tolist() if hasattr(rec, "tolist") else rec))
        elif isinstance(rec, (tuple, list)):
            row = {f"col_{j}": v for j, v in enumerate(rec)}
        else:
            row = {"value": rec}
        if symbol:
            row["symbol"] = symbol
        rows.append(row)
    return rows


def _full_tick_to_polars(raw) -> pl.DataFrame:
    """将 xtdata.get_full_tick 返回值转为 polars DataFrame。

    raw 格式: {symbol: {lastPrice, open, high, low, volume, amount,
                         upStopPrice, downStopPrice, lastSettlementPrice, time,
                         bidPrice: [5], askPrice: [5], bidVol: [5], askVol: [5], ...}}
    """
    if not raw:
        return pl.DataFrame()
    rows = []
    for symbol, tick in raw.items():
        if not tick:
            continue
        bp = tick.get("bidPrice", []) or []
        ap = tick.get("askPrice", []) or []
        bv = tick.get("bidVol", []) or []
        av = tick.get("askVol", []) or []
        row = {
            "symbol": str(symbol),
            "last_price": tick.get("lastPrice"),
            "open": tick.get("open"),
            "high": tick.get("high"),
            "low": tick.get("low"),
            "close": tick.get("lastPrice"),
            "pre_close": tick.get("lastClose") or tick.get("lastSettlementPrice"),
            "up_limit": tick.get("upStopPrice"),
            "down_limit": tick.get("downStopPrice"),
            "volume": tick.get("volume"),
            "amount": tick.get("amount"),
            "time": tick.get("time"),
        }
        for i in range(5):
            row[f"bid{i+1}_price"] = bp[i] if i < len(bp) else 0.0
            row[f"bid{i+1}_vol"] = bv[i] if i < len(bv) else 0
            row[f"ask{i+1}_price"] = ap[i] if i < len(ap) else 0.0
            row[f"ask{i+1}_vol"] = av[i] if i < len(av) else 0
        rows.append(row)
    return pl.DataFrame(rows) if rows else pl.DataFrame()
