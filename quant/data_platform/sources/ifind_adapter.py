"""iFinD 同花顺数据源适配器。

Linux (服务器/Docker)：Python SDK 原生模式，ctypes 加载 .so 库。
macOS (Mac 本地开发)：HTTP API fallback 模式，通过 refresh_token 鉴权。

Usage:
    adapter = IFindAdapter(username="YOUR_IFIND_USERNAME", password="YOUR_IFIND_PASSWORD",
                           refresh_token="...")
    bars = adapter.get_daily_bars(start_date=date(2024,1,1), end_date=date(2024,12,31))
"""

from __future__ import annotations

import logging
import platform
import time
from datetime import date, datetime
from typing import List, Optional

import polars as pl

from .base import DataSource

logger = logging.getLogger(__name__)

_IS_LINUX = platform.system() == "Linux"


class IFindAdapter(DataSource):
    """同花顺 iFinD 数据源适配器。"""

    def __init__(
        self,
        username: str = "",
        password: str = "",
        refresh_token: str = "",
        access_token: str = "",
    ):
        self._username = username
        self._password = password
        self._refresh_token = refresh_token
        self._access_token = access_token
        self._token_expiry: float = 0

        if _IS_LINUX:
            self._init_sdk()
        else:
            self._init_http()

    # === DataSource 接口 ===
    # 每个方法标注: 数据源 | SDK接口 / HTTP接口 | 数据类型

    @property
    def name(self) -> str:
        return "ifind"

    @property
    def _sdk_mode(self) -> bool:
        return _IS_LINUX

    # ── 数据源: iFinD | THS_HD 优先 / THS_HQ 降级 | 日K-OHLCV ──
    def get_daily_bars(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        adj_type: str = "0",
    ) -> pl.DataFrame:
        """日K线查询。

        Args:
            symbols: 股票代码列表
            adj_type: 复权方式 "0"=不复权 "1"=前复权 "2"=后复权
        """
        if symbols is None:
            symbols = self.get_instrument_list()["symbol"].to_list()
        start = start_date or date(2021, 1, 1)
        end = end_date or date.today()

        if _IS_LINUX:
            return self._get_daily_bars_sdk(symbols, start, end, adj_type=adj_type)
        # HTTP API: 1=不复权 2=前复权 3=后复权（SDK 用 0/1/2，需 +1 转换）
        http_adj = str(int(adj_type) + 1)
        return self._get_daily_bars_http(symbols, start, end, adj_type=http_adj)

    # ── 数据源: iFinD | THS_HF (SDK) / high_frequency (HTTP) | 分钟K-OHLCV ──
    def get_minute_bars(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        freq: str = "1min",
    ) -> pl.DataFrame:
        if symbols is None:
            symbols = self.get_instrument_list()["symbol"].to_list()
        start = start_date or date.today()
        end = end_date or date.today()

        interval_map = {"1min": "1", "5min": "5", "15min": "15", "30min": "30", "60min": "60"}
        interval = interval_map.get(freq, "1")

        if _IS_LINUX:
            return self._get_minute_bars_sdk(symbols, start, end, interval)
        return self._get_minute_bars_http(symbols, start, end, interval)

    # ── 数据源: iFinD | THS_DS (SDK) / date_sequence (HTTP) | 日期序列（指标时间序列+前向填充）──
    def get_date_sequence(
        self,
        symbols: List[str],
        indicators: str,
        start_date: date,
        end_date: date,
        fill_mode: str = "Previous",
    ) -> pl.DataFrame:
        """日期序列查询 — 一次调用获取多日基本面指标。

        替代逐日 THS_BD 循环。使用 Fill:Previous 前向填充，回测中避免未来数据。

        Args:
            symbols: 股票代码列表
            indicators: 分号分隔的指标代码，如 "ths_close_price_stock;ths_pe_ttm_stock"
            start_date/end_date: 日期范围
            fill_mode: 填充模式 Previous/Blank，默认 Previous

        示例:
            df = adapter.get_date_sequence(
                ["000001.SZ"], "ths_close_price_stock;ths_pe_ttm_stock",
                date(2023,1,1), date(2023,12,31)
            )

        SDK 调用:
            THS_DS(codes, indicators, '101', 'Fill:Previous', '2023-01-01', '2023-12-31')
            params: '101' = 日频+前复权+交易日
        """
        if _IS_LINUX:
            return self._get_date_sequence_sdk(symbols, indicators, start_date, end_date, fill_mode)
        return self._get_date_sequence_http(symbols, indicators, start_date, end_date, fill_mode)

    # ── 数据源: iFinD | THS_SS (SDK) / snap_shot (HTTP) | 日内快照/Tick数据 ──
    def get_snap_shot(
        self,
        symbols: List[str],
        indicators: str,
        start_time: str,
        end_time: str,
    ) -> pl.DataFrame:
        """日内快照/Tick数据查询。

        Args:
            symbols: 股票代码列表
            indicators: 分号分隔的指标代码
                常用: tradeDate;tradeTime;preClose;open;high;low;latest;amt;vol;amount;volume;tradeNum;dealDirection
            start_time: 起始时间 "2026-06-06 09:15:00"
            end_time: 结束时间 "2026-06-06 15:15:00"

        示例:
            df = adapter.get_snap_shot(
                ["688449.SH"],
                "tradeDate;tradeTime;preClose;open;high;low;latest;amt;vol;amount;volume;tradeNum;dealDirection",
                "2026-06-06 09:15:00",
                "2026-06-06 15:15:00",
            )
        """
        if _IS_LINUX:
            return self._get_snap_shot_sdk(symbols, indicators, start_time, end_time)
        return self._get_snap_shot_http(symbols, indicators, start_time, end_time)

    # ── 数据源: iFinD | THS_BD (SDK) / basic_data_service (HTTP) | 基本面 ──
    def get_fundamentals(
        self,
        symbols: Optional[List[str]] = None,
        report_date: Optional[date] = None,
    ) -> pl.DataFrame:
        if symbols is None:
            symbols = self.get_instrument_list()["symbol"].to_list()
        rdate = report_date or date.today()

        if _IS_LINUX:
            return self._get_fundamentals_sdk(symbols, rdate)
        return self._get_fundamentals_http(symbols, rdate)

    # ── 数据源: iFinD | THS_DP (SDK) / data_pool (HTTP) | 股票列表 ──
    def get_instrument_list(self) -> pl.DataFrame:
        if _IS_LINUX:
            return self._get_instruments_sdk()
        return self._get_instruments_http()

    # ── 数据源: iFinD | THS_Date_Query (SDK) / 工作日近似 (HTTP) | 交易日历 ──
    def get_trading_calendar(
        self,
        start_date: date,
        end_date: date,
    ) -> pl.DataFrame:
        if _IS_LINUX:
            return self._get_calendar_sdk(start_date, end_date)
        return self._get_calendar_http(start_date, end_date)

    # ── 数据源: iFinD | THS_RQ (SDK) / _ensure_token (HTTP) | 连通性检查 ──
    def get_index_bars(
        self, index_codes: List[str], start: date, end: date
    ) -> pl.DataFrame:
        """查询指数日K线。宽基指数和行业指数统一入口。

        Args:
            index_codes: 指数代码列表
                - 宽基: 000300.SH(沪深300) 000905.SH(中证500) 000016.SH(上证50)
                        399006.SZ(创业板指) 000688.SH(科创50) 399303.SZ(国证2000)
                - 行业: 801010.SI(申万电子) 801020.SI(申万医药) 等 31 个一级行业
            start/end: 日期范围
        """
        if self._sdk_mode:
            return self._get_daily_bars_sdk(index_codes, start, end, adj_type="0")
        return self._get_daily_bars_http(index_codes, start, end)

    def health_check(self) -> bool:
        try:
            symbols = ["000001.SZ"]
            if _IS_LINUX:
                result = self._call_sdk_fn(
                    "THS_RQ", symbols, "latest", "pricetype:1", "format:dataframe"
                )
                return result.errorcode == 0
            self._ensure_token()
            return self._access_token != ""
        except Exception:
            logger.warning("iFinD health_check 失败", exc_info=True)
            return False

    # ── SDK 初始化（Linux） ──

    def _init_sdk(self) -> None:
        from iFinDPy import (THS_iFinDLogin, THS_HQ, THS_HF, THS_BD,
                             THS_DP, THS_Date_Query, THS_RQ)

        ret = THS_iFinDLogin(self._username, self._password)
        if ret != 0:
            raise RuntimeError(f"iFinD SDK 登录失败，错误码: {ret}")
        self._fn_map = {
            "THS_HQ": THS_HQ, "THS_HF": THS_HF, "THS_BD": THS_BD,
            "THS_DP": THS_DP, "THS_Date_Query": THS_Date_Query, "THS_RQ": THS_RQ,
        }
        # THS_HD 新版统一行情接口（如 SDK 版本支持）
        try:
            from iFinDPy import THS_HD
            self._fn_map["THS_HD"] = THS_HD
            logger.info("iFinD SDK 已启用 THS_HD 新版行情接口")
        except ImportError:
            logger.info("iFinD SDK 不支持 THS_HD，使用 THS_HQ 替代")
        # THS_DS 日期序列 / THS_SS 日内快照（如 SDK 版本支持）
        import iFinDPy as _iFinDPy
        for fn_name in ("THS_DS", "THS_SS"):
            try:
                self._fn_map[fn_name] = getattr(_iFinDPy, fn_name)
            except AttributeError:
                logger.info("iFinD SDK 不支持 %s", fn_name)
        logger.info("iFinD SDK 登录成功")

    # ── HTTP 初始化（macOS） ──

    def _init_http(self) -> None:
        import httpx

        self._http = httpx.Client(
            base_url="https://quantapi.51ifind.com",
            headers={"Content-Type": "application/json", "ifindlang": "cn"},
            timeout=60,
        )
        if self._access_token:
            self._token_expiry = time.time() + 6 * 86400
            logger.info("iFinD HTTP API 初始化成功 (直接使用 access_token)")
        elif self._refresh_token:
            self._ensure_token()
            logger.info("iFinD HTTP API 初始化成功 (通过 refresh_token 获取)")
        else:
            logger.warning(
                "未提供 ifind_refresh_token 或 ifind_access_token，HTTP API 不可用。"
                "请在 iFinD 网页端获取 token 并写入配置文件"
            )

    def _ensure_token(self) -> None:
        if self._access_token and time.time() < self._token_expiry:
            return
        # 官方方式：Header 传递 refresh_token
        resp = self._http.post(
            "/api/v1/get_access_token",
            headers={**self._http.headers, "refresh_token": self._refresh_token},
        )
        data = resp.json()
        if data.get("errorcode") == 0:
            self._access_token = data["data"]["access_token"]
            self._token_expiry = time.time() + 6 * 86400  # 提前 1 天刷新
        else:
            raise RuntimeError(f"获取 access_token 失败: {data.get('errmsg')}")

    # ── SDK 实现 ──

    def _call_sdk_fn(self, fn_name: str, *args):
        """统一调用 iFinD SDK 函数。"""
        return self._fn_map[fn_name](*args)

    def _bd_query_safe(self, codes: str, indicators: str,
                        opt_pattern: str, column_map: dict | None = None) -> pl.DataFrame:
        """THS_BD 安全查询：批量失败(-209)时逐条重试，跳过无效指标。"""
        ind_list = indicators.split(";")
        ind_opts = ";".join([opt_pattern] * len(ind_list))
        try:
            result = self._call_sdk_fn("THS_BD", codes, indicators, ind_opts)
            if result.errorcode == 0:
                df = self._sdk_result_to_polars(result, ind_list)
                if not df.is_empty() and column_map:
                    df = df.rename(column_map, strict=False)
                return df
            if result.errorcode == -209:
                logger.info("THS_BD 批量失败(-209)，逐条重试 %d 个指标...", len(ind_list))
            else:
                logger.warning("THS_BD errorcode=%d: %s", result.errorcode, result.errmsg)
                return pl.DataFrame()
        except Exception:
            pass
        # 逐条回退
        valid_frames = []
        for idx, ind in enumerate(ind_list):
            try:
                r = self._call_sdk_fn("THS_BD", codes, ind, opt_pattern)
                if r.errorcode == 0:
                    df = self._sdk_result_to_polars(r, [ind])
                    if not df.is_empty():
                        if column_map:
                            df = df.rename(column_map, strict=False)
                        valid_frames.append(df)
                else:
                    logger.debug("THS_BD 指标 '%s' 无效，跳过", ind)
            except Exception:
                logger.debug("THS_BD 指标 '%s' 异常，跳过", ind, exc_info=True)
        if valid_frames:
            return pl.concat(valid_frames, how="diagonal_relaxed")
        return pl.DataFrame()

    def _sdk_result_to_polars(self, result, columns: List[str]) -> pl.DataFrame:
        """将 iFinD THSData 结果转为 polars DataFrame。"""
        if result.errorcode != 0:
            logger.warning(f"iFinD 返回错误(errorcode={result.errorcode}): {result.errmsg}")
            return pl.DataFrame()
        if result.data is None:
            logger.warning("iFinD 返回 data=None (可能日期区间无数据)")
            return pl.DataFrame()
        if hasattr(result.data, "empty") and result.data.empty:
            logger.warning("iFinD 返回空 DataFrame (日期区间无行情)")
            return pl.DataFrame()
        return pl.from_pandas(result.data)

    def _get_daily_bars_sdk(
        self, symbols: List[str], start: date, end: date,
        adj_type: str = "0", interval: str = "D",
    ) -> pl.DataFrame:
        """日K线 — 优先使用 THS_HD 新版接口，降级 THS_HQ。

        Args:
            symbols: 股票代码列表
            start/end: 日期范围
            adj_type: 复权方式 "0"=不复权 "1"=前复权 "2"=后复权
            interval: 周期 D=日 W=周 M=月
        """
        fn_name = "THS_HD" if "THS_HD" in self._fn_map else "THS_HQ"
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")

        if fn_name == "THS_HD":
            indicators = (
                "pre_close;open;high;low;close;vwap;chg;pct_chg;"
                "volume;amt;turn;swing_d"
            )
            options = f"CPS:{adj_type}"
            if interval != "D":
                options += f",Interval:{interval}"
            col_map = {
                "thscode": "symbol", "time": "date",
                "pre_close": "pre_close", "open": "open", "high": "high",
                "low": "low", "close": "close", "vwap": "vwap",
                "chg": "chg", "pct_chg": "pct_chg",
                "volume": "volume", "amt": "amount", "turn": "turnover",
                "swing_d": "swing",
            }
        else:
            indicators = "open,high,low,close,volume,amount,turnover"
            options = f"CPS:{adj_type}"
            col_map = {
                "thscode": "symbol", "time": "date",
                "open": "open", "high": "high", "low": "low",
                "close": "close", "volume": "volume",
                "amount": "amount", "turnover": "turnover",
            }

        all_frames = []
        batch_size = 100 if fn_name == "THS_HD" else 50
        separator = ";" if fn_name == "THS_HD" else ","

        for i in range(0, len(symbols), batch_size):
            batch = symbols[i : i + batch_size]
            codes = ",".join(batch)
            try:
                result = self._call_sdk_fn(
                    fn_name, codes, indicators, options, start_str, end_str,
                    "format:dataframe",
                )
                indicator_list = indicators.split(separator)
                df = self._sdk_result_to_polars(result, indicator_list)
                if not df.is_empty():
                    df = df.rename({k: v for k, v in col_map.items() if k in df.columns})
                    num_cols = ["open", "high", "low", "close", "volume", "amount",
                                "turnover", "vwap", "chg", "pct_chg", "swing", "pre_close"]
                    existing = set(df.columns)
                    cast_exprs = []
                    for c in num_cols:
                        if c in existing:
                            cast_exprs.append(pl.col(c).cast(pl.Float64))
                    if "symbol" in existing:
                        cast_exprs.append(pl.col("symbol").cast(pl.Utf8))
                    if "date" in existing:
                        cast_exprs.append(pl.col("date").cast(pl.Date))
                    if cast_exprs:
                        df = df.with_columns(cast_exprs)
                    all_frames.append(df)
            except Exception:
                logger.warning("SDK 拉取日K失败 %s: %s...", fn_name, codes[:50], exc_info=True)
            time.sleep(0.1)

        if not all_frames:
            return pl.DataFrame()
        return pl.concat(all_frames)

    def _get_minute_bars_sdk(
        self, symbols: List[str], start: date, end: date, interval: str
    ) -> pl.DataFrame:
        indicators = "close,volume"
        start_str = f"{start.strftime('%Y-%m-%d')} 09:30:00"
        end_str = f"{end.strftime('%Y-%m-%d')} 15:00:00"

        all_frames = []
        for i in range(0, len(symbols), 20):
            batch = symbols[i : i + 20]
            codes = ",".join(batch)
            try:
                result = self._call_sdk_fn(
                    "THS_HF", codes, indicators,
                    f"Interval:{interval},CPS:forward1",
                    start_str, end_str, "format:dataframe",
                )
                df = self._sdk_result_to_polars(result, indicators.split(","))
                if not df.is_empty():
                    df = df.rename({"thscode": "symbol", "time": "datetime",
                                    "close": "close", "volume": "volume"})
                    all_frames.append(df)
            except Exception:
                logger.warning("SDK 拉取分钟K失败: %s...", codes[:50], exc_info=True)
            time.sleep(0.1)

        if not all_frames:
            return pl.DataFrame()
        return pl.concat(all_frames)

    def _get_date_sequence_sdk(
        self, symbols: List[str], indicators: str,
        start_date: date, end_date: date, fill_mode: str = "Previous",
    ) -> pl.DataFrame:
        """THS_DS 日期序列 — 一次调用获取多日基本面指标序列。"""
        if "THS_DS" not in self._fn_map:
            logger.warning("THS_DS 不可用，降级为循环 THS_BD")
            all_frames = []
            d = start_date
            while d <= end_date:
                df = self._get_fundamentals_sdk(symbols, d)
                if not df.is_empty():
                    all_frames.append(df)
                d += __import__("datetime").timedelta(days=1)
            return pl.concat(all_frames) if all_frames else pl.DataFrame()

        start_str = start_date.strftime("%Y-%m-%d")
        end_str = end_date.strftime("%Y-%m-%d")
        codes = ",".join(symbols)

        try:
            result = self._call_sdk_fn(
                "THS_DS", codes, indicators,
                "101",                                  # 日频+前复权+交易日
                f"Fill:{fill_mode}",
                start_str, end_str,
            )
            if result.errorcode != 0:
                logger.warning("THS_DS 返回错误: %s", result.errmsg)
                return pl.DataFrame()
            if hasattr(result, "data") and result.data is not None:
                return pl.from_pandas(result.data)
            return pl.DataFrame()
        except Exception:
            logger.warning("THS_DS 调用失败: %s...", codes[:50], exc_info=True)
            return pl.DataFrame()

    def _get_date_sequence_http(
        self, symbols: List[str], indicators: str,
        start_date: date, end_date: date, fill_mode: str = "Previous",
    ) -> pl.DataFrame:
        """HTTP fallback: 降级为循环 basic_data_service。"""
        logger.warning("HTTP API 不支持 date_sequence，降级为逐日 basic_data_service")
        all_frames = []
        d = start_date
        while d <= end_date:
            df = self._get_fundamentals_http(symbols, d)
            if not df.is_empty():
                all_frames.append(df)
            d += __import__("datetime").timedelta(days=1)
        return pl.concat(all_frames) if all_frames else pl.DataFrame()

    def _get_snap_shot_sdk(
        self, symbols: List[str], indicators: str,
        start_time: str, end_time: str,
    ) -> pl.DataFrame:
        """THS_SS 日内快照 — Tick 级别行情数据。"""
        if "THS_SS" not in self._fn_map:
            logger.warning("THS_SS 不可用")
            return pl.DataFrame()

        codes = ",".join(symbols)
        try:
            # THS_SS(codes, indicators, '', start_time, end_time)
            result = self._call_sdk_fn(
                "THS_SS", codes, indicators, "",
                start_time, end_time,
                "format:dataframe",
            )
            return self._sdk_result_to_polars(result, indicators.split(";"))
        except Exception:
            logger.warning("THS_SS 调用失败: %s...", codes[:50], exc_info=True)
            return pl.DataFrame()

    def _get_snap_shot_http(
        self, symbols: List[str], indicators: str,
        start_time: str, end_time: str,
    ) -> pl.DataFrame:
        """HTTP snap_shot — 日内快照数据。"""
        data = self._http_req("/api/v1/snap_shot", {
            "codes": ",".join(symbols),
            "indicators": indicators.replace(";", ","),
            "starttime": start_time,
            "endtime": end_time,
        })
        if data.get("errorcode", 0) != 0:
            logger.warning("snap_shot HTTP 错误: %s", data.get("errmsg", ""))
            return pl.DataFrame()
        tables = data.get("tables", [])
        if not tables:
            return pl.DataFrame()
        df = pd.json_normalize(tables)
        return pl.from_pandas(df) if not df.empty else pl.DataFrame()

    def _get_fundamentals_sdk(
        self, symbols: List[str], rdate: date
    ) -> pl.DataFrame:
        indicators = (
            # ── 估值 (8) ──
            "ths_pe_ttm_stock;ths_pe_lyr_stock;ths_pe_fy1_stock;"
            "ths_pb_stock;ths_ps_ttm_stock;ths_pcf_ttm_stock;"
            "ths_ev_ebitda_stock;ths_peg_stock;"
            # ── 盈利 (8) ──
            "ths_roe_stock;ths_roa_stock;ths_roic_stock;"
            "ths_gross_profit_margin_stock;ths_net_profit_margin_stock;"
            "ths_operating_profit_margin_stock;ths_ebitda_margin_stock;"
            "ths_eps_basic_stock;"
            # ── 成长 (8) ──
            "ths_operating_revenue_yoy_stock;ths_net_profit_yoy_stock;"
            "ths_deducted_net_profit_yoy_stock;ths_operating_cf_yoy_stock;"
            "ths_operating_revenue_cagr_3y_stock;ths_net_profit_cagr_3y_stock;"
            "ths_net_asset_growth_stock;ths_total_asset_growth_stock;"
            # ── 市值股本 (6) ──
            "ths_total_mv_stock;ths_float_mv_stock;ths_free_float_mv_stock;"
            "ths_total_shares_stock;ths_float_share_ps_stock;"
            "ths_free_float_shares_stock;"
            # ── 分红 (5) ──
            "ths_dividend_yield_stock;ths_dividend_payout_ratio_stock;"
            "ths_dps_stock;ths_undistributed_profit_ps_stock;"
            "ths_surplus_reserve_ps_stock;"
            # ── 偿债 (6) ──
            "ths_debt_to_asset_ratio_stock;ths_equity_multiplier_stock;"
            "ths_current_ratio_stock;ths_quick_ratio_stock;"
            "ths_interest_bearing_debt_ratio_stock;ths_interest_coverage_stock;"
            # ── 营运 (4) ──
            "ths_inventory_turnover_stock;ths_receivables_turnover_stock;"
            "ths_total_asset_turnover_stock;ths_fixed_asset_turnover_stock;"
            # ── 现金流 (6) ──
            "ths_operating_cf_ps_stock;ths_free_cf_ps_stock;"
            "ths_operating_cf_stock;ths_investing_cf_stock;"
            "ths_financing_cf_stock;ths_fcf_to_revenue_stock"
        )
        # EDB 字段名 → DataFrame 列名映射
        column_map = {
            "thscode": "symbol",
            # 估值
            "ths_pe_ttm_stock": "pe_ttm", "ths_pe_lyr_stock": "pe_lyr",
            "ths_pe_fy1_stock": "pe_fy1", "ths_pb_stock": "pb",
            "ths_ps_ttm_stock": "ps_ttm", "ths_pcf_ttm_stock": "pcf_ttm",
            "ths_ev_ebitda_stock": "ev_ebitda", "ths_peg_stock": "peg",
            # 盈利
            "ths_roe_stock": "roe", "ths_roa_stock": "roa",
            "ths_roic_stock": "roic", "ths_gross_profit_margin_stock": "gross_margin",
            "ths_net_profit_margin_stock": "net_margin",
            "ths_operating_profit_margin_stock": "operating_margin",
            "ths_ebitda_margin_stock": "ebitda_margin",
            "ths_eps_basic_stock": "eps",
            # 成长
            "ths_operating_revenue_yoy_stock": "revenue_yoy",
            "ths_net_profit_yoy_stock": "profit_yoy",
            "ths_deducted_net_profit_yoy_stock": "deducted_profit_yoy",
            "ths_operating_cf_yoy_stock": "operating_cf_yoy",
            "ths_operating_revenue_cagr_3y_stock": "revenue_cagr_3y",
            "ths_net_profit_cagr_3y_stock": "profit_cagr_3y",
            "ths_net_asset_growth_stock": "equity_growth",
            "ths_total_asset_growth_stock": "asset_growth",
            # 市值股本
            "ths_total_mv_stock": "market_cap", "ths_float_mv_stock": "float_market_cap",
            "ths_free_float_mv_stock": "free_float_market_cap",
            "ths_total_shares_stock": "total_shares",
            "ths_float_share_ps_stock": "float_shares",
            "ths_free_float_shares_stock": "free_float_shares",
            # 分红
            "ths_dividend_yield_stock": "dividend_yield",
            "ths_dividend_payout_ratio_stock": "dividend_payout_ratio",
            "ths_dps_stock": "dps", "ths_undistributed_profit_ps_stock": "undistributed_profit_ps",
            "ths_surplus_reserve_ps_stock": "surplus_reserve_ps",
            # 偿债
            "ths_debt_to_asset_ratio_stock": "debt_ratio",
            "ths_equity_multiplier_stock": "equity_multiplier",
            "ths_current_ratio_stock": "current_ratio",
            "ths_quick_ratio_stock": "quick_ratio",
            "ths_interest_bearing_debt_ratio_stock": "interest_bearing_debt_ratio",
            "ths_interest_coverage_stock": "interest_coverage",
            # 营运
            "ths_inventory_turnover_stock": "inventory_turnover",
            "ths_receivables_turnover_stock": "receivables_turnover",
            "ths_total_asset_turnover_stock": "asset_turnover",
            "ths_fixed_asset_turnover_stock": "fixed_asset_turnover",
            # 现金流
            "ths_operating_cf_ps_stock": "operating_cf_ps",
            "ths_free_cf_ps_stock": "free_cf_ps",
            "ths_operating_cf_stock": "operating_cf",
            "ths_investing_cf_stock": "investing_cf",
            "ths_financing_cf_stock": "financing_cf",
            "ths_fcf_to_revenue_stock": "fcf_to_revenue",
        }
        date_str = rdate.strftime("%Y-%m-%d")

        all_frames = []
        for i in range(0, len(symbols), 100):
            batch = symbols[i : i + 100]
            codes = ",".join(batch)
            try:
                df = self._bd_query_safe(
                    codes, indicators, f"{date_str},100", column_map,
                )
                if not df.is_empty():
                    # 自动剔除全空列
                    valid_cols = ["symbol"]
                    for col in df.columns:
                        if col == "symbol":
                            continue
                        if df[col].null_count() < len(df):
                            valid_cols.append(col)
                    df = df.select(valid_cols)
                    df = df.with_columns(pl.lit(rdate).alias("report_date"))
                    all_frames.append(df)
            except Exception:
                logger.warning("SDK 拉取基本面失败: %s...", codes[:50], exc_info=True)
            time.sleep(0.1)

        if not all_frames:
            return pl.DataFrame()
        return pl.concat(all_frames, how="diagonal_relaxed")

    def _get_instruments_sdk(self) -> pl.DataFrame:
        today_str = date.today().strftime("%Y-%m-%d")
        # 全部A股板块代码: 001005010
        result = self._call_sdk_fn(
            "THS_DP", "block", f"{today_str};001005010",
            "date:Y,thscode:Y,security_name:Y,exchange:Y,list_date:Y",
            "format:dataframe",
        )
        if result.errorcode != 0:
            raise RuntimeError(f"获取股票列表失败: {result.errmsg}")
        df = pl.from_pandas(result.data)
        # 列名可能与文档不同，安全重命名
        rename_map = {
            "THSCODE": "symbol", "SECURITY_NAME": "name_cn",
            "EXCHANGE": "exchange", "LIST_DATE": "list_date",
        }
        df = df.rename({k: v for k, v in rename_map.items() if k in df.columns})
        existing = set(df.columns)
        select_cols = [c for c in ["symbol", "exchange", "name_cn", "list_date"] if c in existing]
        df = df.select(select_cols)
        if "status" not in df.columns:
            df = df.with_columns(pl.lit("active").alias("status"))
        return df

    def _get_calendar_sdk(self, start: date, end: date) -> pl.DataFrame:
        start_str = start.strftime("%Y%m%d")
        end_str = end.strftime("%Y%m%d")
        result = self._call_sdk_fn(
            "THS_Date_Query", "SSE", f"tradingday,DateStr:Y",
            start_str, end_str, "format:str",
        )
        if result.errorcode != 0:
            raise RuntimeError(f"获取交易日历失败: {result.errmsg}")
        dates_str = result.data
        if not dates_str:
            return pl.DataFrame(schema={"date": pl.Date, "is_trading_day": pl.Int8})
        dates = []
        for d in dates_str.split(","):
            ds = d.strip()
            try:
                dates.append(datetime.strptime(ds, "%Y%m%d").date())
            except ValueError:
                dates.append(datetime.strptime(ds, "%Y-%m-%d").date())
        return pl.DataFrame({
            "date": dates,
            "is_trading_day": [1] * len(dates),
        })

    # ── HTTP API 实现（macOS fallback） ──

    def _http_req(self, path: str, body: dict) -> dict:
        self._ensure_token()
        resp = self._http.post(
            path,
            headers={**self._http.headers, "access_token": self._access_token},
            json=body,
        )
        resp.raise_for_status()
        return resp.json()

    def _get_daily_bars_http(
        self, symbols: List[str], start: date, end: date,
        adj_type: str = "2",
    ) -> pl.DataFrame:
        """HTTP 历史行情 — CPS 值: 1=不复权 2=前复权 3=后复权（与 SDK 的 0/1/2 不同！）"""
        all_frames = []
        for i in range(0, len(symbols), 50):
            batch = symbols[i : i + 50]
            try:
                data = self._http_req("/api/v1/cmd_history_quotation", {
                    "codes": ",".join(batch),
                    "indicators": (
                        "preClose,open,high,low,close,avgPrice,"
                        "change,changeRatio,volume,amount,turnoverRatio,"
                        "ths_af_stock,ths_trading_status_stock,ths_up_and_down_status_stock"
                    ),
                    "startdate": start.strftime("%Y-%m-%d"),
                    "enddate": end.strftime("%Y-%m-%d"),
                    "functionpara": {"CPS": adj_type, "Interval": "D"},
                })
                df = _http_tables_to_polars(data, batch)
                if not df.is_empty():
                    all_frames.append(df)
            except Exception:
                logger.debug(f"HTTP 拉取日K失败: {batch[:5]}...")
            time.sleep(0.15)

        if not all_frames:
            return pl.DataFrame()
        return pl.concat(all_frames)

    def _get_minute_bars_http(
        self, symbols: List[str], start: date, end: date, interval: str
    ) -> pl.DataFrame:
        all_frames = []
        for i in range(0, len(symbols), 20):
            batch = symbols[i : i + 20]
            try:
                data = self._http_req("/api/v1/high_frequency", {
                    "codes": ",".join(batch),
                    "indicators": "close,volume",
                    "starttime": f"{start.strftime('%Y-%m-%d')} 09:30:00",
                    "endtime": f"{end.strftime('%Y-%m-%d')} 15:00:00",
                    "functionpara": {"Interval": interval, "CPS": "forward1"},
                })
                df = _http_tables_to_polars(data, batch)
                if not df.is_empty():
                    all_frames.append(df)
            except Exception:
                logger.debug(f"HTTP 拉取分钟K失败: {batch[:5]}...")
            time.sleep(0.15)

        if not all_frames:
            return pl.DataFrame()
        return pl.concat(all_frames)

    def _get_fundamentals_http(
        self, symbols: List[str], rdate: date
    ) -> pl.DataFrame:
        date_str = rdate.strftime("%Y%m%d")
        ip = [date_str, "100", date_str]
        _ind_names = [
            "ths_pe_ttm_stock", "ths_pb_stock", "ths_ps_ttm_stock", "ths_pcf_ttm_stock",
            "ths_roe_stock", "ths_roa_stock",
            "ths_gross_profit_margin_stock", "ths_net_profit_margin_stock",
            "ths_total_mv_stock", "ths_float_mv_stock",
            "ths_total_shares_stock", "ths_float_share_ps_stock",
            "ths_operating_revenue_yoy_stock", "ths_net_profit_yoy_stock",
            "ths_dividend_yield_stock",
            "ths_asset_liability_ratio_stock",
            "ths_total_liability_stock", "ths_total_assets_stock",
        ]
        indicators = [{"indicator": n, "indiparams": ip} for n in _ind_names]
        all_frames = []
        for i in range(0, len(symbols), 100):
            batch = symbols[i : i + 100]
            try:
                data = self._http_req("/api/v1/basic_data_service", {
                    "codes": ",".join(batch),
                    "indipara": indicators,
                })
                df = _http_tables_to_polars(data, batch)
                if not df.is_empty():
                    df = df.rename({
                        "ths_pe_ttm_stock": "pe_ttm",
                        "ths_pb_stock": "pb",
                        "ths_ps_ttm_stock": "ps_ttm",
                        "ths_pcf_ttm_stock": "pcf_ttm",
                        "ths_roe_stock": "roe",
                        "ths_roa_stock": "roa",
                        "ths_gross_profit_margin_stock": "gross_margin",
                        "ths_net_profit_margin_stock": "net_margin",
                        "ths_total_mv_stock": "total_mv",
                        "ths_float_mv_stock": "float_mv",
                        "ths_total_shares_stock": "total_shares",
                        "ths_float_share_ps_stock": "float_shares",
                        "ths_operating_revenue_yoy_stock": "revenue_yoy",
                        "ths_net_profit_yoy_stock": "profit_yoy",
                        "ths_dividend_yield_stock": "dividend_yield",
                        "ths_asset_liability_ratio_stock": "debt_ratio",
                        "ths_total_liability_stock": "total_liability",
                        "ths_total_assets_stock": "total_assets",
                    }, strict=False)
                    df = df.with_columns(pl.lit(rdate).alias("report_date"))
                    all_frames.append(df)
            except Exception:
                logger.warning(f"HTTP 拉取基本面失败: {batch[:5]}", exc_info=True)
            time.sleep(0.15)

        if not all_frames:
            return pl.DataFrame()
        return pl.concat(all_frames)

    # CSI300 成分股测试列表，供 HTTP 模式下 get_instrument_list 使用
    # 完整股票列表仅在 Linux SDK 模式可用（THS_DP 不支持 HTTP API）
    _TEST_SYMBOLS = [
        "000001.SZ", "000002.SZ", "000063.SZ", "000100.SZ", "000157.SZ",
        "000333.SZ", "000338.SZ", "000408.SZ", "000425.SZ", "000538.SZ",
        "000568.SZ", "000596.SZ", "000625.SZ", "000651.SZ", "000661.SZ",
        "000725.SZ", "000768.SZ", "000776.SZ", "000786.SZ", "000800.SZ",
        "000858.SZ", "000876.SZ", "000895.SZ", "000938.SZ", "000963.SZ",
        "000977.SZ", "002001.SZ", "002027.SZ", "002049.SZ", "002142.SZ",
        "002230.SZ", "002241.SZ", "002304.SZ", "002352.SZ", "002415.SZ",
        "002459.SZ", "002460.SZ", "002466.SZ", "002475.SZ", "002594.SZ",
        "002601.SZ", "002714.SZ", "002736.SZ", "002916.SZ", "003816.SZ",
        "300015.SZ", "300059.SZ", "300124.SZ", "300274.SZ", "300308.SZ",
        "300316.SZ", "300347.SZ", "300394.SZ", "300408.SZ", "300413.SZ",
        "300433.SZ", "300442.SZ", "300450.SZ", "300498.SZ", "300502.SZ",
        "300529.SZ", "300661.SZ", "300750.SZ", "300751.SZ", "300760.SZ",
        "300896.SZ", "300919.SZ", "300957.SZ", "300979.SZ", "300999.SZ",
        "600000.SH", "600009.SH", "600010.SH", "600015.SH", "600016.SH",
        "600019.SH", "600025.SH", "600028.SH", "600030.SH", "600031.SH",
        "600036.SH", "600048.SH", "600050.SH", "600085.SH", "600089.SH",
        "600104.SH", "600111.SH", "600118.SH", "600150.SH", "600176.SH",
        "600183.SH", "600196.SH", "600276.SH", "600309.SH", "600346.SH",
        "600406.SH", "600436.SH", "600438.SH", "600482.SH", "600519.SH",
        "600570.SH", "600585.SH", "600588.SH", "600690.SH", "600745.SH",
        "600809.SH", "600837.SH", "600887.SH", "600893.SH", "600900.SH",
        "600905.SH", "600919.SH", "600941.SH", "601006.SH", "601012.SH",
        "601088.SH", "601111.SH", "601117.SH", "601138.SH", "601166.SH",
        "601211.SH", "601225.SH", "601288.SH", "601318.SH", "601328.SH",
        "601336.SH", "601390.SH", "601398.SH", "601600.SH", "601601.SH",
        "601618.SH", "601628.SH", "601633.SH", "601658.SH", "601668.SH",
        "601669.SH", "601688.SH", "601698.SH", "601728.SH", "601766.SH",
        "601800.SH", "601808.SH", "601816.SH", "601818.SH", "601857.SH",
        "601868.SH", "601877.SH", "601878.SH", "601881.SH", "601888.SH",
        "601899.SH", "601919.SH", "601939.SH", "601985.SH", "601988.SH",
        "601995.SH", "603160.SH", "603259.SH", "603260.SH", "603288.SH",
        "603369.SH", "603392.SH", "603501.SH", "603589.SH", "603596.SH",
        "603833.SH", "603899.SH", "603939.SH", "603986.SH", "605117.SH",
        "605499.SH", "688005.SH", "688008.SH", "688009.SH", "688012.SH",
        "688036.SH", "688111.SH", "688169.SH", "688185.SH", "688187.SH",
        "688223.SH", "688271.SH", "688303.SH", "688385.SH", "688396.SH",
        "688561.SH", "688599.SH", "688608.SH", "688981.SH",
    ]

    def _get_instruments_http(self) -> pl.DataFrame:
        """通过 data_pool 专题报表获取全 A 股列表。

        报表 p03425: 沪深A股 + 北交所
        blockname 001005010: 全部A股板块
        """
        today_str = date.today().strftime("%Y%m%d")
        try:
            data = self._http_req("/api/v1/data_pool", {
                "reportname": "p03425",
                "functionpara": {
                    "date": today_str,
                    "blockname": "001005010",
                    "iv_type": "allcontract",
                },
                "outputpara": "p03291_f001:Y,p03291_f002:Y,p03291_f003:Y,p03291_f004:Y",
            })
            tables = data.get("tables", [])
            if not tables:
                raise RuntimeError("data_pool 返回空 tables")
            # tables 结构: [{p03291_f001: [...], p03291_f002: [...], ...}]
            tbl = tables[0]
            symbols = tbl.get("p03291_f002", [])
            names = tbl.get("p03291_f003", [])
            exchanges = tbl.get("p03291_f004", [])
            if not symbols:
                raise RuntimeError("data_pool 返回空股票列表")
            return pl.DataFrame({
                "symbol": symbols,
                "exchange": ["SSE" if str(e).startswith("6") or str(e).startswith("9") else "SZSE" for e in exchanges],
                "name_cn": names,
                "list_date": [date(2000, 1, 1)] * len(symbols),
                "status": ["active"] * len(symbols),
            })
        except Exception as e:
            logger.warning("data_pool 获取全A股列表失败: %s，降级为 CSI300 测试列表", e)
            return pl.DataFrame({
                "symbol": self._TEST_SYMBOLS,
                "exchange": ["SZSE" if s.endswith(".SZ") else "SSE" for s in self._TEST_SYMBOLS],
                "name_cn": ["" for _ in self._TEST_SYMBOLS],
                "list_date": [date(2000, 1, 1) for _ in self._TEST_SYMBOLS],
                "status": ["active" for _ in self._TEST_SYMBOLS],
        })

    def _get_calendar_http(self, start: date, end: date) -> pl.DataFrame:
        # HTTP API 的 date_sequence 端点格式复杂，使用本地近似
        # Weekday = trading day，不精确但在开发阶段可用
        logger.warning("HTTP API 交易日历不可用，使用工作日近似。完整日历请在 Linux SDK 模式获取。")
        from datetime import timedelta

        dates = []
        cur = start
        while cur <= end:
            if cur.weekday() < 5:  # Mon-Fri
                dates.append(cur)
            cur += timedelta(days=1)
        return pl.DataFrame({
            "date": dates,
            "is_trading_day": [1] * len(dates),
        })

    # ── T3 资金面（THS_BD EDB 指标，日频）──

    def get_northbound_flow(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """北向资金流向（沪深港通）。

        symbols=None → 市场级（沪股通/深股通当日+累计净买入）。
        symbols=list → 个股级（持股比例、持股市值、净买入）。

        Returns columns: date + 市场字段, 或 symbol + date + 个股字段。
        """
        start = start_date or date.today()
        end = end_date or date.today()
        if _IS_LINUX:
            return self._get_northbound_sdk(symbols, start, end)
        return self._get_northbound_http(symbols, start, end)

    def get_margin_trading(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """融资融券明细（融资余额/买入/偿还 + 融券余量/卖出/偿还）。

        Returns columns: symbol, date, margin_balance, margin_buy,
                         margin_repay, short_volume, short_sell, short_repay。
        """
        syms = symbols or []
        start = start_date or date.today()
        end = end_date or date.today()
        if _IS_LINUX:
            return self._get_margin_sdk(syms, start, end)
        return self._get_margin_http(syms, start, end)

    def get_dragon_tiger(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """龙虎榜（上榜原因 + 前五买卖席位明细）。

        Returns: symbol, date, reason, buy_amount, sell_amount, net_amount,
                 buy_seats: [{rank, name, amount, pct}],
                 sell_seats: [{rank, name, amount, pct}]。
        """
        syms = symbols or []
        start = start_date or date.today()
        end = end_date or date.today()
        if _IS_LINUX:
            return self._get_dragon_tiger_sdk(syms, start, end)
        return self._get_dragon_tiger_http(syms, start, end)

    def get_block_trade(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """大宗交易明细（成交价/量/额 + 折溢价率 + 买卖营业部）。

        Returns: symbol, date, price, volume, amount, premium_pct,
                 buy_broker, sell_broker。
        """
        syms = symbols or []
        start = start_date or date.today()
        end = end_date or date.today()
        if _IS_LINUX:
            return self._get_block_trade_sdk(syms, start, end)
        return self._get_block_trade_http(syms, start, end)

    def get_insider_trade(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """股东增减持（高管/大股东变动方向、数量、均价、原因）。

        Returns: symbol, change_date, holder_name, holder_type, direction,
                 volume, avg_price, hold_pct_after, reason。
        """
        syms = symbols or []
        start = start_date or date.today()
        end = end_date or date.today()
        if _IS_LINUX:
            return self._get_insider_trade_sdk(syms, start, end)
        return self._get_insider_trade_http(syms, start, end)

    # ── T3 SDK 实现（复用 THS_BD 模板）──

    def _get_northbound_sdk(self, symbols, start, end):
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")
        if symbols:
            indicators = (
                "ths_northbound_hold_pct_stock;"
                "ths_northbound_hold_value_stock;"
                "ths_northbound_net_buy_stock"
            )
            return self._bd_batch_query(symbols, indicators, start_str, end_str,
                                        rename_map={"thscode": "symbol"})
        indicators = (
            "ths_northbound_sh_netflow_stock;"
            "ths_northbound_sz_netflow_stock;"
            "ths_northbound_sh_cumulative_stock;"
            "ths_northbound_sz_cumulative_stock"
        )
        df = self._bd_query_safe(
            "000001.SZ", indicators, f"{start_str},{end_str}",
        )
        if df.is_empty():
            return pl.DataFrame()
        if "time" in df.columns:
            df = df.rename({"time": "date"})
        if "thscode" in df.columns:
            df = df.drop("thscode")
        return df

    def _get_margin_sdk(self, symbols, start, end):
        indicators = (
            "ths_margin_balance_stock;"
            "ths_margin_buy_amount_stock;"
            "ths_margin_repay_amount_stock;"
            "ths_short_volume_stock;"
            "ths_short_sell_amount_stock;"
            "ths_short_repay_amount_stock"
        )
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")
        rename = {
            "thscode": "symbol",
            "ths_margin_balance_stock": "margin_balance",
            "ths_margin_buy_amount_stock": "margin_buy",
            "ths_margin_repay_amount_stock": "margin_repay",
            "ths_short_volume_stock": "short_volume",
            "ths_short_sell_amount_stock": "short_sell",
            "ths_short_repay_amount_stock": "short_repay",
        }
        return self._bd_batch_query(symbols, indicators, start_str, end_str, rename)

    def _get_dragon_tiger_sdk(self, symbols, start, end):
        indicators = (
            "ths_dragon_tiger_reason_stock;"
            "ths_dragon_tiger_buy_amount_stock;"
            "ths_dragon_tiger_sell_amount_stock;"
            "ths_dragon_tiger_net_amount_stock;"
            "ths_dragon_tiger_buy_seat1_name_stock;"
            "ths_dragon_tiger_buy_seat1_amount_stock;"
            "ths_dragon_tiger_buy_seat2_name_stock;"
            "ths_dragon_tiger_buy_seat2_amount_stock;"
            "ths_dragon_tiger_buy_seat3_name_stock;"
            "ths_dragon_tiger_buy_seat3_amount_stock;"
            "ths_dragon_tiger_buy_seat4_name_stock;"
            "ths_dragon_tiger_buy_seat4_amount_stock;"
            "ths_dragon_tiger_buy_seat5_name_stock;"
            "ths_dragon_tiger_buy_seat5_amount_stock;"
            "ths_dragon_tiger_sell_seat1_name_stock;"
            "ths_dragon_tiger_sell_seat1_amount_stock;"
            "ths_dragon_tiger_sell_seat2_name_stock;"
            "ths_dragon_tiger_sell_seat2_amount_stock;"
            "ths_dragon_tiger_sell_seat3_name_stock;"
            "ths_dragon_tiger_sell_seat3_amount_stock;"
            "ths_dragon_tiger_sell_seat4_name_stock;"
            "ths_dragon_tiger_sell_seat4_amount_stock;"
            "ths_dragon_tiger_sell_seat5_name_stock;"
            "ths_dragon_tiger_sell_seat5_amount_stock"
        )
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")
        df = self._bd_batch_query(symbols, indicators, start_str, end_str,
                                  rename_map={"thscode": "symbol"})
        if df.is_empty():
            return pl.DataFrame()
        return _fold_dragon_tiger_seats(df)

    def _get_block_trade_sdk(self, symbols, start, end):
        indicators = (
            "ths_block_trade_price_stock;"
            "ths_block_trade_volume_stock;"
            "ths_block_trade_amount_stock;"
            "ths_block_trade_premium_pct_stock;"
            "ths_block_trade_buy_broker_stock;"
            "ths_block_trade_sell_broker_stock"
        )
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")
        rename = {
            "thscode": "symbol",
            "ths_block_trade_price_stock": "price",
            "ths_block_trade_volume_stock": "volume",
            "ths_block_trade_amount_stock": "amount",
            "ths_block_trade_premium_pct_stock": "premium_pct",
            "ths_block_trade_buy_broker_stock": "buy_broker",
            "ths_block_trade_sell_broker_stock": "sell_broker",
        }
        return self._bd_batch_query(symbols, indicators, start_str, end_str, rename)

    def _get_insider_trade_sdk(self, symbols, start, end):
        indicators = (
            "ths_insider_holder_name_stock;"
            "ths_insider_holder_type_stock;"
            "ths_insider_direction_stock;"
            "ths_insider_volume_stock;"
            "ths_insider_avg_price_stock;"
            "ths_insider_hold_pct_after_stock;"
            "ths_insider_reason_stock"
        )
        start_str = start.strftime("%Y-%m-%d")
        end_str = end.strftime("%Y-%m-%d")
        rename = {
            "thscode": "symbol",
            "ths_insider_holder_name_stock": "holder_name",
            "ths_insider_holder_type_stock": "holder_type",
            "ths_insider_direction_stock": "direction",
            "ths_insider_volume_stock": "volume",
            "ths_insider_avg_price_stock": "avg_price",
            "ths_insider_hold_pct_after_stock": "hold_pct_after",
            "ths_insider_reason_stock": "reason",
        }
        return self._bd_batch_query(symbols, indicators, start_str, end_str, rename)

    def _bd_batch_query(self, symbols, indicators, start_str, end_str, rename_map=None):
        """THS_BD 批量查询通用模板。"""
        all_frames = []
        for i in range(0, len(symbols), 100):
            batch = symbols[i:i + 100]
            codes = ",".join(batch)
            try:
                df = self._bd_query_safe(
                    codes, indicators, f"{start_str},{end_str}", rename_map,
                )
                if not df.is_empty():
                    if "time" in df.columns:
                        df = df.rename({"time": "date"})
                    all_frames.append(df)
            except Exception:
                logger.warning("THS_BD 批量查询失败: %s...", codes[:50], exc_info=True)
            time.sleep(0.1)
        return pl.concat(all_frames) if all_frames else pl.DataFrame()

    # ── T3 HTTP 实现（macOS fallback，复用 basic_data_service 模板）──

    def _get_northbound_http(self, symbols, start, end):
        if symbols:
            indic = [
                {"indicator": "ths_northbound_hold_pct_stock", "indiparams": [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]},
                {"indicator": "ths_northbound_hold_value_stock", "indiparams": [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]},
                {"indicator": "ths_northbound_net_buy_stock", "indiparams": [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]},
            ]
            return self._edb_http_batch(symbols, indic).rename(
                {"thscode": "symbol"}, strict=False)
        indic = [
            {"indicator": "ths_northbound_sh_netflow_stock", "indiparams": [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]},
            {"indicator": "ths_northbound_sz_netflow_stock", "indiparams": [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]},
            {"indicator": "ths_northbound_sh_cumulative_stock", "indiparams": [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]},
            {"indicator": "ths_northbound_sz_cumulative_stock", "indiparams": [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]},
        ]
        return self._edb_http_batch(["000001.SZ"], indic)

    def _get_margin_http(self, symbols, start, end):
        ip = [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]
        indic = [
            {"indicator": "ths_margin_balance_stock", "indiparams": ip},
            {"indicator": "ths_margin_buy_amount_stock", "indiparams": ip},
            {"indicator": "ths_margin_repay_amount_stock", "indiparams": ip},
            {"indicator": "ths_short_volume_stock", "indiparams": ip},
            {"indicator": "ths_short_sell_amount_stock", "indiparams": ip},
            {"indicator": "ths_short_repay_amount_stock", "indiparams": ip},
        ]
        return self._edb_http_batch(symbols, indic).rename({
            "ths_margin_balance_stock": "margin_balance",
            "ths_margin_buy_amount_stock": "margin_buy",
            "ths_margin_repay_amount_stock": "margin_repay",
            "ths_short_volume_stock": "short_volume",
            "ths_short_sell_amount_stock": "short_sell",
            "ths_short_repay_amount_stock": "short_repay",
        }, strict=False)

    def _get_dragon_tiger_http(self, symbols, start, end):
        ip = [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]
        seat_indicators = []
        for side in ["buy", "sell"]:
            for n in range(1, 6):
                seat_indicators.append(
                    {"indicator": f"ths_dragon_tiger_{side}_seat{n}_name_stock", "indiparams": ip})
                seat_indicators.append(
                    {"indicator": f"ths_dragon_tiger_{side}_seat{n}_amount_stock", "indiparams": ip})
        base = [
            {"indicator": "ths_dragon_tiger_reason_stock", "indiparams": ip},
            {"indicator": "ths_dragon_tiger_buy_amount_stock", "indiparams": ip},
            {"indicator": "ths_dragon_tiger_sell_amount_stock", "indiparams": ip},
            {"indicator": "ths_dragon_tiger_net_amount_stock", "indiparams": ip},
        ]
        df = self._edb_http_batch(symbols, base + seat_indicators)
        if df.is_empty():
            return pl.DataFrame()
        return _fold_dragon_tiger_seats(df)

    def _get_block_trade_http(self, symbols, start, end):
        ip = [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]
        indic = [
            {"indicator": "ths_block_trade_price_stock", "indiparams": ip},
            {"indicator": "ths_block_trade_volume_stock", "indiparams": ip},
            {"indicator": "ths_block_trade_amount_stock", "indiparams": ip},
            {"indicator": "ths_block_trade_premium_pct_stock", "indiparams": ip},
            {"indicator": "ths_block_trade_buy_broker_stock", "indiparams": ip},
            {"indicator": "ths_block_trade_sell_broker_stock", "indiparams": ip},
        ]
        return self._edb_http_batch(symbols, indic).rename({
            "ths_block_trade_price_stock": "price",
            "ths_block_trade_volume_stock": "volume",
            "ths_block_trade_amount_stock": "amount",
            "ths_block_trade_premium_pct_stock": "premium_pct",
            "ths_block_trade_buy_broker_stock": "buy_broker",
            "ths_block_trade_sell_broker_stock": "sell_broker",
        }, strict=False)

    def _get_insider_trade_http(self, symbols, start, end):
        ip = [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]
        indic = [
            {"indicator": "ths_insider_holder_name_stock", "indiparams": ip},
            {"indicator": "ths_insider_holder_type_stock", "indiparams": ip},
            {"indicator": "ths_insider_direction_stock", "indiparams": ip},
            {"indicator": "ths_insider_volume_stock", "indiparams": ip},
            {"indicator": "ths_insider_avg_price_stock", "indiparams": ip},
            {"indicator": "ths_insider_hold_pct_after_stock", "indiparams": ip},
            {"indicator": "ths_insider_reason_stock", "indiparams": ip},
        ]
        return self._edb_http_batch(symbols, indic).rename({
            "ths_insider_holder_name_stock": "holder_name",
            "ths_insider_holder_type_stock": "holder_type",
            "ths_insider_direction_stock": "direction",
            "ths_insider_volume_stock": "volume",
            "ths_insider_avg_price_stock": "avg_price",
            "ths_insider_hold_pct_after_stock": "hold_pct_after",
            "ths_insider_reason_stock": "reason",
        }, strict=False)

    def _edb_http_batch(self, symbols, indicators):
        """EDB HTTP basic_data_service 批量查询通用模板。"""
        all_frames = []
        for i in range(0, len(symbols), 100):
            batch = symbols[i:i + 100]
            try:
                data = self._http_req("/api/v1/basic_data_service", {
                    "codes": ",".join(batch),
                    "indipara": indicators,
                })
                df = _http_tables_to_polars(data, batch)
                if not df.is_empty():
                    all_frames.append(df)
            except Exception:
                logger.warning("EDB HTTP 查询失败: %s...", ",".join(batch[:5]), exc_info=True)
            time.sleep(0.15)
        return pl.concat(all_frames) if all_frames else pl.DataFrame()

    # ── T4/T5 参考 + 事件（THS_BD，复用 _bd_batch_query / _edb_http_batch 模板）──

    def get_industry_classification(self, symbols):
        """行业分类（申万一级/二级 + 中信一级 + GICS）。

        Returns: symbol, sw_l1, sw_l2, citics_l1, gics。
        """
        indicators = (
            "ths_sw_industry_l1_stock;"
            "ths_sw_industry_l2_stock;"
            "ths_citics_industry_l1_stock;"
            "ths_gics_industry_stock"
        )
        if _IS_LINUX:
            today = date.today().strftime("%Y-%m-%d")
            return self._bd_batch_query(symbols, indicators, today, today,
                                        rename_map={
                                            "thscode": "symbol",
                                            "ths_sw_industry_l1_stock": "sw_l1",
                                            "ths_sw_industry_l2_stock": "sw_l2",
                                            "ths_citics_industry_l1_stock": "citics_l1",
                                            "ths_gics_industry_stock": "gics",
                                        })
        return self._get_industry_http(symbols)

    def get_performance_forecast(self, symbols, start_date, end_date):
        """业绩预告（预增/预减/扭亏/亏损等 + 净利润区间 + 变动幅度）。

        Returns: symbol, report_period, forecast_type, net_profit_lower,
                 net_profit_upper, change_pct_lower, change_pct_upper, summary。
        """
        indicators = (
            "ths_performance_forecast_type_stock;"
            "ths_performance_forecast_net_profit_lower_stock;"
            "ths_performance_forecast_net_profit_upper_stock;"
            "ths_performance_forecast_change_pct_lower_stock;"
            "ths_performance_forecast_change_pct_upper_stock;"
            "ths_performance_forecast_summary_stock"
        )
        start_str = start_date.strftime("%Y-%m-%d")
        end_str = end_date.strftime("%Y-%m-%d")
        rename = {
            "thscode": "symbol",
            "ths_performance_forecast_type_stock": "forecast_type",
            "ths_performance_forecast_net_profit_lower_stock": "net_profit_lower",
            "ths_performance_forecast_net_profit_upper_stock": "net_profit_upper",
            "ths_performance_forecast_change_pct_lower_stock": "change_pct_lower",
            "ths_performance_forecast_change_pct_upper_stock": "change_pct_upper",
            "ths_performance_forecast_summary_stock": "summary",
        }
        if _IS_LINUX:
            return self._bd_batch_query(symbols, indicators, start_str, end_str, rename)
        return self._get_performance_forecast_http(symbols, start_date, end_date)

    def get_dividend_plan(self, symbols, start_date, end_date):
        """分红方案（每10股派息/送股/转增 + 除权日 + 登记日 + 实施状态）。

        只返回结构化数值，不返回格式化文本（前端自行拼接显示字符串）。
        """
        indicators = (
            "ths_dividend_cash_per_10_stock;"
            "ths_dividend_share_per_10_stock;"
            "ths_dividend_transfer_per_10_stock;"
            "ths_dividend_ex_date_stock;"
            "ths_dividend_record_date_stock;"
            "ths_dividend_status_stock"
        )
        start_str = start_date.strftime("%Y-%m-%d")
        end_str = end_date.strftime("%Y-%m-%d")
        rename = {
            "thscode": "symbol",
            "ths_dividend_cash_per_10_stock": "cash_per_10",
            "ths_dividend_share_per_10_stock": "share_per_10",
            "ths_dividend_transfer_per_10_stock": "transfer_per_10",
            "ths_dividend_ex_date_stock": "ex_date",
            "ths_dividend_record_date_stock": "record_date",
            "ths_dividend_status_stock": "status",
        }
        if _IS_LINUX:
            return self._bd_batch_query(symbols, indicators, start_str, end_str, rename)
        return self._get_dividend_plan_http(symbols, start_date, end_date)

    def get_ipo_info(self, start_date, end_date):
        """IPO 信息（发行价/市盈率/发行量/中签率/首日表现）。

        不需要 symbols——按日期范围查全市场 IPO。
        """
        indicators = (
            "ths_ipo_issue_price_stock;"
            "ths_ipo_issue_pe_stock;"
            "ths_ipo_issue_shares_stock;"
            "ths_ipo_online_win_rate_stock;"
            "ths_ipo_offline_win_rate_stock;"
            "ths_ipo_first_day_open_stock;"
            "ths_ipo_first_day_change_pct_stock"
        )
        start_str = start_date.strftime("%Y-%m-%d")
        end_str = end_date.strftime("%Y-%m-%d")
        rename = {
            "thscode": "symbol",
            "ths_ipo_issue_price_stock": "issue_price",
            "ths_ipo_issue_pe_stock": "issue_pe",
            "ths_ipo_issue_shares_stock": "issue_shares",
            "ths_ipo_online_win_rate_stock": "online_win_rate",
            "ths_ipo_offline_win_rate_stock": "offline_win_rate",
            "ths_ipo_first_day_open_stock": "first_day_open",
            "ths_ipo_first_day_change_pct_stock": "first_day_change_pct",
        }
        if _IS_LINUX:
            return self._bd_batch_query(
                ["000001.SZ"], indicators, start_str, end_str, rename)
        return self._get_ipo_info_http(start_date, end_date)

    # ── T4/T5 HTTP fallback ──

    def _get_industry_http(self, symbols):
        today_str = date.today().strftime("%Y%m%d")
        ip = [today_str, "100", today_str]
        indic = [
            {"indicator": "ths_sw_industry_l1_stock", "indiparams": ip},
            {"indicator": "ths_sw_industry_l2_stock", "indiparams": ip},
            {"indicator": "ths_citics_industry_l1_stock", "indiparams": ip},
            {"indicator": "ths_gics_industry_stock", "indiparams": ip},
        ]
        return self._edb_http_batch(symbols, indic).rename({
            "thscode": "symbol",
            "ths_sw_industry_l1_stock": "sw_l1",
            "ths_sw_industry_l2_stock": "sw_l2",
            "ths_citics_industry_l1_stock": "citics_l1",
            "ths_gics_industry_stock": "gics",
        }, strict=False)

    def _get_performance_forecast_http(self, symbols, start, end):
        ip = [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]
        indic = [
            {"indicator": "ths_performance_forecast_type_stock", "indiparams": ip},
            {"indicator": "ths_performance_forecast_net_profit_lower_stock", "indiparams": ip},
            {"indicator": "ths_performance_forecast_net_profit_upper_stock", "indiparams": ip},
            {"indicator": "ths_performance_forecast_change_pct_lower_stock", "indiparams": ip},
            {"indicator": "ths_performance_forecast_change_pct_upper_stock", "indiparams": ip},
            {"indicator": "ths_performance_forecast_summary_stock", "indiparams": ip},
        ]
        return self._edb_http_batch(symbols, indic).rename({
            "ths_performance_forecast_type_stock": "forecast_type",
            "ths_performance_forecast_net_profit_lower_stock": "net_profit_lower",
            "ths_performance_forecast_net_profit_upper_stock": "net_profit_upper",
            "ths_performance_forecast_change_pct_lower_stock": "change_pct_lower",
            "ths_performance_forecast_change_pct_upper_stock": "change_pct_upper",
            "ths_performance_forecast_summary_stock": "summary",
        }, strict=False)

    def _get_dividend_plan_http(self, symbols, start, end):
        ip = [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]
        indic = [
            {"indicator": "ths_dividend_cash_per_10_stock", "indiparams": ip},
            {"indicator": "ths_dividend_share_per_10_stock", "indiparams": ip},
            {"indicator": "ths_dividend_transfer_per_10_stock", "indiparams": ip},
            {"indicator": "ths_dividend_ex_date_stock", "indiparams": ip},
            {"indicator": "ths_dividend_record_date_stock", "indiparams": ip},
            {"indicator": "ths_dividend_status_stock", "indiparams": ip},
        ]
        return self._edb_http_batch(symbols, indic).rename({
            "ths_dividend_cash_per_10_stock": "cash_per_10",
            "ths_dividend_share_per_10_stock": "share_per_10",
            "ths_dividend_transfer_per_10_stock": "transfer_per_10",
            "ths_dividend_ex_date_stock": "ex_date",
            "ths_dividend_record_date_stock": "record_date",
            "ths_dividend_status_stock": "status",
        }, strict=False)

    def _get_ipo_info_http(self, start, end):
        ip = [start.strftime("%Y%m%d"), "100", end.strftime("%Y%m%d")]
        indic = [
            {"indicator": "ths_ipo_issue_price_stock", "indiparams": ip},
            {"indicator": "ths_ipo_issue_pe_stock", "indiparams": ip},
            {"indicator": "ths_ipo_issue_shares_stock", "indiparams": ip},
            {"indicator": "ths_ipo_online_win_rate_stock", "indiparams": ip},
            {"indicator": "ths_ipo_offline_win_rate_stock", "indiparams": ip},
            {"indicator": "ths_ipo_first_day_open_stock", "indiparams": ip},
            {"indicator": "ths_ipo_first_day_change_pct_stock", "indiparams": ip},
        ]
        return self._edb_http_batch(["000001.SZ"], indic).rename({
            "ths_ipo_issue_price_stock": "issue_price",
            "ths_ipo_issue_pe_stock": "issue_pe",
            "ths_ipo_issue_shares_stock": "issue_shares",
            "ths_ipo_online_win_rate_stock": "online_win_rate",
            "ths_ipo_offline_win_rate_stock": "offline_win_rate",
            "ths_ipo_first_day_open_stock": "first_day_open",
            "ths_ipo_first_day_change_pct_stock": "first_day_change_pct",
        }, strict=False)

    # ── 日期偏移（THS_Date_Offset / get_trade_dates with offset）──
    def get_date_offset(
        self,
        market_code: str = "212001",
        date_type: str = "0",
        period: str = "D",
        offset: str = "-1",
        date_format: str = "0",
        base_date: Optional[date] = None,
    ) -> list[str]:
        """日期偏移计算。例如：前推 5 个交易日。

        Args:
            market_code: 交易所代码 212001=上交所 212100=深交所
            date_type: 0=交易日 1=日历日 2=工作日
            period: D=日 W=周 M=月 Q=季 S=半年 Y=年
            offset: 前推负数(如-5) 后推正数(如+5)
            date_format: 0=YYYY-MM-DD 1=YYYY/MM/DD 2=YYYYMMDD
            base_date: 基准日期，默认今天

        Returns: 日期字符串列表
        """
        base = (base_date or date.today()).strftime("%Y-%m-%d")
        if self._sdk_mode:
            return self._get_date_offset_sdk(market_code, date_type, period, offset, date_format, base)
        return self._get_date_offset_http(market_code, date_type, period, offset, date_format, base)

    def _get_date_offset_sdk(self, market_code, date_type, period, offset, date_format, base_date):
        if "THS_Date_Offset" not in self._fn_map:
            from iFinDPy import THS_Date_Offset
            self._fn_map["THS_Date_Offset"] = THS_Date_Offset
        options = f"dateType:{date_type},period:{period},offset:{offset},dateFormat:{date_format},output:sequencedate"
        result = self._call_sdk_fn("THS_Date_Offset", market_code, options, base_date, "format:json")
        if result.errorcode != 0:
            return [base_date]
        return result.data if isinstance(result.data, list) else [base_date]

    def _get_date_offset_http(self, market_code, date_type, period, offset, date_format, base_date):
        try:
            data = self._http_req("/api/v1/get_trade_dates", {
                "marketcode": market_code,
                "functionpara": {
                    "dateType": date_type, "period": period,
                    "offset": offset, "dateFormat": date_format,
                    "output": "sequencedate",
                },
                "startdate": base_date,
            })
            tables = data.get("tables", [])
            return [t["time"] for t in tables] if tables else [base_date]
        except Exception:
            return [base_date]

    # ── 智能选股（THS_WC / smart_stock_picking）──
    def smart_stock_picking(self, query: str, search_type: str = "stock") -> pl.DataFrame:
        """自然语言智能选股。不消耗数据流量。

        Args:
            query: 自然语言查询，如 "主力资金流向"、"股性评分"、"涨跌幅"
            search_type: stock / bond / fund

        Returns: 符合条件的股票列表 DataFrame
        """
        if self._sdk_mode:
            return self._smart_stock_sdk(query, search_type)
        return self._smart_stock_http(query, search_type)

    def _smart_stock_sdk(self, query, search_type):
        if "THS_WC" not in self._fn_map:
            from iFinDPy import THS_WC
            self._fn_map["THS_WC"] = THS_WC
        result = self._call_sdk_fn("THS_WC", query, search_type)
        if result.errorcode != 0:
            logger.warning("智能选股失败: %s", result.errmsg)
            return pl.DataFrame()
        if result.data is not None:
            return pl.from_pandas(result.data)
        return pl.DataFrame()

    def _smart_stock_http(self, query, search_type):
        try:
            data = self._http_req("/api/v1/smart_stock_picking", {
                "searchstring": query, "searchtype": search_type,
            })
            tables = data.get("tables", [])
            if not tables:
                return pl.DataFrame()
            return pl.from_pandas(pd.DataFrame(tables))
        except Exception:
            return pl.DataFrame()

    # ── 公告查询（THS_ReportQuery / report_query）──
    def get_report(
        self, symbols: List[str], start_date: date, end_date: date,
        report_type: str = "901",
    ) -> pl.DataFrame:
        """公告查询。

        Args:
            symbols: 股票代码列表
            start_date/end_date: 公告日期范围
            report_type: 903=全部 901002004=上市公告书 等

        Returns: reportDate, thscode, secName, ctime, reportTitle, pdfURL, seq
        """
        if self._sdk_mode:
            return self._get_report_sdk(symbols, start_date, end_date, report_type)
        return self._get_report_http(symbols, start_date, end_date, report_type)

    def _get_report_sdk(self, symbols, start_date, end_date, report_type):
        if "THS_ReportQuery" not in self._fn_map:
            from iFinDPy import THS_ReportQuery
            self._fn_map["THS_ReportQuery"] = THS_ReportQuery
        codes = ",".join(symbols)
        begin = start_date.strftime("%Y-%m-%d")
        end = end_date.strftime("%Y-%m-%d")
        params = f"beginrDate:{begin};endrDate:{end};reportType:{report_type}"
        indicators = "reportDate:Y,thscode:Y,secName:Y,ctime:Y,reportTitle:Y,pdfURL:Y,seq:Y"
        result = self._call_sdk_fn("THS_ReportQuery", codes, params, indicators)
        if result.errorcode != 0:
            return pl.DataFrame()
        if result.data is not None:
            return pl.from_pandas(result.data)
        return pl.DataFrame()

    def _get_report_http(self, symbols, start_date, end_date, report_type):
        try:
            data = self._http_req("/api/v1/report_query", {
                "codes": ",".join(symbols),
                "functionpara": {"reportType": report_type},
                "beginrDate": start_date.strftime("%Y-%m-%d"),
                "endrDate": end_date.strftime("%Y-%m-%d"),
                "outputpara": "reportDate:Y,thscode:Y,secName:Y,ctime:Y,reportTitle:Y,pdfURL:Y,seq:Y",
            })
            tables = data.get("tables", [])
            return pl.from_pandas(pd.DataFrame(tables)) if tables else pl.DataFrame()
        except Exception:
            return pl.DataFrame()

    # ── 证券代码转换（get_thscode）──
    def convert_to_thscode(self, sec_code: str, mode: str = "seccode",
                           sectype: str = "", market: str = "",
                           trade_status: str = "0", exact: str = "0") -> dict:
        """普通证券代码 → 同花顺内部代码。

        Args:
            sec_code: 行情代码如 "300033"
            mode: seccode(按代码) / secname(按名称)
            sectype: 证券类型，空=自动
            market: 市场代码，空=自动
        """
        if not self._sdk_mode:
            try:
                data = self._http_req("/api/v1/get_thscode", {
                    "seccode": sec_code,
                    "functionpara": {
                        "mode": mode, "sectype": sectype,
                        "market": market, "tradestatus": trade_status,
                        "isexact": exact,
                    },
                })
                return data.get("tables", {})
            except Exception:
                return {}
        logger.warning("THS 代码转换仅支持 HTTP API")
        return {}

    # ── 数据量监控（get_data_volume）──
    def get_data_volume(self) -> dict:
        """查询当前账户的数据使用量。

        Returns: {used: ..., total: ..., remaining: ...}
        """
        if self._sdk_mode:
            return {}
        try:
            resp = self._http.get(
                "/api/v1/get_data_volume",
                headers={**self._http.headers, "access_token": self._access_token},
            )
            return resp.json()
        except Exception:
            return {}

    # ── 错误信息查询（get_error_message）──
    def get_error_message(self, error_code: int) -> str:
        """查询 iFinD 错误码的含义。"""
        if self._sdk_mode:
            return ""
        try:
            data = self._http_req("/api/v1/get_error_message", {"errorcode": error_code})
            return data.get("errmsg", "")
        except Exception:
            return ""

    def close(self) -> None:
        """登出并释放资源。"""
        if _IS_LINUX:
            try:
                from iFinDPy import THS_iFinDLogout
                THS_iFinDLogout()
            except Exception:
                pass
        else:
            if hasattr(self, "_http"):
                self._http.close()


def _fold_dragon_tiger_seats(df: pl.DataFrame) -> pl.DataFrame:
    """将龙虎榜扁平席位列折叠为 buy_seats / sell_seats 嵌套数组。"""
    rows = []
    for r in df.to_dicts():
        row = {"symbol": r.get("symbol", ""), "date": r.get("date", r.get("time"))}
        for base in ["reason", "buy_amount", "sell_amount", "net_amount"]:
            col = f"ths_dragon_tiger_{base}_stock"
            if col in r:
                row[base] = r[col]
        for side in ["buy", "sell"]:
            seats = []
            for n in range(1, 6):
                name_col = f"ths_dragon_tiger_{side}_seat{n}_name_stock"
                amt_col = f"ths_dragon_tiger_{side}_seat{n}_amount_stock"
                name = r.get(name_col, "")
                amt = r.get(amt_col, 0)
                if name:
                    total = row.get(f"{'buy' if side == 'buy' else 'sell'}_amount", 1)
                    seats.append({"rank": n, "name": str(name),
                                  "amount": float(amt or 0),
                                  "pct": round(float(amt or 0) / float(total or 1), 4) if total else 0})
            row[f"{side}_seats"] = seats
        rows.append(row)
    return pl.DataFrame(rows) if rows else pl.DataFrame()


def _http_tables_to_polars(data: dict, fallback_symbols: List[str]) -> pl.DataFrame:
    """将 iFinD HTTP API 返回的 tables 转为 polars DataFrame。

    HTTP API 返回格式（cmd_history_quotation / high_frequency）：
      {"tables": [{"thscode": "000001.SZ", "time": [...], "table": {"open": [...], ...}}]}

    basic_data_service 返回格式（无 time 字段）：
      {"tables": [{"thscode": "000001.SZ", "table": {"indicator_name": [value]}}]}
    """
    if data.get("errorcode") != 0:
        return pl.DataFrame()
    tables = data.get("tables", [])
    if not tables:
        return pl.DataFrame()
    all_rows = []
    for table in tables:
        thscode = table.get("thscode", "")
        times = table.get("time", [])
        inner = table.get("table", {})

        # 时间序列数据：每个时间点一行
        if times and inner:
            for idx in range(len(times)):
                row = {"symbol": thscode, "time": times[idx]}
                for key, values in inner.items():
                    if isinstance(values, list) and idx < len(values):
                        row[key] = values[idx]
                all_rows.append(row)
        # 非时间序列数据（基本面等）：单行
        elif inner:
            row = {"symbol": thscode}
            for key, values in inner.items():
                if isinstance(values, list) and len(values) > 0:
                    row[key] = values[0]
                else:
                    row[key] = values
            all_rows.append(row)

    if not all_rows:
        return pl.DataFrame()
    return pl.DataFrame(all_rows)
