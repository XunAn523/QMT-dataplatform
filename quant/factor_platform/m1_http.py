"""M1 HTTP 数据适配器 — 通过 HTTP API 获取数据中台数据。

端点对齐《数据中台接口使用手册 v2.0》(2026-06-05):
  GET /api/v1/data/bars          → 日K OHLCV（CH market_bars，8只/3584行）
  GET /api/v1/data/tick_bars     → 分钟K（CH bars_*，5只/3M行）
  GET /api/v1/data/fundamentals  → 基本面（PE/PB/PS/市值/股息率/ROE）
  GET /api/v1/data/symbols       → 全A股列表（5522只）
  GET /api/v1/data/calendar      → 交易日历（2005年起）
  GET /api/v1/factor/values      → 因子值（CH factor_values，当前为空）

用法:
    from quant.factor_platform.m1_http import M1HttpClient
    client = M1HttpClient()
    bars = client.get_bars(["688981.SH"], date(2025,12,1), date(2026,5,29))
    fundamentals = client.get_fundamentals(["688981.SH"], date(2026,3,31))
"""

import json
import os
import re
import urllib.parse
import urllib.request
from datetime import date, timedelta

import polars as pl

from quant.shared.service_ports import runtime_environment, service_url

_DATABASE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_CH_PASSWORD = os.getenv("CH_PASSWORD")
if _CH_PASSWORD is None:
    import logging as _logging
    _logging.getLogger(__name__).warning(
        "CH_PASSWORD 环境变量未设置，ClickHouse 直连功能不可用"
    )
    _CH_PASSWORD = ""  # 空字符串将导致 CH 认证失败，而非使用已知默认密码


class M1HttpClient:
    """通过 M1 HTTP API 获取数据，兼容 DataClient 接口。

    API 端点覆盖不足时（如 fundamentals 返回空、bars 缺 turnover），
    自动回退到 ClickHouse 直连查询 (port 8123)。
    """

    def __init__(self, base_url: str | None = None,
                 ch_url: str = "http://192.168.251.1:8123",
                 timeout: int = 60,
                 database: str | None = None):
        self.base_url = (base_url or os.getenv("M1_SERVICE_URL") or service_url("data")).rstrip("/")
        self.ch_url = ch_url.rstrip("/")
        self.timeout = timeout
        self.database = database or os.getenv("CH_DATABASE") or (
            "quant" if runtime_environment() == "prod" else "quant_dev"
        )
        if not _DATABASE_IDENTIFIER.fullmatch(self.database):
            raise ValueError(f"Invalid ClickHouse database identifier: {self.database!r}")
        self._factor_cache: dict = {}  # date → pl.DataFrame (symbol, factor_name, factor_value)

    # ── ClickHouse 直连 ──

    def _query_ch(self, sql: str, max_retries: int = 2) -> pl.DataFrame:
        """ClickHouse HTTP 直连查询，返回 polars DataFrame。
        瞬断自动重试（max_retries 次，0.5s/1s 退避）。
        """
        last_error = None
        for attempt in range(max_retries + 1):
            try:
                url = f"{self.ch_url}/?query={urllib.parse.quote(sql)}"
                req = urllib.request.Request(url)
                req.add_header("X-ClickHouse-User", "quant")
                req.add_header("X-ClickHouse-Key", _CH_PASSWORD)
                req.add_header("Accept", "application/json")
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    body = json.loads(resp.read())
                data = body.get("data", [])
                if not data:
                    return pl.DataFrame()
                # JSONCompact format: {meta: [...], data: [[...], ...]}
                cols = [m["name"] for m in body.get("meta", [])]
                rows = [{cols[i]: v for i, v in enumerate(row)} for row in data]
                return pl.DataFrame(rows)
            except Exception as e:
                last_error = e
                if attempt < max_retries:
                    import time
                    time.sleep(0.5 * (attempt + 1))
        import logging
        logging.getLogger(__name__).debug("CH 查询失败(已重试%d次): %s", max_retries, last_error)
        return pl.DataFrame()

    # ── 日K线（直连 /api/v1/data/bars）──

    def get_bars(
        self,
        symbols=None,
        start_date=None,
        end_date=None,
        interval="1d",
    ) -> pl.DataFrame:
        """获取日K线。M1 /api/v1/data/bars 直出日 OHLCV + turnover。

        market_bars 覆盖: 8只股票 / 2023-01-03 ~ 2026-06-02 / 3584行。
        优先走 bars 端点（日线直出），非 1d 走 tick_bars 端点。
        """
        syms = symbols or []
        # 如果没指定 symbols，自动拉取全量股票列表
        if not syms:
            inst = self.get_instrument_list()
            if not inst.is_empty() and "symbol" in inst.columns:
                syms = inst["symbol"].to_list()

        s = start_date.isoformat() if isinstance(start_date, date) else start_date
        e = end_date.isoformat() if isinstance(end_date, date) else end_date

        if interval == "1d":
            # 主路径：/api/v1/data/bars 直出日 OHLCV
            result = pl.DataFrame()
            try:
                params = {"start": s, "end": e, "interval": "1d"}
                if syms:
                    params["symbols"] = ",".join(syms)
                url = f"{self.base_url}/api/v1/data/bars?{urllib.parse.urlencode(params)}"
                req = urllib.request.Request(url)
                req.add_header("Accept", "application/json")
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    body = json.loads(resp.read())
                data = body.get("data", [])
                if data:
                    result = pl.DataFrame(data)
            except Exception:
                pass

            # 如果 API 返回了数据但缺 turnover，从 CH 补全
            if not result.is_empty() and "turnover" not in result.columns:
                turnover_df = self._query_ch(
                    f"SELECT symbol, date, turnover FROM {self.database}.market_bars "
                    f"WHERE date >= '{s}' AND date <= '{e}' "
                    f"AND interval = '1d' "
                    + (f"AND symbol IN ({','.join(repr(x) for x in syms)}) " if syms else "")
                    + "ORDER BY symbol, date FORMAT JSONCompact"
                )
                if not turnover_df.is_empty():
                    # 确保 date 类型一致再 join
                    if "date" in result.columns and "date" in turnover_df.columns:
                        result = result.with_columns(
                            pl.col("date").cast(pl.Date)
                        )
                        turnover_df = turnover_df.with_columns(
                            pl.col("date").cast(pl.Date)
                        )
                    result = result.join(
                        turnover_df.select(["symbol", "date", "turnover"]),
                        on=["symbol", "date"], how="left"
                    )
                    # volume 也补齐（API 返回的 volume 可能为 0 或缺失）
                    if "volume" in turnover_df.columns and "volume" not in result.columns:
                        result = result.join(
                            turnover_df.select(["symbol", "date", "volume"]),
                            on=["symbol", "date"], how="left", suffix="_ch"
                        )

            if not result.is_empty():
                return result

            # API 返回空 → tick_bars fallback

            # Fallback: tick_bars 1m → 客户端聚合为日线
            frames: list[pl.DataFrame] = []
            for sym in syms:
                raw = self._get_tick_bars_raw(sym, start_date, end_date, "1m")
                if raw.is_empty():
                    continue
                clean = raw.filter(pl.col("close").is_not_null())
                if clean.is_empty():
                    continue
                agg = clean.with_columns(pl.col("bar_time").str.slice(0, 10).alias("date"))
                daily = agg.group_by("date").agg([
                    pl.col("open").first().alias("open"),
                    pl.col("high").max().alias("high"),
                    pl.col("low").min().alias("low"),
                    pl.col("close").last().alias("close"),
                    pl.col("volume").sum().alias("volume"),
                    pl.col("amount").sum().alias("amount"),
                ]).with_columns(pl.lit(sym).alias("symbol"))
                frames.append(daily.select([
                    "symbol",
                    pl.col("date").str.to_date(),
                    "open", "high", "low", "close", "volume", "amount",
                ]))
            return pl.concat(frames) if frames else pl.DataFrame()

        # 分钟K：直接透传
        sym = syms[0] if syms else ""
        return self._get_tick_bars_raw(sym, start_date, end_date, interval)

    def _get_tick_bars_raw(
        self, symbol: str, start: str | date, end: str | date, interval: str
    ) -> pl.DataFrame:
        """调 M1 tick_bars HTTP 端点。"""
        s = start.isoformat() if isinstance(start, date) else start
        e = end.isoformat() if isinstance(end, date) else end
        params = {"symbol": symbol, "start": s, "end": e, "interval": interval}
        url = f"{self.base_url}/api/v1/data/tick_bars?{urllib.parse.urlencode(params)}"

        try:
            req = urllib.request.Request(url)
            req.add_header("Accept", "application/json")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = json.loads(resp.read())
            data = body.get("data", [])
            if not data:
                return pl.DataFrame()
            return pl.DataFrame(data)
        except Exception:
            return pl.DataFrame()

    # ── 基本面 ──

    def get_fundamentals(
        self, symbols=None, report_date=None
    ) -> pl.DataFrame:
        """基本面数据 — API 优先，CH 直连兜底。

        fundamental_daily 覆盖: 5只股票 / PE/PB/PS/市值/股息率/ROE。
        API 端点常返回空（当前 5 行数据），自动回退 ClickHouse。
        """
        # 1. Try HTTP API first
        params = {}
        if symbols:
            params["symbols"] = ",".join(symbols)
        if report_date:
            params["report_date"] = (
                report_date.isoformat()
                if isinstance(report_date, date)
                else str(report_date)
            )
        url = f"{self.base_url}/api/v1/data/fundamentals"
        if params:
            url += f"?{urllib.parse.urlencode(params)}"
        try:
            req = urllib.request.Request(url)
            req.add_header("Accept", "application/json")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = json.loads(resp.read())
            data = body.get("data", [])
            if data:
                return pl.DataFrame(data)
        except Exception:
            pass

        # 2. Fallback: ClickHouse 直连（22列，对齐 fundamental_daily 最新 schema）
        rd = report_date.isoformat() if isinstance(report_date, date) else str(report_date) if report_date else "2026-06-03"
        sym_filter = ""
        if symbols:
            quoted = ",".join(repr(s) for s in symbols)
            sym_filter = f"AND symbol IN ({quoted})"

        sql = (
            f"SELECT symbol, report_date, pe_ttm, pb, ps_ttm, "
            f"total_mv, dividend_yield_ttm, roe, "
            f"roa, gross_margin, net_margin, "
            f"debt_ratio, total_liability, total_assets, total_shares "
            f"FROM {self.database}.fundamental_daily "
            f"WHERE report_date = '{rd}' {sym_filter} "
            f"ORDER BY symbol FORMAT JSONCompact"
        )
        return self._query_ch(sql)

    # ── 因子值 ──

    def get_factors(self, date_val=None, factor_names=None,
                    start_date=None, end_date=None) -> pl.DataFrame:
        """从因子值缓存、CH 直连或 M1 HTTP 端点读取因子值。

        date_val: 单日查询（与 start_date/end_date 互斥）
        start_date + end_date: 日期范围查询 — 缓存优先 → CH 直连兜底（单次 SQL）→ HTTP 逐日回退
        """
        # 日期范围查询：缓存 → CH 直连单次查询 → HTTP 逐日回退
        if start_date is not None and end_date is not None:
            # 1. 尝试缓存全命中
            frames = []
            d = start_date
            all_cached = True
            while d <= end_date:
                cache_key = d.isoformat() if isinstance(d, date) else str(d)
                cached = self._factor_cache.get(cache_key)
                if cached is not None and not cached.is_empty():
                    df_c = cached
                    if factor_names and "factor_name" in df_c.columns:
                        df_c = df_c.filter(pl.col("factor_name").is_in(factor_names))
                    if not df_c.is_empty():
                        if "date" not in df_c.columns:
                            df_c = df_c.with_columns(pl.lit(d).alias("date"))
                        frames.append(df_c)
                    else:
                        all_cached = False  # 缓存命中但过滤后为空 → 未命中，触发 CH 回退
                else:
                    all_cached = False
                d += timedelta(days=1)
            if all_cached and frames:
                return pl.concat(frames) if frames else pl.DataFrame()

            # 2. 缓存未全命中 → CH 直连单次查询（最快）
            s = start_date.isoformat() if isinstance(start_date, date) else start_date
            e = end_date.isoformat() if isinstance(end_date, date) else end_date
            name_filter = ""
            if factor_names:
                quoted = ",".join(f"'{n}'" for n in factor_names)
                name_filter = f"AND factor_name IN ({quoted})"
            sql = (
                f"SELECT symbol, date, factor_name, factor_value "
                f"FROM {self.database}.factor_values "
                f"WHERE date BETWEEN '{s}' AND '{e}' {name_filter} "
                f"ORDER BY date, symbol, factor_name FORMAT JSONCompact"
            )
            result = self._query_ch(sql)
            if not result.is_empty():
                # 更新缓存
                self.cache_factors(result)
                return result

            # 3. CH 也空 → HTTP 逐日回退
            for d_d in pl.date_range(start_date, end_date, "1d", eager=True).to_list():
                day_df = self._get_factors_single(d_d, factor_names)
                if not day_df.is_empty():
                    if "date" not in day_df.columns:
                        day_df = day_df.with_columns(pl.lit(d_d).alias("date"))
                    frames.append(day_df)
            return pl.concat(frames) if frames else pl.DataFrame()

        d = date_val or date.today()
        return self._get_factors_single(d, factor_names)

    def _get_factors_single(self, date_val, factor_names=None) -> pl.DataFrame:
        """单日因子值查询（缓存优先→HTTP回退）。"""
        cache_key = date_val.isoformat() if isinstance(date_val, date) else str(date_val)
        cached = self._factor_cache.get(cache_key)
        if cached is not None and not cached.is_empty():
            if factor_names:
                cached = cached.filter(pl.col("factor_name").is_in(factor_names))
            return cached

        # Fall back to M1 HTTP endpoint
        params = {"start": date_val.isoformat(), "end": date_val.isoformat()}
        if factor_names:
            params["names"] = ",".join(factor_names)
        url = f"{self.base_url}/api/v1/factor/values?{urllib.parse.urlencode(params)}"
        try:
            req = urllib.request.Request(url)
            req.add_header("Accept", "application/json")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = json.loads(resp.read())
            data = body.get("data", [])
            return pl.DataFrame(data) if data else pl.DataFrame()
        except Exception:
            return pl.DataFrame()

    # ── 交易日历 ──

    def get_trading_calendar(self, start_date, end_date) -> pl.DataFrame:
        """交易日历 — 优先用 M1 HTTP 端点，不可用时本地推算（周一至周五）。

        M1 端点返回真实节假日数据（春节、国庆等），比本地推算准确。
        """
        s = start_date.isoformat() if isinstance(start_date, date) else str(start_date)
        e = end_date.isoformat() if isinstance(end_date, date) else str(end_date)

        # Try M1 HTTP endpoint first
        try:
            params = {"start": s, "end": e}
            url = f"{self.base_url}/api/v1/data/calendar?{urllib.parse.urlencode(params)}"
            req = urllib.request.Request(url)
            req.add_header("Accept", "application/json")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = json.loads(resp.read())
            data = body.get("data", [])
            if data:
                return pl.DataFrame(data)
        except Exception:
            pass

        # Local fallback: weekdays only
        s_d = start_date if isinstance(start_date, date) else date.fromisoformat(s)
        e_d = end_date if isinstance(end_date, date) else date.fromisoformat(e)
        dates = pl.date_range(s_d, e_d, "1d", eager=True).to_list()
        weekdays = [d for d in dates if d.weekday() < 5]
        return pl.DataFrame({
            "date": weekdays,
            "is_trading_day": [True] * len(weekdays),
        })

    # ── 股票列表 ──

    def get_instrument_list(self) -> pl.DataFrame:
        """股票列表 — 优先用 M1 HTTP 端点，不可用时 CH 直连兜底。

        M1 端点: GET /api/v1/data/symbols → {count, data: [{symbol, exchange,
        name_cn, list_date, status}]}（全A股 5522 只）
        """
        # Try M1 HTTP endpoint first
        try:
            url = f"{self.base_url}/api/v1/data/symbols"
            req = urllib.request.Request(url)
            req.add_header("Accept", "application/json")
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = json.loads(resp.read())
            data = body.get("data", [])
            if data:
                return pl.DataFrame(data)
        except Exception:
            pass

        # Fallback 1: CH 直连查询 market_bars 中的全部 symbol（去重）
        try:
            sql = (
                f"SELECT symbol FROM {self.database}.market_bars "
                "WHERE date >= '2026-01-01' "
                "GROUP BY symbol ORDER BY symbol "
                "LIMIT 5500 FORMAT JSONCompact"
            )
            df = self._query_ch(sql)
            if not df.is_empty() and "symbol" in df.columns:
                return df
        except Exception:
            pass

        # Fallback 2: 观察池 8 只（科创板 5 + 主板 2 + 中小板 1）
        return pl.DataFrame({
            "symbol": ["688981.SH", "688449.SH", "688798.SH", "688469.SH",
                        "688536.SH", "000001.SZ", "000002.SZ", "000859.SZ"],
            "exchange": ["SSE"] * 5 + ["SZSE"] * 3,
            "name_cn": ["中芯国际", "联芸科技", "艾为电子", "芯联集成",
                         "思瑞浦", "平安银行", "万科A", "国风新材"],
            "list_date": [date(2020, 1, 1)] * 8,
            "status": ["active"] * 8,
        })

    def cache_factors(self, df: pl.DataFrame) -> int:
        """将计算出的因子值存入内存缓存，桥接 compute → evaluate 流程。

        接受 compute_all_factors() 的输出（列: date, symbol, factor_name,
        factor_value），按日期拆分后存入内部字典。后续 get_factors() 调用会
        优先从缓存读取，未命中时才走 HTTP 端点。

        Args:
            df: compute_all_factors() 返回的 DataFrame，含 date/symbol/
                factor_name/factor_value 列

        Returns:
            int: 成功缓存的日期数
        """
        if df.is_empty():
            return 0
        dates = df["date"].unique().to_list()
        for d in dates:
            key = d.isoformat() if isinstance(d, date) else str(d)
            day_df = df.filter(pl.col("date") == d).select(
                ["symbol", "factor_name", "factor_value"]
            )
            self._factor_cache[key] = day_df
        return len(dates)

    def _write_batch_with_retry(self, sql: str, max_retries: int = 3) -> bool:
        """写入一个批次到 CH，瞬断自动重试（线性退避 1s/2s/3s）。"""
        import time
        for attempt in range(max_retries):
            try:
                req = urllib.request.Request(self.ch_url, data=sql.encode(), method="POST")
                req.add_header("X-ClickHouse-User", "quant")
                req.add_header("X-ClickHouse-Key", _CH_PASSWORD)
                with urllib.request.urlopen(req, timeout=self.timeout):
                    return True
            except Exception as e:
                if attempt == max_retries - 1:
                    import logging
                    logging.getLogger(__name__).warning(
                        "CH batch write failed after %d retries: %s", max_retries, e
                    )
                    return False
                time.sleep(1.0 * (attempt + 1))
        return False

    def write_factors(self, df: pl.DataFrame) -> int:
        """写入因子值 — 先缓存到内存（确保 get_factors 立即可读），再写 ClickHouse。

        每批 500 行，逐批重试最多 3 次。缓存优先设计确保 CH 临时不可用时
        内存数据仍然可用，get_factors() 从缓存返回完整数据。

        Returns:
            int: 成功写入 CH 的行数（失败返回 0）
        """
        if df.is_empty():
            return 0

        # 1. 缓存优先 — 确保 get_factors() 总是能返回完整数据
        self.cache_factors(df)

        # 2. 再尝试 CH 写入（带重试）
        try:
            wf = df.select(["symbol", "date", "factor_name", "factor_value"])
            rows_sql = []
            for row in wf.iter_rows(named=True):
                d = row["date"].isoformat() if isinstance(row["date"], date) else str(row["date"])
                rows_sql.append(f"('{row['symbol']}', '{d}', '{row['factor_name']}', {row['factor_value']})")

            batch_size = 500
            written = 0
            failed_batches = []
            for i in range(0, len(rows_sql), batch_size):
                batch = rows_sql[i:i + batch_size]
                sql = (
                    f"INSERT INTO {self.database}.factor_values "
                    "(symbol, date, factor_name, factor_value) VALUES "
                    + ",".join(batch)
                )
                if self._write_batch_with_retry(sql):
                    written += len(batch)
                else:
                    failed_batches.append(i // batch_size)

            if failed_batches:
                import logging
                logging.getLogger(__name__).warning(
                    "write_factors: %d/%d batches failed (batches %s)",
                    len(failed_batches),
                    (len(rows_sql) + batch_size - 1) // batch_size,
                    failed_batches,
                )
            return written
        except Exception:
            import logging
            logging.getLogger(__name__).warning("write_factors CH error", exc_info=True)
            return 0

    def close(self) -> None:
        pass

    # ── 辅助 ──
