"""DataClient — 全平台统一数据查询入口。

所有模块（因子/策略/回测/交易/风控）通过 DataClient 获取数据。
环境感知：根据配置自动路由读写到 PROD 或 DEV 对应的库/表/Topic。

Usage:
    from quant.shared.config import get_config
    from quant.data_platform.client import DataClient

    config = get_config("dev")
    client = DataClient(config)
    bars = client.get_bars(["000001.SZ"], start_date=..., end_date=...)
    client.close()
"""

from __future__ import annotations

import logging
from datetime import date
from typing import List, Optional

import polars as pl
from quant.shared.config import PlatformConfig

logger = logging.getLogger(__name__)


class DataClient:
    """统一数据查询接口。ClickHouse / Redis / PostgreSQL 连接懒加载。"""

    def __init__(self, config: PlatformConfig, config_dir: str = ""):
        self.config = config
        self.env = config.environment
        self._config_dir = config_dir  # 保存原始 config_dir，供 source 懒加载复用
        self._ch = None
        self._redis = None
        self._pg_pool = None
        self._source = None

    # ── 连接属性（懒加载） ──

    @property
    def source(self):
        """懒加载 iFinD DataSource，避免 11 个方法重复创建实例。"""
        if self._source is None:
            from quant.data_platform.sources.factory import DataSourceFactory
            self._source = DataSourceFactory.create(self.config.data_source)
        return self._source

    @property
    def ch(self):
        if self._ch is None:
            import clickhouse_connect

            ch = self.config.clickhouse
            self._ch = clickhouse_connect.get_client(
                host=ch.host,
                port=ch.port,
                username=ch.user,
                password=ch.password,
                database=ch.database,
                compress="lz4",
            )
            logger.info("ClickHouse 连接已建立: %s:%s/%s", ch.host, ch.port, ch.database)
        return self._ch

    @property
    def redis(self):
        if self._redis is None:
            import redis as rd

            r = self.config.redis
            kwargs = dict(
                host=r.host, port=r.port,
                password=r.password, db=r.db,
                decode_responses=True,
            )
            if r.username:
                kwargs["username"] = r.username
            self._redis = rd.Redis(**kwargs)
            try:
                self._redis.ping()
                logger.info("Redis 连接已建立: %s:%s db=%s", r.host, r.port, r.db)
            except Exception:
                logger.warning("Redis 不可用: %s:%s，相关功能将降级", r.host, r.port)
        return self._redis

    @property
    def pg_pool(self):
        if self._pg_pool is None:
            import asyncpg

            pg = self.config.postgres
            import asyncio

            async def _create_pool():
                return await asyncpg.create_pool(
                    host=pg.host,
                    port=pg.port,
                    user=pg.user,
                    password=pg.password,
                    database=pg.database,
                    min_size=1,
                    max_size=5,
                )

            try:
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    self._pg_pool = None
                    logger.warning("事件循环已在运行，PG 连接池延迟创建")
                    return None
            except RuntimeError:
                pass
            self._pg_pool = asyncio.run(_create_pool())
        return self._pg_pool

    def _pg_execute(self, sql: str, params: tuple = ()) -> int:
        """同步执行 PG 写操作，返回影响行数。"""
        import asyncio
        pg = self.config.postgres

        async def _exec():
            import asyncpg
            conn = await asyncpg.connect(
                host=pg.host, port=pg.port, user=pg.user,
                password=pg.password, database=pg.database,
            )
            try:
                return await conn.execute(sql, *params)
            finally:
                await conn.close()

        result = asyncio.run(_exec())
        parts = result.split()
        return int(parts[-1]) if len(parts) >= 2 and parts[-1].isdigit() else 0

    def _pg_query(self, sql: str, params: tuple = ()) -> pl.DataFrame:
        """同步执行 PG 查询，返回 polars DataFrame。"""
        import asyncio

        async def _query():
            pool = self.pg_pool
            if pool is None:
                pg = self.config.postgres
                import asyncpg
                conn = await asyncpg.connect(
                    host=pg.host, port=pg.port, user=pg.user,
                    password=pg.password, database=pg.database,
                )
                try:
                    rows = await conn.fetch(sql, *params)
                    cols = [k for k in rows[0].keys()] if rows else []
                    return rows, cols
                finally:
                    await conn.close()
            async with pool.acquire() as conn:
                rows = await conn.fetch(sql, *params)
                cols = [k for k in rows[0].keys()] if rows else []
                return rows, cols

        rows, cols = asyncio.run(_query())
        if not rows:
            return pl.DataFrame()
        data = {col: [row[i] for row in rows] for i, col in enumerate(cols)}
        return pl.DataFrame(data)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — ClickHouse 行情数据
    # ═══════════════════════════════════════════════════════════════

    def get_bars(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        interval: str = "1d",
        as_of: Optional[str] = None,
    ) -> pl.DataFrame:
        """读取 K 线数据。默认从 ClickHouse，超过 3 年的数据可路由到 Iceberg。

        as_of: 时间旅行查询（如 "2024-01-01"），直接从 Iceberg 读取历史快照。

        返回列: symbol, date, open, high, low, close, volume, amount, turnover
        """
        # 时间旅行查询 → Iceberg
        if as_of is not None:
            return self._get_bars_from_iceberg(symbols, start_date, end_date, interval, as_of)

        # 正常路径 → ClickHouse
        ch_db = self.config.clickhouse.database
        conditions = [f"interval = '{interval}'"]
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        if start_date:
            conditions.append(f"date >= '{start_date}'")
        if end_date:
            conditions.append(f"date <= '{end_date}'")

        sql = f"""
            SELECT symbol, date, open, high, low, close, volume, amount, turnover
            FROM {ch_db}.market_bars
            WHERE {' AND '.join(conditions)}
            ORDER BY symbol, date
        """
        result = self.ch.query_arrow(sql)
        df = pl.from_arrow(result)
        return df if not df.is_empty() else pl.DataFrame()

    def _get_bars_from_iceberg(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        interval: str = "1d",
        as_of: str = "",
    ) -> pl.DataFrame:
        """从 Iceberg 读取历史 K 线（时间旅行查询）。"""
        try:
            from quant.data_platform.iceberg.catalog import get_client as get_iceberg
            ns = self.config.clickhouse.database
            iceberg = get_iceberg(self.env, self._config_dir if hasattr(self, '_config_dir') else "")
            result = iceberg.query_as_of(ns, "market_bars", as_of)
            if result is not None and not result.is_empty():
                # 过滤
                if symbols:
                    result = result.filter(pl.col("symbol").is_in(symbols))
                if start_date:
                    result = result.filter(pl.col("date") >= start_date)
                if end_date:
                    result = result.filter(pl.col("date") <= end_date)
                if interval and "interval" in result.columns:
                    result = result.filter(pl.col("interval") == interval)
                return result
        except Exception as e:
            logger.warning("Iceberg 查询失败，降级到 CH: %s", e)
        return pl.DataFrame()

    def get_latest_bar(self, symbol: str, interval: str = "1d") -> dict:
        """从 Redis 读取最新 Bar 快照。"""
        key = f"bar:latest:{symbol}:{interval}"
        return self.redis.hgetall(key)

    def get_index_bars(
        self,
        index_codes: List[str],
        start_date: date,
        end_date: date,
    ) -> pl.DataFrame:
        """查询指数日K线。宽基指数和行业指数统一入口。

        Args:
            index_codes: 如 ["000300.SH","000905.SH","801010.SI"]
            start_date / end_date: 日期范围

        返回列: symbol, date, open, high, low, close, volume, amount
        """
        source = self.source
        try:
            return source.get_index_bars(index_codes, start_date, end_date)
        except AttributeError:
            logger.warning("当前数据源不支持指数日K查询，fallback 到 get_bars")
            return self.get_bars(symbols=index_codes, start_date=start_date, end_date=end_date)

    def get_date_sequence(
        self,
        symbols: List[str],
        indicators: str,
        start_date: date,
        end_date: date,
        fill_mode: str = "Previous",
    ) -> pl.DataFrame:
        """日期序列查询 — 一次调用获取多日基本面指标时间序列。

        替代逐日 get_fundamentals 循环，回测中避免未来数据。
        使用 Fill:Previous 前向填充，回测场景安全。

        Args:
            symbols: 股票代码列表
            indicators: 分号分隔的 iFinD EDB 指标代码
            start_date/end_date: 日期范围
            fill_mode: Previous/Blank

        示例:
            df = client.get_date_sequence(
                ["000001.SZ"], "ths_close_price_stock;ths_pe_ttm_stock",
                date(2023,1,1), date(2023,12,31)
            )
        """
        source = self.source
        try:
            return source.get_date_sequence(symbols, indicators, start_date, end_date, fill_mode)
        except AttributeError:
            logger.warning("数据源不支持日期序列查询")
            return pl.DataFrame()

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
            start_time: "2026-06-06 09:15:00"
            end_time: "2026-06-06 15:15:00"

        示例:
            df = client.get_snap_shot(
                ["688449.SH"],
                "tradeDate;tradeTime;preClose;open;high;low;latest;amt;vol",
                "2026-06-06 09:15:00", "2026-06-06 15:15:00",
            )
        """
        source = self.source
        try:
            return source.get_snap_shot(symbols, indicators, start_time, end_time)
        except AttributeError:
            logger.warning("数据源不支持日内快照查询")
            return pl.DataFrame()

    def get_factors(
        self,
        date_val: Optional[date] = None,
        factor_names: Optional[List[str]] = None,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """从 ClickHouse 读取因子值。

        返回列: symbol, date, factor_name, factor_value

        Args:
            date_val: 单日查询（与 start_date/end_date 互斥）
            factor_names: 因子名列表
            symbols: 股票筛选
            start_date / end_date: 日期范围查询
        """
        ch_db = self.config.clickhouse.database
        conditions = []

        if date_val is not None:
            conditions.append(f"date = '{date_val}'")
        elif start_date is not None and end_date is not None:
            conditions.append(f"date BETWEEN '{start_date}' AND '{end_date}'")
        else:
            raise ValueError("必须提供 date_val 或 (start_date, end_date)")

        if factor_names:
            names = ",".join(f"'{n}'" for n in factor_names)
            conditions.append(f"factor_name IN ({names})")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")

        sql = f"SELECT symbol, date, factor_name, factor_value FROM {ch_db}.factor_values WHERE {' AND '.join(conditions)} ORDER BY date, factor_name, symbol"
        result = self.ch.query_arrow(sql)
        df = pl.from_arrow(result)
        return df if not df.is_empty() else pl.DataFrame()

    def get_latest_factor(
        self,
        factor_name: str,
        symbols: Optional[List[str]] = None,
    ) -> dict[str, float]:
        """从 Redis 读取最新因子值。返回 {symbol: value} 字典。

        因子值由 M1 FactorEngine 写入 Redis Hash:
            factor:latest:{factor_name} → {symbol: value, ...}
        """
        key = f"factor:latest:{factor_name}"
        data = self.redis.hgetall(key)
        if symbols:
            return {s: float(data[s]) for s in symbols if s in data}
        return {s: float(v) for s, v in data.items()}

    def get_fundamentals(
        self,
        symbols: Optional[List[str]] = None,
        report_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """从 ClickHouse 读取基本面数据。"""
        ch_db = self.config.clickhouse.database
        conditions = []
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        if report_date:
            conditions.append(f"report_date = '{report_date}'")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM {ch_db}.fundamental_daily {where}"
        result = self.ch.query_arrow(sql)
        return pl.from_arrow(result)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — PostgreSQL 参考数据
    # ═══════════════════════════════════════════════════════════════

    def get_instrument_list(self) -> pl.DataFrame:
        """从 PostgreSQL 读取全 A 股品种列表。

        返回列: symbol, exchange, name_cn, list_date, status
        行数: 5,522
        """
        return self._pg_query(
            "SELECT symbol, exchange, name_cn, list_date, status FROM instruments ORDER BY symbol"
        )

    def get_trading_calendar(
        self, start_date: date, end_date: date
    ) -> pl.DataFrame:
        """从 PostgreSQL 读取交易日历。

        返回列: date, is_trading_day
        覆盖: 2005 年起
        """
        return self._pg_query(
            "SELECT date, is_trading_day FROM trading_calendar WHERE date >= $1 AND date <= $2 ORDER BY date",
            (start_date, end_date),
        )

    def get_sec_basic_info(
        self, symbols: Optional[List[str]] = None
    ) -> pl.DataFrame:
        """读取证券基本信息（公司名称、上市日期、板块等）。

        PG 表: ls_sec_basic_info (8,856 行)
        字段: thscode(=symbol)、sec_short_name_cn、listed_date、listed_board_name
        """
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            return self._pg_query(
                f"SELECT thscode AS symbol, sec_short_name_cn AS name_cn, "
                f"listed_date, listed_board_name, sec_type "
                f"FROM ls_sec_basic_info WHERE thscode IN ({syms})"
            )
        return self._pg_query(
            "SELECT thscode AS symbol, sec_short_name_cn AS name_cn, "
            "listed_date, listed_board_name, sec_type "
            "FROM ls_sec_basic_info WHERE isvalid = 1"
        )

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 北向资金（沪深港通）
    # ═══════════════════════════════════════════════════════════════

    def get_northbound_flow(
        self,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """读取北向资金（外资）持仓及流向数据。

        数据来源: PG shhk_szhk_foreign_held_cost (226,748 行) + shhk_actively_trans_stock (10,280 行)
        更新频率: 每日 05:30 thsetl 增量同步

        返回列:
            symbol, trade_date, held_volume, held_ratio, market_cap,
            buy_volume, sell_volume, net_buy_volume

        使用示例:
            nb = client.get_northbound_flow(start_date=date(2026,1,1), end_date=date(2026,6,5))
            nb_ratio = nb.filter(pl.col("held_ratio") > 0.03)  # 外资持股 > 3%
        """
        conditions = []
        params = []
        idx = 1

        if start_date:
            conditions.append(f"f.trade_date >= ${idx}")
            params.append(start_date)
            idx += 1
        if end_date:
            conditions.append(f"f.trade_date <= ${idx}")
            params.append(end_date)
            idx += 1
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"f.symbol IN ({syms})")

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"""
            SELECT f.symbol, f.trade_date, f.held_volume, f.held_ratio,
                   COALESCE(a.buy_volume, 0) AS buy_volume,
                   COALESCE(a.sell_volume, 0) AS sell_volume
            FROM shhk_szhk_foreign_held_cost f
            LEFT JOIN shhk_actively_trans_stock a
              ON f.symbol = a.symbol AND f.trade_date = a.trade_date
            {where}
            ORDER BY f.trade_date, f.symbol
        """
        return self._pg_query(sql, tuple(params))

    def get_northbound_stock_list(self) -> pl.DataFrame:
        """读取沪深港通标的列表。

        PG 表: shhk_list (876 行)
        返回列: symbol, list_date, delist_date
        """
        return self._pg_query(
            "SELECT symbol, list_date, delist_date FROM shhk_list ORDER BY symbol"
        )

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 龙虎榜
    # ═══════════════════════════════════════════════════════════════

    def get_dragon_tiger(
        self,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """读取龙虎榜上榜记录及营业部买卖明细。

        PG 表: trans_public_info (42,366 行)
        返回列: symbol, trade_date, reason, close_price, change_pct, turnover_rate

        使用示例:
            dt = client.get_dragon_tiger(start_date=date(2026,1,1))
            net_buy = dt.group_by("symbol").agg(pl.col("net_amount").sum())
        """
        conditions = []
        if start_date:
            conditions.append(f"trade_date >= '{start_date}'")
        if end_date:
            conditions.append(f"trade_date <= '{end_date}'")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM trans_public_info {where} ORDER BY trade_date DESC, symbol"
        return self._pg_query(sql)

    def get_dragon_tiger_branch(
        self,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """读取龙虎榜营业部买卖明细。

        PG 表: trans_pi_branch_detail (211,686 行)
        返回列: symbol, trade_date, branch_name, buy_amount, sell_amount, net_amount, trade_type

        使用示例:
            branches = client.get_dragon_tiger_branch(symbols=["688981.SH"])
            top_buy = branches.filter(pl.col("trade_type") == "buy").sort("buy_amount", descending=True).head(10)
        """
        conditions = []
        if start_date:
            conditions.append(f"trade_date >= '{start_date}'")
        if end_date:
            conditions.append(f"trade_date <= '{end_date}'")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM trans_pi_branch_detail {where} ORDER BY trade_date DESC, symbol"
        return self._pg_query(sql)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 大宗交易
    # ═══════════════════════════════════════════════════════════════

    def get_block_trade(
        self,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """读取大宗交易明细。

        PG 表: mtss_detail (1,118,351 行)
        返回列: symbol, trade_date, price, volume, amount, buyer, seller, discount_rate

        使用示例:
            bt = client.get_block_trade(symbols=["688981.SH"])
            discounted = bt.filter(pl.col("discount_rate") < -0.05)  # 折价 > 5%
        """
        conditions = []
        if start_date:
            conditions.append(f"trade_date >= '{start_date}'")
        if end_date:
            conditions.append(f"trade_date <= '{end_date}'")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM mtss_detail {where} ORDER BY trade_date DESC, symbol"
        return self._pg_query(sql)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 资金流向
    # ═══════════════════════════════════════════════════════════════

    def get_capital_flow(
        self,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """读取个股资金流向（主力/超大单/大单/中单/小单）。

        PG 表: stock_capital_flow (1,382,534 行)
        返回列: symbol, trade_date, main_net_inflow, super_large_net_inflow,
                large_net_inflow, mid_net_inflow, small_net_inflow

        使用示例:
            cf = client.get_capital_flow(symbols=["000001.SZ"], start_date=date(2026,1,1))
            main_in = cf.group_by("symbol").agg(pl.col("main_net_inflow").tail(20).sum())
        """
        conditions = []
        if start_date:
            conditions.append(f"trade_date >= '{start_date}'")
        if end_date:
            conditions.append(f"trade_date <= '{end_date}'")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM stock_capital_flow {where} ORDER BY trade_date DESC, symbol"
        return self._pg_query(sql)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 行业分类
    # ═══════════════════════════════════════════════════════════════

    def get_industry_classification(
        self, symbols: Optional[List[str]] = None
    ) -> pl.DataFrame:
        """读取申万行业分类（历史版本）。

        PG 表: corp_his_sw_ic (5,438 行)
        返回列: symbol, sw_level, industry_name, start_date, end_date

        使用示例:
            ind = client.get_industry_classification()
            electronics = ind.filter(pl.col("industry_name").str.contains("电子"))
        """
        # 注意：corp_his_sw_ic 使用 iFinD 内部 corp_code，无法按 symbol 直接查询。
        # 返回全量 5,438 行，调用方自行过滤。
        return self._pg_query("SELECT * FROM corp_his_sw_ic ORDER BY inclusion_date DESC")

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 指数成分股
    # ═══════════════════════════════════════════════════════════════

    def get_index_constituents(
        self, index_code: Optional[str] = None
    ) -> pl.DataFrame:
        """读取指数最新成分股列表。

        PG 表: ls_index_latest_stocks (258,013 行)
        返回列: index_code, index_name, symbol, in_date, out_date

        常用指数代码:
            000300.SH — 沪深300
            000905.SH — 中证500
            000016.SH — 上证50
            399006.SZ — 创业板指
            000688.SH — 科创50

        使用示例:
            hs300 = client.get_index_constituents("000300.SH")
        """
        if index_code:
            return self._pg_query(
                "SELECT * FROM ls_index_latest_stocks WHERE index_code = $1 ORDER BY symbol",
                (index_code,),
            )
        return self._pg_query(
            "SELECT * FROM ls_index_latest_stocks ORDER BY index_code, symbol"
        )

    def get_index_weight(
        self,
        index_code: str,
        trade_date: Optional[date] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """读取指数成分股历史权重。

        PG 表: ls_index_weight (21,898,418 行)
        返回列: index_code, symbol, trade_date, weight

        使用示例:
            w = client.get_index_weight("000300.SH", trade_date=date(2026,6,1))
            top10 = w.sort("weight", descending=True).head(10)
        """
        conditions = [f"index_code = '{index_code}'"]
        if trade_date:
            conditions.append(f"trade_date = '{trade_date}'")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        where = "WHERE " + " AND ".join(conditions)
        sql = f"SELECT * FROM ls_index_weight {where} ORDER BY trade_date DESC, weight DESC"
        return self._pg_query(sql)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 内部人/股东交易
    # ═══════════════════════════════════════════════════════════════

    def get_insider_trade(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """读取内部人（董监高）持股变动。

        PG 表: lc_inner_holding_chg (18,691 行)
        返回列: symbol, change_date, name, position, change_volume, change_reason, avg_price

        使用示例:
            insider = client.get_insider_trade(symbols=["688981.SH"])
            buy_only = insider.filter(pl.col("change_volume") > 0)  # 只关注增持
        """
        conditions = []
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        if start_date:
            conditions.append(f"change_date >= '{start_date}'")
        if end_date:
            conditions.append(f"change_date <= '{end_date}'")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM lc_inner_holding_chg {where} ORDER BY change_date DESC, symbol"
        return self._pg_query(sql)

    def get_major_shareholder_trade(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """读取重要股东交易记录。

        PG 表: import_shareholder_td_record (23,421 行)
        返回列: symbol, trade_date, shareholder_name, trade_type, volume, price

        使用示例:
            major = client.get_major_shareholder_trade(start_date=date(2026,1,1))
            reduce = major.filter(pl.col("trade_type").str.contains("减持"))
        """
        conditions = []
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        if start_date:
            conditions.append(f"trade_date >= '{start_date}'")
        if end_date:
            conditions.append(f"trade_date <= '{end_date}'")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM import_shareholder_td_record {where} ORDER BY trade_date DESC, symbol"
        return self._pg_query(sql)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 业绩预告 / 分红 / IPO
    # ═══════════════════════════════════════════════════════════════

    def get_performance_forecast(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """读取业绩预告。

        PG 表: lc_perf_notice (7,420 行)
        返回列: symbol, notice_date, report_period, forecast_type,
                net_profit_lower, net_profit_upper, change_pct_lower, change_pct_upper

        forecast_type 取值: 预增/预减/扭亏/首亏/续盈/续亏/略增/略减/不确定

        使用示例:
            pf = client.get_performance_forecast(start_date=date(2026,1,1))
            good = pf.filter(pl.col("forecast_type").is_in(["预增", "扭亏", "略增"]))
        """
        conditions = []
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        if start_date:
            conditions.append(f"notice_date >= '{start_date}'")
        if end_date:
            conditions.append(f"notice_date <= '{end_date}'")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM lc_perf_notice {where} ORDER BY notice_date DESC, symbol"
        return self._pg_query(sql)

    def get_dividend_plan(
        self, symbols: Optional[List[str]] = None
    ) -> pl.DataFrame:
        """读取分红送转方案。

        PG 表: lc_dividend_and_increase (23,898 行)
        返回列: symbol, dividend_plan_date, cash_div_per_share, stock_div_ratio,
                ex_div_date, record_date, dividend_plan

        使用示例:
            div = client.get_dividend_plan(symbols=["688981.SH"])
            cash_div = div.filter(pl.col("cash_div_per_share") > 0.5)
        """
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            return self._pg_query(
                f"SELECT * FROM lc_dividend_and_increase WHERE symbol IN ({syms}) ORDER BY ex_div_date DESC"
            )
        return self._pg_query(
            "SELECT * FROM lc_dividend_and_increase ORDER BY ex_div_date DESC"
        )

    def get_ipo_info(
        self,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """读取 IPO 信息。

        PG 表: stock_ipo_info (149 行)
        返回列: symbol, ipo_date, issue_price, issue_volume, online_ratio, raised_amount

        使用示例:
            ipos = client.get_ipo_info(start_date=date(2025,1,1))
        """
        conditions = []
        if start_date:
            conditions.append(f"ipo_date >= '{start_date}'")
        if end_date:
            conditions.append(f"ipo_date <= '{end_date}'")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM stock_ipo_info {where} ORDER BY ipo_date DESC"
        return self._pg_query(sql)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 质押 / 解禁 / 停复牌 / 公告
    # ═══════════════════════════════════════════════════════════════

    def get_shareholder_pledge(
        self, symbols: Optional[List[str]] = None
    ) -> pl.DataFrame:
        """读取股东股权质押信息。

        PG 表: corp_shareholder_share_pledge (6,236 行)
        返回列: symbol, shareholder_name, pledge_volume, pledge_ratio,
                pledge_start_date, pledge_end_date

        使用示例:
            pledge = client.get_shareholder_pledge(symbols=["688981.SH"])
            high = pledge.filter(pl.col("pledge_ratio") > 0.5)
        """
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            return self._pg_query(
                f"SELECT * FROM corp_shareholder_share_pledge WHERE symbol IN ({syms}) ORDER BY pledge_start_date DESC"
            )
        return self._pg_query(
            "SELECT * FROM corp_shareholder_share_pledge ORDER BY pledge_start_date DESC"
        )

    def get_limited_shares_unlock(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """读取限售股解禁信息。

        PG 表: sr_limited_shares_listing_time (36 行)
        返回列: symbol, unlock_date, unlock_volume, unlock_ratio

        使用示例:
            unlock = client.get_limited_shares_unlock(start_date=date.today())
        """
        conditions = []
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        if start_date:
            conditions.append(f"unlock_date >= '{start_date}'")
        if end_date:
            conditions.append(f"unlock_date <= '{end_date}'")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM sr_limited_shares_listing_time {where} ORDER BY unlock_date"
        return self._pg_query(sql)

    def get_suspension_info(
        self, symbols: Optional[List[str]] = None
    ) -> pl.DataFrame:
        """读取停复牌信息。

        PG 表: suspen_prompt_info (3,574 行)
        返回列: symbol, suspend_date, resume_date, suspend_reason

        使用示例:
            susp = client.get_suspension_info()
            current = susp.filter(pl.col("resume_date").is_null())  # 当前仍停牌的
        """
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            return self._pg_query(
                f"SELECT * FROM suspen_prompt_info WHERE symbol IN ({syms}) ORDER BY suspend_date DESC"
            )
        return self._pg_query(
            "SELECT * FROM suspen_prompt_info ORDER BY suspend_date DESC"
        )

    def get_announcements(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """读取公告信息。

        PG 表: announcements (19 行，测试数据)
        返回列: symbol, title, announce_date, summary, link
        """
        conditions = []
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        if start_date:
            conditions.append(f"announce_date >= '{start_date}'")
        if end_date:
            conditions.append(f"announce_date <= '{end_date}'")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM announcements {where} ORDER BY announce_date DESC"
        return self._pg_query(sql)

    def get_company_info(
        self, symbols: Optional[List[str]] = None
    ) -> pl.DataFrame:
        """读取公司基本信息。get_sec_basic_info 的别名。"""
        return self.get_sec_basic_info(symbols)

    # ═══════════════════════════════════════════════════════════════
    # 读取方法 — 信号和回测（Phase 2 新增）
    # ═══════════════════════════════════════════════════════════════

    def get_signals(
        self,
        signal_name: Optional[str] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """从 ClickHouse 读取策略信号。

        返回列: date, symbol, signal_id, signal_name, signal_value, weight, direction
        """
        ch_db = self.config.clickhouse.database
        conditions = []
        if signal_name:
            conditions.append(f"signal_name = '{signal_name}'")
        if start_date:
            conditions.append(f"date >= '{start_date}'")
        if end_date:
            conditions.append(f"date <= '{end_date}'")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT * FROM {ch_db}.signals {where} ORDER BY date, symbol"
        result = self.ch.query_arrow(sql)
        df = pl.from_arrow(result)
        return df if not df.is_empty() else pl.DataFrame()

    def get_pre_close(
        self, symbols: List[str], base_date: Optional[date] = None
    ) -> dict[str, float]:
        """从 ClickHouse 批量读取昨收价（前一日收盘价）。

        优先从 market_bars 查最近交易日，Redis QMT 快照作为实时降级。

        Returns: {symbol: pre_close}
        """
        from datetime import timedelta
        ch_db = self.config.clickhouse.database
        base = base_date or date.today()
        result = {}
        missing = set(symbols)

        # 批量查询: 一次性取所有 symbol 的最近一条 bar
        sym_list = ",".join(f"'{s}'" for s in symbols)
        try:
            sql = f"""
                SELECT symbol, close FROM {ch_db}.market_bars
                WHERE symbol IN ({sym_list}) AND date < '{base}'
                ORDER BY symbol, date DESC
                LIMIT 1 BY symbol
            """
            rows = self.ch.query_arrow(sql)
            df = pl.from_arrow(rows)
            for row in df.to_dicts():
                s = row["symbol"]
                result[s] = float(row["close"])
                missing.discard(s)
        except Exception:
            logger.warning("批量昨收价查询失败，降级到逐个 Redis 查询", exc_info=True)

        # 降级: Redis QMT 实时快照 (仅查询未命中的)
        for s in missing:
            try:
                quote = self.redis.hgetall(f"quote:{s}")
                pc = float(quote.get("pre_close", 0) or quote.get("lastSettlementPrice", 0))
                if pc > 0:
                    result[s] = pc
            except Exception:
                pass
        return result

    def get_limit_prices(
        self, symbols: List[str]
    ) -> dict[str, tuple[float, float]]:
        """从 Redis 读取涨跌停价格。返回 {symbol: (limit_up, limit_down)}。

        Redis Key: quote:{symbol} → QMT Poller 写入的 JSON 字符串
        """
        import json
        result = {}
        for sym in symbols:
            try:
                raw = self.redis.get(f"quote:{sym}")
                if not raw:
                    continue
                data = json.loads(raw) if isinstance(raw, str) else raw
                limit_up = float(data.get("up_limit", 0) or 0)
                limit_down = float(data.get("down_limit", 0) or 0)
                if limit_up > 0 or limit_down > 0:
                    result[sym] = (limit_up, limit_down)
            except (ValueError, TypeError, KeyError, Exception):
                continue
        return result

    def get_status(self, symbols: List[str]) -> dict[str, str]:
        """从 Redis 读取股票实时状态。返回 {symbol: status}。

        status: active / ST / suspended / delisted / unknown
        数据来源: QMT quote:{symbol} JSON，有行情数据即视为 active
        """
        import json
        result = {}
        for sym in symbols:
            try:
                raw = self.redis.get(f"quote:{sym}")
                if not raw:
                    continue
                data = json.loads(raw) if isinstance(raw, str) else raw
                last_price = float(data.get("last_price", 0) or 0)
                if last_price > 0:
                    result[sym] = "active"
            except Exception:
                continue
        return result

    def get_divid_factors(self, symbol: str) -> pl.DataFrame:
        """从 PostgreSQL 读取除权除息因子。

        PG 表: lc_dividend_and_increase (23,898 行)
        返回列: symbol, ex_div_date, cash_div_per_share, stock_div_ratio
        """
        return self._pg_query(
            "SELECT symbol, ex_div_date, cash_div_per_share, stock_div_ratio "
            "FROM lc_dividend_and_increase WHERE symbol = $1 "
            "ORDER BY ex_div_date DESC",
            (symbol,),
        )

    def get_margin_trading(
        self,
        symbols: Optional[List[str]] = None,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> pl.DataFrame:
        """读取融资融券数据。

        当前从 iFinD adapter 获取（THS_BD API）。
        PG thsetl 同步表待配置。

        返回列: symbol, trade_date, margin_buy, margin_balance, short_sell, short_balance
        """
        source = self.source
        try:
            return source.get_margin_trading(symbols=symbols, start=start_date, end=end_date)
        except AttributeError:
            logger.warning("当前数据源不支持融资融券查询")
            return pl.DataFrame()

    def get_positions(
        self,
        account_id: Optional[str] = None,
        symbols: Optional[List[str]] = None,
    ) -> pl.DataFrame:
        """从 PostgreSQL 读取当前持仓。

        返回列: account_id, symbol, volume, available, avg_cost, last_price, market_value, unrealized_pnl
        """
        conditions = []
        if account_id:
            conditions.append(f"account_id = '{account_id}'")
        if symbols:
            syms = ",".join(f"'{s}'" for s in symbols)
            conditions.append(f"symbol IN ({syms})")
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"""
            SELECT p.account_id, p.symbol, p.volume, p.available, p.avg_cost,
                   p.last_price, p.market_value, p.unrealized_pnl
            FROM positions p
            {where}
            ORDER BY p.symbol
        """
        return self._pg_query(sql)

    # ═══════════════════════════════════════════════════════════════
    # 写入方法（按环境自动路由）
    # ═══════════════════════════════════════════════════════════════

    def write_instruments(self, df: pl.DataFrame) -> int:
        """写入品种列表到 PG instruments 表。幂等（ON CONFLICT DO NOTHING）。"""
        if df.is_empty():
            return 0
        import asyncio
        pg = self.config.postgres
        rows = [(r.get("symbol",""), r.get("exchange",""), r.get("name_cn",""),
                 r.get("list_date"), r.get("status","active")) for r in df.to_dicts()]

        async def _batch():
            import asyncpg
            conn = await asyncpg.connect(host=pg.host, port=pg.port, user=pg.user,
                                         password=pg.password, database=pg.database)
            try:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS instruments (
                        symbol VARCHAR(32) NOT NULL UNIQUE,
                        exchange VARCHAR(16) NOT NULL,
                        asset_type VARCHAR(16) DEFAULT 'stock',
                        name_cn VARCHAR(64),
                        list_date DATE,
                        status VARCHAR(16) DEFAULT 'ACTIVE'
                    )
                """)
                result = await conn.executemany(
                    "INSERT INTO instruments (symbol, exchange, name_cn, list_date, status) "
                    "VALUES ($1,$2,$3,$4,$5) ON CONFLICT(symbol) DO NOTHING",
                    rows,
                )
                return result
            finally:
                await conn.close()

        cnt = asyncio.run(_batch()) or 0
        cnt = cnt if isinstance(cnt, int) and cnt > 0 else len(rows)
        logger.info("写入 %d 条 instruments → %s", cnt, pg.database)
        return cnt

    def write_calendar(self, df: pl.DataFrame) -> int:
        """写入交易日历到 PG trading_calendar 表。幂等。"""
        if df.is_empty():
            return 0
        import asyncio
        pg = self.config.postgres
        rows = [(r.get("date"), r.get("exchange","SSE"), bool(r.get("is_trading_day", 1)))
                for r in df.to_dicts()]

        async def _batch():
            import asyncpg
            conn = await asyncpg.connect(host=pg.host, port=pg.port, user=pg.user,
                                         password=pg.password, database=pg.database)
            try:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS trading_calendar (
                        date DATE NOT NULL,
                        exchange VARCHAR(16) NOT NULL DEFAULT 'SSE',
                        is_trading_day BOOLEAN NOT NULL DEFAULT TRUE,
                        UNIQUE(date, exchange)
                    )
                """)
                return await conn.executemany(
                    "INSERT INTO trading_calendar (date, exchange, is_trading_day) "
                    "VALUES ($1,$2,$3) ON CONFLICT(date, exchange) DO NOTHING",
                    rows,
                )
            finally:
                await conn.close()

        cnt = asyncio.run(_batch()) or 0
        cnt = cnt if isinstance(cnt, int) and cnt > 0 else len(rows)
        logger.info("写入 %d 条 trading_calendar → %s", cnt, pg.database)
        return cnt

    # market_bars 表的合法列名（iFinD 可能返回多余列如 pre_close）
    _BAR_COLUMNS = {"symbol", "exchange", "date", "interval",
                    "open", "high", "low", "close", "volume", "amount", "turnover", "adj_factor"}

    def write_bars(self, df: pl.DataFrame) -> int:
        """写入 K 线到 ClickHouse market_bars（自动过滤多余列、补全缺失列）。"""
        if df.is_empty():
            return 0
        # 过滤多余列（iFinD 可能返回 pre_close 等 CH 表不存在的列）
        avail = [c for c in df.columns if c in self._BAR_COLUMNS]
        filtered = df.select(avail)
        # 补全缺失列
        for c in self._BAR_COLUMNS:
            if c not in filtered.columns:
                if c == "interval":
                    filtered = filtered.with_columns(pl.lit("1d").alias("interval"))
                elif c == "exchange":
                    filtered = filtered.with_columns(
                        pl.when(pl.col("symbol").str.ends_with(".SH")).then(pl.lit("SSE"))
                        .otherwise(pl.lit("SZSE")).alias("exchange")
                    )
                elif c == "adj_factor":
                    filtered = filtered.with_columns(pl.lit(1.0).alias("adj_factor"))
                else:
                    filtered = filtered.with_columns(pl.lit(None).alias(c))
        ch_db = self.config.clickhouse.database
        self.ch.insert_arrow(
            table="market_bars",
            arrow_table=filtered.to_arrow(),
            database=ch_db,
        )
        logger.info("写入 %d 条 Bar 到 %s.market_bars", len(filtered), ch_db)
        return len(filtered)

    def write_factors(self, df: pl.DataFrame) -> int:
        """写入因子值到 ClickHouse factor_values。"""
        if df.is_empty():
            return 0
        ch_db = self.config.clickhouse.database
        self.ch.insert_arrow(
            table="factor_values",
            arrow_table=df.to_arrow(),
            database=ch_db,
        )
        return len(df)

    def write_signals(self, df: pl.DataFrame) -> int:
        """写入信号到 ClickHouse signals 表。"""
        if df.is_empty():
            return 0
        ch_db = self.config.clickhouse.database
        self.ch.insert_arrow(
            table="signals",
            arrow_table=df.to_arrow(),
            database=ch_db,
        )
        logger.info("写入 %d 条信号 → %s.signals", len(df), ch_db)
        return len(df)

    # 缓存的 Kafka producer（按 bootstrap_servers key），避免每次创建新连接
    _kafka_cache: dict[str, Any] = {}

    def write_to_kafka(self, topic: str, data: bytes) -> None:
        """写入消息到 Kafka（复用 producer 连接）。

        PROD: 直接写入指定 Topic
        DEV:  只允许写入 dev.* 前缀的 Topic，否则抛出 RuntimeError
        """
        if self.env != "prod" and not topic.startswith("dev."):
            raise RuntimeError(
                f"DEV 环境禁止写入生产 Kafka Topic: {topic}。请改用 dev.{topic}"
            )
        try:
            from kafka import KafkaProducer
            bs = self.config.kafka.bootstrap_servers
            producer = self._kafka_cache.get(bs)
            if producer is None:
                producer = KafkaProducer(
                    bootstrap_servers=bs,
                    value_serializer=lambda v: v if isinstance(v, bytes) else str(v).encode("utf-8"),
                    acks="all",
                    enable_idempotence=True,
                    retries=3,
                    max_block_ms=5000,
                )
                self._kafka_cache[bs] = producer
            future = producer.send(topic, data)
            producer.flush(timeout=5)
            logger.info("[Kafka] topic=%s payload=%d bytes", topic, len(data))
        except ImportError:
            logger.warning("[Kafka] kafka-python 未安装，消息未发送 topic=%s", topic)
        except Exception as e:
            logger.error("[Kafka] 发送失败 topic=%s: %s", topic, e)

    def send_signal(self, signal, topic: str = "dev.signals.raw") -> str:
        """发送交易信号到 Kafka。

        Args:
            signal: Signal 对象（quant.shared.types.Signal）
            topic: Kafka 主题，默认 dev.signals.raw

        Returns:
            signal_id
        """
        import json
        payload = json.dumps({
            "signal_id": signal.signal_id,
            "strategy_id": signal.strategy_id,
            "strategy_name": signal.strategy_name,
            "symbol": signal.symbol,
            "direction": signal.direction,
            "target_weight": signal.target_weight,
            "signal_strength": signal.signal_strength,
            "price": signal.price,
            "quantity": signal.quantity,
            "order_type": signal.order_type,
            "ttl_ms": signal.ttl_ms,
            "reason": signal.reason,
            "created_at": signal.created_at.isoformat(),
        }, ensure_ascii=False).encode("utf-8")
        self.write_to_kafka(topic, payload)
        return signal.signal_id

    def send_audit_event(self, event_type: str, strategy_id: str, payload: dict,
                         topic: str = "dev.audit.events") -> None:
        """发送审计事件到 Kafka。"""
        import json
        data = json.dumps({
            "event_type": event_type,
            "strategy_id": strategy_id,
            "timestamp": __import__("datetime").datetime.now().isoformat(),
            "payload": payload,
        }, ensure_ascii=False).encode("utf-8")
        self.write_to_kafka(topic, data)

    # ── 资源释放 ──

    def get_date_offset(
        self, base_date: date = None, offset: str = "-1",
        market_code: str = "212001",
    ) -> list[str]:
        """日期偏移计算。如获取前 1 个交易日。

        Args:
            base_date: 基准日期，默认今天
            offset: 前推负数(如-5)，后推正数(如+5)
            market_code: 212001=上交所 212100=深交所

        Returns: 日期字符串列表
        """
        source = self.source
        try:
            return source.get_date_offset(market_code=market_code, offset=offset, base_date=base_date)
        except AttributeError:
            return []

    def smart_stock_picking(self, query: str) -> pl.DataFrame:
        """自然语言智能选股。不消耗数据流量。

        Args:
            query: 如 "主力资金流向"、"涨跌幅"、"股性评分"
        """
        source = self.source
        try:
            return source.smart_stock_picking(query)
        except AttributeError:
            return pl.DataFrame()

    def get_report(
        self, symbols: List[str], start_date: date, end_date: date,
        report_type: str = "901",
    ) -> pl.DataFrame:
        """公告查询。"""
        source = self.source
        try:
            return source.get_report(symbols, start_date, end_date, report_type)
        except AttributeError:
            return pl.DataFrame()

    def get_data_volume(self) -> dict:
        """查询 iFinD 数据使用量。"""
        source = self.source
        try:
            return source.get_data_volume()
        except AttributeError:
            return {}

    def convert_to_thscode(self, sec_code: str, mode: str = "seccode") -> dict:
        """证券代码 → 同花顺内部代码。"""
        source = self.source
        try:
            return source.convert_to_thscode(sec_code, mode)
        except AttributeError:
            return {}

    def close(self) -> None:
        """关闭所有连接。"""
        if self._ch:
            self._ch.close()
            self._ch = None
        if self._redis:
            self._redis.close()
            self._redis = None
        if self._pg_pool:
            try:
                import asyncio
                asyncio.run(self._pg_pool.close())
            except Exception:
                pass  # 事件循环冲突时忽略，PG 连接池会自行回收
            self._pg_pool = None
        if self._source:
            try:
                self._source.close()
            except Exception:
                pass
            self._source = None
        logger.info("DataClient 已关闭所有连接")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
