"""因子评估引擎 — M2 核心模块。

输入: DataClient + 因子名 + 日期范围
输出: FactorEvalResult（IC 统计 + 分层回测 + 衰减分析）

所有因子值通过 DataClient.get_factors() 从 ClickHouse 读取（由 compute.py 写入）。
"""

from __future__ import annotations

import re
from datetime import date, timedelta

import polars as pl

from quant.factor_platform.evaluation.base import FactorEvalResult, pearson_corr, spearman_corr
from quant.shared.service_ports import runtime_environment


_DATABASE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _clickhouse_database(client) -> str:
    """Resolve the current environment database without crossing DEV/MASTER."""
    database = getattr(client, "database", None)
    if not database:
        config = getattr(client, "config", None)
        clickhouse = getattr(config, "clickhouse", None) if config is not None else None
        database = getattr(clickhouse, "database", None) if clickhouse is not None else None
    if not database:
        database = "quant" if runtime_environment() == "prod" else "quant_dev"
    database = str(database)
    if not _DATABASE_IDENTIFIER.fullmatch(database):
        raise ValueError(f"Invalid ClickHouse database identifier: {database!r}")
    return database


class FactorEvaluator:
    """因子评估器。

    通过 DataClient 读取 M1 产出的因子值 + 行情数据，
    计算 IC、Rank IC、ICIR 等评估指标。

    Usage:
        from quant.shared.config import get_config
        from quant.data_platform.client import DataClient

        config = get_config("dev")
        client = DataClient(config)
        evaluator = FactorEvaluator(client)

        result = evaluator.evaluate(
            factor_name="momentum_20d",
            start_date=date(2024, 1, 1),
            end_date=date(2025, 12, 31),
        )
        print(f"ICIR: {result.icir:.3f}")
    """

    def __init__(self, client, min_samples: int = 10):
        self.client = client
        self.min_samples = min_samples

    # ── 数据准备 ──

    def _get_factor_wide(
        self,
        factor_name: str,
        symbols: list[str] | None,
        start_date: date,
        end_date: date,
    ) -> pl.DataFrame:
        """拉取单个因子值，pivot 为宽表 (date × symbol)。

        日期范围查询：一次调用 get_factors()，消除逐日 CH 往返。
        只保留交易日（日历过滤）。
        """
        all_df = self.client.get_factors(
            factor_names=[factor_name],
            start_date=start_date,
            end_date=end_date,
        )
        if all_df.is_empty():
            return pl.DataFrame()

        # 日历过滤：只保留交易日
        cal = self.client.get_trading_calendar(start_date, end_date)
        if not cal.is_empty():
            trade_dates_raw = cal.filter(
                pl.col("is_trading_day").cast(pl.Boolean)
            )["date"].to_list()
            # 统一转为 date 对象（HTTP API 可能返回字符串）
            from datetime import date as _date
            trade_dates = [
                _date.fromisoformat(d) if isinstance(d, str) else d
                for d in trade_dates_raw
            ]
            if "date" in all_df.columns:
                all_df = all_df.with_columns(pl.col("date").cast(pl.Date))
                all_df = all_df.filter(pl.col("date").is_in(trade_dates))

        if all_df.is_empty():
            return pl.DataFrame()

        all_df = all_df.with_columns(pl.col("date").cast(pl.Date))
        # 去重：factor_values 可能有重复 (symbol, date, factor_name) 行
        all_df = all_df.unique(subset=["symbol", "date", "factor_name"], keep="last")
        wide = all_df.pivot(
            index="date", on="symbol", values="factor_value"
        )
        return wide.sort("date")

    def _compute_forward_return(
        self,
        symbols: list[str] | None,
        start_date: date,
        end_date: date,
    ) -> pl.DataFrame:
        """计算次日收益率 r_{t+1} = close_{t+1} / close_t - 1。

        返回宽表 (date × symbol)。
        """
        s = start_date - timedelta(days=5)   # 多拉几天防边界不足
        e = end_date + timedelta(days=1)

        bars = self.client.get_bars(symbols, s, e)
        if bars.is_empty():
            return pl.DataFrame()
        # 统一 date 类型：HTTP API 可能返回字符串，转为 pl.Date
        if "date" in bars.columns and bars["date"].dtype != pl.Date:
            bars = bars.with_columns(pl.col("date").cast(pl.Date))
        # market_bars 可能有重复 (symbol, date) 行，先去重避免 shift 计算错乱
        bars = bars.unique(subset=["symbol", "date"], keep="last")

        results: list[pl.DataFrame] = []
        for _sym, group in bars.sort(["symbol", "date"]).group_by("symbol"):
            df = group.sort("date").with_columns(
                (pl.col("close").shift(-1) / pl.col("close") - 1.0)
                .alias("forward_return")
            )
            results.append(df.select(["symbol", "date", "forward_return"]))

        fwd = pl.concat(results)
        # 去重：API 可能返回重复 (symbol, date) 行
        fwd = fwd.unique(subset=["symbol", "date"], keep="last")
        wide = fwd.pivot(
            index="date", on="symbol", values="forward_return"
        )
        return wide.sort("date")

    # ── IC 计算 ──

    def _calc_ic_series(
        self,
        factor_wide: pl.DataFrame,
        forward_wide: pl.DataFrame,
    ) -> tuple[list[dict], int]:
        """逐日计算 IC (Pearson) 和 Rank IC (Spearman)。

        Returns:
            (ic_data, max_symbols): ic_data 含 n_valid 字段，max_symbols 为理论最大股票数
        """
        # 防御：统一 date 类型为 pl.Date，避免 date vs str 导致交集为空
        if "date" in factor_wide.columns and factor_wide["date"].dtype != pl.Date:
            factor_wide = factor_wide.with_columns(pl.col("date").cast(pl.Date))
        if "date" in forward_wide.columns and forward_wide["date"].dtype != pl.Date:
            forward_wide = forward_wide.with_columns(pl.col("date").cast(pl.Date))

        common_dates = sorted(
            set(factor_wide["date"].to_list())
            & set(forward_wide["date"].to_list())
        )
        symbol_cols_f = [c for c in factor_wide.columns if c != "date"]
        symbol_cols_r = [c for c in forward_wide.columns if c != "date"]
        common_symbols = sorted(set(symbol_cols_f) & set(symbol_cols_r))
        # 自适应 min_samples：如果截面股票数少于阈值，自动降低避免全部天数被跳过
        effective_min = min(self.min_samples, max(len(common_symbols) - 1, 3))

        ic_data: list[dict] = []
        for d in common_dates:
            f_row = factor_wide.filter(pl.col("date") == d)
            r_row = forward_wide.filter(pl.col("date") == d)
            if f_row.is_empty() or r_row.is_empty():
                continue

            f_vals = []
            r_vals = []
            for s in common_symbols:
                if s in f_row.columns and s in r_row.columns:
                    fv = f_row[0, s]
                    rv = r_row[0, s]
                    if fv is not None and rv is not None:
                        f_vals.append(fv)
                        r_vals.append(rv)

            if len(f_vals) < effective_min:
                continue

            ic = pearson_corr(f_vals, r_vals)
            rank_ic = spearman_corr(f_vals, r_vals)
            ic_data.append({
                "date": str(d) if not isinstance(d, str) else d,
                "ic": ic,
                "rank_ic": rank_ic,
                "n_valid": len(f_vals),
            })

        return ic_data, len(common_symbols)

    # ── 分层回测 ──

    def _compute_layer_returns(
        self,
        factor_wide: pl.DataFrame,
        forward_wide: pl.DataFrame,
        n_layers: int = 5,
    ) -> dict:
        """按因子值分 n 组，计算各组等权收益率和净值曲线。

        Returns:
            {long_ann_return, short_ann_return, spread_ann_return,
             max_drawdown, layer_nav: [{date, L1..Ln}, ...]}
        """
        common_dates = sorted(
            set(factor_wide["date"].to_list())
            & set(forward_wide["date"].to_list())
        )
        sym_f = [c for c in factor_wide.columns if c != "date"]
        sym_r = [c for c in forward_wide.columns if c != "date"]
        common_symbols = sorted(set(sym_f) & set(sym_r))

        if len(common_symbols) < n_layers:
            return {
                "long_ann_return": 0.0, "short_ann_return": 0.0,
                "spread_ann_return": 0.0, "max_drawdown": 0.0, "layer_nav": [],
            }

        # 逐日分组收益
        layer_returns: dict[int, list[float]] = {i: [] for i in range(n_layers)}
        for d in common_dates:
            vals: list[tuple[str, float, float]] = []
            for s in common_symbols:
                if s in factor_wide.columns and s in forward_wide.columns:
                    fv = factor_wide.filter(pl.col("date") == d)[0, s]
                    rv = forward_wide.filter(pl.col("date") == d)[0, s]
                    if fv is not None and rv is not None:
                        vals.append((s, fv, rv))

            if len(vals) < n_layers:
                continue

            vals.sort(key=lambda x: x[1])  # 按因子值升序
            n = len(vals)
            for g in range(n_layers):
                start = g * n // n_layers
                end = (g + 1) * n // n_layers
                group_ret = sum(v[2] for v in vals[start:end]) / (end - start)
                layer_returns[g].append(group_ret)

        if not layer_returns[0]:
            return {
                "long_ann_return": 0.0, "short_ann_return": 0.0,
                "spread_ann_return": 0.0, "max_drawdown": 0.0, "layer_nav": [],
            }

        # 净值曲线
        nav = {g: [1.0] for g in range(n_layers)}
        n_days = len(layer_returns[0])
        for i in range(n_days):
            for g in range(n_layers):
                nav[g].append(nav[g][-1] * (1.0 + layer_returns[g][i]))

        # 年化收益
        ann = {}
        for g in range(n_layers):
            ann[g] = nav[g][-1] ** (252.0 / n_days) - 1.0 if n_days > 0 else 0.0

        # 多空最大回撤
        spread_nav = []
        for i in range(n_days + 1):
            spread_nav.append(nav[n_layers - 1][i] - nav[0][i] + 1.0)
        peak = 1.0
        max_dd = 0.0
        for v in spread_nav:
            if v > peak:
                peak = v
            dd = v / peak - 1.0
            if dd < max_dd:
                max_dd = dd

        layer_nav_data = [
            {"date": str(common_dates[i]) if i < len(common_dates) else "end",
             **{f"L{g+1}": round(nav[g][i + 1], 6) for g in range(n_layers)}}
            for i in range(n_days)
        ]

        return {
            "long_ann_return": ann[n_layers - 1],   # top 组
            "short_ann_return": ann[0],              # bottom 组
            "spread_ann_return": ann[n_layers - 1] - ann[0],
            "max_drawdown": max_dd,
            "layer_nav": layer_nav_data,
        }

    # ── IC 衰减 ──

    def _compute_ic_decay(
        self,
        factor_wide: pl.DataFrame,
        forward_wide: pl.DataFrame,
        lags: list[int] | None = None,
    ) -> list[dict]:
        """IC 衰减分析：计算 lag=1/2/3/5/10/20 的 IC 均值。

        对每个 lag L：用因子值 t 日截面 vs forward return_{t+L} 计算 IC。
        forward return_{t+L} 由已有的 forward_wide 逐日拼接而来。
        """
        if lags is None:
            lags = [1, 2, 3, 5, 10, 20]

        common_dates = sorted(
            set(factor_wide["date"].to_list())
            & set(forward_wide["date"].to_list())
        )
        sym_f = [c for c in factor_wide.columns if c != "date"]
        sym_r = [c for c in forward_wide.columns if c != "date"]
        common_symbols = sorted(set(sym_f) & set(sym_r))
        decay_effective_min = min(self.min_samples, max(len(common_symbols) - 1, 3))

        if len(common_symbols) < decay_effective_min or len(common_dates) < max(lags, default=1) + 1:
            return []

        # 将 fwd wide 转为 {date: {symbol: value}} 便于查 lag
        fwd_map: dict[str, dict[str, float]] = {}
        for d in common_dates:
            row = forward_wide.filter(pl.col("date") == d)
            if row.is_empty():
                continue
            fwd_map[str(d)] = {}
            for s in common_symbols:
                if s in row.columns:
                    v = row[0, s]
                    if v is not None:
                        fwd_map[str(d)][s] = v

        import statistics
        decay: list[dict] = []
        for lag in lags:
            ic_vals: list[float] = []
            for i, d in enumerate(common_dates):
                future_d = common_dates[i + lag] if i + lag < len(common_dates) else None
                if future_d is None:
                    continue
                f_str = str(d)
                fwd_str = str(future_d)
                if f_str not in fwd_map or fwd_str not in fwd_map:
                    continue

                f_row = factor_wide.filter(pl.col("date") == d)
                if f_row.is_empty():
                    continue

                f_vals, r_vals = [], []
                for s in common_symbols:
                    fv = f_row[0, s] if s in f_row.columns else None
                    rv = fwd_map[fwd_str].get(s)
                    if fv is not None and rv is not None:
                        f_vals.append(fv)
                        r_vals.append(rv)

                if len(f_vals) < decay_effective_min:
                    continue

                from quant.factor_platform.evaluation.base import spearman_corr
                ic_vals.append(spearman_corr(f_vals, r_vals))

            ic_mean_val = statistics.mean(ic_vals) if ic_vals else 0.0
            ic_std_val = statistics.stdev(ic_vals) if len(ic_vals) > 1 else 0.0
            icir_val = ic_mean_val / ic_std_val if ic_std_val > 0 else 0.0
            decay.append({"lag": lag, "ic_mean": ic_mean_val, "icir": icir_val, "n_days": len(ic_vals)})

        return decay

    # ── 持久化 ──

    def _persist_ic_series(self, result: FactorEvalResult) -> int:
        """将 IC 序列写入 ClickHouse factor_ic_series 表。

        自动创建表（幂等），逐日 INSERT IC 数据。
        client 可以是 DataClient 或 M1HttpClient — 优先用 CH 直连。
        """
        if not result.ic_series:
            return 0

        from datetime import date as _date
        today = _date.today().isoformat()
        database = _clickhouse_database(self.client)

        # 构建插入数据
        rows_sql = []
        for d in result.ic_series:
            ic_date = d["date"]
            ic = d["ic"]
            rank_ic = d["rank_ic"]
            n_valid = d.get("n_valid", 0)
            rows_sql.append(
                f"('{result.factor_name}','{today}','{ic_date}',{ic},{rank_ic},{n_valid})"
            )

        # 尝试通过 client 写入 CH
        sql = (
            f"CREATE TABLE IF NOT EXISTS {database}.factor_ic_series "
            "(factor_name String, eval_date Date, ic_date Date, "
            "ic Float64, rank_ic Float64, n_valid UInt16) "
            "ENGINE = MergeTree() ORDER BY (factor_name, ic_date)"
        )

        try:
            ch = getattr(self.client, "ch", None)
            if ch is not None:
                ch.command(sql)
                ch.command(
                    f"INSERT INTO {database}.factor_ic_series "
                    f"(factor_name, eval_date, ic_date, ic, rank_ic, n_valid) "
                    f"VALUES {','.join(rows_sql)}"
                )
                return len(rows_sql)
        except Exception:
            pass

        # M1HttpClient fallback: 使用 _query_ch 的 POST 方式
        try:
            _query_ch = getattr(self.client, "_query_ch", None)
            _ch_url = getattr(self.client, "ch_url", None)
            if _query_ch is not None and _ch_url:
                import os as _os
                import urllib.request as _ur
                pwd = _os.getenv("CH_PASSWORD", "CH_QUANT_PWD_CHANGE_ME")  # noqa: S105
                # DDL 用 POST body 发送
                ddlsql = (
                    f"CREATE TABLE IF NOT EXISTS {database}.factor_ic_series "
                    "(factor_name String, eval_date Date, ic_date Date, "
                    "ic Float64, rank_ic Float64, n_valid UInt16) "
                    "ENGINE = MergeTree() ORDER BY (factor_name, ic_date)"
                )
                req = _ur.Request(_ch_url, data=ddlsql.encode(), method="POST")
                req.add_header("X-ClickHouse-User", "quant")
                req.add_header("X-ClickHouse-Key", pwd)
                _ur.urlopen(req, timeout=30)
                for batch_start in range(0, len(rows_sql), 500):
                    batch = rows_sql[batch_start:batch_start + 500]
                    insert = (
                        f"INSERT INTO {database}.factor_ic_series "
                        f"(factor_name, eval_date, ic_date, ic, rank_ic, n_valid) "
                        f"VALUES {','.join(batch)}"
                    )
                    req2 = _ur.Request(_ch_url, data=insert.encode(), method="POST")
                    req2.add_header("X-ClickHouse-User", "quant")
                    req2.add_header("X-ClickHouse-Key", pwd)
                    _ur.urlopen(req2, timeout=30)
                return len(rows_sql)
        except Exception:
            pass

        return 0

    # ── 主入口 ──

    def evaluate(
        self,
        factor_name: str,
        symbols: list[str] | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        apply_calendar: bool = True,
        ipo_min_days: int = 60,
        persist: bool = True,
    ) -> FactorEvalResult:
        """计算单个因子的完整评估指标。

        Args:
            factor_name: 因子名（如 "momentum_20d"）
            symbols: 股票列表，None = 全市场（自动从 client 获取）
            start_date: 评估开始日期
            end_date: 评估结束日期
            apply_calendar: 是否自动过滤 IPO/ST（默认 True）
            ipo_min_days: IPO 最小天数（默认 60）

        Returns:
            FactorEvalResult

        Raises:
            ValueError: 因子在指定日期范围内无数据
        """
        if start_date is None or end_date is None:
            raise ValueError("start_date 和 end_date 必填")

        # ── 日历过滤：剔除 IPO 新股 / ST / 停牌 ──
        eval_symbols = list(symbols) if symbols else None
        if apply_calendar and eval_symbols is None:
            try:
                instruments = self.client.get_instrument_list()
                if not instruments.is_empty() and "symbol" in instruments.columns:
                    from quant.factor_platform.calendar import FactorCalendar
                    instruments = FactorCalendar.filter_valid_stocks(
                        eval_date=end_date,
                        instruments=instruments,
                        ipo_min_days=ipo_min_days,
                    )
                    if "symbol" in instruments.columns:
                        eval_symbols = instruments["symbol"].to_list()
            except Exception:
                pass  # 过滤失败不阻塞评估

        factor_wide = self._get_factor_wide(
            factor_name, eval_symbols, start_date, end_date
        )
        # 确保 symbols 显式传入：factor_wide 已有实际数据列，从中提取股票列表
        if eval_symbols is None and not factor_wide.is_empty():
            eval_symbols = [c for c in factor_wide.columns if c != "date"]
        forward_wide = self._compute_forward_return(
            eval_symbols, start_date, end_date
        )

        if factor_wide.is_empty() or forward_wide.is_empty():
            raise ValueError(
                f"因子 {factor_name} 在 {start_date} ~ {end_date} 无数据"
            )

        ic_data, max_symbols = self._calc_ic_series(factor_wide, forward_wide)
        ics = [d["ic"] for d in ic_data]
        rank_ics = [d["rank_ic"] for d in ic_data]
        valid_counts = [d.get("n_valid", 0) for d in ic_data]

        import statistics
        ic_mean_val = statistics.mean(ics) if ics else 0.0
        ic_std_val = statistics.stdev(ics) if len(ics) > 1 else 0.0
        icir_val = ic_mean_val / ic_std_val if ic_std_val > 0 else 0.0
        rank_ic_mean_val = statistics.mean(rank_ics) if rank_ics else 0.0
        rank_ic_std = statistics.stdev(rank_ics) if len(rank_ics) > 1 else 0.0
        rank_icir_val = rank_ic_mean_val / rank_ic_std if rank_ic_std > 0 else 0.0
        ic_pos = sum(1 for x in ics if x > 0) / len(ics) if ics else 0.0
        coverage_mean = statistics.mean(valid_counts) / max_symbols if valid_counts and max_symbols > 0 else 0.0

        # 分层回测
        layer_result = self._compute_layer_returns(factor_wide, forward_wide)

        # IC 衰减
        decay_result = self._compute_ic_decay(factor_wide, forward_wide)

        # 查询因子分类（从 M2 目录）
        category = ""
        try:
            from quant.factor_platform.catalog import FactorCatalog
            category = FactorCatalog.get(factor_name).category
        except KeyError:
            pass

        result = FactorEvalResult(
            factor_name=factor_name,
            category=category,
            start_date=str(start_date),
            end_date=str(end_date),
            ic_mean=ic_mean_val,
            ic_std=ic_std_val,
            icir=icir_val,
            rank_ic_mean=rank_ic_mean_val,
            rank_icir=rank_icir_val,
            ic_positive_ratio=ic_pos,
            long_ann_return=layer_result["long_ann_return"],
            short_ann_return=layer_result["short_ann_return"],
            spread_ann_return=layer_result["spread_ann_return"],
            max_drawdown=layer_result["max_drawdown"],
            coverage_mean=coverage_mean,
            ic_series=ic_data,
            layer_nav=layer_result["layer_nav"],
            decay_series=decay_result,
        )

        if persist and result.ic_series:
            import contextlib
            with contextlib.suppress(Exception):
                self._persist_ic_series(result)  # 持久化失败不阻塞评估

        return result
