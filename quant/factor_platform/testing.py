"""因子中台测试工具 — MockDataClient 和辅助函数。

模块独立的 MockDataClient，可供 API 端点和测试代码共享引用，
避免生产代码 import tests/。
"""

from datetime import date, timedelta

import polars as pl


def _to_date(d) -> date:
    """将字符串或 date 转为 date，用于 polars date_range 参数。"""
    if isinstance(d, str):
        return date.fromisoformat(d)
    return d


class MockDataClient:
    """模拟 DataClient — 返回构造的因子值和 OHLCV 数据。"""

    _FACTOR_GENERATORS = {
        "momentum_20d":     lambda sym, d: 0.05  + (hash(sym + "m20") % 100) / 10000.0,
        "momentum_60d":     lambda sym, d: 0.08  + (hash(sym + "m60") % 150) / 10000.0,
        "momentum_120d":    lambda sym, d: 0.10  + (hash(sym + "m120") % 180) / 10000.0,
        "volatility_20d":   lambda sym, d: 0.25  + (hash(sym + "v20") % 100) / 1000.0,
        "volatility_60d":   lambda sym, d: 0.28  + (hash(sym + "v60") % 120) / 1000.0,
        "avg_turnover_20d": lambda sym, d: 0.02  + (hash(sym + "t20") % 50)  / 1000.0,
        "avg_volume_20d":   lambda sym, d: 5.0e6 + (hash(sym + "vol20") % 10000000) / 1.0,
        "ep_ttm":           lambda sym, d: 0.04  + (hash(sym + "ep")  % 80)  / 1000.0,
        "bp":               lambda sym, d: 0.30  + (hash(sym + "bp")  % 200) / 1000.0,
        "sp":               lambda sym, d: 0.50  + (hash(sym + "sp")  % 300) / 1000.0,
        "dividend_yield":   lambda sym, d: 0.015 + (hash(sym + "dy")  % 30)  / 1000.0,
        "ln_market_cap":    lambda sym, d: 23.0  + (hash(sym + "ln")  % 200) / 100.0,
        "roe":              lambda sym, d: 0.10  + (hash(sym + "roe") % 150) / 1000.0,
        "roa":              lambda sym, d: 0.05  + (hash(sym + "roa") % 80)  / 1000.0,
        "gross_margin":     lambda sym, d: 0.30  + (hash(sym + "gm")  % 200) / 1000.0,
        "net_margin":       lambda sym, d: 0.10  + (hash(sym + "nm")  % 100) / 1000.0,
        "debt_ratio":       lambda sym, d: 0.50  + (hash(sym + "dr")  % 300) / 1000.0,
        "turnover_vol_20d": lambda sym, d: 0.008 + (hash(sym + "tv20") % 20)  / 1000.0,
        "illiquidity_20d":  lambda sym, d: 0.05  + (hash(sym + "illiq") % 50) / 1000.0,
        "max_drawdown_60d": lambda sym, d: -0.15 + (hash(sym + "mdd")  % 100) / 1000.0,
        "skewness_60d":     lambda sym, d: 0.0   + (hash(sym + "skew") % 200 - 100) / 100.0,
        "kurtosis_60d":     lambda sym, d: 1.0   + (hash(sym + "kurt") % 100) / 10.0,
        "beta_60d":         lambda sym, d: 1.0   + (hash(sym + "beta") % 200 - 100) / 100.0,
        "alpha_60d":        lambda sym, d: 0.0   + (hash(sym + "alpha") % 200 - 100) / 100.0,
        "rsi_14d":          lambda sym, d: 50.0  + (hash(sym + "rsi")  % 400) / 10.0,
    }

    def __init__(self, n_symbols: int = 50, n_days: int = 100):
        self.n_symbols = n_symbols
        self._symbols = [f"{i:06d}.SZ" for i in range(1, n_symbols + 1)]
        self._start = date(2024, 1, 1)
        self._dates = [self._start + timedelta(days=i) for i in range(n_days)]
        self._factor_cache: dict[tuple, float] = {}  # (date,symbol,factor_name) → value

    def write_factors(self, df: pl.DataFrame) -> int:
        """Mock: 写入因子值到内存缓存，返回写入行数。"""
        need = {"symbol", "factor_name", "factor_value"}
        if not need.issubset(set(df.columns)):
            return 0
        for row in df.iter_rows(named=True):
            d = row.get("date", date.today())
            self._factor_cache[(d, row["symbol"], row["factor_name"])] = row["factor_value"]
        return len(df)

    def get_factors(self, date_val=None, factor_names=None,
                    start_date=None, end_date=None):
        # 优先从缓存读取
        if self._factor_cache:
            names = factor_names or list(self._FACTOR_GENERATORS.keys())
            if start_date is not None and end_date is not None:
                dates = pl.date_range(_to_date(start_date), _to_date(end_date), "1d", eager=True).to_list()
                rows = []
                for d in dates:
                    for sym in self._symbols:
                        for name in names:
                            key = (d, sym, name)
                            val = self._factor_cache.get(key)
                            if val is not None:
                                rows.append({"date": d, "symbol": sym, "factor_name": name, "factor_value": val})
                if rows:
                    return pl.DataFrame(rows)
            elif date_val is not None:
                d = _to_date(date_val)
                rows = []
                for sym in self._symbols:
                    for name in names:
                        key = (d, sym, name)
                        val = self._factor_cache.get(key)
                        if val is not None:
                            rows.append({"symbol": sym, "factor_name": name, "factor_value": val})
                if rows:
                    return pl.DataFrame(rows)
            # cache miss for requested params → fall through to generator

        # fallback: 用 _FACTOR_GENERATORS 生成
        names = factor_names or list(self._FACTOR_GENERATORS.keys())
        rows = []
        if start_date is not None and end_date is not None:
            dates = pl.date_range(_to_date(start_date), _to_date(end_date), "1d", eager=True).to_list()
        elif date_val is not None:
            dates = [_to_date(date_val)]
        else:
            dates = [self._dates[0]]
        for d in dates:
            for sym in self._symbols:
                for name in names:
                    gen = self._FACTOR_GENERATORS.get(name)
                    val = gen(sym, 0) if gen else 0.05 + (hash(sym + name) % 100) / 10000.0
                    row = {"symbol": sym, "factor_name": name, "factor_value": val}
                    if start_date is not None and end_date is not None:
                        row["date"] = d
                    rows.append(row)
        return pl.DataFrame(rows)

    def get_bars(self, symbols=None, start_date=None, end_date=None, interval="1d"):
        syms = symbols or self._symbols
        s = _to_date(start_date) if start_date else self._start
        e = _to_date(end_date) if end_date else self._dates[-1]
        date_range = pl.date_range(s, e, "1d", eager=True).to_list()
        rows = []
        for sym in syms:
            base = 10.0 + (hash(sym) % 500) / 100.0
            for i, d in enumerate(date_range):
                price = base + i * 0.01
                rows.append({
                    "symbol": sym, "date": d,
                    "open": price - 0.05, "high": price + 0.10,
                    "low": price - 0.10, "close": price,
                    "volume": 1_000_000, "amount": price * 1_000_000,
                    "turnover": 0.02,
                })
        return pl.DataFrame(rows)

    def get_trading_calendar(self, start, end):
        s = _to_date(start)
        e = _to_date(end)
        days = (e - s).days + 1
        return pl.DataFrame({
            "date": pl.date_range(s, e, "1d", eager=True),
            "is_trading_day": [True] * days,
        })

    def get_instrument_list(self):
        return pl.DataFrame({
            "symbol": self._symbols,
            "exchange": ["SZSE"] * len(self._symbols),
            "name_cn": [f"test{i}" for i in range(1, len(self._symbols) + 1)],
            "list_date": [date(2000, 1, 1)] * len(self._symbols),
            "status": ["active"] * len(self._symbols),
        })

    def get_fundamentals(self, symbols=None, report_date=None):
        syms = symbols or self._symbols
        return pl.DataFrame([
            {"symbol": sym, "report_date": report_date or date(2026, 3, 31),
             "pe_ttm": 25.0 + (hash(sym + "pe") % 200) / 10.0,
             "pb": 2.5 + (hash(sym + "pb") % 30) / 10.0,
             "ps": 3.0 + (hash(sym + "ps") % 40) / 10.0,
             "dividend_yield": 0.015 + (hash(sym + "dy") % 30) / 1000.0,
             "total_mv": 5e10 + (hash(sym + "mv") % 900) * 1e9,
             "total_shares": 1e9 + (hash(sym + "ts") % 500) * 1e9,
             "roe": 0.10 + (hash(sym + "roe") % 150) / 1000.0,
             "roa": 0.05 + (hash(sym + "roa") % 80) / 1000.0,
             "gross_margin": 0.30 + (hash(sym + "gm") % 200) / 1000.0,
             "net_margin": 0.10 + (hash(sym + "nm") % 100) / 1000.0,
             "total_liability": 5e9 + (hash(sym + "tl") % 500) * 1e9,
             "total_assets": 1e10 + (hash(sym + "ta") % 900) * 1e10,
             }
            for sym in syms
        ])

    def close(self):
        pass


def create_mock_client(n_symbols: int = 50, n_days: int = 100) -> MockDataClient:
    """工厂函数 — 创建 MockDataClient。"""
    return MockDataClient(n_symbols=n_symbols, n_days=n_days)
