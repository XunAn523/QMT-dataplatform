"""因子目录初始化数据 — M1 每新增因子，在此追加一条 FactorMeta。

模块加载时由 __init__.py 或启动脚本调用 register_batch() 注册到 FactorCatalog。
"""

from quant.factor_platform.catalog import FactorCatalog, FactorMeta

_CATALOG_ENTRIES = [
    # ═══ 动量类（✅ 依赖 market_bars.close，数据完整） ═══
    FactorMeta(
        name="momentum_20d", category="momentum",
        display_name="20日动量",
        description="(close / close_20d_ago - 1)",
        academic_ref="Jegadeesh & Titman (1993)",
        min_periods=21,
    ),
    FactorMeta(
        name="momentum_60d", category="momentum",
        display_name="60日动量",
        description="(close / close_60d_ago - 1)",
        academic_ref="Jegadeesh & Titman (1993)",
        min_periods=61,
    ),
    FactorMeta(
        name="momentum_120d", category="momentum",
        display_name="120日动量",
        description="(close / close_120d_ago - 1)",
        academic_ref="Jegadeesh & Titman (1993)",
        min_periods=121,
    ),

    # ═══ 波动类（✅ 依赖 market_bars.close，数据完整） ═══
    FactorMeta(
        name="volatility_20d", category="volatility",
        display_name="20日年化波动率",
        description="std(log_return, 20) * sqrt(252)",
        academic_ref="Ang et al. (2006)",
        min_periods=21,
    ),
    FactorMeta(
        name="volatility_60d", category="volatility",
        display_name="60日年化波动率",
        description="std(log_return, 60) * sqrt(252)",
        academic_ref="Ang et al. (2006)",
        min_periods=61,
    ),

    # ═══ 换手/流动性类 ═══
    FactorMeta(
        name="avg_turnover_20d", category="turnover",
        display_name="20日平均换手率",
        description="turnover.rolling_mean(20)",
        academic_ref="Datar et al. (1998)",
        min_periods=21,
        status="active",  # ✅ turnover 已验证有数据（6/12 服务器连通测试：样本[1.75, 2.71, 1.61]）
    ),
    FactorMeta(
        name="avg_volume_20d", category="turnover",
        display_name="20日平均成交量",
        description="volume.rolling_mean(20)",
        academic_ref="Lo & Wang (2000)",
        min_periods=21,
        # ✅ volume 有数据
    ),

    # ═══ 价值类（全部依赖 fundamental_daily，数据严重稀疏） ═══
    FactorMeta(
        name="ep_ttm", category="value",
        display_name="市盈率倒数",
        description="1 / pe_ttm",
        academic_ref="Basu (1977)",
        min_periods=1,
        # ⚠️ pe_ttm 约4%非空（最新报告期508只），IC统计显著性不足
    ),
    FactorMeta(
        name="bp", category="value",
        display_name="市净率倒数",
        description="1 / pb",
        academic_ref="Fama & French (1992)",
        min_periods=1,
        # ❌ pb 列几乎全 NULL，暂无有效数据
    ),
    FactorMeta(
        name="sp", category="value",
        display_name="市销率倒数",
        description="1 / ps",
        academic_ref="O'Shaughnessy (2011)",
        min_periods=1,
        # ❌ ps_ttm 列几乎全 NULL，暂无有效数据
    ),
    FactorMeta(
        name="dividend_yield", category="value",
        display_name="股息率",
        description="dividend_yield（来自 fundamental_daily）",
        academic_ref="Litzenberger & Ramaswamy (1979)",
        min_periods=1,
        # ❌ dividend_yield_ttm 列几乎全 NULL，暂无有效数据
    ),

    # ═══ 规模类 ═══
    FactorMeta(
        name="ln_market_cap", category="size",
        display_name="对数市值",
        description="ln(total_mv)",
        academic_ref="Fama & French (1992)",
        min_periods=1,
        status="active",  # ✅ 已验证：total_mv 有数据，IC评估通过
    ),

    # ═══ 质量类（全部依赖 fundamental_daily，6/10审计结论：ROE/ROA/毛利率/净利率 全 NULL） ═══
    FactorMeta(
        name="roe", category="quality",
        display_name="净资产收益率",
        description="roe（来自 fundamental_daily）",
        academic_ref="Piotroski (2000)",
        min_periods=1,
        status="active",  # ❌ roe 列全 NULL（6/10 CH审计），待 M1 补全 fundamental_daily 数据
    ),
    FactorMeta(
        name="roa", category="quality",
        display_name="总资产收益率",
        description="roa（来自 fundamental_daily，iFinD 已计算）",
        academic_ref="Piotroski (2000)",
        min_periods=1,
        # ❌ roa 列全 NULL（6/10 CH审计），待 M1 补全
    ),
    FactorMeta(
        name="gross_margin", category="quality",
        display_name="毛利率",
        description="gross_margin（来自 fundamental_daily，iFinD 已计算）",
        academic_ref="Novy-Marx (2013)",
        min_periods=1,
        # ❌ gross_margin 列全 NULL（6/10 CH审计），待 M1 补全
    ),
    FactorMeta(
        name="net_margin", category="quality",
        display_name="净利率",
        description="net_margin（来自 fundamental_daily，iFinD 已计算）",
        academic_ref="Piotroski (2000)",
        min_periods=1,
        # ❌ net_margin 列全 NULL（6/10 CH审计），待 M1 补全
    ),
    FactorMeta(
        name="debt_ratio", category="quality",
        display_name="资产负债率",
        description="total_liability / total_assets",
        academic_ref="Fama & French (1992)",
        min_periods=1,
        # ❌ total_liability / total_assets 列全 NULL（6/10 CH审计），待 M1 补全。compute.py 检测列不存在时返回空 DataFrame
    ),

    # ═══ 换手/流动性（补充） ═══
    FactorMeta(
        name="turnover_vol_20d", category="turnover",
        display_name="20日换手率波动",
        description="turnover.rolling_std(20)",
        academic_ref="Chordia et al. (2001)",
        min_periods=21,
        # ✅ turnover 已验证有数据（6/12 服务器连通测试确认），与 avg_turnover_20d 同源
    ),
    FactorMeta(
        name="illiquidity_20d", category="turnover",
        display_name="20日非流动性",
        description="|ret| / amount.rolling_mean(20) * 10^8",
        academic_ref="Amihud (2002)",
        min_periods=21,
        # ✅ close + amount 数据可用
    ),

    # ═══ 风险/形态类（✅ 全部依赖 market_bars.close，数据完整） ═══
    FactorMeta(
        name="max_drawdown_60d", category="risk",
        display_name="60日最大回撤",
        description="close / close.rolling_max(60) - 1",
        academic_ref="Grossman & Zhou (1993)",
        min_periods=61,
    ),
    FactorMeta(
        name="skewness_60d", category="risk",
        display_name="60日收益率偏度",
        description="log_return.rolling_skew(60)",
        academic_ref="Harvey & Siddique (2000)",
        min_periods=61,
    ),
    FactorMeta(
        name="kurtosis_60d", category="risk",
        display_name="60日收益率峰度",
        description="log_return.rolling_kurt(60)",
        academic_ref="Fang & Lai (1997)",
        min_periods=61,
    ),
    FactorMeta(
        name="beta_60d", category="risk",
        display_name="60日Beta系数",
        description="cov(ri, rm) / var(rm)，等权市场",
        academic_ref="Sharpe (1964)",
        min_periods=61,
    ),
    FactorMeta(
        name="alpha_60d", category="risk",
        display_name="60日Alpha",
        description="mean(ri) - beta * mean(rm)，年化×252",
        academic_ref="Jensen (1968)",
        min_periods=61,
    ),
    FactorMeta(
        name="rsi_14d", category="momentum",
        display_name="14日RSI",
        description="100 - 100/(1 + avg_gain/avg_loss)",
        academic_ref="Wilder (1978)",
        min_periods=15,
        # ✅ close 数据可用
    ),
]


def init_catalog() -> None:
    """将因子目录条目注册到 FactorCatalog。幂等（重复调用会覆盖同名条目）。"""
    FactorCatalog.register_batch(_CATALOG_ENTRIES)
