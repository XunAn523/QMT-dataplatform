"""M9 大模型中台 — 分析上下文构建器。

给定 symbol → 自动从 M1 聚合所有相关数据 → 格式化为 LLM Prompt。

用法:
    from quant.ai_platform.context import ContextBuilder
    builder = ContextBuilder()
    prompt = builder.build_analysis_prompt("688981.SH")
    answer = client.ask(prompt)
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class ContextBuilder:
    """分析上下文构建器。

    聚合 K线技术面 + 基本面 + 公告/事件 + 行业/北向 → 格式化为 Prompt。
    """

    def __init__(self, env: str = "dev", config_dir: str = "/opt/quant-platform/config"):
        from quant.shared.config import get_config
        self.config = get_config(env, config_dir)
        self.env = env

    def _get_client(self):
        from quant.data_platform.client import DataClient
        return DataClient(self.config)

    # ═══════════════════════════════════════════════════════════════
    # 单一股票完整上下文
    # ═══════════════════════════════════════════════════════════════

    def build_analysis_prompt(self, symbol: str, lookback_days: int = 60) -> str:
        """构建单只股票完整分析 Prompt。"""
        client = self._get_client()
        sections = []

        try:
            # 1. 公司档案
            profile = self._get_profile(client, symbol)
            if profile:
                sections.append(f"""## 公司档案
名称: {profile.get('name', symbol)}
行业: {profile.get('industry', '未知')}
上市日期: {profile.get('list_date', '未知')}
市值: {profile.get('market_cap', 'N/A')}亿
PE(TTM): {profile.get('pe', 'N/A')} | PB: {profile.get('pb', 'N/A')}
ROE: {profile.get('roe', 'N/A')}%""")

            # 2. 技术面 (CH — 稳定)
            try:
                bars = client.get_bars([symbol], date.today() - timedelta(days=lookback_days + 5), date.today())
                if not bars.is_empty():
                    sections.append(self._format_technicals(symbol, bars, lookback_days))
            except Exception:
                sections.append(f"## 技术面\n数据暂不可用")

            # 3. 基本面 (CH — 稳定)
            try:
                fund = client.get_fundamentals([symbol])
                if not fund.is_empty():
                    sections.append(self._format_fundamentals(fund))
            except Exception:
                pass

            # 4. 行业分类 (PG)
            try:
                ind = client.get_industry_classification([symbol])
                if not ind.is_empty():
                    sections.append(self._format_industry(ind))
            except Exception:
                pass

            # 5. 北向资金 (PG)
            try:
                nb = client.get_northbound_flow(date.today() - timedelta(days=10), date.today(), [symbol])
                if not nb.is_empty():
                    sections.append(self._format_northbound(nb))
            except Exception:
                pass

            # 6. 近期公告 (PG)
            try:
                ann = client.get_announcements([symbol])
                if not ann.is_empty():
                    sections.append(self._format_announcements(ann))
            except Exception:
                pass

        finally:
            client.close()

        prompt = f"""分析 {symbol} 当前走势及投资价值。

{chr(10).join(sections)}

请输出 JSON 格式分析:
{{
  "trend": "多头/空头/震荡",
  "confidence": <0.0-1.0>,
  "support_price": <关键支撑>,
  "resistance_price": <关键压力>,
  "key_factors": ["因子1", "因子2", "因子3"],
  "risk_flags": ["风险1"] or [],
  "recommendation": "操作建议(50字内)"
}}"""
        return prompt

    # ═══════════════════════════════════════════════════════════════
    # 盘中实时分析（Redis L1/L2 行情数据）
    # ═══════════════════════════════════════════════════════════════

    def build_intraday_prompt(self, symbol: str) -> str:
        """构建盘中实时分析 Prompt（Redis L1/L2 + K 线历史背景）。

        数据来源:
          Redis quote:{symbol}      — L1 五档快照
          Redis orderbook:{symbol}  — L2 十档盘口
          Redis big_order:{symbol}  — 大单统计 (DDX/DDY/DDZ)
          ClickHouse market_bars    — 近 5 日 K 线（作为趋势背景）
        """
        client = self._get_client()
        sections = []

        try:
            # ── 1. L1 实时快照 ──
            quote = self._read_redis_json(f"quote:{symbol}")
            if quote:
                pre_close = float(quote.get("lastClose", quote.get("close", 0)) or 0)
                last_price = float(quote.get("lastPrice", quote.get("last_price", 0)) or 0)
                change_pct = ((last_price - pre_close) / pre_close * 100) if pre_close > 0 else 0

                sections.append(f"""## 实时行情 (L1)
最新价: {last_price:.2f}  |  昨收: {pre_close:.2f}  |  涨跌: {change_pct:+.2f}%
今日开盘: {quote.get('open', 'N/A')}  |  最高: {quote.get('high', 'N/A')}  |  最低: {quote.get('low', 'N/A')}
成交量: {quote.get('volume', 0)}手  |  成交额: {float(quote.get('amount', 0))/1e8:.2f}亿

盘口:
  买5: {quote.get('bid5_price', '-')}/{quote.get('bid5_vol', 0)}
  买4: {quote.get('bid4_price', '-')}/{quote.get('bid4_vol', 0)}
  买3: {quote.get('bid3_price', '-')}/{quote.get('bid3_vol', 0)}
  买2: {quote.get('bid2_price', '-')}/{quote.get('bid2_vol', 0)}
  买1: {quote.get('bid1_price', '-')}/{quote.get('bid1_vol', 0)}
  ─────────────────
  卖1: {quote.get('ask1_price', '-')}/{quote.get('ask1_vol', 0)}
  卖2: {quote.get('ask2_price', '-')}/{quote.get('ask2_vol', 0)}
  卖3: {quote.get('ask3_price', '-')}/{quote.get('ask3_vol', 0)}
  卖4: {quote.get('ask4_price', '-')}/{quote.get('ask4_vol', 0)}
  卖5: {quote.get('ask5_price', '-')}/{quote.get('ask5_vol', 0)}""")

            # ── 2. L2 十档盘口（买卖力量对比） ──
            ob = self._read_redis_json(f"orderbook:{symbol}")
            if ob:
                bid_vol_top10 = sum(float(v) for v in (ob.get("bidVol", []) or [])[:10] if v)
                ask_vol_top10 = sum(float(v) for v in (ob.get("askVol", []) or [])[:10] if v)
                total_vol = bid_vol_top10 + ask_vol_top10
                bid_ratio = (bid_vol_top10 / total_vol * 100) if total_vol > 0 else 50

                sections.append(f"""## L2 盘口深度
买盘前10档总量: {bid_vol_top10:.0f}  |  卖盘前10档总量: {ask_vol_top10:.0f}
买卖力量比: {bid_ratio:.1f}% (偏{'买' if bid_ratio > 50 else '卖'})
总成交笔数: {ob.get('transactionNum', 'N/A')}""")

            # ── 3. 大单资金流向 ──
            bo = self._read_redis_json(f"big_order:{symbol}")
            if bo:
                # big_order 可能是单条 JSON 或列表，取第一条
                bo_data = bo[0] if isinstance(bo, list) and bo else bo
                ddx = float(bo_data.get("ddx", 0) or 0)
                ddy = float(bo_data.get("ddy", 0) or 0)
                ddz = float(bo_data.get("ddz", 0) or 0)
                net_order = bo_data.get("netOrder", 0)

                sections.append(f"""## 大单资金
DDX: {ddx:+.4f} (大单动向)  |  DDY: {ddy:+.2f} (涨跌动因)  |  DDZ: {ddz:+.2f} (大单差分)
净买入: {net_order}手
主力买入: {float(bo_data.get('bidBigAmount', 0))/1e8:.2f}亿  |  主力卖出: {float(bo_data.get('offBigAmount', 0))/1e8:.2f}亿""")

            # ── 4. 近期 K 线趋势背景 ──
            try:
                bars = client.get_bars([symbol], date.today() - timedelta(days=5), date.today())
                if not bars.is_empty():
                    closes = bars["close"].to_list()
                    volumes = bars["volume"].to_list()
                    if closes:
                        latest_close = closes[-1]
                        chg_5d = (closes[-1] / closes[0] - 1) * 100 if len(closes) >= 2 else 0
                        sections.append(f"""## 近5日趋势
收盘序列: {', '.join(f'{c:.2f}' for c in closes[-5:])}
5日涨跌: {chg_5d:+.1f}%
最新价 vs 5日均: {(latest_close / (sum(closes) / len(closes)) - 1) * 100:+.1f}%""")
            except Exception:
                pass

        finally:
            client.close()

        prompt = f"""你是量化交易团队的盘中分析会议。从三个角色分析 {symbol} 即时走势，最终由交易员给出操作决策。

{chr(10).join(sections)}

═══════════════════════════════════
分析要求（简洁扼要，每个角色 2-3 句话）：
═══════════════════════════════════

1. 技术分析师：趋势方向 + 关键位 + 形态信号
2. 资金分析师：主力方向 + 盘口信号 + 异常大单
3. 风控官：最大风险 + 止损位 + 仓位建议

交易员综合三方意见，判断方向并给出操作。

请输出 JSON（不要 markdown 代码块）:
{{"direction":"偏多/偏空/中性","confidence":0.0-1.0,"buy_pressure":0-100,"sell_pressure":0-100,"big_money":"流入/流出/均衡","key_levels":{{"support":<价>,"resistance":<价>}},"analyst_views":{{"tech":"<技术分析师观点>","flow":"<资金分析师观点>","risk":"<风控官观点>"}},"signals":[""],"risk_flags":[""],"action":"观望/轻仓多/轻仓空/加仓/减仓","reason":"<一句话理由>"}}"""
        return prompt

    def _read_redis_json(self, redis_key: str) -> Optional[dict]:
        """从 Redis 读取并解析 JSON。"""
        try:
            from quant.data_platform.client import DataClient
            client = DataClient(self.config)
            try:
                raw = client.redis.get(redis_key)
                if raw:
                    return json.loads(raw) if isinstance(raw, str) else raw
            finally:
                client.close()
        except Exception as e:
            logger.debug("Redis 读取失败 %s: %s", redis_key, e)
        return None

    def _format_technicals(self, symbol: str, bars, lookback: int) -> str:
        closes = bars["close"].to_list()
        volumes = bars["volume"].to_list()
        latest = closes[-1]
        ma5 = sum(closes[-5:]) / min(5, len(closes[-5:]))
        ma20 = sum(closes[-20:]) / min(20, len(closes[-20:]))
        ma60 = sum(closes[-60:]) / min(60, len(closes[-60:]))
        high_N = max(closes[-lookback:])
        low_N = min(closes[-lookback:])
        chg_5d = (closes[-1] / closes[-5] - 1) * 100 if len(closes) >= 5 else 0
        chg_20d = (closes[-1] / closes[-20] - 1) * 100 if len(closes) >= 20 else 0
        vol_avg_20 = sum(volumes[-20:]) / min(20, len(volumes[-20:]))
        vol_ratio = (volumes[-1] / vol_avg_20) if vol_avg_20 > 0 else 1

        return f"""## 技术面 ({lookback}日)
最新价: {latest:.2f}
MA5={ma5:.2f} MA20={ma20:.2f} MA60={ma60:.2f}
{lookback}日最高={high_N:.2f} 最低={low_N:.2f}
5日涨跌: {chg_5d:+.1f}%  20日涨跌: {chg_20d:+.1f}%
量比: {vol_ratio:.2f}"""

    def _format_fundamentals(self, fund) -> str:
        row = fund.to_dicts()[0]
        items = []
        for k in ["pe_ttm", "pb", "roe", "roa", "gross_margin", "net_margin",
                   "revenue_yoy", "profit_yoy", "debt_ratio", "dividend_yield"]:
            v = row.get(k)
            if v is not None:
                items.append(f"{k}={float(v):.2f}")
        return f"## 基本面\n{', '.join(items)}"

    def _format_industry(self, ind) -> str:
        row = ind.to_dicts()[0]
        return f"## 行业\n{row.get('industry_name', '未知')}"

    def _format_northbound(self, nb) -> str:
        latest = nb.sort("trade_date", descending=True).head(1).to_dicts()[0]
        return f"## 北向资金\n持股比例={latest.get('held_ratio', 0):.2f}%"

    def _format_announcements(self, ann) -> str:
        recent = ann.head(3)
        titles = [r.get("title", "")[:60] for r in recent.to_dicts()]
        return f"## 近期公告\n" + "\n".join(f"- {t}" for t in titles)

    @staticmethod
    def _get_profile(client, symbol: str) -> Optional[Dict]:
        result = {"symbol": symbol}
        try:
            info = client.get_sec_basic_info([symbol])
            if not info.is_empty():
                r = info.to_dicts()[0]
                result["name"] = r.get("name_cn", r.get("sec_name", symbol))
                result["list_date"] = str(r.get("list_date", r.get("listed_date", "")))
        except Exception:
            pass
        try:
            ind = client.get_industry_classification([symbol])
            if not ind.is_empty():
                result["industry"] = ind.to_dicts()[0].get("industry_name", "")
        except Exception:
            pass
        try:
            fund = client.get_fundamentals([symbol])
            if not fund.is_empty():
                f = fund.to_dicts()[0]
                for k, field in [("market_cap", "market_cap"), ("pe", "pe_ttm"), ("pb", "pb"), ("roe", "roe")]:
                    try:
                        v = float(f.get(field, 0) or 0)
                        if k == "market_cap":
                            result[k] = round(v / 1e8, 1)
                        else:
                            result[k] = round(v, 2)
                    except (ValueError, TypeError):
                        pass
        except Exception:
            pass
        return result
