"""跨源交叉校验 — iFinD vs QMT 数据一致性验证。

在双数据源(ifind + qmt)都接入后启用。比对日K/iFinD 与
QMT 实时快照之间的价格差异，输出差异报告。

用法:
    from quant.data_platform.validate.cross_validator import CrossValidator
    validator = CrossValidator(client)
    report = validator.compare_close(target_date, symbols=["000001.SZ"])
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import List, Optional

import polars as pl

logger = logging.getLogger(__name__)


@dataclass
class CrossDiff:
    """单条差异记录。"""
    symbol: str
    ifind_close: float
    qmt_close: float
    diff_abs: float
    diff_pct: float
    tick_count: int  # QMT tick 数量，0 表示无 tick 数据


@dataclass
class CrossValidationReport:
    """交叉校验报告。"""
    target_date: str
    source_a: str = "ifind"
    source_b: str = "qmt"
    total_compared: int = 0
    matched: int = 0          # 偏差 < 0.5%
    minor_diff: int = 0       # 0.5% <= 偏差 < 2%
    major_diff: int = 0       # 偏差 >= 2%
    no_tick_data: int = 0     # QMT 无 tick 数据
    details: List[CrossDiff] = field(default_factory=list)
    check_time: str = field(default_factory=lambda: datetime.now().isoformat())

    @property
    def accuracy(self) -> float:
        if self.total_compared == 0:
            return 0.0
        return self.matched / self.total_compared

    def to_dict(self) -> dict:
        return {
            "target_date": self.target_date,
            "sources": f"{self.source_a} vs {self.source_b}",
            "total_compared": self.total_compared,
            "matched": self.matched,
            "minor_diff": self.minor_diff,
            "major_diff": self.major_diff,
            "no_tick_data": self.no_tick_data,
            "accuracy": f"{self.accuracy:.1%}",
            "check_time": self.check_time,
            "top_diffs": [
                {
                    "symbol": d.symbol,
                    "ifind_close": round(d.ifind_close, 4),
                    "qmt_close": round(d.qmt_close, 4),
                    "diff_pct": round(d.diff_pct, 4),
                    "tick_count": d.tick_count,
                }
                for d in sorted(self.details, key=lambda x: abs(x.diff_pct), reverse=True)[:20]
            ],
        }


class CrossValidator:
    """跨源数据校验器。

    比对 iFinD 盘后数据与 QMT 实时数据的一致性。
    适用于 L2 tick 已入库的情况下进行日终校验。
    """

    def __init__(self, client):
        """client: DataClient 实例"""
        self.client = client

    def compare_close(
        self,
        target_date: date,
        symbols: Optional[List[str]] = None,
        minor_threshold: float = 0.005,  # 0.5%
        major_threshold: float = 0.02,   # 2%
    ) -> CrossValidationReport:
        """比对 iFinD 日K收盘价 vs QMT tick 合成收盘价。"""
        report = CrossValidationReport(target_date=str(target_date))
        ch_db = self.client.config.clickhouse.database

        # 1. 取 iFinD 日K
        bars = self.client.get_bars(symbols=symbols, start_date=target_date, end_date=target_date)
        if bars.is_empty():
            logger.warning("无 iFinD 日K数据: %s", target_date)
            return report

        bar_symbols = bars["symbol"].unique().to_list()
        compare_symbols = [s for s in bar_symbols if symbols is None or s in symbols]
        report.total_compared = len(compare_symbols)

        # 2. 从 l2_tick_records 聚合 QMT 收盘价
        import re
        _SYM_PAT = re.compile(r"^\d{6}\.(SH|SZ)$")
        safe_symbols = [s for s in compare_symbols if _SYM_PAT.match(s)]
        sym_list = ",".join(f"'{s}'" for s in safe_symbols)
        try:
            agg_result = pl.from_arrow(self.client.ch.query_arrow(f"""
                SELECT
                    symbol,
                    argMax(price, datetime) AS qmt_close,
                    count() AS tick_count
                FROM {ch_db}.l2_tick_records
                WHERE toDate(datetime) = '{target_date}'
                  AND type = 'trade'
                  AND symbol IN ({sym_list})
                GROUP BY symbol
            """))
        except Exception as e:
            logger.warning("l2_tick_records 查询失败: %s", e)
            agg_result = pl.DataFrame()

        # 3. 逐只比对
        for row in bars.to_dicts():
            sym = row["symbol"]
            ifind_close = float(row.get("close", 0) or 0)
            if ifind_close <= 0:
                continue

            tick_rows = agg_result.filter(pl.col("symbol") == sym) if not agg_result.is_empty() else pl.DataFrame()
            if tick_rows.is_empty():
                report.no_tick_data += 1
                report.details.append(CrossDiff(sym, ifind_close, 0, 0, 0, 0))
                continue

            qmt_close = float(tick_rows["qmt_close"][0])
            tick_cnt = int(tick_rows["tick_count"][0])
            if qmt_close <= 0:
                report.no_tick_data += 1
                continue

            diff_pct = abs(ifind_close - qmt_close) / ifind_close
            diff = CrossDiff(
                symbol=sym,
                ifind_close=ifind_close,
                qmt_close=qmt_close,
                diff_abs=abs(ifind_close - qmt_close),
                diff_pct=diff_pct,
                tick_count=tick_cnt,
            )
            report.details.append(diff)

            if diff_pct < minor_threshold:
                report.matched += 1
            elif diff_pct < major_threshold:
                report.minor_diff += 1
            else:
                report.major_diff += 1

        logger.info(
            "交叉校验完成: %d/%d/%d (匹配/小偏差/大偏差), 无tick %d",
            report.matched, report.minor_diff, report.major_diff, report.no_tick_data,
        )
        return report

    def compare_bars_by_date_range(
        self,
        start_date: date,
        end_date: date,
        symbols: Optional[List[str]] = None,
        minor_threshold: float = 0.005,
    ) -> List[CrossValidationReport]:
        """逐日比对，返回每日报告列表。"""
        reports = []
        current = start_date
        while current <= end_date:
            try:
                r = self.compare_close(current, symbols, minor_threshold)
                reports.append(r)
            except Exception as e:
                logger.warning("日期 %s 比对失败: %s", current, e)
            current += timedelta(days=1)
        return reports


def quick_cross_check(env: str = "dev", target_date: Optional[date] = None,
                      config_dir: str = "/opt/quant-platform/config") -> dict:
    """快速跨源校验入口。"""
    from quant.shared.config import get_config
    from quant.data_platform.client import DataClient

    config = get_config(env, config_dir=config_dir)
    client = DataClient(config)
    try:
        validator = CrossValidator(client)
        target = target_date or (date.today() - timedelta(days=1))
        report = validator.compare_close(target)
        return report.to_dict()
    finally:
        client.close()
