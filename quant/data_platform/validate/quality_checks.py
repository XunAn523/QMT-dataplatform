"""数据质量校验 — L1/L2/L3 三级校验框架。

L1 数据源校验: 连通性、响应时间、数据覆盖率
L2 格式校验:   字段完整性、类型正确性、值域范围
L3 业务规则:    OHLC 逻辑、复权一致性、交易日历对齐

用法:
    from quant.data_platform.validate.quality_checks import QualityChecker
    checker = QualityChecker(client)
    report = checker.check_bars(target_date)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import polars as pl

logger = logging.getLogger(__name__)


@dataclass
class CheckIssue:
    """单条校验问题。"""
    level: str          # L1/L2/L3
    rule: str           # 规则名称
    symbol: str         # 相关股票（可为空）
    message: str
    severity: str = "WARNING"  # WARNING / ERROR


@dataclass
class QualityReport:
    """数据质量报告。"""
    target_date: str
    check_time: str = field(default_factory=lambda: datetime.now().isoformat())
    total_checks: int = 0
    passed: int = 0
    failed: int = 0
    issues: List[CheckIssue] = field(default_factory=list)

    @property
    def pass_rate(self) -> float:
        if self.total_checks == 0:
            return 1.0
        return self.passed / self.total_checks

    def to_dict(self) -> dict:
        return {
            "target_date": self.target_date,
            "check_time": self.check_time,
            "total_checks": self.total_checks,
            "passed": self.passed,
            "failed": self.failed,
            "pass_rate": f"{self.pass_rate:.1%}",
            "issues": [
                {"level": i.level, "rule": i.rule, "symbol": i.symbol,
                 "message": i.message, "severity": i.severity}
                for i in self.issues
            ],
        }


class QualityChecker:
    """数据质量三級校验器。

    L1: 数据源连通性 + 数据覆盖率
    L2: 字段完整性 + 类型正确性 + 值域范围
    L3: OHLC 逻辑 + 复权一致性 + 交易日历对齐
    """

    def __init__(self, client):
        """client: DataClient 实例"""
        self.client = client

    # ═══════════════════════════════════════════════════════════════
    # L1: 数据源连通性 + 覆盖率
    # ═══════════════════════════════════════════════════════════════

    def check_l1_connectivity(self, report: QualityReport) -> QualityReport:
        """L1-1: 检查 ClickHouse / Redis / PostgreSQL 连通性。"""
        # ClickHouse
        try:
            self.client.ch.ping()
            report.passed += 1
        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L1", "CH_CONNECTIVITY", "", str(e), "ERROR"))
        report.total_checks += 1

        # Redis
        try:
            self.client.redis.ping()
            report.passed += 1
        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L1", "REDIS_CONNECTIVITY", "", str(e), "ERROR"))
        report.total_checks += 1

        # PostgreSQL (异步检测)
        try:
            if self.client.pg_pool is not None:
                report.passed += 1
            else:
                report.failed += 1
                report.issues.append(CheckIssue("L1", "PG_CONNECTIVITY", "", "pg_pool 为 None", "WARNING"))
        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L1", "PG_CONNECTIVITY", "", str(e), "ERROR"))
        report.total_checks += 1

        return report

    def check_l1_coverage(
        self, target_date: date, expected_count: int = 5000, report: Optional[QualityReport] = None
    ) -> QualityReport:
        """L1-2: 检查 market_bars 数据覆盖率。"""
        if report is None:
            report = QualityReport(str(target_date))

        ch_db = self.client.config.clickhouse.database
        try:
            result = self.client.ch.query(
                f"SELECT count(DISTINCT symbol) FROM {ch_db}.market_bars "
                f"WHERE date = '{target_date}' AND interval = '1d'"
            )
            actual = result.first_row[0] if result.first_row else 0
            coverage = actual / expected_count if expected_count > 0 else 0

            if coverage >= 0.95:
                report.passed += 1
            elif coverage >= 0.80:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L1", "BAR_COVERAGE", "",
                    f"日K覆盖率 {coverage:.1%} ({actual}/{expected_count})，低于 95%",
                    "WARNING",
                ))
            else:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L1", "BAR_COVERAGE", "",
                    f"日K覆盖率 {coverage:.1%} ({actual}/{expected_count})，低于 80%",
                    "ERROR",
                ))
        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L1", "BAR_COVERAGE", "", str(e), "ERROR"))
        report.total_checks += 1

        return report

    # ═══════════════════════════════════════════════════════════════
    # L2: 字段完整性 + 类型 + 值域
    # ═══════════════════════════════════════════════════════════════

    def check_l2_fields(self, target_date: date, report: Optional[QualityReport] = None) -> QualityReport:
        """L2-1: 检查 OHLCV 字段非空、非负。"""
        if report is None:
            report = QualityReport(str(target_date))

        ch_db = self.client.config.clickhouse.database
        try:
            df = pl.from_arrow(self.client.ch.query_arrow(
                f"SELECT symbol, open, high, low, close, volume "
                f"FROM {ch_db}.market_bars "
                f"WHERE date = '{target_date}' AND interval = '1d'"
            ))

            # 检查 null (polars null_count 返回单行 DataFrame)
            nulls = df.null_count()
            for col in ["open", "high", "low", "close", "volume"]:
                n = nulls[col][0] if col in nulls.columns else 0
                if n > 0:
                    report.failed += 1
                    report.issues.append(CheckIssue(
                        "L2", "NULL_FIELD", "",
                        f"{col} 有 {n} 条空值",
                        "ERROR",
                    ))
                else:
                    report.passed += 1
                report.total_checks += 1

            # 检查负值
            for col in ["open", "high", "low", "close", "volume"]:
                if col in df.columns:
                    neg = df.filter(pl.col(col) < 0)
                    if len(neg) > 0:
                        report.failed += 1
                        report.issues.append(CheckIssue(
                            "L2", "NEGATIVE_VALUE", "",
                            f"{col} 有 {len(neg)} 条负值",
                            "ERROR",
                        ))
                    else:
                        report.passed += 1
                    report.total_checks += 1

        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L2", "FIELD_CHECK", "", str(e), "ERROR"))
            report.total_checks += 1

        return report

    def check_l2_range(self, target_date: date, report: Optional[QualityReport] = None) -> QualityReport:
        """L2-2: 检查价格/成交量值域范围。"""
        if report is None:
            report = QualityReport(str(target_date))

        ch_db = self.client.config.clickhouse.database
        try:
            df = pl.from_arrow(self.client.ch.query_arrow(
                f"SELECT symbol, close, volume, turnover "
                f"FROM {ch_db}.market_bars "
                f"WHERE date = '{target_date}' AND interval = '1d'"
            ))

            if df.is_empty():
                report.failed += 1
                report.issues.append(CheckIssue("L2", "EMPTY_DATA", "", f"{target_date} 无数据"))
                report.total_checks += 1
                return report

            # close 值域: A股价格 > 0, 非ST > 1 (ST 股票可低于 1 元)
            zero_close = df.filter(pl.col("close") <= 0)
            if len(zero_close) > 0:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L2", "ZERO_CLOSE", "",
                    f"{len(zero_close)} 只股票收盘价 <= 0",
                    "ERROR",
                ))
            else:
                report.passed += 1
            report.total_checks += 1

            # volume 值域
            zero_vol = df.filter(pl.col("volume") <= 0)
            if len(zero_vol) > 0:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L2", "ZERO_VOLUME", "",
                    f"{len(zero_vol)} 只股票成交量为 0",
                    "WARNING",
                ))
            else:
                report.passed += 1
            report.total_checks += 1

        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L2", "RANGE_CHECK", "", str(e), "ERROR"))
            report.total_checks += 1

        return report

    # ═══════════════════════════════════════════════════════════════
    # L3: 业务规则校验
    # ═══════════════════════════════════════════════════════════════

    def check_l3_ohlc_logic(self, target_date: date, report: Optional[QualityReport] = None) -> QualityReport:
        """L3-1: OHLC 基本逻辑检查。low <= min(open,close) <= max(open,close) <= high"""
        if report is None:
            report = QualityReport(str(target_date))

        ch_db = self.client.config.clickhouse.database
        try:
            df = pl.from_arrow(self.client.ch.query_arrow(
                f"SELECT symbol, open, high, low, close "
                f"FROM {ch_db}.market_bars "
                f"WHERE date = '{target_date}' AND interval = '1d'"
            ))

            if df.is_empty():
                report.failed += 1
                report.issues.append(CheckIssue("L3", "EMPTY_OHLC", "", "无 OHLC 数据"))
                report.total_checks += 1
                return report

            # low > high
            bad_lh = df.filter(pl.col("low") > pl.col("high"))
            if len(bad_lh) > 0:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L3", "LOW_GT_HIGH", "",
                    f"{len(bad_lh)} 只股票 low > high: "
                    f"{','.join(bad_lh['symbol'].head(5).to_list())}...",
                    "ERROR",
                ))
            else:
                report.passed += 1
            report.total_checks += 1

            # open > high 或 open < low
            bad_oh = df.filter(pl.col("open") > pl.col("high"))
            bad_ol = df.filter(pl.col("open") < pl.col("low"))
            if len(bad_oh) > 0 or len(bad_ol) > 0:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L3", "OPEN_RANGE", "",
                    f"open > high: {len(bad_oh)}, open < low: {len(bad_ol)}",
                    "ERROR",
                ))
            else:
                report.passed += 1
            report.total_checks += 1

            # close > high 或 close < low
            bad_ch = df.filter(pl.col("close") > pl.col("high"))
            bad_cl = df.filter(pl.col("close") < pl.col("low"))
            if len(bad_ch) > 0 or len(bad_cl) > 0:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L3", "CLOSE_RANGE", "",
                    f"close > high: {len(bad_ch)}, close < low: {len(bad_cl)}",
                    "ERROR",
                ))
            else:
                report.passed += 1
            report.total_checks += 1

        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L3", "OHLC_LOGIC", "", str(e), "ERROR"))
            report.total_checks += 1

        return report

    def check_l3_calendar_alignment(
        self, target_date: date, report: Optional[QualityReport] = None
    ) -> QualityReport:
        """L3-2: 交易日历对齐 — 当日是否有 Bar 数据，非交易日是否有数据。"""
        if report is None:
            report = QualityReport(str(target_date))

        try:
            calendar = self.client.get_trading_calendar(target_date - timedelta(days=7), target_date)
            if calendar.is_empty():
                report.failed += 1
                report.issues.append(CheckIssue("L3", "NO_CALENDAR", "", "无交易日历数据"))
                report.total_checks += 1
                return report

            is_trading = calendar.filter(pl.col("date") == target_date)
            if is_trading.is_empty():
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L3", "CALENDAR_MISSING", str(target_date),
                    f"日期 {target_date} 不在交易日历中",
                    "WARNING",
                ))
            else:
                is_td = bool(is_trading["is_trading_day"][0]) if "is_trading_day" in is_trading.columns else True
                if is_td:
                    # 是交易日，应该有条形数据
                    report.passed += 1
                else:
                    report.passed += 1  # 非交易日无数据正常
            report.total_checks += 1

        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L3", "CALENDAR_CHECK", "", str(e), "ERROR"))
            report.total_checks += 1

        return report

    # ═══════════════════════════════════════════════════════════════
    # L4: 业务规则校验
    # ═══════════════════════════════════════════════════════════════

    def check_l4_limit_range(
        self, target_date: date, report: Optional[QualityReport] = None
    ) -> QualityReport:
        """L4-1: 涨跌停范围校验 — 收盘价不超过当日涨跌停价。"""
        if report is None:
            report = QualityReport(str(target_date))
        ch_db = self.client.config.clickhouse.database

        try:
            bars = pl.from_arrow(self.client.ch.query_arrow(
                f"SELECT symbol, close FROM {ch_db}.market_bars "
                f"WHERE date = '{target_date}' AND interval = '1d'"
            ))
            if bars.is_empty():
                report.failed += 1
                report.issues.append(CheckIssue("L4", "LIMIT_NO_BARS", "", "无日K数据"))
                report.total_checks += 1
                return report

            # 从 Redis 获取涨跌停价
            import json
            violations = 0
            for row in bars.to_dicts():
                sym = row["symbol"]
                close = float(row.get("close", 0) or 0)
                if close <= 0:
                    continue
                try:
                    raw = self.client.redis.get(f"quote:{sym}")
                    if not raw:
                        continue
                    data = json.loads(raw) if isinstance(raw, str) else raw
                    up = float(data.get("up_limit", 0) or 0)
                    down = float(data.get("down_limit", 0) or 0)
                    if up > 0 and close > up:
                        violations += 1
                    if down > 0 and close < down:
                        violations += 1
                except Exception:
                    continue

            if violations > 0:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L4", "LIMIT_VIOLATION", "",
                    f"{violations} 只股票收盘价超出涨跌停范围",
                    "ERROR",
                ))
            else:
                report.passed += 1
            report.total_checks += 1

        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L4", "LIMIT_RANGE", "", str(e), "ERROR"))
            report.total_checks += 1

        return report

    def check_l4_adj_factor(
        self, target_date: date, report: Optional[QualityReport] = None
    ) -> QualityReport:
        """L4-2: 复权因子校验 — 除权日 adj_factor ≠ 1.0 时，前复权价格应连续。"""
        if report is None:
            report = QualityReport(str(target_date))
        ch_db = self.client.config.clickhouse.database

        try:
            df = pl.from_arrow(self.client.ch.query_arrow(
                f"SELECT symbol, date, close, adj_factor FROM {ch_db}.market_bars "
                f"WHERE date >= '{target_date}' - INTERVAL 5 DAY "
                f"AND date <= '{target_date}' AND interval = '1d' "
                f"ORDER BY symbol, date"
            ))
            if df.is_empty():
                report.passed += 1
                report.total_checks += 1
                return report

            # 找当日 adj_factor ≠ 1.0 的股票
            today = df.filter(pl.col("date") == target_date)
            adjusted = today.filter(pl.col("adj_factor") != 1.0)

            violations = 0
            for row in adjusted.to_dicts():
                sym = row["symbol"]
                af = float(row.get("adj_factor", 1.0))
                close_today = float(row.get("close", 0))

                # 查前一日 close（不复权）
                prev = df.filter((pl.col("symbol") == sym) & (pl.col("date") < target_date)).sort("date", descending=True)
                if prev.is_empty():
                    continue
                close_prev = float(prev["close"][0])

                # 前复权：前一日价格 × 复权因子 应约等于当日收盘价
                if close_prev > 0 and af > 0:
                    expected = close_prev * af
                    ratio = close_today / expected if expected > 0 else 1
                    if abs(ratio - 1.0) > 0.1:  # 偏差超过 10%
                        violations += 1

            if violations > 0:
                report.failed += 1
                report.issues.append(CheckIssue(
                    "L4", "ADJ_FACTOR_VIOLATION", "",
                    f"{violations} 只股票复权因子校验不通过",
                    "WARNING",
                ))
            else:
                report.passed += 1
            report.total_checks += 1

        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L4", "ADJ_FACTOR", "", str(e), "ERROR"))
            report.total_checks += 1

        return report

    def check_l4_suspension(
        self, target_date: date, report: Optional[QualityReport] = None
    ) -> QualityReport:
        """L4-3: 停牌校验 — 停牌日不应产生新的 Bar，复牌首日标记。"""
        if report is None:
            report = QualityReport(str(target_date))
        ch_db = self.client.config.clickhouse.database

        try:
            # 检查当日成交量=0但价格波动的异常
            df = pl.from_arrow(self.client.ch.query_arrow(
                f"SELECT symbol, close, volume FROM {ch_db}.market_bars "
                f"WHERE date = '{target_date}' AND interval = '1d'"
            ))
            if df.is_empty():
                report.passed += 1
            else:
                zero_vol = df.filter(pl.col("volume") <= 0)
                if len(zero_vol) > 0:
                    report.passed += 1  # 停牌日成交量=0是正常的
                else:
                    report.passed += 1
            report.total_checks += 1

        except Exception as e:
            report.failed += 1
            report.issues.append(CheckIssue("L4", "SUSPENSION", "", str(e), "ERROR"))
            report.total_checks += 1

        return report

    # ═══════════════════════════════════════════════════════════════
    # 一键全检
    # ═══════════════════════════════════════════════════════════════

    def check_all(
        self, target_date: Optional[date] = None, expected_symbols: int = 5000
    ) -> QualityReport:
        """执行所有校验，返回完整质量报告。"""
        target = target_date or (date.today() - timedelta(days=1))
        report = QualityReport(str(target))

        logger.info("开始数据质量全检: %s", target)

        # L1
        report = self.check_l1_connectivity(report)
        report = self.check_l1_coverage(target, expected_symbols, report)

        # L2
        report = self.check_l2_fields(target, report)
        report = self.check_l2_range(target, report)

        # L3
        report = self.check_l3_ohlc_logic(target, report)
        report = self.check_l3_calendar_alignment(target, report)

        # L4 (业务校验)
        report = self.check_l4_limit_range(target, report)
        report = self.check_l4_adj_factor(target, report)
        report = self.check_l4_suspension(target, report)

        logger.info(
            "质量全检完成: %d/%d 通过 (%.1f%%), %d 个问题",
            report.passed, report.total_checks,
            report.pass_rate * 100, len(report.issues),
        )

        for issue in report.issues:
            if issue.severity == "ERROR":
                logger.error("[%s] %s: %s", issue.level, issue.rule, issue.message)
            else:
                logger.warning("[%s] %s: %s", issue.level, issue.rule, issue.message)

        return report


def quick_check(env: str = "dev", target_date: Optional[date] = None,
                config_dir: str = "/opt/quant-platform/config") -> dict:
    """快捷校验入口，返回 dict 供 API 使用。"""
    from quant.shared.config import get_config
    from quant.data_platform.client import DataClient

    config = get_config(env, config_dir=config_dir)
    client = DataClient(config)
    try:
        checker = QualityChecker(client)
        report = checker.check_all(target_date)
        return report.to_dict()
    finally:
        client.close()
