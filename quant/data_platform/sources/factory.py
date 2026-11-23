"""DataSource 工厂 + 主备降级路由器。

根据 YAML 配置中的 data_source 字段创建数据源实例。
iFinD（盘后批量）由 create() 创建，QMT（盘中实时）由 create_realtime() 创建。

Usage:
    from quant.shared.config import get_config, DataSourceConfig
    from quant.data_platform.sources.factory import DataSourceFactory

    config = get_config("dev")
    source = DataSourceFactory.create(config.data_source)
    bars = source.get_daily_bars(start_date=..., end_date=...)

    rt_source = DataSourceFactory.create_realtime(config.data_source)
    tick = rt_source.get_full_tick(["000001.SZ"])
"""

from __future__ import annotations

import logging
import os
from typing import Any, Dict, Optional, Type

from quant.shared.config import DataSourceConfig
from quant.shared.watchdog import WatchdogReporter

from .base import DataSource
from .ifind_adapter import IFindAdapter
from .qmt_adapter import QMTAdapter

logger = logging.getLogger(__name__)

# ── 适配器注册表 ──
# 新增数据源时在此注册即可，无需修改工厂逻辑
_registry: Dict[str, Type[DataSource]] = {
    "ifind": IFindAdapter,
    "qmt": QMTAdapter,
    # "akshare": AkShareAdapter,  # 已弃用，保留注册项供参考
}


class DataSourceRouter:
    """数据源路由器 —— 主源不可用时自动降级至备用源。

    所有 DataSource 方法通过代理调用，对调用方完全透明。
    主源连续 3 次 health_check 失败后切换备用源。
    """

    def __init__(
        self,
        primary: DataSource,
        fallback: Optional[DataSource] = None,
        *,
        watchdog_reporter: Any | None = None,
    ):
        self.primary = primary
        self.fallback = fallback
        self._primary_failures = 0
        self._threshold = 3
        self._watchdog_reporter = watchdog_reporter
        self._owns_watchdog_reporter = watchdog_reporter is None

    def _reporter(self) -> Any:
        if self._watchdog_reporter is None:
            self._watchdog_reporter = WatchdogReporter(
                component_id="m1.data_source_router",
                environment=os.getenv("QUANT_ENV", "dev"),
            )
        return self._watchdog_reporter

    def _fire_primary_degraded(self, method: str, error: BaseException) -> None:
        try:
            self._reporter().transition(
                event_code="m1.source.primary_degraded",
                firing=True,
                severity="warning",
                summary="Primary market data source is degraded",
                scope={"primary": self.primary.name},
                evidence={
                    "method": method,
                    "consecutive_failures": self._primary_failures,
                    "failure_threshold": self._threshold,
                    "exception_type": type(error).__name__,
                },
                impact="Requests can fail or be served by the configured fallback source",
                automatic_action="Continue bounded retries and activate fallback at threshold",
                runbook_url=os.getenv("DATA_SOURCE_WATCHDOG_RUNBOOK_URL", ""),
                wecom_route="data",
            )
        except Exception:
            logger.warning("Data source degraded watchdog transition failed", exc_info=True)

    def _fire_failover_activated(self, method: str) -> None:
        if self.fallback is None:
            return
        try:
            self._reporter().transition(
                event_code="m1.source.failover_activated",
                firing=True,
                severity="warning",
                summary="Market data source failover is active",
                scope={
                    "primary": self.primary.name,
                    "fallback": self.fallback.name,
                },
                evidence={
                    "method": method,
                    "consecutive_primary_failures": self._primary_failures,
                    "failure_threshold": self._threshold,
                },
                impact="Data is being served by the fallback source and may have different latency",
                automatic_action="Probe the primary before each subsequent request",
                runbook_url=os.getenv("DATA_SOURCE_WATCHDOG_RUNBOOK_URL", ""),
                wecom_route="data",
            )
        except Exception:
            logger.warning("Data source failover watchdog transition failed", exc_info=True)

    def _fire_source_unavailable(
        self,
        method: str,
        error: BaseException | None,
    ) -> None:
        try:
            self._reporter().transition(
                event_code="m1.source.unavailable",
                firing=True,
                severity="critical",
                summary="No configured market data source can serve the request",
                scope={
                    "primary": self.primary.name,
                    "fallback": self.fallback.name if self.fallback else "none",
                },
                evidence={
                    "method": method,
                    "consecutive_primary_failures": self._primary_failures,
                    "fallback_configured": self.fallback is not None,
                    "exception_type": type(error).__name__ if error else "none",
                },
                impact="The requested market data is unavailable",
                automatic_action="Keep the failure visible and wait for a source to recover",
                runbook_url=os.getenv("DATA_SOURCE_WATCHDOG_RUNBOOK_URL", ""),
                wecom_route="data",
            )
        except Exception:
            logger.warning("Data source unavailable watchdog transition failed", exc_info=True)

    def _recover_primary(self, method: str) -> None:
        try:
            self._reporter().transition(
                event_code="m1.source.primary_degraded",
                firing=False,
                severity="warning",
                summary="Primary market data source recovered",
                scope={"primary": self.primary.name},
                evidence={
                    "method": method,
                    "primary_health_check": True,
                    "request_succeeded": True,
                },
                impact="Primary market data service has recovered",
                automatic_action="Resume normal primary-source routing",
                runbook_url=os.getenv("DATA_SOURCE_WATCHDOG_RUNBOOK_URL", ""),
                wecom_route="data",
            )
        except Exception:
            logger.warning("Data source recovery watchdog transition failed", exc_info=True)
        if self.fallback:
            try:
                self._reporter().transition(
                    event_code="m1.source.failover_activated",
                    firing=False,
                    severity="warning",
                    summary="Primary market data source resumed and failover ended",
                    scope={
                        "primary": self.primary.name,
                        "fallback": self.fallback.name,
                    },
                    evidence={
                        "method": method,
                        "primary_health_check": True,
                        "request_succeeded": True,
                    },
                    impact="Primary market data service has recovered",
                    automatic_action="Resume normal primary-source routing",
                    runbook_url=os.getenv("DATA_SOURCE_WATCHDOG_RUNBOOK_URL", ""),
                    wecom_route="data",
                )
            except Exception:
                logger.warning("Data source failover recovery transition failed", exc_info=True)
        try:
            self._reporter().transition(
                event_code="m1.source.unavailable",
                firing=False,
                severity="critical",
                summary="Primary market data source is available again",
                scope={
                    "primary": self.primary.name,
                    "fallback": self.fallback.name if self.fallback else "none",
                },
                evidence={
                    "method": method,
                    "primary_health_check": True,
                    "request_succeeded": True,
                },
                impact="Primary market data service has recovered",
                automatic_action="Resume normal primary-source routing",
                runbook_url=os.getenv("DATA_SOURCE_WATCHDOG_RUNBOOK_URL", ""),
                wecom_route="data",
            )
        except Exception:
            logger.warning("Data source unavailable recovery transition failed", exc_info=True)

    def _recover_unavailable_via_fallback(self, method: str) -> None:
        if self.fallback is None:
            return
        try:
            self._reporter().transition(
                event_code="m1.source.unavailable",
                firing=False,
                severity="critical",
                summary="Fallback market data source is serving requests again",
                scope={
                    "primary": self.primary.name,
                    "fallback": self.fallback.name,
                },
                evidence={"method": method, "fallback_request_succeeded": True},
                impact="Market data is available through the fallback source",
                automatic_action="Keep failover active until the primary recovers",
                runbook_url=os.getenv("DATA_SOURCE_WATCHDOG_RUNBOOK_URL", ""),
                wecom_route="data",
            )
        except Exception:
            logger.warning("Data source fallback recovery transition failed", exc_info=True)

    def _delegate(self, method: str, *args, **kwargs):
        # 主源健康，直接使用主源
        if self._primary_failures < self._threshold:
            try:
                result = getattr(self.primary, method)(*args, **kwargs)
            except Exception as exc:
                self._primary_failures += 1
                logger.warning(
                    "主源 %s.%s() 失败 (连续 %d 次)",
                    self.primary.name, method, self._primary_failures,
                )
                self._fire_primary_degraded(method, exc)
                if self._primary_failures >= self._threshold and self.fallback:
                    logger.warning("降级至备用源 %s", self.fallback.name)
                    self._fire_failover_activated(method)
                    try:
                        result = getattr(self.fallback, method)(*args, **kwargs)
                    except Exception as fallback_exc:
                        self._fire_source_unavailable(method, fallback_exc)
                        raise
                    self._recover_unavailable_via_fallback(method)
                    return result
                if self._primary_failures >= self._threshold:
                    self._fire_source_unavailable(method, exc)
                raise
            else:
                self._primary_failures = 0
                # The reporter owns durable active state.  Always offer the
                # exact-scope recovery so a restarted router can close an
                # incident opened by its predecessor; orphan recoveries are
                # rejected by WatchdogReporter without enqueueing an event.
                self._recover_primary(method)
                return result

        # 已经触发降级，尝试检查主源是否恢复
        try:
            primary_healthy = bool(self.primary.health_check())
        except Exception as exc:
            primary_healthy = False
            self._fire_primary_degraded(method, exc)
        if primary_healthy:
            try:
                result = getattr(self.primary, method)(*args, **kwargs)
            except Exception as exc:
                self._primary_failures = max(self._threshold, self._primary_failures + 1)
                self._fire_primary_degraded(method, exc)
            else:
                self._primary_failures = 0
                logger.info("主源 %s 已恢复", self.primary.name)
                self._recover_primary(method)
                return result

        if self.fallback:
            self._fire_failover_activated(method)
            try:
                result = getattr(self.fallback, method)(*args, **kwargs)
            except Exception as exc:
                self._fire_source_unavailable(method, exc)
                raise
            self._recover_unavailable_via_fallback(method)
            return result
        self._fire_source_unavailable(method, None)
        raise RuntimeError("主数据源不可用且无备用源")

    # ── DataSource 接口代理 ──

    @property
    def name(self) -> str:
        active = self.primary if self._primary_failures < self._threshold else self.fallback
        return active.name if active else "none"

    def get_daily_bars(self, *args, **kwargs):
        return self._delegate("get_daily_bars", *args, **kwargs)

    def get_minute_bars(self, *args, **kwargs):
        return self._delegate("get_minute_bars", *args, **kwargs)

    def get_adj_factor(self, *args, **kwargs):
        return self._delegate("get_adj_factor", *args, **kwargs)

    def get_fundamentals(self, *args, **kwargs):
        return self._delegate("get_fundamentals", *args, **kwargs)

    def get_instrument_list(self, *args, **kwargs):
        return self._delegate("get_instrument_list", *args, **kwargs)

    def get_trading_calendar(self, *args, **kwargs):
        return self._delegate("get_trading_calendar", *args, **kwargs)

    def health_check(self) -> bool:
        return self.primary.health_check()

    def close(self) -> None:
        """关闭主源和备用源，释放 SDK 会话等资源。"""
        for source in [self.primary, self.fallback]:
            if source is not None and hasattr(source, "close"):
                try:
                    source.close()
                except Exception:
                    logger.warning("关闭数据源 %s 时出错", getattr(source, "name", "unknown"), exc_info=True)
        if self._owns_watchdog_reporter and self._watchdog_reporter is not None:
            try:
                self._watchdog_reporter.close()
            except Exception:
                logger.warning("Closing data source watchdog reporter failed", exc_info=True)


class DataSourceFactory:
    """根据配置创建数据源实例。"""

    @classmethod
    def create(cls, ds_config: DataSourceConfig) -> DataSourceRouter:
        """创建数据源路由器（主源 + 可选备用源）。"""
        if ds_config.primary not in _registry:
            raise ValueError(
                f"未知数据源: {ds_config.primary}，"
                f"可用: {list(_registry.keys())}"
            )

        adapter_cls = _registry[ds_config.primary]

        # 根据适配器类型传递不同参数
        if ds_config.primary == "ifind":
            primary = adapter_cls(
                username=ds_config.ifind_username,
                password=ds_config.ifind_password,
                refresh_token=ds_config.ifind_refresh_token,
                access_token=ds_config.ifind_access_token,
            )
        elif ds_config.primary == "qmt":
            primary = adapter_cls(
                sdk_path=ds_config.qmt_sdk_path,
                token=ds_config.qmt_token,
            )
        else:
            primary = adapter_cls()

        fallback = None
        logger.info("数据源已就绪: %s", primary.name)
        return DataSourceRouter(primary, fallback)

    @classmethod
    def create_realtime(cls, ds_config: DataSourceConfig) -> DataSourceRouter:
        """创建实时数据源（QMT）。"""
        if not ds_config.realtime:
            raise ValueError("未配置 realtime 数据源，请在 YAML 中设置 data_source.realtime")
        if ds_config.realtime not in _registry:
            raise ValueError(
                f"未知实时数据源: {ds_config.realtime}，"
                f"可用: {list(_registry.keys())}"
            )

        adapter_cls = _registry[ds_config.realtime]
        if ds_config.realtime == "qmt":
            source = adapter_cls(
                sdk_path=ds_config.qmt_sdk_path,
                token=ds_config.qmt_token,
            )
        else:
            source = adapter_cls()

        logger.info("实时数据源已就绪: %s", source.name)
        return DataSourceRouter(source, fallback=None)
