"""Ledger — 账本系统。

回测和实盘共用。记录订单、成交、资金流水、持仓变化、日终快照。
数据存储在内存中（回测运行时），结束后可批量写入 PG/CH。

Usage:
    from quant.shared.account.ledger import Ledger

    ledger = Ledger()
    ledger.record_order(order)
    ledger.record_fill(fill)
    snapshots = ledger.get_snapshots()
"""

from datetime import date
from typing import Optional

from quant.shared.types import Order, Fill, CashFlow, DailySnapshot


class Ledger:
    """账本。回测和实盘共用。

    记录但不负责持久化——调用方在回测结束后通过 get_* 方法读取数据，
    然后通过 DataClient 批量写入 PG/CH。
    """

    def __init__(self):
        self._orders: list[Order] = []
        self._fills: list[Fill] = []
        self._cash_flows: list[CashFlow] = []
        self._snapshots: list[DailySnapshot] = []

    # ── 记录方法 ──

    def record_order(self, order: Order) -> None:
        """记录订单（创建时调用）。"""
        self._orders.append(order)

    def record_fill(self, fill: Fill) -> None:
        """记录成交（撮合成功时调用）。"""
        self._fills.append(fill)

    def record_cash_flow(self, flow: CashFlow) -> None:
        """记录资金流水。"""
        self._cash_flows.append(flow)

    def record_cancel(self, order: Order) -> None:
        """记录撤单（会更新已有订单的状态）。"""
        for o in self._orders:
            if o.order_id == order.order_id:
                o.canceled_quantity = order.canceled_quantity
                return
        # 如果订单未记录过，仍追加
        self._orders.append(order)

    def record_snapshot(self, snapshot: DailySnapshot) -> None:
        """记录日终快照。"""
        self._snapshots.append(snapshot)

    def record_cash_flows_batch(self, flows: list[CashFlow]) -> None:
        """批量记录资金流水（日终时从 Account 同步）。"""
        self._cash_flows.extend(flows)

    # ── 查询方法 ──

    def get_orders(self, d: date = None) -> list[Order]:
        """获取订单列表。可按日期过滤。"""
        if d is None:
            return list(self._orders)
        ds = str(d)
        return [o for o in self._orders if o.created_at.strftime("%Y-%m-%d") == ds]

    def get_fills(self, d: date = None) -> list[Fill]:
        """获取成交列表。可按日期过滤。"""
        if d is None:
            return list(self._fills)
        ds = str(d)
        return [f for f in self._fills if f.fill_time.strftime("%Y-%m-%d") == ds]

    def get_cash_flows(self, d: date = None) -> list[CashFlow]:
        """获取资金流水。可按日期过滤。"""
        if d is None:
            return list(self._cash_flows)
        ds = str(d)
        return [f for f in self._cash_flows if f.created_at.strftime("%Y-%m-%d") == ds]

    def get_snapshots(self) -> list[DailySnapshot]:
        """获取所有日终快照（净值曲线数据）。"""
        return list(self._snapshots)

    # ── 统计 ──

    @property
    def order_count(self) -> int:
        return len(self._orders)

    @property
    def fill_count(self) -> int:
        return len(self._fills)

    @property
    def trade_days(self) -> int:
        return len(self._snapshots)

    # ── 净值曲线 ──

    def equity_curve(self) -> list[dict]:
        """返回净值曲线: [{date, total_asset, daily_return}, ...]。"""
        if not self._snapshots:
            return []

        curve = []
        prev_asset = None
        for snap in self._snapshots:
            daily_ret = 0.0
            if prev_asset and prev_asset > 0:
                daily_ret = (snap.total_asset - prev_asset) / prev_asset
            curve.append({
                "date": snap.date,
                "total_asset": snap.total_asset,
                "daily_return": round(daily_ret, 6),
            })
            prev_asset = snap.total_asset
        return curve

    def clear(self) -> None:
        """清空所有记录（仅测试用）。"""
        self._orders.clear()
        self._fills.clear()
        self._cash_flows.clear()
        self._snapshots.clear()

    def __repr__(self) -> str:
        return (
            f"Ledger(orders={len(self._orders)}, fills={len(self._fills)}, "
            f"flows={len(self._cash_flows)}, snapshots={len(self._snapshots)})"
        )
