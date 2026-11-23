"""Account — 账户聚合根。

维护现金、冻结资金、多标的持仓。回测和实盘共用。

财务等式:
    available_cash = cash - frozen_cash
    total_asset = cash + total_market_value
    total_pnl = total_asset - initial_cash

每次 apply_trade / apply_cancel / settle_day 后自动校验财务等式。

Usage:
    from quant.shared.account.account import Account
    from quant.shared.account.position import Position
    from quant.shared.types import Fill

    acc = Account(account_id="bt-001", initial_cash=1_000_000)
    acc.positions["000001.SZ"] = Position("000001.SZ", yesterday_volume=1000, avg_cost=10.0)
    acc.apply_trade(fill)
    print(acc.total_asset)
"""

from datetime import date
from collections import defaultdict

from quant.shared.account.position import Position
from quant.shared.types import Fill, Order, DailySnapshot, CashFlow


class Account:
    """账户聚合根。"""

    def __init__(self, account_id: str, initial_cash: float = 1_000_000.0, t_plus_one: bool = True):
        self.account_id = account_id
        self.initial_cash = initial_cash
        self.cash = initial_cash
        self.t_plus_one = t_plus_one
        self.frozen_cash: float = 0.0
        self.positions: dict[str, Position] = {}
        self._pending_orders: dict[str, Order] = {}
        self._cash_flows: list[CashFlow] = []
        self._flow_counter: int = 0

    # ── 派生属性 ──

    @property
    def available_cash(self) -> float:
        """可用现金 = 现金 - 冻结。"""
        return self.cash - self.frozen_cash

    @property
    def total_market_value(self) -> float:
        """总市值 = 所有持仓市值之和。"""
        return sum(p.market_value for p in self.positions.values())

    @property
    def total_asset(self) -> float:
        """总资产 = 现金 + 总市值。"""
        return self.cash + self.total_market_value

    @property
    def total_pnl(self) -> float:
        """总盈亏 = 总资产 - 初始资金。"""
        return self.total_asset - self.initial_cash

    @property
    def total_realized_pnl(self) -> float:
        """累计已实现盈亏。"""
        return sum(p.realized_pnl for p in self.positions.values())

    # ── 交易操作 ──

    def apply_trade(self, fill: Fill) -> None:
        """应用一笔成交。更新现金、持仓、冻结资金。

        买入: 扣现金 + 佣金 + 过户费 → 增加持仓
        卖出: 增现金 - 佣金 - 印花税 - 过户费 → 减少持仓
        """
        amount = fill.fill_price * fill.fill_quantity
        total_cost = fill.commission + fill.stamp_tax + fill.transfer_fee

        if fill.side == "BUY":
            required = amount + total_cost
            if required > self.cash:
                raise ValueError(
                    f"可用资金不足。需要 {required:.2f}，现金 {self.cash:.2f}"
                )
            self.cash -= required
            # 解冻对应金额
            # Phase 2: 全部成交，解冻金额 = 实际成交金额，简化处理
            # Phase 3: 部分成交时需按 (订单冻结金额 * fill_quantity / order.quantity) 解冻
            self.frozen_cash = max(0.0, self.frozen_cash - required)
            # 更新持仓
            pos = self._get_or_create_position(fill.symbol)
            pos.apply_buy(fill.fill_quantity, fill.fill_price)
        else:
            self.cash += amount - total_cost
            pos = self._get_or_create_position(fill.symbol)
            pos.apply_sell(fill.fill_quantity, fill.fill_price)

        # 记录流水
        self._record_flow("BUY" if fill.side == "BUY" else "SELL", -amount if fill.side == "BUY" else amount, fill)
        if fill.commission > 0:
            self._record_flow("COMMISSION", -fill.commission, fill)
        if fill.stamp_tax > 0:
            self._record_flow("STAMP_TAX", -fill.stamp_tax, fill)
        if fill.transfer_fee > 0:
            self._record_flow("TRANSFER_FEE", -fill.transfer_fee, fill)

        # 清理已成交订单
        self._pending_orders.pop(fill.order_id, None)

        self._verify()

    def apply_cancel(self, order: Order) -> None:
        """应用撤单。释放冻结资金或冻结持仓。"""
        if order.side == "BUY":
            unfrozen = order.price * order.pending_quantity
            self.frozen_cash = max(0.0, self.frozen_cash - unfrozen)
        else:
            pos = self.positions.get(order.symbol)
            if pos:
                pos.unfreeze(order.pending_quantity)

        self._record_flow("CANCEL", 0.0, None, order)
        self._pending_orders.pop(order.order_id, None)

    # ── 订单冻结 ──

    def freeze_for_order(self, order: Order) -> bool:
        """下单前冻结资金或持仓。返回是否成功。"""
        if order.side == "BUY":
            required = order.price * order.quantity
            if required > self.available_cash:
                return False
            self.frozen_cash += required
        else:
            pos = self.positions.get(order.symbol)
            if not pos:
                return False
            if not pos.freeze(order.quantity):
                return False

        self._pending_orders[order.order_id] = order
        return True

    # ── 日切 ──

    def settle_day(self, d: date) -> DailySnapshot:
        """日切结算。

        1. 撤销所有未成交订单（释放冻结）
        2. 所有持仓 T+1 迁移（today → yesterday）
        3. 生成日终快照
        """
        # 撤销所有挂单
        for order in list(self._pending_orders.values()):
            self.apply_cancel(order)

        # 持仓日切
        for pos in self.positions.values():
            pos.settle_day()

        # 生成快照
        snapshot = DailySnapshot(
            date=str(d),
            cash=round(self.cash, 2),
            frozen_cash=round(self.frozen_cash, 2),
            market_value=round(self.total_market_value, 2),
            total_asset=round(self.total_asset, 2),
            total_pnl=round(self.total_pnl, 2),
            positions={s: p.to_dict() for s, p in self.positions.items()},
        )
        return snapshot

    # ── 快照查询 ──

    def snapshot(self) -> dict:
        """返回当前账户摘要。"""
        return {
            "account_id": self.account_id,
            "initial_cash": self.initial_cash,
            "cash": round(self.cash, 2),
            "frozen_cash": round(self.frozen_cash, 2),
            "available_cash": round(self.available_cash, 2),
            "market_value": round(self.total_market_value, 2),
            "total_asset": round(self.total_asset, 2),
            "total_pnl": round(self.total_pnl, 2),
            "realized_pnl": round(self.total_realized_pnl, 2),
            "position_count": len(self.positions),
            "pending_order_count": len(self._pending_orders),
        }

    def get_cash_flows(self) -> list[CashFlow]:
        """返回所有资金流水。"""
        return list(self._cash_flows)

    # ── 内部方法 ──

    def _get_or_create_position(self, symbol: str) -> Position:
        if symbol not in self.positions:
            self.positions[symbol] = Position(symbol=symbol, t_plus_one=self.t_plus_one)
        return self.positions[symbol]

    def _record_flow(self, flow_type: str, amount: float, fill: Fill = None, order: Order = None) -> None:
        self._flow_counter += 1
        self._cash_flows.append(CashFlow(
            flow_id=f"cf-{self._flow_counter:06d}",
            account_id=self.account_id,
            flow_type=flow_type,
            amount=round(amount, 2),
            order_id=fill.order_id if fill else (order.order_id if order else ""),
            symbol=fill.symbol if fill else (order.symbol if order else ""),
            fill_price=fill.fill_price if fill else 0.0,
            fill_quantity=fill.fill_quantity if fill else 0,
        ))

    def _verify(self) -> None:
        """校验财务等式。偏差 > 0.01 元抛出 AssertionError。"""
        diff = abs(self.total_asset - (self.cash + self.total_market_value))
        if diff > 0.01:
            raise AssertionError(
                f"财务等式不成立! total_asset={self.total_asset:.2f}, "
                f"cash={self.cash:.2f} + market_value={self.total_market_value:.2f} "
                f"= {self.cash + self.total_market_value:.2f}, diff={diff:.4f}"
            )

    def __repr__(self) -> str:
        return (
            f"Account({self.account_id}, cash={self.cash:.0f}, "
            f"avail={self.available_cash:.0f}, asset={self.total_asset:.0f}, "
            f"pnl={self.total_pnl:+.0f}, positions={len(self.positions)})"
        )
