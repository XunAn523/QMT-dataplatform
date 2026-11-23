"""Position — 单标的持仓模型。

维护三类持仓：
    yesterday_volume — 昨日持仓，T+1 后今日可卖
    today_volume     — 今日买入，T+1 锁定期内不可卖
    frozen_volume    — 已挂卖单未成交，从可卖数量中扣除

可卖数量 = yesterday_volume - frozen_volume（不允许 T+0 卖出今日买入的股票）

Usage:
    from quant.shared.account.position import Position
    from quant.shared.types import Fill

    pos = Position(symbol="000001.SZ", yesterday_volume=1000, avg_cost=10.50)
    pos.apply_buy(500, 10.80)   # 今日买入 500 股
    pos.available_volume         # = 1000 (只能卖昨天的)
"""

from __future__ import annotations


class Position:
    """单标的持仓。"""

    def __init__(
        self,
        symbol: str,
        yesterday_volume: int = 0,
        today_volume: int = 0,
        frozen_volume: int = 0,
        avg_cost: float = 0.0,
        last_price: float = 0.0,
        t_plus_one: bool = True,
    ):
        self.symbol = symbol
        self.yesterday_volume = yesterday_volume
        self.today_volume = today_volume
        self.frozen_volume = frozen_volume
        self.avg_cost = avg_cost
        self.last_price = last_price
        self.t_plus_one = t_plus_one
        self._realized_pnl: float = 0.0

    # ── 派生属性 ──

    @property
    def total_volume(self) -> int:
        """总持仓 = 昨日 + 今日。"""
        return self.yesterday_volume + self.today_volume

    @property
    def available_volume(self) -> int:
        """可卖数量。

        T+1 开启时只能卖昨日持仓；关闭时允许卖当前总持仓。
        """
        base_volume = self.yesterday_volume if self.t_plus_one else self.total_volume
        return max(0, base_volume - self.frozen_volume)

    @property
    def market_value(self) -> float:
        """市值 = 总持仓 × 最新价。"""
        return self.total_volume * self.last_price

    @property
    def unrealized_pnl(self) -> float:
        """未实现盈亏 = (最新价 - 持仓均价) × 总持仓。"""
        if self.total_volume == 0:
            return 0.0
        return (self.last_price - self.avg_cost) * self.total_volume

    @property
    def realized_pnl(self) -> float:
        """已实现盈亏（累计）。"""
        return self._realized_pnl

    # ── 交易操作 ──

    def apply_buy(self, quantity: int, price: float) -> None:
        """应用买入成交：增加今日持仓，更新均价。

        均价算法: (旧均价 × 旧总量 + 成交价 × 成交量) / (旧总量 + 成交量)
        """
        if quantity <= 0:
            return

        old_value = self.avg_cost * self.total_volume
        new_value = price * quantity
        self.today_volume += quantity
        self.avg_cost = (old_value + new_value) / self.total_volume
        self.last_price = price

    def apply_sell(self, quantity: int, price: float) -> float:
        """应用卖出成交：减少持仓（先减昨日，再减今日），返回已实现盈亏。

        只允许卖出 available_volume（yesterday_volume - frozen_volume）。
        如果卖出数量超过可卖数量，抛出 ValueError（不允许 T+0）。

        Returns:
            float: 本次卖出的已实现盈亏
        """
        if quantity <= 0:
            return 0.0

        sellable_before_freeze = self.yesterday_volume if self.t_plus_one else self.total_volume
        if quantity > sellable_before_freeze:
            raise ValueError(
                f"卖出数量 ({quantity}) 超过可卖数量 ({sellable_before_freeze})。"
                f" 总持仓={self.total_volume}, 昨日={self.yesterday_volume}, "
                f" 今日={self.today_volume}, 冻结={self.frozen_volume}"
            )

        # Phase 2: 使用均价法计算盈亏（非 FIFO 成本）
        # Phase 3: 如需精确税务计算，改为 FIFO 成本队列
        realized = (price - self.avg_cost) * quantity
        self._realized_pnl += realized

        # 先减冻结（如果有冻结的卖单成交）
        unfrozen = min(quantity, self.frozen_volume)
        self.frozen_volume -= unfrozen
        remaining = quantity - unfrozen

        # 再减昨日持仓
        from_yesterday = min(remaining, self.yesterday_volume)
        self.yesterday_volume -= from_yesterday
        remaining -= from_yesterday

        # T+1 关闭时允许减今日持仓；T+1 开启时理论上不会走到这里。
        if remaining > 0:
            self.today_volume -= remaining

        self.last_price = price

        # 清仓后重置均价
        if self.total_volume == 0:
            self.avg_cost = 0.0

        return realized

    # ── 冻结/解冻 ──

    def freeze(self, quantity: int) -> bool:
        """冻结可卖数量用于挂卖单。返回是否成功。"""
        if quantity <= 0:
            return False
        if quantity > self.available_volume:
            return False
        self.frozen_volume += quantity
        return True

    def mark_to_market(self, price: float) -> None:
        """按最新价更新市值。策略/回测引擎在每个 Bar 上调用。"""
        self.last_price = price

    def unfreeze(self, quantity: int) -> None:
        """解冻数量（撤单时调用）。"""
        if quantity <= 0:
            return
        self.frozen_volume = max(0, self.frozen_volume - quantity)

    # ── 日切 ──

    def settle_day(self) -> None:
        """日切结算：today_volume → yesterday_volume，今日清零。

        日切后 T+1 约束解除，今日买入的股票变为可卖。
        """
        self.yesterday_volume += self.today_volume
        self.today_volume = 0

    # ── 工具 ──

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "yesterday_volume": self.yesterday_volume,
            "today_volume": self.today_volume,
            "frozen_volume": self.frozen_volume,
            "total_volume": self.total_volume,
            "available_volume": self.available_volume,
            "avg_cost": round(self.avg_cost, 6),
            "last_price": self.last_price,
            "market_value": round(self.market_value, 2),
            "unrealized_pnl": round(self.unrealized_pnl, 2),
            "realized_pnl": round(self._realized_pnl, 2),
        }

    def __repr__(self) -> str:
        return (
            f"Position({self.symbol}, total={self.total_volume}, "
            f"avail={self.available_volume}, frozen={self.frozen_volume}, "
            f"avg={self.avg_cost:.2f}, last={self.last_price:.2f}, "
            f"mkt_val={self.market_value:.0f})"
        )
