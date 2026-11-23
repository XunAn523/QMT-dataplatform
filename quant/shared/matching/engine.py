"""MatchingEngine — 撮合引擎（回测和实盘共享）。

模拟 QMT 撮合行为：涨跌停检查、滑点、手续费、限价/市价撮合。
回测引擎和交易中台 OMS 使用同一份撮合逻辑，确保"研究-实盘一致"。

Usage:
    from quant.shared.matching import MatchingEngine, MatchingConfig
    from quant.shared.types import Order, BarData

    config = MatchingConfig(commission_rate=0.0003, slippage_rate=0.0001)
    engine = MatchingEngine(config)
    fill = engine.match(order, bar)
    if fill:
        account.apply_trade(fill)
"""

from dataclasses import dataclass
from typing import Optional

from quant.shared.types import Order, Fill, BarData


@dataclass
class MatchingConfig:
    """撮合配置。回测和实盘可分别设置不同参数。

    默认值为 A 股行业标准费率。M5 如需协商费率，创建实例时覆盖对应参数。
    """
    commission_rate: float = 0.00008    # 佣金费率，默认万0.8
    stamp_tax_rate: float = 0.0005      # 印花税，默认万5（仅卖出）
    transfer_fee_rate: float = 0.00001  # 过户费，默认万0.1（买卖双向）
    min_commission: float = 5.0         # 最低佣金（元）
    slippage_rate: float = 0.0001       # 滑点，默认万一
    slippage_mode: str = "percent"      # none / fixed / percent / tick
    slippage_value: Optional[float] = None
    lot_size: int = 100                 # 最小交易单位（A 股 100 股）
    price_tick: float = 0.01            # 最小价格变动单位
    t_plus_one: bool = True             # T+1 制度（由 Account/Position 层执行，此处仅标记）


class MatchingEngine:
    """撮合引擎。

    核心方法:
        match(order, bar) -> Fill | None   — 撮合一个订单
        can_trade(order, bar) -> bool      — 涨跌停检查

    市价单撮合规则:
        - 成交价 = (O+H+L+C)/4（VWAP 近似，与真实 VWAP 偏差 < 0.5%）
        - 买入加滑点，卖出减滑点

    限价单撮合规则:
        - 限价买入: bar.low <= order.price → 成交，成交价 = min(order.price, bar.open)
        - 限价卖出: bar.high >= order.price → 成交，成交价 = max(order.price, bar.open)
        - 未触及: 返回 None（订单保留，下根 Bar 继续等待）

    涨跌停限制:
        - 涨停股(close >= limit_up): 无法买入
        - 跌停股(close <= limit_down): 无法卖出

    部分成交: Phase 2 简化为全部成交或全部不成交，Phase 3 支持部分成交。
    """

    def __init__(self, config: MatchingConfig):
        self.config = config

    # ── 撮合主入口 ──

    def match(self, order: Order, bar: BarData) -> Optional[Fill]:
        """撮合一个订单。返回 Fill（成交）或 None（未成交）。"""
        if not self.can_trade(order, bar):
            return None

        fill_price = self._determine_price(order, bar)
        if fill_price is None:
            return None

        fill_price = self.apply_slippage(fill_price, order.side)

        amount = fill_price * order.quantity
        commission = self.calc_commission(amount)
        stamp_tax = self.calc_stamp_tax(amount, order.side)
        transfer_fee = self.calc_transfer_fee(amount, order.symbol)

        return Fill(
            order_id=order.order_id,
            symbol=order.symbol,
            side=order.side,
            fill_price=round(fill_price, 2),
            fill_quantity=order.quantity,
            commission=round(commission, 2),
            stamp_tax=round(stamp_tax, 2),
            transfer_fee=round(transfer_fee, 2),
            slippage=round(fill_price - order.price if order.price > 0 else fill_price - self._vwap(bar), 4),
        )

    def can_trade(self, order: Order, bar: BarData) -> bool:
        """检查涨跌停限制和价格有效性。

        涨停(close >= limit_up) → 不能买
        跌停(close <= limit_down) → 不能卖
        """
        if order.side == "BUY" and bar.close >= bar.limit_up > 0:
            return False
        if order.side == "SELL" and bar.close <= bar.limit_down > 0:
            return False
        return True

    # ── 定价逻辑 ──

    def _determine_price(self, order: Order, bar: BarData) -> Optional[float]:
        """根据订单类型确定成交价。返回 None 表示不成交。"""
        if order.order_type == "MARKET":
            return self._vwap(bar)

        if order.order_type == "LIMIT":
            if order.side == "BUY":
                if bar.low <= order.price:
                    return min(order.price, bar.open)
                return None
            if order.side == "SELL":
                if bar.high >= order.price:
                    return max(order.price, bar.open)
                return None

        return None

    def _vwap(self, bar: BarData) -> float:
        """VWAP 近似价 = (O+H+L+C)/4。

        注意：这是近似值，与真实 VWAP（总成交额/总成交量）偏差通常 < 0.5%。
        """
        return (bar.open + bar.high + bar.low + bar.close) / 4.0

    # ── 交易成本计算 ──

    def apply_slippage(self, price: float, side: str) -> float:
        """计算滑点后的价格。买入加价，卖出减价。"""
        mode = (self.config.slippage_mode or "percent").lower()
        value = self.config.slippage_value

        if mode == "none":
            slip = 0.0
        elif mode == "fixed":
            slip = float(value or 0.0)
        elif mode == "tick":
            slip = float(value or 0.0) * self.config.price_tick
        else:
            rate = self.config.slippage_rate if value is None else float(value)
            slip = price * rate

        return price + slip if side == "BUY" else price - slip

    def calc_commission(self, amount: float) -> float:
        """计算佣金: max(成交金额 * 费率, 最低佣金)。"""
        return max(amount * self.config.commission_rate, self.config.min_commission)

    def calc_stamp_tax(self, amount: float, side: str) -> float:
        """计算印花税。仅卖出时收取。"""
        if side != "SELL":
            return 0.0
        return amount * self.config.stamp_tax_rate

    def calc_transfer_fee(self, amount: float, symbol: str) -> float:
        """计算过户费。仅沪市（600/688 开头）收取，买卖双边万0.1。"""
        if not (symbol.startswith("60") or symbol.startswith("68")):
            return 0.0
        return amount * self.config.transfer_fee_rate

    # ── 数量校验 ──

    def validate_quantity(self, quantity: int) -> bool:
        """校验数量是否为最小交易单位的整数倍。"""
        return quantity > 0 and quantity % self.config.lot_size == 0
