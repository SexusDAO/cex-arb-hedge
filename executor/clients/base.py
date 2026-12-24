"""交易所下单客户端抽象。真实客户端与纸面客户端共享同一套接口，
执行器（atomic_order）只依赖这里，不关心是真实还是模拟。
"""
from __future__ import annotations

import math
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

BUY = "BUY"
SELL = "SELL"


def opposite(side: str) -> str:
    return SELL if side.upper() == BUY else BUY


class LiveClientUnavailable(RuntimeError):
    """该交易所的真实下单客户端尚未实现/未联调。"""


@dataclass(frozen=True)
class InstrumentRules:
    symbol: str
    qty_step: float = 0.0
    min_qty: float = 0.0
    min_notional: float = 0.0
    price_tick: float = 0.0

    def round_qty(self, qty: float) -> float:
        if qty <= 0:
            return 0.0
        if self.qty_step <= 0:
            return qty
        steps = math.floor(qty / self.qty_step + 1e-9)
        return round(steps * self.qty_step, 10)

    def check(self, qty: float, price: float | None = None) -> tuple[bool, str]:
        if qty <= 0:
            return False, "数量为 0"
        if self.min_qty and qty < self.min_qty:
            return False, f"低于最小下单量 {self.min_qty}"
        if self.min_notional and price and qty * price < self.min_notional:
            return False, f"低于最小名义额 {self.min_notional}"
        return True, ""


@dataclass
class OrderResult:
    ok: bool
    exchange: str
    symbol: str
    side: str
    qty: float
    filled_qty: float = 0.0
    avg_price: float = 0.0
    order_id: str = ""
    error: str = ""
    latency_ms: float = 0.0
    reduce_only: bool = False
    raw: dict = field(default_factory=dict)
    ts: float = 0.0

    @property
    def filled(self) -> bool:
        return self.ok and self.filled_qty > 0

    def brief(self) -> str:
        if self.ok:
            return f"{self.exchange}:{self.side} {self.filled_qty:g}@{self.avg_price:g} ({self.latency_ms:.0f}ms)"
        return f"{self.exchange}:{self.side} FAIL[{self.error}] ({self.latency_ms:.0f}ms)"


class TradingClient(ABC):
    name: str = "base"
    #: True 表示会对真实账户下单
    live: bool = False
    #: 是否真的用密钥跑过一笔（未联调的客户端不要直接上真钱）
    live_tested: bool = False

    @abstractmethod
    def instrument(self, symbol: str) -> InstrumentRules:
        raise NotImplementedError

    @abstractmethod
    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False) -> OrderResult:
        """市价 IOC 单：能成交多少吃多少，剩余立即撤销。"""
        raise NotImplementedError

    @abstractmethod
    def position_qty(self, symbol: str) -> float:
        """当前持仓数量，带符号（正=多，负=空）。"""
        raise NotImplementedError

    # ---- 复用逻辑 ----
    def qty_for_notional(self, symbol: str, usd: float, price: float) -> tuple[float, InstrumentRules]:
        rules = self.instrument(symbol)
        raw_qty = usd / price if price > 0 else 0.0
        qty = rules.round_qty(raw_qty)
        ok, why = rules.check(qty, price)
        if not ok:
            raise ValueError(f"{self.name}:{symbol} 下单量不合法：{why}（目标 ${usd:g}, 价 {price:g}）")
        return qty, rules

    def close_position(self, symbol: str, qty_signed: float) -> OrderResult:
        side = SELL if qty_signed > 0 else BUY
        return self.place_ioc_market(symbol, side, abs(qty_signed), reduce_only=True)
