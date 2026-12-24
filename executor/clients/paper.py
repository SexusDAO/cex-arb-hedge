"""纸面客户端：完整模拟延迟/滑点/拒单，用于 DRY_RUN 与单腿保护网测试。

reject_next 可以精确指定「下一次某方向的单被交易所拒掉」，用来复现
「Long 成交、Short 失败」这种最危险的场景。
"""
from __future__ import annotations

import threading
import time
from collections import defaultdict

from executor.clients.base import BUY, InstrumentRules, OrderResult, TradingClient, opposite


class PaperClient(TradingClient):
    name = "paper"
    live = False
    live_tested = True  # 纸面客户端本身就是"测过的"

    def __init__(
        self,
        name: str,
        price: float | None = None,
        latency_ms: float = 45.0,
        slippage_bps: float = 2.0,
        min_qty: float = 0.0,
        min_notional: float = 0.0,
        qty_step: float = 0.0,
    ) -> None:
        self.name = name
        self.price = price
        self.latency_ms = latency_ms
        self.slippage_bps = slippage_bps
        self.min_qty = min_qty
        self.min_notional = min_notional
        self.qty_step = qty_step
        self.positions: dict[str, float] = defaultdict(float)
        self.marks: dict[str, float] = {}   # 按 symbol 的标记价；未设则回退到全局 price
        self.calls: list[OrderResult] = []
        self.reject_next: dict[str, int] = defaultdict(int)  # side -> 次数
        self._lock = threading.Lock()

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        return InstrumentRules(symbol, qty_step=self.qty_step, min_qty=self.min_qty, min_notional=self.min_notional)

    def set_price(self, price: float, symbol: str | None = None) -> None:
        if symbol is None:
            self.price = float(price)
        else:
            self.marks[str(symbol)] = float(price)

    def _mark(self, symbol: str) -> float:
        return self.marks.get(symbol, self.price) or 1.0

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False) -> OrderResult:
        t0 = time.perf_counter()
        time.sleep(max(0.0, self.latency_ms) / 1000.0)
        latency = (time.perf_counter() - t0) * 1000.0

        with self._lock:
            if self.reject_next.get(side, 0) > 0:
                self.reject_next[side] -= 1
                res = OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                                  error="PAPER_REJECT", latency_ms=latency, reduce_only=reduce_only,
                                  ts=time.time())
                self.calls.append(res)
                return res

            base_px = self._mark(symbol)
            slip = self.slippage_bps / 1e4 * (1 if side == BUY else -1)
            fill_px = base_px * (1 + slip)

            pos = self.positions[symbol]
            delta = qty if side == BUY else -qty
            if reduce_only:
                # 平仓不能反向开仓
                if pos > 0:
                    delta = -min(qty, pos)
                elif pos < 0:
                    delta = min(qty, -pos)
                else:
                    delta = 0.0
            self.positions[symbol] = pos + delta

            res = OrderResult(ok=True, exchange=self.name, symbol=symbol, side=side, qty=qty,
                              filled_qty=abs(delta), avg_price=fill_px if delta else 0.0,
                              order_id=f"paper-{len(self.calls) + 1}", latency_ms=latency,
                              reduce_only=reduce_only, ts=time.time())
            self.calls.append(res)
            return res

    def position_qty(self, symbol: str) -> float:
        with self._lock:
            return self.positions.get(symbol, 0.0)

    def reject(self, side: str, times: int = 1) -> None:
        self.reject_next[side] = times

    def __repr__(self) -> str:  # pragma: no cover
        return f"<PaperClient {self.name}>"
