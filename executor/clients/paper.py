"""纸面客户端：完整模拟延迟/滑点/拒单/限价 IOC/余额/杠杆，用于 DRY_RUN 与自检。

reject_next 可以精确指定「下一次某方向的单被拒掉」，用来复现
「Long 成交、Short 失败」这种最危险的场景。
"""
from __future__ import annotations

import threading
import time
from collections import defaultdict

from config import settings
from executor.clients.base import (BUY, SELL, TRANSFER_FAILED, TRANSFER_SUCCESS,
                                   InstrumentRules, OrderResult, OrderState, RiskInfo,
                                   TradingClient, TransferResult, make_client_order_id)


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
        balance_usd: float = 1000.0,
        fee_bps: float | None = None,
        price_tick: float = 0.0,
    ) -> None:
        self.name = name
        self.price = price
        self.latency_ms = latency_ms
        self.slippage_bps = slippage_bps
        self.min_qty = min_qty
        self.min_notional = min_notional
        self.qty_step = qty_step
        self.price_tick = price_tick
        self.balance = float(balance_usd)
        self._fee_bps = fee_bps
        self.leverage: dict[str, float] = {}
        self.positions: dict[str, float] = defaultdict(float)
        self.marks: dict[str, float] = {}   # 按 symbol 的标记价；未设则回退到全局 price
        self.calls: list[OrderResult] = []
        self.orders: dict[str, OrderResult] = {}        # client_order_id -> 结果（查单用）
        self.orders_by_id: dict[str, str] = {}          # order_id -> client_order_id
        self.timeout_plan: dict[str, list[bool]] = defaultdict(list)  # side -> [filled?]
        self._order_seq = 0
        self.reject_next: dict[str, int] = defaultdict(int)  # side -> 次数
        self.fail_limit: bool = False       # True=限价单永远不成交（模拟挂不进）
        # 纸面划转/提现模拟：futures↔spot、直连提现、到账；只影响模拟余额，不触网
        self.spot_balance: float = 0.0
        self.fail_transfer: bool = False    # True=所有划转/提现/到账都失败
        self.fail_withdraw: bool = False    # True=仅提现失败（内部划转仍可回滚）
        self.transfer_calls: list[dict] = []
        self._withdraw_seq = 0
        self._withdraws: dict[str, TransferResult] = {}
        self._lock = threading.Lock()

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        return InstrumentRules(symbol, qty_step=self.qty_step, min_qty=self.min_qty,
                               min_notional=self.min_notional, price_tick=self.price_tick)

    def set_price(self, price: float, symbol: str | None = None) -> None:
        if symbol is None:
            self.price = float(price)
        else:
            self.marks[str(symbol)] = float(price)

    def _mark(self, symbol: str) -> float:
        return self.marks.get(symbol, self.price) or 1.0

    # ---------------- 风控/账户模拟 ----------------
    def ping(self) -> tuple[bool, str]:
        return True, "paper"

    def available_usd(self) -> float:
        return self.balance

    def spot_available_usd(self) -> float:
        return self.spot_balance

    def live_derivatives_snapshot(self, symbol: str) -> dict | None:
        m = self._mark(symbol)
        return {"exchange": self.name, "symbol": symbol, "mark_price": m, "index_price": m,
                "funding_rate": None, "funding_interval_h": None, "next_funding_ts": None,
                "ts": time.time(), "live": False}

    def fee_bps(self, symbol: str) -> float | None:
        if self._fee_bps is not None:
            return self._fee_bps
        return settings.TAKER_FEE_BPS.get(self.name, 6.0)

    def set_leverage(self, symbol: str, leverage: float) -> bool:
        self.leverage[symbol] = float(leverage)
        return True

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        m = self._mark(symbol)
        now = time.time()
        self._record_quote_meta(symbol, now, now, "paper")
        return m, m

    def feed_status(self, symbol: str) -> dict:
        meta = self.quote_meta(symbol) or {}
        return {"mode": "paper", "connected": None,
                "last_ts": meta.get("received_ts") or 0.0}

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        """纸面盘口：围绕当前买卖价生成足够深的档位（测试可覆盖本方法模拟薄盘口）。"""
        try:
            ba = self.best_bid_ask(symbol)
        except Exception:  # noqa: BLE001
            ba = None
        if not ba or float(ba[0]) <= 0 or float(ba[1]) <= 0:
            return None
        bid, ask = float(ba[0]), float(ba[1])
        n = max(1, int(limit))
        bids = [(bid * (1.0 - i * 0.0005), 1e12) for i in range(n)]
        asks = [(ask * (1.0 + i * 0.0005), 1e12) for i in range(n)]
        return bids, asks

    def open_positions(self) -> dict[str, float] | None:
        with self._lock:
            return {sym: float(qty) for sym, qty in self.positions.items() if abs(float(qty)) > 1e-12}

    def position_risk(self, symbol: str) -> RiskInfo | None:
        qty = self.position_qty(symbol)
        lev = self.leverage.get(symbol, 1.0) or 1.0
        mark = self._mark(symbol)
        margin = abs(qty) * mark / lev
        return RiskInfo(exchange=self.name, symbol=symbol, position_qty=qty, leverage=lev,
                        mark_price=mark, liq_price=None, margin_usd=margin,
                        maintenance_usd=margin * 0.05, equity_usd=self.balance)

    # ---------------- 下单 ----------------
    def _next_order_id(self, prefix: str = "paper") -> str:
        self._order_seq += 1
        return f"{prefix}-{self.name}-{self._order_seq}"

    def _register(self, res: OrderResult) -> OrderResult:
        if not res.order_id:
            res.order_id = self._next_order_id()
        if res.client_order_id:
            self.orders[res.client_order_id] = res
        self.orders_by_id[res.order_id] = res.client_order_id
        return res

    def _reject(self, side: str, symbol: str, qty: float, reduce_only: bool, t0: float, latency: float,
                client_order_id: str = "") -> OrderResult | None:
        if self.reject_next.get(side, 0) > 0:
            self.reject_next[side] -= 1
            res = OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                              error="PAPER_REJECT", latency_ms=latency, reduce_only=reduce_only,
                              client_order_id=client_order_id, ts=time.time())
            self.calls.append(res)
            self._register(res)
            return res
        return None

    def timeout(self, side: str, times: int = 1, *, filled: bool = True) -> None:
        """模拟下一次（或 N 次）该方向下单回包超时：filled=True 表示实际已成交但结果不明。"""
        self.timeout_plan[str(side).upper()].extend([bool(filled)] * max(1, int(times)))

    def _maybe_timeout(self, side: str, symbol: str, qty: float, fill_px: float,
                       reduce_only: bool, cid: str) -> None:
        """若配置了超时模拟则按计划抛 TimeoutError；filled=True 时真实落账并登记可查单。"""
        plan = self.timeout_plan.get(side)
        if not plan:
            return
        filled_flag = plan.pop(0)
        if not filled_flag:
            raise TimeoutError("PAPER_TIMEOUT（请求超时，订单状态不明）")
        filled = self._apply_fill(symbol, side, qty, fill_px, reduce_only)
        res = OrderResult(ok=True, exchange=self.name, symbol=symbol, side=side, qty=qty,
                          filled_qty=filled, avg_price=fill_px if filled else 0.0,
                          latency_ms=float(self.latency_ms), reduce_only=reduce_only,
                          client_order_id=cid, ts=time.time())
        self._register(res)
        raise TimeoutError("PAPER_TIMEOUT（回包超时，订单实际已成交，可查单确认）")

    def query_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        cid = str(client_order_id or "")
        with self._lock:
            res = self.orders.get(cid)
            if res is None and cid in self.orders_by_id:
                res = self.orders.get(self.orders_by_id[cid])
            if res is None:
                return OrderState(found=False, exchange=self.name, symbol=symbol,
                                  client_order_id=cid, ts=time.time())
            if res.ok and res.filled_qty > 0:
                status = "FILLED"
            elif res.error == "PAPER_REJECT":
                status = "REJECTED"
            elif not res.ok:
                status = "CANCELED"
            else:
                status = "FILLED"
            return OrderState(found=True, exchange=self.name, symbol=res.symbol,
                              client_order_id=res.client_order_id, order_id=res.order_id,
                              status=status, qty=res.qty, filled_qty=res.filled_qty,
                              avg_price=res.avg_price, reduce_only=res.reduce_only,
                              raw={"paper": True}, ts=time.time())

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        # 纸面 IOC 单到达即终态，无挂单可撤
        return self.query_order(client_order_id, symbol)

    def _apply_fill(self, symbol: str, side: str, qty: float, fill_px: float,
                    reduce_only: bool) -> float:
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
        return abs(delta)

    def _sleep(self, t0: float) -> float:
        time.sleep(max(0.0, self.latency_ms) / 1000.0)
        return (time.perf_counter() - t0) * 1000.0

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        latency = self._sleep(t0)
        with self._lock:
            rej = self._reject(side, symbol, qty, reduce_only, t0, latency, cid)
            if rej is not None:
                return rej
            base_px = self._mark(symbol)
            slip = self.slippage_bps / 1e4 * (1 if side == BUY else -1)
            fill_px = base_px * (1 + slip)
            self._maybe_timeout(side, symbol, qty, fill_px, reduce_only, cid)
            filled = self._apply_fill(symbol, side, qty, fill_px, reduce_only)
            res = OrderResult(ok=True, exchange=self.name, symbol=symbol, side=side, qty=qty,
                              filled_qty=filled, avg_price=fill_px if filled else 0.0,
                              order_id=f"paper-{len(self.calls) + 1}", latency_ms=latency,
                              reduce_only=reduce_only, client_order_id=cid, ts=time.time())
            self.calls.append(res)
            self._register(res)
            return res

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        """限价 IOC：限价跨过标记价才成交，成交价取「标记价+滑点」与限价的较优者。"""
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        latency = self._sleep(t0)
        with self._lock:
            rej = self._reject(side, symbol, qty, reduce_only, t0, latency, cid)
            if rej is not None:
                return rej
            mark = self._mark(symbol)
            slip = self.slippage_bps / 1e4
            if side == BUY:
                crosses = price >= mark and not self.fail_limit
                fill_px = min(price, mark * (1 + slip))
            else:
                crosses = price <= mark and not self.fail_limit
                fill_px = max(price, mark * (1 - slip))
            if not crosses:
                res = OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                                  error="PAPER_LIMIT_NO_FILL", latency_ms=latency,
                                  reduce_only=reduce_only, client_order_id=cid, ts=time.time())
                self.calls.append(res)
                self._register(res)
                return res
            self._maybe_timeout(side, symbol, qty, fill_px, reduce_only, cid)
            filled = self._apply_fill(symbol, side, qty, fill_px, reduce_only)
            res = OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                              filled_qty=filled, avg_price=fill_px if filled else 0.0,
                              order_id=f"paper-{len(self.calls) + 1}", latency_ms=latency,
                              reduce_only=reduce_only, client_order_id=cid, ts=time.time())
            self.calls.append(res)
            self._register(res)
            return res

    def position_qty(self, symbol: str) -> float:
        with self._lock:
            return self.positions.get(symbol, 0.0)

    # ---------------- 纸面直连划转 / 提现模拟 ----------------
    def _transfer_fail(self, action: str, amount: float, error: str) -> TransferResult:
        res = TransferResult(False, self.name, action, float(amount), error=error,
                             status=TRANSFER_FAILED)
        self.transfer_calls.append({"action": action, "amount": float(amount), "ok": False,
                                    "error": error})
        return res

    def transfer_futures_to_spot(self, amount: float) -> TransferResult:
        amount = float(amount)
        with self._lock:
            if self.fail_transfer:
                return self._transfer_fail("futures_to_spot", amount, "PAPER_TRANSFER_FAIL")
            if amount <= 0 or self.balance + 1e-12 < amount:
                return self._transfer_fail("futures_to_spot", amount, "余额不足")
            self.balance -= amount
            self.spot_balance += amount
            res = TransferResult(True, self.name, "futures_to_spot", amount,
                                 fee_usd=0.0, net_amount=amount, status=TRANSFER_SUCCESS)
            self.transfer_calls.append({"action": "futures_to_spot", "amount": amount, "ok": True})
            return res

    def withdraw_usdt(self, amount: float, network: str, address: str, memo: str = "") -> TransferResult:
        amount = float(amount)
        with self._lock:
            if self.fail_transfer or self.fail_withdraw:
                return self._transfer_fail("withdraw", amount, "PAPER_WITHDRAW_FAIL")
            if amount <= 0 or self.spot_balance + 1e-12 < amount:
                return self._transfer_fail("withdraw", amount, "现货余额不足")
            fee = settings.transfer_fee_for(self.name)
            if amount <= fee + 1e-12:
                return self._transfer_fail("withdraw", amount, "提现额不足以覆盖手续费")
            self._withdraw_seq += 1
            wid = f"paper-wd-{self.name}-{self._withdraw_seq}"
            net = amount - fee
            self.spot_balance -= amount
            res = TransferResult(True, self.name, "withdraw", amount, fee_usd=fee,
                                 net_amount=net, transfer_id=wid,
                                 status=TRANSFER_SUCCESS, raw={"network": network,
                                                              "address": address, "memo": memo})
            self._withdraws[wid] = res
            self.transfer_calls.append({"action": "withdraw", "amount": amount, "fee": fee,
                                        "net": net, "network": network, "ok": True})
            return res

    def withdraw_status(self, transfer_id: str) -> TransferResult:
        with self._lock:
            res = self._withdraws.get(transfer_id)
            if res is None:
                return self._transfer_fail("withdraw_status", 0.0, "未知提现单号")
            return res

    def transfer_spot_to_futures(self, amount: float) -> TransferResult:
        amount = float(amount)
        with self._lock:
            if self.fail_transfer:
                return self._transfer_fail("spot_to_futures", amount, "PAPER_TRANSFER_FAIL")
            if amount <= 0 or self.spot_balance + 1e-12 < amount:
                return self._transfer_fail("spot_to_futures", amount, "现货余额不足")
            self.spot_balance -= amount
            self.balance += amount
            res = TransferResult(True, self.name, "spot_to_futures", amount,
                                 fee_usd=0.0, net_amount=amount, status=TRANSFER_SUCCESS)
            self.transfer_calls.append({"action": "spot_to_futures", "amount": amount, "ok": True})
            return res

    def credit_spot_deposit(self, amount: float, since_ts: float | None = None,
                            gross_amount: float | None = None) -> TransferResult:
        amount = float(amount)
        with self._lock:
            if self.fail_transfer:
                return self._transfer_fail("deposit_credit", amount, "PAPER_DEPOSIT_FAIL")
            if amount <= 0:
                return self._transfer_fail("deposit_credit", amount, "到账金额必须 > 0")
            self.spot_balance += amount
            res = TransferResult(True, self.name, "deposit_credit", amount,
                                 fee_usd=0.0, net_amount=amount, status=TRANSFER_SUCCESS)
            self.transfer_calls.append({"action": "deposit_credit", "amount": amount, "ok": True})
            return res

    def reject(self, side: str, times: int = 1) -> None:
        self.reject_next[side] = times

    def __repr__(self) -> str:  # pragma: no cover
        return f"<PaperClient {self.name}>"
