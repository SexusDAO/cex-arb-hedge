"""极速原子对冲执行器。

核心保证：两腿要么都成交（对冲成立），要么在 1 秒内把已成交的那条腿平掉，
绝不留裸仓（单腿保护网）。
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from dataclasses import dataclass, field

from config import settings
from executor.clients.base import BUY, SELL, OrderResult, TradingClient, opposite

HEDGED = "HEDGED"
RECOVERED = "RECOVERED"
RECOVERED_PARTIAL = "RECOVERED_PARTIAL"
NAKED = "NAKED"
NO_FILL = "NO_FILL"
REJECTED = "REJECTED"


@dataclass
class HedgeReport:
    state: str
    symbol: str
    long_exchange: str
    short_exchange: str
    size_usd: float
    long_result: OrderResult | None = None
    short_result: OrderResult | None = None
    unwind: list[OrderResult] = field(default_factory=list)
    fire_ms: float = 0.0
    first_close_ms: float | None = None
    unwind_ms: float | None = None
    total_ms: float = 0.0
    residual_qty: float = 0.0
    detail: str = ""
    timeline: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.state in (HEDGED, RECOVERED_PARTIAL)

    @property
    def protected(self) -> bool:
        """是否成功避免了裸仓。"""
        return self.state in (HEDGED, RECOVERED, RECOVERED_PARTIAL, NO_FILL)

    def summary(self) -> str:
        l = self.long_result.brief() if self.long_result else "未发出"
        s = self.short_result.brief() if self.short_result else "未发出"
        line = (f"[{self.state}] {self.symbol} 多@{self.long_exchange} {l} | 空@{self.short_exchange} {s} | "
                f"并发 {self.fire_ms:.0f}ms")
        if self.unwind_ms is not None:
            line += f" | 回撤 {self.unwind_ms:.0f}ms（首单 {self.first_close_ms or 0:.0f}ms）"
        line += f" | 残余 {self.residual_qty:g} | 总计 {self.total_ms:.0f}ms"
        if self.detail:
            line += f"\n          说明：{self.detail}"
        return line


class AtomicHedgeExecutor:
    def __init__(
        self,
        clients: dict[str, TradingClient],
        unwind_deadline: float | None = None,
        hard_limit: float | None = None,
        leg_timeout: float | None = None,
        size_mode: str = "base_qty",
        logger=print,
    ) -> None:
        self.clients = {k.lower(): v for k, v in clients.items()}
        self.unwind_deadline = settings.UNWIND_DEADLINE_S if unwind_deadline is None else unwind_deadline
        self.hard_limit = settings.UNWIND_HARD_LIMIT_S if hard_limit is None else hard_limit
        self.leg_timeout = settings.LEG_TIMEOUT_S if leg_timeout is None else leg_timeout
        # base_qty：两腿用同一个币本位数量（真正的 delta 中性）；notional：两腿各按美元金额换算
        self.size_mode = size_mode
        self.log = logger

    # ------------------------------------------------------------------ 主流程
    def execute(
        self,
        symbol: str,
        long_exchange: str,
        short_exchange: str,
        order_size_usd: float,
        symbol_map: dict[str, str] | None = None,
        price: float | None = None,
        price_map: dict[str, float] | None = None,
    ) -> HedgeReport:
        t_start = time.perf_counter()
        long_ex = long_exchange.lower()
        short_ex = short_exchange.lower()
        sym = {long_ex: symbol, short_ex: symbol}
        if symbol_map:
            sym.update({k.lower(): v for k, v in symbol_map.items()})
        px = {long_ex: price, short_ex: price}
        if price_map:
            px.update({k.lower(): v for k, v in price_map.items()})

        report = HedgeReport(state=REJECTED, symbol=symbol, long_exchange=long_ex,
                             short_exchange=short_ex, size_usd=float(order_size_usd))

        def mark(msg: str) -> None:
            report.timeline.append(f"{(time.perf_counter() - t_start) * 1000:7.1f}ms  {msg}")
            self.log(f"  {(time.perf_counter() - t_start) * 1000:7.1f}ms  {msg}")

        # ---------- 预检 ----------
        if long_ex == short_ex:
            report.detail = "两条腿是同一个交易所，不是对冲"
            return report
        missing = [e for e in (long_ex, short_ex) if e not in self.clients]
        if missing:
            report.detail = f"没有客户端: {missing}"
            return report
        if order_size_usd <= 0:
            report.detail = "order_size_usd 必须 > 0"
            return report
        if not px[long_ex] or not px[short_ex]:
            report.detail = "缺少参考价（price / price_map），无法换算下单量"
            return report

        c_long = self.clients[long_ex]
        c_short = self.clients[short_ex]
        try:
            qty_long, rules_long = c_long.qty_for_notional(sym[long_ex], order_size_usd, px[long_ex])
            if self.size_mode == "notional":
                qty_short, rules_short = c_short.qty_for_notional(sym[short_ex], order_size_usd, px[short_ex])
            else:
                # 同一个币本位数量去对冲，价格不同也不会造成净敞口
                rules_short = c_short.instrument(sym[short_ex])
                qty_short = rules_short.round_qty(qty_long)
                ok, why = rules_short.check(qty_short, px[short_ex])
                if not ok:
                    raise ValueError(f"{short_ex} 数量不合法：{why}")
        except Exception as exc:  # noqa: BLE001
            report.detail = f"下单量换算失败: {exc}"
            return report
        mark(f"预检通过 long={qty_long:g}@{long_ex} short={qty_short:g}@{short_ex}")

        # ---------- 并发发单 ----------
        barrier = threading.Barrier(2)

        def fire(client: TradingClient, side: str, s: str, q: float) -> OrderResult:
            barrier.wait(timeout=self.leg_timeout)
            return client.place_ioc_market(s, side, q)

        t_fire = time.perf_counter()
        pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="leg")
        try:
            f_long = pool.submit(fire, c_long, BUY, sym[long_ex], qty_long)
            f_short = pool.submit(fire, c_short, SELL, sym[short_ex], qty_short)
            try:
                report.long_result = f_long.result(timeout=self.leg_timeout + 1)
            except FutureTimeout:
                report.long_result = OrderResult(ok=False, exchange=long_ex, symbol=sym[long_ex],
                                                 side=BUY, qty=qty_long, error="腿超时")
            try:
                report.short_result = f_short.result(timeout=self.leg_timeout + 1)
            except FutureTimeout:
                report.short_result = OrderResult(ok=False, exchange=short_ex, symbol=sym[short_ex],
                                                  side=SELL, qty=qty_short, error="腿超时")
        finally:
            pool.shutdown(wait=False)
        report.fire_ms = (time.perf_counter() - t_fire) * 1000.0
        mark(f"两腿返回 多头{report.long_result.filled_qty:g} 空头{report.short_result.filled_qty:g}")

        lr, sr = report.long_result, report.short_result
        eps = max(rules_long.qty_step, rules_short.qty_step, 1e-9) * 0.5

        # ---------- 分支 1：两腿都成交 ----------
        if lr.filled and sr.filled:
            diff = lr.filled_qty - sr.filled_qty
            if abs(diff) > eps:
                bigger_ex = long_ex if diff > 0 else short_ex
                bigger_sym = sym[bigger_ex]
                excess = abs(diff)
                mark(f"两腿成交量不齐（差 {excess:g}），在 {bigger_ex} 上削减")
                close = c_long if bigger_ex == long_ex else c_short
                side = SELL if diff > 0 else BUY
                r = close.place_ioc_market(bigger_sym, side, excess, reduce_only=True)
                report.unwind.append(r)
                report.residual_qty = abs(c_long.position_qty(sym[long_ex]) + c_short.position_qty(sym[short_ex]))
                report.state = RECOVERED_PARTIAL if report.residual_qty <= eps else NAKED
                report.detail = f"成交量不一致，已削减 {excess:g}，净敞口 {report.residual_qty:g}"
            else:
                report.residual_qty = abs(c_long.position_qty(sym[long_ex]) + c_short.position_qty(sym[short_ex]))
                report.state = HEDGED
                report.detail = f"双边成交，对冲成立，净敞口 {report.residual_qty:g}"
            report.total_ms = (time.perf_counter() - t_start) * 1000.0
            mark(f"结果 {report.state}")
            return report

        # ---------- 分支 2：都没成交 ----------
        if not lr.filled and not sr.filled:
            report.state = NO_FILL
            report.detail = f"两腿均未成交（多:{lr.error}；空:{sr.error}）"
            report.total_ms = (time.perf_counter() - t_start) * 1000.0
            mark("结果 NO_FILL，无仓位")
            return report

        # ---------- 分支 3：单腿成交 → 立刻回撤 ----------
        if lr.filled:
            naked_ex, naked_sym, naked_qty, naked_client = long_ex, sym[long_ex], lr.filled_qty, c_long
            mark(f"⚠ 空头腿失败（{sr.error}），多头裸仓 {naked_qty:g}，启动回撤")
        else:
            naked_ex, naked_sym, naked_qty, naked_client = short_ex, sym[short_ex], -sr.filled_qty, c_short
            mark(f"⚠ 多头腿失败（{lr.error}），空头裸仓 {abs(naked_qty):g}，启动回撤")

        t_unwind = time.perf_counter()
        closes: list[OrderResult] = []
        first_close_ms: float | None = None
        residual = abs(naked_client.position_qty(naked_sym))
        hard_deadline = t_unwind + self.hard_limit

        while time.perf_counter() < hard_deadline:
            qty_now = abs(naked_client.position_qty(naked_sym))
            if qty_now <= eps:
                break
            side = SELL if naked_client.position_qty(naked_sym) > 0 else BUY
            r = naked_client.place_ioc_market(naked_sym, side, qty_now, reduce_only=True)
            closes.append(r)
            if r.filled and first_close_ms is None:
                first_close_ms = (time.perf_counter() - t_unwind) * 1000.0
            residual = abs(naked_client.position_qty(naked_sym))
            if residual <= eps:
                break
            time.sleep(0.05)

        report.unwind = closes
        report.unwind_ms = (time.perf_counter() - t_unwind) * 1000.0
        report.first_close_ms = first_close_ms
        report.residual_qty = residual
        report.total_ms = (time.perf_counter() - t_start) * 1000.0

        if residual <= eps:
            report.state = RECOVERED
            report.detail = (f"{naked_ex} 单腿已回撤干净，耗时 {report.unwind_ms:.0f}ms"
                             f"（{'达标' if report.unwind_ms <= self.unwind_deadline * 1000 else '超出 1s 目标'}）")
        else:
            report.state = NAKED
            report.detail = f"❗回撤未完成，{naked_ex} 仍有 {residual:g} 裸仓，需人工立即处理"
        mark(f"结果 {report.state}")
        return report
