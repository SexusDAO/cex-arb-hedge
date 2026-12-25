"""极速原子对冲执行器。

核心保证：两腿要么都成交（对冲成立），要么在 1 秒内把已成交的那条腿平掉，
绝不留裸仓（单腿保护网）。
"""
from __future__ import annotations

import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from dataclasses import dataclass, field
from decimal import Decimal

from config import settings
from executor.clients.base import (BUY, SELL, OrderResult, TradingClient, is_uncertain_error,
                                   make_client_order_id, opposite, resolve_uncertain_order_result)

HEDGED = "HEDGED"
RECOVERED = "RECOVERED"
RECOVERED_PARTIAL = "RECOVERED_PARTIAL"
NAKED = "NAKED"
NO_FILL = "NO_FILL"
UNCERTAIN = "UNCERTAIN"
REJECTED = "REJECTED"
# 平仓状态
CLOSED = "CLOSED"
CLOSE_NAKED = "CLOSE_NAKED"
ALREADY_FLAT = "ALREADY_FLAT"
# 分级减仓状态
PARTIAL_CLOSED = "PARTIAL_CLOSED"
PARTIAL_NAKED = "PARTIAL_NAKED"
PARTIAL_FAILED = "PARTIAL_FAILED"
PARTIAL_UNCERTAIN = "PARTIAL_UNCERTAIN"
NO_QTY = "NO_QTY"


def execution_bbo(client: TradingClient, symbol: str) -> tuple[float, float]:
    """执行侧最优买卖价：优先 execution_best_bid_ask，失败/缺失回退 best_bid_ask。"""
    getters = []
    exec_fn = getattr(client, "execution_best_bid_ask", None)
    if callable(exec_fn):
        getters.append(exec_fn)
    md_fn = getattr(client, "best_bid_ask", None)
    if callable(md_fn) and md_fn is not exec_fn:
        getters.append(md_fn)
    for getter in getters:
        try:
            ba = getter(symbol)
        except Exception:  # noqa: BLE001
            continue
        if not ba or len(ba) < 2:
            continue
        try:
            bid, ask = float(ba[0]), float(ba[1])
        except (TypeError, ValueError):
            continue
        if bid > 0 and ask > 0 and ask >= bid:
            return bid, ask
    return 0.0, 0.0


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
        """是否成功避免了裸仓（UNCERTAIN=结果不明，禁止自动回撤/重试，按需人工核对）。"""
        return self.state in (HEDGED, RECOVERED, RECOVERED_PARTIAL, NO_FILL, UNCERTAIN)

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


@dataclass
class CloseReport:
    state: str
    coin: str
    long_exchange: str
    short_exchange: str
    long_symbol: str
    short_symbol: str
    long_close: OrderResult | None = None
    short_close: OrderResult | None = None
    retries: list[OrderResult] = field(default_factory=list)
    fire_ms: float = 0.0
    retry_ms: float | None = None
    total_ms: float = 0.0
    residual_long: float = 0.0
    residual_short: float = 0.0
    close_mode: str = "market"
    long_limit_price: float = 0.0
    short_limit_price: float = 0.0
    limit_retry_count: int = 0
    market_fallback_count: int = 0
    detail: str = ""
    timeline: list[str] = field(default_factory=list)

    @property
    def closed(self) -> bool:
        return self.state in (CLOSED, ALREADY_FLAT)

    @property
    def residual_qty(self) -> float:
        return max(abs(self.residual_long), abs(self.residual_short))

    def summary(self) -> str:
        l = self.long_close.brief() if self.long_close else "未发出"
        s = self.short_close.brief() if self.short_close else "未发出"
        line = (f"[{self.state}] {self.coin} 平仓 多@{self.long_exchange} {l} | 空@{self.short_exchange} {s} | "
                f"并发 {self.fire_ms:.0f}ms")
        if self.retry_ms is not None:
            line += f" | 补单 {len(self.retries)} 次 {self.retry_ms:.0f}ms"
        mode_txt = "限价IOC优先" if self.close_mode == "limit_first" else "市价"
        line += f" | 模式 {mode_txt}"
        if self.close_mode == "limit_first":
            line += f"（限价重试 {self.limit_retry_count} 次/市价兜底 {self.market_fallback_count} 笔）"
        line += f" | 残余 多{self.residual_long:+g}/空{self.residual_short:+g} | 总计 {self.total_ms:.0f}ms"
        if self.detail:
            line += f"\n          说明：{self.detail}"
        return line


@dataclass
class PartialCloseReport:
    state: str
    coin: str
    long_exchange: str
    short_exchange: str
    long_symbol: str
    short_symbol: str
    close_fraction: float = 0.3
    target_base: float = 0.0
    closed_base_long: float = 0.0
    closed_base_short: float = 0.0
    remaining_base_long: float = 0.0
    remaining_base_short: float = 0.0
    avg_price_long: float = 0.0
    avg_price_short: float = 0.0
    long_limit_price: float = 0.0
    short_limit_price: float = 0.0
    limit_results: list[OrderResult] = field(default_factory=list)
    fallback_results: list[OrderResult] = field(default_factory=list)
    retries: list[OrderResult] = field(default_factory=list)
    fire_ms: float = 0.0
    total_ms: float = 0.0
    detail: str = ""

    @property
    def ok(self) -> bool:
        return self.state == PARTIAL_CLOSED

    @property
    def closed_base(self) -> float:
        return min(self.closed_base_long, self.closed_base_short)

    def summary(self) -> str:
        filled_limits = sum(1 for r in self.limit_results if r.filled)
        line = (f"[{self.state}] {self.coin} 分级减仓 {self.close_fraction * 100:g}% | "
                f"目标 {self.target_base:g} 币 | 已平 多 {self.closed_base_long:g} / 空 {self.closed_base_short:g} 币 | "
                f"剩余 多 {self.remaining_base_long:g} / 空 {self.remaining_base_short:g} 币")
        line += (f" | 限价IOC成交 {filled_limits}/2 转市价 {len(self.fallback_results)} 笔"
                 f" 补单 {len(self.retries)} 次 | 并发 {self.fire_ms:.0f}ms 总计 {self.total_ms:.0f}ms")
        if self.avg_price_long > 0 or self.avg_price_short > 0:
            line += f" | 均价 多 {self.avg_price_long:g} / 空 {self.avg_price_short:g}"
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

    @staticmethod
    def _place_market(client: TradingClient, symbol: str, side: str, qty: float,
                      reduce_only: bool, client_order_id: str) -> OrderResult:
        try:
            return client.place_ioc_market(symbol, side, qty, reduce_only=reduce_only,
                                           client_order_id=client_order_id)
        except TypeError as exc:
            if "client_order_id" not in str(exc):
                raise
            return client.place_ioc_market(symbol, side, qty, reduce_only=reduce_only)

    @staticmethod
    def _place_limit(client: TradingClient, symbol: str, side: str, qty: float, price: float,
                     reduce_only: bool, client_order_id: str) -> OrderResult:
        try:
            return client.place_ioc_limit(symbol, side, qty, price, reduce_only=reduce_only,
                                          client_order_id=client_order_id)
        except TypeError as exc:
            if "client_order_id" not in str(exc):
                raise
            return client.place_ioc_limit(symbol, side, qty, price, reduce_only=reduce_only)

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
        mult_map: dict[str, float] | None = None,
        price_mult_map: dict[str, float] | None = None,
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
        mult = {long_ex: 1.0, short_ex: 1.0}
        if mult_map:
            for k, v in mult_map.items():
                if v and float(v) > 0:
                    mult[k.lower()] = float(v)
        m_long, m_short = mult[long_ex], mult[short_ex]
        pm = {long_ex: m_long, short_ex: m_short}
        if price_mult_map:
            for k, v in price_mult_map.items():
                if v and float(v) > 0:
                    pm[k.lower()] = float(v)
        qm_long, qm_short = pm[long_ex], pm[short_ex]
        pcoin_long, pcoin_short = px[long_ex] / qm_long, px[short_ex] / qm_short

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
            qty_long, rules_long = c_long.qty_for_notional(sym[long_ex], order_size_usd, pcoin_long, m_long)
            if self.size_mode == "notional":
                qty_short, rules_short = c_short.qty_for_notional(sym[short_ex], order_size_usd, pcoin_short, m_short)
            else:
                # 同一个「币本位」数量去对冲：按合约乘数换算（如 bybit 1000TOSHI = 1000 个 TOSHI）
                rules_short = c_short.instrument(sym[short_ex])
                qty_short = rules_short.round_qty(qty_long * m_long / m_short)
                ok, why = rules_short.check(qty_short, pcoin_short, m_short)
                if not ok:
                    raise ValueError(f"{short_ex} 数量不合法：{why}")
        except Exception as exc:  # noqa: BLE001
            report.detail = f"下单量换算失败: {exc}"
            return report
        mark(f"预检通过 long={qty_long:g}@{long_ex} short={qty_short:g}@{short_ex}")

        # ---------- 并发发单 ----------
        barrier = threading.Barrier(2)
        cid_long = make_client_order_id("alng")
        cid_short = make_client_order_id("asht")

        def fire(client: TradingClient, side: str, s: str, q: float, cid: str) -> OrderResult:
            barrier.wait(timeout=self.leg_timeout)
            try:
                return self._place_market(client, s, side, q, False, cid)
            except Exception as exc:  # noqa: BLE001
                return OrderResult(ok=False, exchange=client.name, symbol=s, side=side, qty=q,
                                   error=str(exc)[:160], client_order_id=cid,
                                   uncertain=is_uncertain_error(exc), ts=time.time())

        t_fire = time.perf_counter()
        pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="leg")
        try:
            f_long = pool.submit(fire, c_long, BUY, sym[long_ex], qty_long, cid_long)
            f_short = pool.submit(fire, c_short, SELL, sym[short_ex], qty_short, cid_short)
            try:
                report.long_result = f_long.result(timeout=self.leg_timeout + 1)
            except FutureTimeout:
                report.long_result = OrderResult(ok=False, exchange=long_ex, symbol=sym[long_ex],
                                                 side=BUY, qty=qty_long,
                                                 error="腿超时（结果不明）",
                                                 client_order_id=cid_long, uncertain=True,
                                                 ts=time.time())
            try:
                report.short_result = f_short.result(timeout=self.leg_timeout + 1)
            except FutureTimeout:
                report.short_result = OrderResult(ok=False, exchange=short_ex, symbol=sym[short_ex],
                                                  side=SELL, qty=qty_short,
                                                  error="腿超时（结果不明）",
                                                  client_order_id=cid_short, uncertain=True,
                                                  ts=time.time())
        finally:
            pool.shutdown(wait=False)
        if not report.long_result.client_order_id:
            report.long_result.client_order_id = cid_long
        if not report.short_result.client_order_id:
            report.short_result.client_order_id = cid_short
        report.fire_ms = (time.perf_counter() - t_fire) * 1000.0
        mark(f"两腿返回 多头{report.long_result.filled_qty:g} 空头{report.short_result.filled_qty:g}")

        if report.long_result.uncertain:
            report.long_result = resolve_uncertain_order_result(c_long, report.long_result)
        if report.short_result.uncertain:
            report.short_result = resolve_uncertain_order_result(c_short, report.short_result)
        lr, sr = report.long_result, report.short_result
        if lr.uncertain or sr.uncertain:
            pos_l = c_long.position_qty(sym[long_ex])
            pos_s = c_short.position_qty(sym[short_ex])
            report.residual_qty = abs(pos_l * m_long + pos_s * m_short)
            err_l = f"{lr.error}[id={lr.client_order_id}]" if lr.uncertain else ("成交" if lr.filled else lr.error)
            err_s = f"{sr.error}[id={sr.client_order_id}]" if sr.uncertain else ("成交" if sr.filled else sr.error)
            report.state = UNCERTAIN
            report.detail = (f"❗下单结果不明（多:{err_l}；空:{err_s}），禁止自动重试/回撤，需人工核对"
                             f"（当前持仓 多 {pos_l:+g}/空 {pos_s:+g} 张，净敞口 {report.residual_qty:g} 币）")
            report.total_ms = (time.perf_counter() - t_start) * 1000.0
            mark(f"结果 UNCERTAIN：{report.detail}")
            return report
        eps_base = max(rules_long.qty_step * m_long, rules_short.qty_step * m_short, 1e-9) * 0.5

        # ---------- 分支 1：两腿都成交 ----------
        if lr.filled and sr.filled:
            diff = lr.filled_qty * m_long - sr.filled_qty * m_short   # 币本位口径
            if abs(diff) > eps_base:
                bigger_ex = long_ex if diff > 0 else short_ex
                bigger_sym = sym[bigger_ex]
                bigger_m = m_long if diff > 0 else m_short
                excess = abs(diff) / bigger_m          # 换算成该腿原生张数
                mark(f"两腿成交量不齐（币本位差 {abs(diff):g}），在 {bigger_ex} 上削减")
                close = c_long if bigger_ex == long_ex else c_short
                side = SELL if diff > 0 else BUY
                r = self._place_market(close, bigger_sym, side, excess, True,
                                       make_client_order_id("atr"))
                if r.uncertain:
                    r = resolve_uncertain_order_result(close, r)
                report.unwind.append(r)
                report.residual_qty = abs(c_long.position_qty(sym[long_ex]) * m_long
                                          + c_short.position_qty(sym[short_ex]) * m_short)
                if r.uncertain and report.residual_qty > eps_base:
                    report.state = UNCERTAIN
                    report.detail = (f"成交量不一致后的削减结果不明（{r.error}[id={r.client_order_id}]），"
                                     f"禁止自动重试/回撤，需人工核对；净敞口 {report.residual_qty:g} 币")
                elif report.residual_qty <= eps_base:
                    report.state = RECOVERED_PARTIAL
                    report.detail = f"成交量不一致，已削减 {excess:g}，净敞口（币本位） {report.residual_qty:g}"
                else:
                    report.state = NAKED
                    report.detail = f"成交量不一致，已削减 {excess:g}，净敞口（币本位） {report.residual_qty:g}"
            else:
                report.residual_qty = abs(c_long.position_qty(sym[long_ex]) * m_long
                                          + c_short.position_qty(sym[short_ex]) * m_short)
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
            eps_naked = max(rules_long.qty_step, 1e-12) * 0.5
            mark(f"⚠ 空头腿失败（{sr.error}），多头裸仓 {naked_qty:g}，启动回撤")
        else:
            naked_ex, naked_sym, naked_qty, naked_client = short_ex, sym[short_ex], -sr.filled_qty, c_short
            eps_naked = max(rules_short.qty_step, 1e-12) * 0.5
            mark(f"⚠ 多头腿失败（{lr.error}），空头裸仓 {abs(naked_qty):g}，启动回撤")

        t_unwind = time.perf_counter()
        closes: list[OrderResult] = []
        first_close_ms: float | None = None
        residual = abs(naked_client.position_qty(naked_sym))
        hard_deadline = t_unwind + self.hard_limit
        blocked_uncertain = False

        while time.perf_counter() < hard_deadline:
            qty_now = abs(naked_client.position_qty(naked_sym))
            if qty_now <= eps_naked:
                break
            side = SELL if naked_client.position_qty(naked_sym) > 0 else BUY
            cid = make_client_order_id("aun")
            try:
                r = self._place_market(naked_client, naked_sym, side, qty_now, True, cid)
            except Exception as exc:  # noqa: BLE001
                r = OrderResult(ok=False, exchange=naked_client.name, symbol=naked_sym, side=side,
                                qty=qty_now, error=str(exc)[:160], client_order_id=cid,
                                reduce_only=True, uncertain=is_uncertain_error(exc), ts=time.time())
            if not r.client_order_id:
                r.client_order_id = cid
            if r.uncertain:
                r = resolve_uncertain_order_result(naked_client, r)
            closes.append(r)
            if r.filled and first_close_ms is None:
                first_close_ms = (time.perf_counter() - t_unwind) * 1000.0
            residual = abs(naked_client.position_qty(naked_sym))
            if residual <= eps_naked:
                break
            if r.uncertain:
                blocked_uncertain = True
                break
            time.sleep(0.05)

        report.unwind = closes
        report.unwind_ms = (time.perf_counter() - t_unwind) * 1000.0
        report.first_close_ms = first_close_ms
        report.residual_qty = residual
        report.total_ms = (time.perf_counter() - t_start) * 1000.0

        if residual <= eps_naked:
            report.state = RECOVERED
            report.detail = (f"{naked_ex} 单腿已回撤干净，耗时 {report.unwind_ms:.0f}ms"
                             f"（{'达标' if report.unwind_ms <= self.unwind_deadline * 1000 else '超出 1s 目标'}）")
        elif blocked_uncertain:
            report.state = UNCERTAIN
            last_err = closes[-1].error if closes else "未知"
            report.detail = (f"❗回撤下单结果不明（{last_err}），禁止自动重试/回撤，需人工核对；"
                             f"{naked_ex} 当前残余 {residual:g} 裸仓")
        else:
            report.state = NAKED
            report.detail = f"❗回撤未完成，{naked_ex} 仍有 {residual:g} 裸仓，需人工立即处理"
        mark(f"结果 {report.state}")
        return report

    # ------------------------------------------------------------------ 平仓
    def close_position(
        self,
        coin: str,
        long_exchange: str,
        long_symbol: str,
        short_exchange: str,
        short_symbol: str,
        *,
        prefer_limit: bool | None = None,
    ) -> CloseReport:
        """并发平掉双边仓位（reduce-only）：多头腿 SELL / 空头腿 BUY。

        默认执行侧盘口 IOC 限价优先：按最新盘口 ± 容忍让价并发平仓，未成交/部分成交
        在 hard_limit 内刷新盘口有限次限价重试，仍残余用 reduce-only 市价补齐；任一腿
        下单结果不明时立即停止补单并返回 CLOSE_NAKED 交由人工核对。
        prefer_limit=False（紧急风控/强平/强制平仓）直接走纯市价；输出始终可被账本对账。
        """
        t_start = time.perf_counter()
        long_ex, short_ex = long_exchange.lower(), short_exchange.lower()
        report = CloseReport(state=REJECTED, coin=coin, long_exchange=long_ex, short_exchange=short_ex,
                             long_symbol=long_symbol, short_symbol=short_symbol)
        use_limit = bool(settings.CLOSE_LIMIT_FIRST) if prefer_limit is None else bool(prefer_limit)
        report.close_mode = "limit_first" if use_limit else "market"
        tol = max(0.0, float(getattr(settings, "CLOSE_LIMIT_SLIPPAGE_BPS", 5.0))) / 1e4
        limit_retry_limit = max(0, int(getattr(settings, "CLOSE_LIMIT_RETRIES", 1)))
        retry_pause = max(0.0, float(getattr(settings, "CLOSE_LIMIT_RETRY_PAUSE_S", 0.05)))

        def mark(msg: str) -> None:
            report.timeline.append(f"{(time.perf_counter() - t_start) * 1000:7.1f}ms  {msg}")
            self.log(f"  {(time.perf_counter() - t_start) * 1000:7.1f}ms  {msg}")

        missing = [e for e in (long_ex, short_ex) if e not in self.clients]
        if missing:
            report.detail = f"没有客户端: {missing}"
            return report
        if long_ex == short_ex:
            report.detail = "两条腿是同一个交易所，无法这样平仓"
            return report

        c_long, c_short = self.clients[long_ex], self.clients[short_ex]
        rules_long = c_long.instrument(long_symbol)
        rules_short = c_short.instrument(short_symbol)
        eps_long = max(rules_long.qty_step, 1e-12) * 0.5
        eps_short = max(rules_short.qty_step, 1e-12) * 0.5

        q_long = c_long.position_qty(long_symbol)      # 期望 > 0
        q_short = c_short.position_qty(short_symbol)   # 期望 < 0
        if abs(q_long) <= eps_long and abs(q_short) <= eps_short:
            report.state = ALREADY_FLAT
            report.detail = "两腿持仓都是 0，无需平仓"
            report.total_ms = (time.perf_counter() - t_start) * 1000.0
            mark("结果 ALREADY_FLAT")
            return report

        # ---------- 首轮：并发 reduce-only ----------
        def limit_price_for(client: TradingClient, symbol: str, rules, side: str) -> float:
            bid, ask = execution_bbo(client, symbol)
            if bid <= 0 or ask <= 0:
                return 0.0
            raw = ask * (1.0 + tol) if side == BUY else bid * (1.0 - tol)
            return float(rules.round_price(raw, side))

        blocked_uncertain: list[str] = []
        if abs(q_long) > eps_long and abs(q_short) > eps_short:
            barrier = threading.Barrier(2)
            cid_long = make_client_order_id("clng")
            cid_short = make_client_order_id("csht")
            long_side = SELL if q_long > 0 else BUY
            short_side = SELL if q_short > 0 else BUY
            lp_long = limit_price_for(c_long, long_symbol, rules_long, long_side) if use_limit else 0.0
            lp_short = limit_price_for(c_short, short_symbol, rules_short, short_side) if use_limit else 0.0
            report.long_limit_price = lp_long
            report.short_limit_price = lp_short
            if use_limit:
                if lp_long <= 0:
                    report.market_fallback_count += 1
                if lp_short <= 0:
                    report.market_fallback_count += 1

            def fire_close(client: TradingClient, s: str, side: str, q: float,
                           cid: str, price: float) -> OrderResult:
                barrier.wait(timeout=self.leg_timeout)
                try:
                    if price > 0:
                        return self._place_limit(client, s, side, q, price, True, cid)
                    return self._place_market(client, s, side, q, True, cid)
                except Exception as exc:  # noqa: BLE001
                    return OrderResult(ok=False, exchange=client.name, symbol=s, side=side, qty=q,
                                       error=str(exc)[:160], reduce_only=True,
                                       client_order_id=cid, uncertain=is_uncertain_error(exc),
                                       ts=time.time())

            t_fire = time.perf_counter()
            pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="close")
            try:
                f_long = pool.submit(fire_close, c_long, long_symbol, long_side, abs(q_long), cid_long, lp_long)
                f_short = pool.submit(fire_close, c_short, short_symbol, short_side, abs(q_short), cid_short, lp_short)
                try:
                    report.long_close = f_long.result(timeout=self.leg_timeout + 1)
                except FutureTimeout:
                    report.long_close = OrderResult(ok=False, exchange=long_ex, symbol=long_symbol,
                                                    side=long_side, qty=abs(q_long),
                                                    error="腿超时（结果不明）",
                                                    client_order_id=cid_long, reduce_only=True,
                                                    uncertain=True, ts=time.time())
                try:
                    report.short_close = f_short.result(timeout=self.leg_timeout + 1)
                except FutureTimeout:
                    report.short_close = OrderResult(ok=False, exchange=short_ex, symbol=short_symbol,
                                                     side=short_side, qty=abs(q_short),
                                                     error="腿超时（结果不明）",
                                                     client_order_id=cid_short, reduce_only=True,
                                                     uncertain=True, ts=time.time())
            finally:
                pool.shutdown(wait=False)
            if not report.long_close.client_order_id:
                report.long_close.client_order_id = cid_long
            if not report.short_close.client_order_id:
                report.short_close.client_order_id = cid_short
            if report.long_close.uncertain:
                report.long_close = resolve_uncertain_order_result(c_long, report.long_close)
                if report.long_close.uncertain:
                    blocked_uncertain.append("long")
            if report.short_close.uncertain:
                report.short_close = resolve_uncertain_order_result(c_short, report.short_close)
                if report.short_close.uncertain:
                    blocked_uncertain.append("short")
            report.fire_ms = (time.perf_counter() - t_fire) * 1000.0
            mark(f"平仓返回 多腿平 {report.long_close.filled_qty:g} 空腿平 {report.short_close.filled_qty:g}")
        else:
            report.detail = "仅单腿有持仓，直接进入补单循环"

        # ---------- 补单循环：哪条腿有残余就继续平 ----------
        t_retry = time.perf_counter()
        deadline = t_retry + self.hard_limit
        limit_left = {"long": limit_retry_limit, "short": limit_retry_limit}
        while time.perf_counter() < deadline:
            if blocked_uncertain:
                break  # 结果不明禁止任何自动补单
            rem_l = c_long.position_qty(long_symbol)
            rem_s = c_short.position_qty(short_symbol)
            if abs(rem_l) <= eps_long and abs(rem_s) <= eps_short:
                break
            legs = (
                ("long", c_long, long_symbol, rem_l, eps_long, rules_long, "clngr"),
                ("short", c_short, short_symbol, rem_s, eps_short, rules_short, "cshtr"),
            )
            for leg, client, sym, rem, eps, rules, cid_prefix in legs:
                if abs(rem) <= eps or leg in blocked_uncertain:
                    continue
                side = SELL if rem > 0 else BUY
                cid = make_client_order_id(cid_prefix)
                price = 0.0
                if use_limit and limit_left[leg] > 0:
                    price = limit_price_for(client, sym, rules, side)
                    if price > 0:
                        limit_left[leg] -= 1
                        report.limit_retry_count += 1
                        if leg == "long":
                            report.long_limit_price = price
                        else:
                            report.short_limit_price = price
                try:
                    if price > 0:
                        r = self._place_limit(client, sym, side, abs(rem), price, True, cid)
                    else:
                        if use_limit:
                            report.market_fallback_count += 1
                        r = self._place_market(client, sym, side, abs(rem), True, cid)
                except Exception as exc:  # noqa: BLE001
                    r = OrderResult(ok=False, exchange=client.name, symbol=sym, side=side,
                                    qty=abs(rem), error=str(exc)[:160], reduce_only=True,
                                    client_order_id=cid, uncertain=is_uncertain_error(exc),
                                    ts=time.time())
                if r.uncertain:
                    r = resolve_uncertain_order_result(client, r)
                    if r.uncertain:
                        blocked_uncertain.append(leg)
                report.retries.append(r)
            if "long" in blocked_uncertain or "short" in blocked_uncertain:
                break
            if abs(c_long.position_qty(long_symbol)) <= eps_long and abs(c_short.position_qty(short_symbol)) <= eps_short:
                break
            if retry_pause > 0:
                time.sleep(retry_pause)

        report.residual_long = c_long.position_qty(long_symbol)
        report.residual_short = c_short.position_qty(short_symbol)
        if report.retries:
            report.retry_ms = (time.perf_counter() - t_retry) * 1000.0
        report.total_ms = (time.perf_counter() - t_start) * 1000.0

        if abs(report.residual_long) <= eps_long and abs(report.residual_short) <= eps_short:
            report.state = CLOSED
            report.detail = (f"双腿已清零（并发 {report.fire_ms:.0f}ms"
                             + (f"，补单 {len(report.retries)} 次" if report.retries else "") + "）")
            if blocked_uncertain:
                report.detail += "；曾有下单结果不明，已按最新持仓确认为 0"
        elif blocked_uncertain:
            report.state = CLOSE_NAKED
            report.detail = (f"❗平仓下单结果不明（{','.join(blocked_uncertain)} 腿），禁止自动补单，需人工核对；"
                             f"当前残余 多@{long_ex} {report.residual_long:+g} / "
                             f"空@{short_ex} {report.residual_short:+g}")
            mark("结果 CLOSE_NAKED（结果不明，已停止补单）")
            return report
        else:
            report.state = CLOSE_NAKED
            report.detail = (f"❗平仓未完成，残余 多@{long_ex} {report.residual_long:+g} / "
                             f"空@{short_ex} {report.residual_short:+g}，需人工立即处理")
        mark(f"结果 {report.state}")
        return report

    # ------------------------------------------------------------------ 分级减仓（部分平仓）
    @staticmethod
    def _common_base_lot(step_a: float, step_b: float) -> float:
        decs = []
        for s in (step_a, step_b):
            if s and float(s) > 0:
                decs.append(Decimal(str(round(float(s), 12))))
        if not decs:
            return 0.0
        exp = min(d.as_tuple().exponent for d in decs)
        ints = [int(d.scaleb(-exp)) for d in decs]
        l = 1
        for n in ints:
            l = math.lcm(l, n)
        return float(Decimal(l).scaleb(exp))

    def close_partial(
        self,
        coin: str,
        long_exchange: str,
        long_symbol: str,
        short_exchange: str,
        short_symbol: str,
        *,
        close_fraction: float = 0.3,
        qty_mult_long: float = 1.0,
        qty_mult_short: float = 1.0,
        fallback_price_long: float | None = None,
        fallback_price_short: float | None = None,
    ) -> PartialCloseReport:
        """双腿同时 reduce-only 平掉当前仓位的 close_fraction，保持基础币数量一致。

        先贴盘口挂 IOC 限价；未成交/失败/部分成交的剩余量立刻转市价 IOC 补齐。
        """
        t_start = time.perf_counter()
        long_ex, short_ex = long_exchange.lower(), short_exchange.lower()
        frac = min(max(float(close_fraction), 0.0), 1.0)
        report = PartialCloseReport(state=REJECTED, coin=coin, long_exchange=long_ex,
                                    short_exchange=short_ex, long_symbol=long_symbol,
                                    short_symbol=short_symbol, close_fraction=frac)

        def mark(msg: str) -> None:
            report.detail = report.detail or msg
            self.log(f"  {(time.perf_counter() - t_start) * 1000:7.1f}ms  {msg}")

        missing = [e for e in (long_ex, short_ex) if e not in self.clients]
        if missing:
            report.detail = f"没有客户端: {missing}"
            return report
        if long_ex == short_ex:
            report.detail = "两条腿是同一个交易所，无法这样部分平仓"
            return report
        if frac <= 0 or frac >= 1.0:
            report.detail = f"部分平仓比例必须在 (0, 1) 内，当前 {frac:g}"
            return report

        c_long, c_short = self.clients[long_ex], self.clients[short_ex]
        m_l = float(qty_mult_long or 1.0)
        m_s = float(qty_mult_short or 1.0)
        try:
            rules_long = c_long.instrument(long_symbol)
            rules_short = c_short.instrument(short_symbol)
        except Exception as exc:  # noqa: BLE001
            report.detail = f"合约规格获取失败: {exc}"
            return report

        eps_native_l = max(rules_long.qty_step, 1e-12) * 0.5
        eps_native_s = max(rules_short.qty_step, 1e-12) * 0.5
        step_base_l = rules_long.qty_step * m_l if rules_long.qty_step > 0 else 0.0
        step_base_s = rules_short.qty_step * m_s if rules_short.qty_step > 0 else 0.0
        eps_base_l = max(step_base_l, 1e-12) * 0.5
        eps_base_s = max(step_base_s, 1e-12) * 0.5
        eps_base = max(eps_base_l, eps_base_s)

        q_long_before = c_long.position_qty(long_symbol)
        q_short_before = c_short.position_qty(short_symbol)
        before_base_l = abs(q_long_before) * m_l
        before_base_s = abs(q_short_before) * m_s
        if q_long_before <= eps_native_l or q_short_before >= -eps_native_s:
            report.state = NO_QTY
            report.detail = (f"两腿实际持仓不是预期多/空或已为 0（多 {q_long_before:+g} / "
                             f"空 {q_short_before:+g} 张）")
            return report

        matched_base = min(before_base_l, before_base_s)
        if matched_base <= eps_base:
            report.state = NO_QTY
            report.detail = "当前可对齐持仓为 0"
            return report

        quantum = self._common_base_lot(step_base_l, step_base_s)
        raw_target = matched_base * frac
        if quantum > 0:
            target_base = math.floor(raw_target / quantum + 1e-9) * quantum
        else:
            target_base = raw_target
        target_base = min(target_base, matched_base)
        if target_base <= eps_base:
            report.state = NO_QTY
            report.detail = f"本次应平 {raw_target:g} 币低于两腿公共最小步长（{quantum:g} 币）"
            return report

        qty_l_plan = (rules_long.round_qty(target_base / m_l) if rules_long.qty_step > 0
                      else target_base / m_l)
        qty_s_plan = (rules_short.round_qty(target_base / m_s) if rules_short.qty_step > 0
                      else target_base / m_s)
        plan_l, plan_s = qty_l_plan * m_l, qty_s_plan * m_s
        tol_align = max(step_base_l, step_base_s, target_base) * 1e-9 + 1e-12
        if abs(plan_l - plan_s) > tol_align:
            target_base = min(plan_l, plan_s)
            qty_l_plan = (rules_long.round_qty(target_base / m_l) if rules_long.qty_step > 0
                          else target_base / m_l)
            qty_s_plan = (rules_short.round_qty(target_base / m_s) if rules_short.qty_step > 0
                          else target_base / m_s)
            plan_l, plan_s = qty_l_plan * m_l, qty_s_plan * m_s
        report.target_base = target_base
        if (qty_l_plan <= eps_native_l or qty_s_plan <= eps_native_s
                or target_base <= eps_base or abs(plan_l - plan_s) > tol_align):
            report.state = NO_QTY
            report.detail = (f"两腿数量无法按公共步长对齐（计划 多 {plan_l:g} / 空 {plan_s:g} 币，"
                             f"公共步长 {quantum:g}）")
            return report

        def top_price(client: TradingClient, symbol: str, fallback: float | None,
                      is_buy: bool) -> float:
            bid, ask = execution_bbo(client, symbol)
            if bid > 0 and ask > 0:
                return ask if is_buy else bid
            return float(fallback or 0.0)

        report.long_limit_price = top_price(c_long, long_symbol, fallback_price_long, is_buy=False)
        report.short_limit_price = top_price(c_short, short_symbol, fallback_price_short, is_buy=True)

        def fire_pair(kind: str, ql: float, qs: float, pl: float = 0.0, ps: float = 0.0
                      ) -> tuple[OrderResult, OrderResult]:
            barrier = threading.Barrier(2)
            cid_l = make_client_order_id("plng")
            cid_s = make_client_order_id("psht")

            def fire(client: TradingClient, side: str, sym: str, qty: float, price: float,
                     cid: str) -> OrderResult:
                barrier.wait(timeout=self.leg_timeout)
                try:
                    if kind == "limit":
                        return self._place_limit(client, sym, side, qty, price, True, cid)
                    return self._place_market(client, sym, side, qty, True, cid)
                except Exception as exc:  # noqa: BLE001
                    return OrderResult(ok=False, exchange=client.name, symbol=sym, side=side,
                                       qty=qty, error=str(exc)[:160], reduce_only=True,
                                       client_order_id=cid, uncertain=is_uncertain_error(exc),
                                       ts=time.time())

            pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="partial")
            try:
                f_l = pool.submit(fire, c_long, SELL, long_symbol, ql, pl, cid_l)
                f_s = pool.submit(fire, c_short, BUY, short_symbol, qs, ps, cid_s)
                try:
                    lr = f_l.result(timeout=self.leg_timeout + 1)
                except FutureTimeout:
                    lr = OrderResult(ok=False, exchange=long_ex, symbol=long_symbol, side=SELL,
                                     qty=ql, error="腿超时（结果不明）", reduce_only=True,
                                     client_order_id=cid_l, uncertain=True, ts=time.time())
                try:
                    sr = f_s.result(timeout=self.leg_timeout + 1)
                except FutureTimeout:
                    sr = OrderResult(ok=False, exchange=short_ex, symbol=short_symbol, side=BUY,
                                     qty=qs, error="腿超时（结果不明）", reduce_only=True,
                                     client_order_id=cid_s, uncertain=True, ts=time.time())
            finally:
                pool.shutdown(wait=False)
            if not lr.client_order_id:
                lr.client_order_id = cid_l
            if not sr.client_order_id:
                sr.client_order_id = cid_s
            if lr.uncertain:
                lr = resolve_uncertain_order_result(c_long, lr)
            if sr.uncertain:
                sr = resolve_uncertain_order_result(c_short, sr)
            return lr, sr

        def place_market_safe(client: TradingClient, sym: str, side: str, qty: float) -> OrderResult:
            cid = make_client_order_id("pfb")
            try:
                r = self._place_market(client, sym, side, qty, True, cid)
            except Exception as exc:  # noqa: BLE001
                r = OrderResult(ok=False, exchange=client.name, symbol=sym, side=side, qty=qty,
                                error=str(exc)[:160], reduce_only=True, client_order_id=cid,
                                uncertain=is_uncertain_error(exc), ts=time.time())
            if not r.client_order_id:
                r.client_order_id = cid
            if r.uncertain:
                r = resolve_uncertain_order_result(client, r)
            return r

        def closed_so_far() -> tuple[float, float]:
            now_l = abs(c_long.position_qty(long_symbol)) * m_l
            now_s = abs(c_short.position_qty(short_symbol)) * m_s
            return max(0.0, before_base_l - now_l), max(0.0, before_base_s - now_s)

        # 1) 并发贴盘口 IOC 限价
        uncertain_orders: list[OrderResult] = []
        t_fire = time.perf_counter()
        if report.long_limit_price > 0 and report.short_limit_price > 0:
            lr, sr = fire_pair("limit", qty_l_plan, qty_s_plan,
                               report.long_limit_price, report.short_limit_price)
            report.limit_results = [lr, sr]
            uncertain_orders.extend([r for r in (lr, sr) if r.uncertain])
        report.fire_ms = (time.perf_counter() - t_fire) * 1000.0

        # 2) 未成交/部分成交的剩余目标立刻转市价（两腿都缺时并发）
        if not uncertain_orders:
            closed_l, closed_s = closed_so_far()
            rem_l = max(0.0, target_base - closed_l)
            rem_s = max(0.0, target_base - closed_s)
            if rem_l > eps_base_l or rem_s > eps_base_s:
                now_l_qty = abs(c_long.position_qty(long_symbol))
                now_s_qty = abs(c_short.position_qty(short_symbol))
                need_l_base = min(rem_l, now_l_qty * m_l)
                need_s_base = min(rem_s, now_s_qty * m_s)
                ql_mkt = (rules_long.round_qty(need_l_base / m_l) if rules_long.qty_step > 0
                          else need_l_base / m_l)
                qs_mkt = (rules_short.round_qty(need_s_base / m_s) if rules_short.qty_step > 0
                          else need_s_base / m_s)
                if ql_mkt > eps_native_l and qs_mkt > eps_native_s:
                    lr, sr = fire_pair("market", ql_mkt, qs_mkt)
                    report.fallback_results.extend([lr, sr])
                    uncertain_orders.extend([r for r in (lr, sr) if r.uncertain])
                elif ql_mkt > eps_native_l:
                    r = place_market_safe(c_long, long_symbol, SELL, ql_mkt)
                    report.fallback_results.append(r)
                    if r.uncertain:
                        uncertain_orders.append(r)
                elif qs_mkt > eps_native_s:
                    r = place_market_safe(c_short, short_symbol, BUY, qs_mkt)
                    report.fallback_results.append(r)
                    if r.uncertain:
                        uncertain_orders.append(r)

        # 3) 超时/部分成交兜底补单（不再追价，市价补齐到目标）
        deadline = time.perf_counter() + self.hard_limit
        while not uncertain_orders and time.perf_counter() < deadline:
            closed_l, closed_s = closed_so_far()
            rem_l = max(0.0, target_base - closed_l)
            rem_s = max(0.0, target_base - closed_s)
            if rem_l <= eps_base_l and rem_s <= eps_base_s:
                break
            progressed = False
            if rem_l > eps_base_l:
                q_now = abs(c_long.position_qty(long_symbol))
                q_need = min(rem_l / m_l, q_now)
                if rules_long.qty_step > 0:
                    q_need = rules_long.round_qty(q_need)
                if q_need > eps_native_l:
                    r = place_market_safe(c_long, long_symbol, SELL, q_need)
                    report.retries.append(r)
                    if r.uncertain:
                        uncertain_orders.append(r)
                        break
                    progressed = progressed or bool(r.filled)
            if rem_s > eps_base_s:
                q_now = abs(c_short.position_qty(short_symbol))
                q_need = min(rem_s / m_s, q_now)
                if rules_short.qty_step > 0:
                    q_need = rules_short.round_qty(q_need)
                if q_need > eps_native_s:
                    r = place_market_safe(c_short, short_symbol, BUY, q_need)
                    report.retries.append(r)
                    if r.uncertain:
                        uncertain_orders.append(r)
                        break
                    progressed = progressed or bool(r.filled)
            if progressed:
                continue
            time.sleep(0.03)

        # 4) 汇总实际成交
        closed_l, closed_s = closed_so_far()
        remain_l = abs(c_long.position_qty(long_symbol)) * m_l
        remain_s = abs(c_short.position_qty(short_symbol)) * m_s
        report.closed_base_long = closed_l
        report.closed_base_short = closed_s
        report.remaining_base_long = remain_l
        report.remaining_base_short = remain_s

        all_orders = report.limit_results + report.fallback_results + report.retries

        def avg_fill_price(client: TradingClient, symbol: str, fallback: float) -> float:
            fills = [(r.filled_qty, r.avg_price) for r in all_orders
                     if r and r.filled and r.avg_price > 0
                     and r.exchange.lower() == client.name.lower() and r.symbol == symbol]
            total = sum(q for q, _ in fills)
            if total <= 0:
                return float(fallback)
            return sum(q * p for q, p in fills) / total

        report.avg_price_long = avg_fill_price(c_long, long_symbol,
                                               report.long_limit_price or float(fallback_price_long or 0.0))
        report.avg_price_short = avg_fill_price(c_short, short_symbol,
                                                report.short_limit_price or float(fallback_price_short or 0.0))
        report.total_ms = (time.perf_counter() - t_start) * 1000.0

        if uncertain_orders:
            errs = "；".join(
                f"{r.exchange}:{r.side}[id={r.client_order_id}] {r.error}" for r in uncertain_orders)
            report.state = PARTIAL_UNCERTAIN
            report.detail = (f"❗分级减仓下单结果不明（{errs}），禁止自动补单/回撤，需人工核对；"
                             f"当前已平 多 {closed_l:g}/空 {closed_s:g} 币，"
                             f"剩余 多 {remain_l:g}/空 {remain_s:g} 币")
            return report

        base_tol = max(step_base_l, step_base_s, 1e-12) + 1e-9
        if closed_l <= eps_base_l and closed_s <= eps_base_s:
            report.state = PARTIAL_FAILED
            report.detail = "两腿均未成交，仓位未变（保留风控继续监控）"
        elif abs(closed_l - closed_s) <= base_tol:
            report.state = PARTIAL_CLOSED
            if closed_l + base_tol < target_base:
                report.detail = (f"部分成交：目标 {target_base:g} 币，实际两腿各平 {closed_l:g} 币，"
                                 f"仍保持等币数对冲")
            else:
                report.detail = (f"两腿同步平仓 {closed_l:g} 币（限价→市价兜底），"
                                 f"剩余 多 {remain_l:g} / 空 {remain_s:g} 币")
        else:
            report.state = PARTIAL_NAKED
            report.detail = (f"❗两腿减仓成交不齐：多平 {closed_l:g} / 空平 {closed_s:g} 币"
                             f"（目标 {target_base:g}），剩余 多 {remain_l:g} / 空 {remain_s:g} 币，需人工处理")
        return report
