"""分批建仓（scale-in）对冲执行器：一点点开仓，不出现一笔大单。

把目标名义仓位拆成 N 个小批次，每批两腿同时发 IOC 限价单（Barrier 对齐）：
  - 以「基础币本位数量」对齐（Delta 中性）：每批先按目标金额和两腿盘口参考价
    算出同一个基础币数量，再按各自合约乘数换算成原生张数（多空各开相同币数）；
    两腿美元名义额会因跨所价差略有差异，这是正常的基差，不是对冲失效；
  - 单批若两腿成交不齐/只成一腿，立刻 reduce-only 回撤多余部分，保持币数一致；
  - 第 1 批限价 = 参考盘口 ± min(单批容忍, 初始价差 − 下限)/2；
  - 之后每一批都根据「已成交两腿的实际累计均价」重算：有效下限 = max(初始下限,
    已建仓合并均价 − 单批最大让价)，加上这一批后的合并均价价差必须仍 ≥ 有效下限；
    盘口价差变差/跌破有效下限时只挂参考价或更优，挂不进就停，不追价；
  - 全部成交 → HEDGED；部分成交（后续批次挂不进/超时）→ HEDGED（filled < target）；
  - 单腿成交并回撤干净、什么都没留下 → RECOVERED；两腿都没成交 → NO_FILL；
  - 回撤失败仍有裸仓 → NAKED（引擎停机）。
"""
from __future__ import annotations

import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from dataclasses import dataclass, field
from decimal import Decimal

from config import settings
from executor.clients.base import (BUY, SELL, OrderResult, TradingClient,
                                   is_uncertain_error, make_client_order_id,
                                   resolve_uncertain_order_result)

HEDGED = "HEDGED"
RECOVERED = "RECOVERED"
NO_FILL = "NO_FILL"
NAKED = "NAKED"
UNCERTAIN = "UNCERTAIN"
REJECTED = "REJECTED"
# 单批状态
B_FILLED = "FILLED"
B_PARTIAL = "PARTIAL"
B_NO_FILL = "NO_FILL"
B_RECOVERED = "RECOVERED"
B_NAKED = "NAKED"
B_UNCERTAIN = "UNCERTAIN"


def spread_pct(p_long: float, p_short: float) -> float:
    """两腿价差（%，正=空头腿更贵、做多便宜腿做空贵腿占优；负=空头腿更便宜）。"""
    return (p_short - p_long) / p_long * 100.0 if p_long > 0 else 0.0


@dataclass
class BatchReport:
    index: int
    state: str = ""
    target_usd: float = 0.0
    qty_base: float = 0.0
    filled_base: float = 0.0
    filled_base_long: float = 0.0
    filled_base_short: float = 0.0
    filled_usd_long: float = 0.0
    filled_usd_short: float = 0.0
    long_limit: float = 0.0
    short_limit: float = 0.0
    long_result: OrderResult | None = None
    short_result: OrderResult | None = None
    avg_price_long: float = 0.0
    avg_price_short: float = 0.0
    spread_pct: float | None = None
    unwind: list[OrderResult] = field(default_factory=list)
    detail: str = ""

    def brief(self) -> str:
        l = self.long_result.brief() if self.long_result else "未发出"
        s = self.short_result.brief() if self.short_result else "未发出"
        sp = "" if self.spread_pct is None else f" 价差 {self.spread_pct:+.4f}%"
        return (f"批{self.index} [{self.state}] 目标 {self.qty_base:g} 币 | 多 {l} @限价 {self.long_limit:g} | "
                f"空 {s} @限价 {self.short_limit:g}{sp}")


@dataclass
class ScaleInReport:
    state: str
    symbol: str
    long_exchange: str
    short_exchange: str
    target_notional_usd: float
    target_qty_base: float = 0.0
    filled_qty_base: float = 0.0
    filled_qty_base_long: float = 0.0
    filled_qty_base_short: float = 0.0
    qty_long: float = 0.0          # 多头腿原生张数（绝对值）
    qty_short: float = 0.0         # 空头腿原生张数（绝对值）
    avg_price_long: float = 0.0
    avg_price_short: float = 0.0
    filled_notional_usd: float = 0.0
    filled_notional_long_usd: float = 0.0
    filled_notional_short_usd: float = 0.0
    avg_spread_pct: float | None = None
    init_spread_pct: float | None = None
    floor_spread_pct: float | None = None
    batches: list[BatchReport] = field(default_factory=list)
    timeline: list[str] = field(default_factory=list)
    total_ms: float = 0.0
    detail: str = ""

    @property
    def ok(self) -> bool:
        return self.state == HEDGED and self.filled_qty_base > 0

    @property
    def protected(self) -> bool:
        return self.state in (HEDGED, RECOVERED, NO_FILL, UNCERTAIN)

    @property
    def filled_batches(self) -> int:
        return sum(1 for b in self.batches if b.state in (B_FILLED, B_PARTIAL))

    def summary(self) -> str:
        line = f"[{self.state}] {self.symbol} 分批建仓 {self.filled_batches}/{len(self.batches)} 批"
        if self.filled_qty_base > 0:
            line += (f" | 币本位 多 {self.filled_qty_base_long:g} / 空 {self.filled_qty_base_short:g} 币"
                     f"（按成交价≈多 ${self.filled_notional_long_usd:.2f} / 空 ${self.filled_notional_short_usd:.2f}）"
                     f" | 均价 多 {self.avg_price_long:g} / 空 {self.avg_price_short:g}")
        if self.avg_spread_pct is not None:
            line += f" | 合并价差 {self.avg_spread_pct:+.4f}%"
        if self.floor_spread_pct is not None:
            line += f"（下限 {self.floor_spread_pct:+.4f}%）"
        line += f" | 耗时 {self.total_ms:.0f}ms"
        if self.detail:
            line += f"\n          说明：{self.detail}"
        return line


class ScaledHedgeExecutor:
    def __init__(
        self,
        clients: dict[str, TradingClient],
        *,
        batches: int | None = None,
        slip_tol_pct: float | None = None,
        batch_tol_bps: float | None = None,
        retries: int | None = None,
        pause_s: float | None = None,
        no_fill_wait_s: float | None = None,
        unwind_deadline: float | None = None,
        hard_limit: float | None = None,
        leg_timeout: float | None = None,
        logger=print,
    ) -> None:
        self.clients = {k.lower(): v for k, v in clients.items()}
        self.batches = max(1, int(settings.ENTRY_BATCHES if batches is None else batches))
        self.slip_tol_pct = float(settings.ENTRY_SLIP_TOL_PCT if slip_tol_pct is None else slip_tol_pct)
        self.batch_tol_bps = float(settings.ENTRY_BATCH_TOL_BPS if batch_tol_bps is None else batch_tol_bps)
        self.retries = max(0, int(settings.ENTRY_BATCH_RETRIES if retries is None else retries))
        self.pause_s = max(0.0, float(settings.ENTRY_BATCH_PAUSE_S if pause_s is None else pause_s))
        self.no_fill_wait_s = max(0.0, float(
            getattr(settings, "ENTRY_NOFILL_RETRY_WAIT_S", 2.0)
            if no_fill_wait_s is None else no_fill_wait_s))
        self.unwind_deadline = settings.UNWIND_DEADLINE_S if unwind_deadline is None else unwind_deadline
        self.hard_limit = settings.UNWIND_HARD_LIMIT_S if hard_limit is None else hard_limit
        self.leg_timeout = settings.LEG_TIMEOUT_S if leg_timeout is None else leg_timeout
        self.log = logger

    # ------------------------------------------------------------------ 盘口
    def _top(self, client: TradingClient, symbol: str, fallback: float) -> tuple[float, float]:
        try:
            # 限价必须按实际下单端点的盘口计算：模拟盘模式下即 demo/testnet 盘口，而非主网行情盘口
            fn = getattr(client, "execution_best_bid_ask", None)
            ba = fn(symbol) if callable(fn) else client.best_bid_ask(symbol)
        except Exception:  # noqa: BLE001
            ba = None
        if ba and ba[0] > 0 and ba[1] > 0:
            return float(ba[0]), float(ba[1])
        return float(fallback), float(fallback)

    @staticmethod
    def _common_lot(step_a: float, step_b: float) -> float:
        """两腿都能接受的最小正币本位步长（十进制最小公倍数）。"""
        decs = []
        for s in (step_a, step_b):
            if s and s > 0:
                decs.append(Decimal(str(round(float(s), 12))))
        if not decs:
            return 0.0
        exp = min(d.as_tuple().exponent for d in decs)
        ints = [int(d.scaleb(-exp)) for d in decs]
        l = 1
        for n in ints:
            l = math.lcm(l, n)
        return float(Decimal(l).scaleb(exp))

    @classmethod
    def _base_qty_for_budget(cls, budget_usd: float, ref_price: float,
                             rules_long, rules_short, m_long: float, m_short: float) -> tuple[float, float]:
        """按目标金额和参考价算出两腿共用的基础币数量（向下取整到两腿公共步长）。"""
        if budget_usd <= 0 or ref_price <= 0:
            return 0.0, 0.0
        step_l = rules_long.qty_step * m_long if rules_long.qty_step > 0 else 0.0
        step_s = rules_short.qty_step * m_short if rules_short.qty_step > 0 else 0.0
        quantum = cls._common_lot(step_l, step_s)
        raw = budget_usd / ref_price
        if quantum > 0:
            n = math.floor(raw / quantum + 1e-9)
            return round(n * quantum, 12), quantum
        return raw, 0.0

    # ------------------------------------------------------------------ 工具
    @staticmethod
    def _combined_spread(
        usd_long: float, base_long: float, usd_short: float, base_short: float,
        p_long: float, p_short: float, qb_long: float, qb_short: float,
    ) -> float:
        """加入本批后的两腿合并均价价差（价格为每币价格，数量为币本位数量）。"""
        nb_l = base_long + qb_long
        nb_s = base_short + qb_short
        avg_l = (usd_long + qb_long * p_long) / nb_l if nb_l > 0 else p_long
        avg_s = (usd_short + qb_short * p_short) / nb_s if nb_s > 0 else p_short
        return spread_pct(avg_l, avg_s)

    @staticmethod
    def _place_limit(client: TradingClient, symbol: str, side: str, qty: float, price: float,
                     client_order_id: str) -> OrderResult:
        try:
            return client.place_ioc_limit(symbol, side, qty, price, client_order_id=client_order_id)
        except TypeError as exc:
            if "client_order_id" not in str(exc):
                raise
            return client.place_ioc_limit(symbol, side, qty, price)

    @staticmethod
    def _place_market(client: TradingClient, symbol: str, side: str, qty: float,
                      client_order_id: str) -> OrderResult:
        try:
            return client.place_ioc_market(symbol, side, qty, reduce_only=True,
                                           client_order_id=client_order_id)
        except TypeError as exc:
            if "client_order_id" not in str(exc):
                raise
            return client.place_ioc_market(symbol, side, qty, reduce_only=True)

    def _unwind(self, client: TradingClient, symbol: str, side: str, qty_native: float,
                eps_native: float) -> tuple[list[OrderResult], float]:
        """把单批多成交的 qty_native 张用 reduce-only 市价平掉（循环到 hard_limit）。

        返回 (回撤单列表, 尚未回撤的张数)。只动多出来的部分，不碰之前批次已建好的对冲仓。
        若回撤单结果不明（超时/断连），立即停止，不盲目重复下单，由上层按裸仓停机。
        """
        orders: list[OrderResult] = []
        remaining = max(0.0, float(qty_native))
        deadline = time.perf_counter() + self.hard_limit
        while remaining > eps_native and time.perf_counter() < deadline:
            cid = make_client_order_id("unw")
            try:
                r = self._place_market(client, symbol, side, remaining, cid)
            except Exception as exc:  # noqa: BLE001
                r = OrderResult(ok=False, exchange=client.name, symbol=symbol, side=side,
                                qty=remaining, error=str(exc)[:160], client_order_id=cid,
                                uncertain=is_uncertain_error(exc))
            if not r.client_order_id:
                r.client_order_id = cid
            if r.uncertain:
                r = resolve_uncertain_order_result(client, r)
            orders.append(r)
            if r.uncertain:
                break
            filled = r.filled_qty if r.filled else 0.0
            remaining = max(0.0, remaining - filled)
            if remaining <= eps_native:
                break
            time.sleep(0.02)
        return orders, remaining

    def _fire_pair(self, c_long: TradingClient, c_short: TradingClient,
                   sym_long: str, sym_short: str,
                   q_long: float, q_short: float,
                   p_long: float, p_short: float,
                   coid_long: str = "", coid_short: str = "") -> tuple[OrderResult, OrderResult]:
        barrier = threading.Barrier(2)
        cid_l = coid_long or make_client_order_id("lng")
        cid_s = coid_short or make_client_order_id("sht")

        def fire(client: TradingClient, side: str, sym: str, qty: float, price: float,
                 cid: str) -> OrderResult:
            barrier.wait(timeout=self.leg_timeout)
            try:
                return self._place_limit(client, sym, side, qty, price, cid)
            except Exception as exc:  # noqa: BLE001
                return OrderResult(ok=False, exchange=client.name, symbol=sym, side=side,
                                   qty=qty, error=str(exc)[:160], client_order_id=cid,
                                   uncertain=is_uncertain_error(exc), ts=time.time())

        pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="scale")
        try:
            f_l = pool.submit(fire, c_long, BUY, sym_long, q_long, p_long, cid_l)
            f_s = pool.submit(fire, c_short, SELL, sym_short, q_short, p_short, cid_s)
            try:
                lr = f_l.result(timeout=self.leg_timeout + 1)
            except FutureTimeout:
                lr = OrderResult(ok=False, exchange=c_long.name, symbol=sym_long, side=BUY,
                                 qty=q_long, error="腿超时（结果不明）", client_order_id=cid_l,
                                 uncertain=True)
            try:
                sr = f_s.result(timeout=self.leg_timeout + 1)
            except FutureTimeout:
                sr = OrderResult(ok=False, exchange=c_short.name, symbol=sym_short, side=SELL,
                                 qty=q_short, error="腿超时（结果不明）", client_order_id=cid_s,
                                 uncertain=True)
        finally:
            pool.shutdown(wait=False)
        if not lr.client_order_id:
            lr.client_order_id = cid_l
        if not sr.client_order_id:
            sr.client_order_id = cid_s
        return lr, sr

    # ------------------------------------------------------------------ 主流程
    def execute(
        self,
        symbol: str,
        long_exchange: str,
        short_exchange: str,
        total_notional_usd: float,
        symbol_map: dict[str, str] | None = None,
        price_map: dict[str, float] | None = None,
        mult_map: dict[str, float] | None = None,
        price_mult_map: dict[str, float] | None = None,
        batches: int | None = None,
        slip_tol_pct: float | None = None,
        min_spread_pct: float | None = None,
    ) -> ScaleInReport:
        t_start = time.perf_counter()
        long_ex, short_ex = long_exchange.lower(), short_exchange.lower()
        sym = {long_ex: symbol, short_ex: symbol}
        if symbol_map:
            sym.update({k.lower(): v for k, v in symbol_map.items()})
        px = {long_ex: 0.0, short_ex: 0.0}
        if price_map:
            px.update({k.lower(): float(v or 0.0) for k, v in price_map.items()})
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
        q_long_m, q_short_m = pm[long_ex], pm[short_ex]

        report = ScaleInReport(state=REJECTED, symbol=symbol, long_exchange=long_ex,
                               short_exchange=short_ex, target_notional_usd=float(total_notional_usd))
        n_batches = self.batches if batches is None else max(1, int(batches))

        def mark(msg: str) -> None:
            report.timeline.append(f"{(time.perf_counter() - t_start) * 1000:7.1f}ms  {msg}")
            try:
                self.log(f"  {(time.perf_counter() - t_start) * 1000:7.1f}ms  {msg}")
            except Exception:  # noqa: BLE001
                pass

        # ---------- 预检 ----------
        if long_ex == short_ex:
            report.detail = "两条腿是同一个交易所，不是对冲"
            return report
        missing = [e for e in (long_ex, short_ex) if e not in self.clients]
        if missing:
            report.detail = f"没有客户端: {missing}"
            return report
        if total_notional_usd <= 0:
            report.detail = "total_notional_usd 必须 > 0"
            return report
        if px[long_ex] <= 0 or px[short_ex] <= 0:
            report.detail = "缺少参考价（price_map），无法换算下单量"
            return report

        c_long, c_short = self.clients[long_ex], self.clients[short_ex]
        try:
            rules_long = c_long.instrument(sym[long_ex])
            rules_short = c_short.instrument(sym[short_ex])
        except Exception as exc:  # noqa: BLE001
            report.detail = f"合约规格获取失败: {exc}"
            return report
        step_base_l = max(rules_long.qty_step * m_long, 1e-12)
        step_base_s = max(rules_short.qty_step * m_short, 1e-12)
        eps_base = max(step_base_l, step_base_s) * 0.5
        eps_fill_l = step_base_l * 0.5
        eps_fill_s = step_base_s * 0.5
        eps_native = max(rules_long.qty_step, rules_short.qty_step, 1e-12) * 0.5
        eps_native_l = max(rules_long.qty_step, 1e-12) * 0.5
        eps_native_s = max(rules_short.qty_step, 1e-12) * 0.5

        bl0 = self._top(c_long, sym[long_ex], px[long_ex])
        bs0 = self._top(c_short, sym[short_ex], px[short_ex])
        ask_l0, bid_s0 = bl0[1], bs0[0]
        if ask_l0 <= 0 or bid_s0 <= 0:
            report.detail = "盘口价无效"
            return report
        # 以基础币为本位：先按两腿盘口中间参考价把目标美元换算成币数，两腿都开同一个币数
        ask_coin_l = ask_l0 / q_long_m
        bid_coin_s = bid_s0 / q_short_m
        ref_coin0 = (ask_coin_l + bid_coin_s) / 2.0
        target_base0, _ = self._base_qty_for_budget(
            total_notional_usd, ref_coin0, rules_long, rules_short, m_long, m_short)
        report.target_qty_base = target_base0
        # 每批预算均分；每批再按当时的参考价换算成两腿共用的基础币数量
        child_usds = [total_notional_usd / n_batches for _ in range(n_batches)]

        init_spread = spread_pct(ask_coin_l, bid_coin_s)
        tol_pct = self.slip_tol_pct if slip_tol_pct is None else float(slip_tol_pct)
        abs_floor = None if min_spread_pct is None else float(min_spread_pct)
        if abs_floor is not None and init_spread <= abs_floor + 1e-9:
            report.init_spread_pct = init_spread
            report.floor_spread_pct = abs_floor
            report.detail = (f"初始价差 {init_spread:+.4f}% 未高于绝对保本下限 {abs_floor:+.4f}%，拒绝建仓")
            mark(f"结果 REJECTED：{report.detail}")
            return report
        floor_spread = init_spread - tol_pct
        if abs_floor is not None:
            floor_spread = max(floor_spread, abs_floor)
        report.init_spread_pct = init_spread
        report.floor_spread_pct = floor_spread
        floor_txt = f" 下限 {floor_spread:+.4f}%"
        if abs_floor is not None:
            floor_txt += f"（绝对保本下限 {abs_floor:+.4f}%）"
        mark(f"分批建仓开始：目标每腿≈${total_notional_usd:g}（币本位共≈{target_base0:g} 币，{len(child_usds)} 批×约 ${total_notional_usd / len(child_usds):.2f}）"
             f" 初始价差 {init_spread:+.4f}%{floor_txt}")

        # 累计：两腿币本位数量（目标完全相同，成交不齐时回撤多余部分，仅留极小的取整残差）
        base_long = 0.0
        base_short = 0.0
        usd_long = 0.0
        usd_short = 0.0
        unwound_any = False
        stop_all = False
        naked_detail = ""
        uncertain_detail = ""

        for idx, q_target_usd in enumerate(child_usds):
            batch = BatchReport(index=idx + 1, target_usd=q_target_usd)
            report.batches.append(batch)
            if stop_all:
                batch.state = B_NO_FILL
                batch.detail = "前序批次已停止，未执行"
                continue

            accepted = False
            for attempt in range(self.retries + 1):
                # 每批都重新取盘口（纸面=同步后的标记价，实盘=真实买卖一）
                bl = self._top(c_long, sym[long_ex], px[long_ex])
                bs = self._top(c_short, sym[short_ex], px[short_ex])
                ask_l, bid_s = bl[1], bs[0]
                if ask_l <= 0 or bid_s <= 0:
                    batch.state = B_NO_FILL
                    batch.detail = f"盘口价无效（第 {attempt + 1} 次）"
                    if attempt < self.retries:
                        time.sleep(self.pause_s)
                        continue
                    break
                ref_spread = spread_pct(ask_l / q_long_m, bid_s / q_short_m)
                ref_coin = (ask_l / q_long_m + bid_s / q_short_m) / 2.0
                base_qty, quantum = self._base_qty_for_budget(
                    q_target_usd, ref_coin, rules_long, rules_short, m_long, m_short)
                if base_qty <= 0:
                    batch.state = B_NO_FILL
                    batch.detail = (f"本批预算 ${q_target_usd:.2f} 不足以形成两腿公共最小步长"
                                    f"（{quantum:g} 币，参考价 {ref_coin:g}）")
                    break
                batch.qty_base = base_qty

                # 按「累计实际成交均价」锚定下一批可接受的最差价差：
                # 若已建均价优于初始参考，只允许回到初始价差附近；若已劣于初始，则不再继续恶化；
                # 单批最多再让 batch_tol_bps（默认 10bps），绝不追价到初始下限之外。
                if base_long > eps_base and base_short > eps_base:
                    cum_avg = spread_pct(usd_long / base_long, usd_short / base_short)
                    anchor = min(cum_avg, init_spread)
                    eff_floor = max(floor_spread, anchor - self.batch_tol_bps / 100.0)
                else:
                    eff_floor = floor_spread
                budget = ref_spread - eff_floor
                if budget < -1e-9:
                    batch.state = B_NO_FILL
                    batch.detail = (f"参考价差 {ref_spread:+.4f}% 已低于下限 {eff_floor:+.4f}%"
                                    f"（按累计开仓均价锚定），不追价（第 {attempt + 1} 次）")
                    if attempt < self.retries:
                        wait_s = self.no_fill_wait_s
                        mark(f"  ↻ 批{idx + 1} 参考价差低于下限，不追价；等待 {wait_s:g}s 后"
                             f"按最新盘口重估（准备第 {attempt + 2}/{self.retries + 1} 次）")
                        if wait_s > 0:
                            time.sleep(wait_s)
                        continue
                    break

                # 本批限价容忍：两腿合计最多让出 budget，均分两腿；且单腿不超过单批上限
                tol_budget = max(0.0, budget / 200.0)
                tol_cap = self.batch_tol_bps / 1e4
                tries = [min(tol_cap, tol_budget)]
                if tol_budget > 0:
                    tries.append(min(tol_cap, tol_budget / 2.0))
                tries.append(0.0)
                p_long = p_short = 0.0
                for tol in tries:
                    cand_l = rules_long.round_price(ask_l * (1.0 + tol), BUY)
                    cand_s = rules_short.round_price(bid_s * (1.0 - tol), SELL)
                    if cand_l <= 0 or cand_s <= 0:
                        continue
                    comb = self._combined_spread(
                        usd_long, base_long, usd_short, base_short,
                        cand_l / q_long_m, cand_s / q_short_m, base_qty, base_qty)
                    if comb >= eff_floor - 1e-9:
                        p_long, p_short = cand_l, cand_s
                        break
                if p_long <= 0 or p_short <= 0:
                    batch.state = B_NO_FILL
                    batch.detail = (f"加上本批后合并均价价差会跌破下限 {eff_floor:+.4f}%（当前参考 {ref_spread:+.4f}%），"
                                    f"停止加仓")
                    break

                # 本批数量：两腿共用同一个基础币数量，各自换算成原生张数
                q_long = (rules_long.round_qty(base_qty / m_long) if rules_long.qty_step > 0
                          else base_qty / m_long)
                q_short = (rules_short.round_qty(base_qty / m_short) if rules_short.qty_step > 0
                           else base_qty / m_short)
                plan_base_l = q_long * m_long
                plan_base_s = q_short * m_short
                tol_align = max(step_base_l, step_base_s, base_qty) * 1e-9 + 1e-12
                if abs(plan_base_l - plan_base_s) > tol_align:
                    batch.state = B_NO_FILL
                    batch.detail = (f"两腿数量无法精确对齐（多 {plan_base_l:g} 币 / 空 {plan_base_s:g} 币，"
                                    f"公共步长 {quantum:g}）")
                    break
                ok_l, why_l = rules_long.check(q_long, p_long / q_long_m, m_long)
                ok_s, why_s = rules_short.check(q_short, p_short / q_short_m, m_short)
                if not (ok_l and ok_s):
                    batch.state = B_NO_FILL
                    batch.detail = (f"本批 {base_qty:g} 币不满足最小下单量"
                                    f"（多:{why_l or 'ok'} 空:{why_s or 'ok'}）")
                    break

                coid_l = make_client_order_id(f"l{idx}{attempt}")
                coid_s = make_client_order_id(f"s{idx}{attempt}")
                lr, sr = self._fire_pair(c_long, c_short, sym[long_ex], sym[short_ex],
                                         q_long, q_short, p_long, p_short, coid_l, coid_s)
                if lr.uncertain:
                    lr = resolve_uncertain_order_result(c_long, lr)
                if sr.uncertain:
                    sr = resolve_uncertain_order_result(c_short, sr)
                batch.long_limit, batch.short_limit = p_long, p_short
                batch.long_result, batch.short_result = lr, sr
                if lr.uncertain or sr.uncertain:
                    confirmed = ""
                    if base_long > eps_base or base_short > eps_base:
                        confirmed = (f"；此前批次已确认成交 币本位 多 {base_long:g}/空 {base_short:g} 币，"
                                     f"可能已有真实仓位")
                    err_l = f"{lr.error}[id={lr.client_order_id}]" if lr.uncertain else (
                        "成交" if lr.filled else lr.error)
                    err_s = f"{sr.error}[id={sr.client_order_id}]" if sr.uncertain else (
                        "成交" if sr.filled else sr.error)
                    batch.state = B_UNCERTAIN
                    batch.detail = (f"下单结果不明（多:{err_l}；空:{err_s}），"
                                    f"禁止自动重试/回撤，需人工核对")
                    uncertain_detail = f"批{idx + 1} {batch.detail}{confirmed}"
                    mark(f"❗批{idx + 1} 下单结果不明，停止后续批次：{batch.detail}")
                    break
                fb_long = lr.filled_qty * m_long if lr.filled else 0.0
                fb_short = sr.filled_qty * m_short if sr.filled else 0.0
                avg_l = lr.avg_price if (lr and lr.avg_price > 0) else p_long
                avg_s = sr.avg_price if (sr and sr.avg_price > 0) else p_short
                coin_l = avg_l / q_long_m
                coin_s = avg_s / q_short_m

                # 两腿成交不齐按「基础币本位数量」判断；回撤多成交腿的多余部分，保持币数一致
                base_tol = max(step_base_l, step_base_s, 1e-12) * 0.5
                diff_base = fb_long - fb_short
                kept_l, kept_s = fb_long, fb_short
                if abs(diff_base) > base_tol:
                    if diff_base > 0:
                        unw_client, unw_sym, unw_m, unw_side, unw_rules = c_long, sym[long_ex], m_long, SELL, rules_long
                    else:
                        unw_client, unw_sym, unw_m, unw_side, unw_rules = c_short, sym[short_ex], m_short, BUY, rules_short
                    excess_base = abs(diff_base)
                    excess_native = excess_base / unw_m
                    target_native = (unw_rules.round_qty(excess_native) if unw_rules.qty_step > 0
                                     else excess_native)
                    mark(f"⚠ 批{idx + 1} 两腿币本位数量不齐（多 {fb_long:g} / 空 {fb_short:g} 币，"
                         f"差 {abs(diff_base):g} 币），回撤 {unw_client.name} 多余 {target_native:g} 张")
                    orders, remaining_native = self._unwind(unw_client, unw_sym, unw_side, target_native, eps_native)
                    batch.unwind = orders
                    unwound_any = unwound_any or bool(orders)
                    unwound_target = max(0.0, target_native - remaining_native)
                    unwound_base = unwound_target * unw_m
                    residual_base = abs(diff_base) - unwound_base
                    tol_resid = max(base_tol, (unw_rules.qty_step * unw_m if unw_rules.qty_step > 0 else 0.0)) + 1e-9
                    if residual_base > tol_resid:
                        nom_u = residual_base * (coin_l if diff_base > 0 else coin_s)
                        batch.state = B_NAKED
                        batch.detail = (f"{unw_client.name} 回撤未完成：仍有 {residual_base:g} 币"
                                        f"（约 ${nom_u:.2f} 名义额）未对齐（未回撤 {remaining_native:g} 张）")
                        naked_detail = f"批{idx + 1} 单腿回撤未完成：{batch.detail}"
                        break
                    if diff_base > 0:
                        kept_l = max(0.0, fb_long - unwound_base)
                    else:
                        kept_s = max(0.0, fb_short - unwound_base)

                matched = min(kept_l, kept_s)
                if matched > eps_base:
                    kept_usd_l = kept_l * coin_l
                    kept_usd_s = kept_s * coin_s
                    base_long += kept_l
                    base_short += kept_s
                    usd_long += kept_usd_l
                    usd_short += kept_usd_s
                    batch.filled_base = matched
                    batch.filled_base_long, batch.filled_base_short = kept_l, kept_s
                    batch.filled_usd_long, batch.filled_usd_short = kept_usd_l, kept_usd_s
                    batch.avg_price_long, batch.avg_price_short = avg_l, avg_s
                    batch.spread_pct = spread_pct(coin_l, coin_s)
                    full = (lr.filled_qty >= q_long - eps_native_l
                            and sr.filled_qty >= q_short - eps_native_s)
                    batch.state = B_FILLED if full else B_PARTIAL
                    batch.detail = (f"成交 多 {kept_l:g} / 空 {kept_s:g} 币"
                                    f"（按成交价≈多 ${kept_usd_l:.2f} / 空 ${kept_usd_s:.2f}）"
                                    + ("" if full else f"（目标 {base_qty:g} 币，部分成交）"))
                    accepted = True
                    cum_spread = spread_pct(usd_long / base_long, usd_short / base_short)
                    mark(batch.brief()
                         + f" | 累计 币本位 多 {base_long:g}/空 {base_short:g} 币"
                         + f"（按成交价≈多 ${usd_long:.2f}/空 ${usd_short:.2f}）均价价差 {cum_spread:+.4f}%")
                    if not full and fb_long > 0 and fb_short > 0:
                        break
                    break
                elif fb_long > eps_base or fb_short > eps_base:
                    # 只成一腿（matched=0），多余部分已回撤 → 停止后续批次
                    batch.state = B_RECOVERED
                    batch.detail = f"单腿成交（多 {fb_long:g} / 空 {fb_short:g}），已回撤，停止后续批次"
                    mark(f"⚠ 批{idx + 1} 单腿成交，已回撤干净，停止加仓")
                    break
                else:
                    # 两腿都没成交：IOC 未成交部分已被交易所自动撤销，无遗留挂单；
                    # 等待一段时间后重新拉取最新盘口，并在同一价格下限内重算限价再挂
                    err_l = lr.error if lr else "无返回"
                    err_s = sr.error if sr else "无返回"
                    batch.state = B_NO_FILL
                    if attempt < self.retries:
                        wait_s = self.no_fill_wait_s
                        batch.detail = (
                            f"两腿均未成交（多:{err_l}；空:{err_s}），第 {attempt + 1} 次；"
                            f"IOC 未成交单已自动撤销，等待 {wait_s:g}s 后按最新盘口重挂"
                            f"（准备第 {attempt + 2} 次）"
                        )
                        mark(f"  ↻ 批{idx + 1} 两腿均未成交（IOC 未成交单已自动撤销，无遗留挂单），"
                             f"等待 {wait_s:g}s 后按最新盘口重新挂单（第 {attempt + 2}/{self.retries + 1} 次）")
                        if wait_s > 0:
                            time.sleep(wait_s)
                        continue
                    batch.detail = (f"两腿均未成交（多:{err_l}；空:{err_s}），"
                                    f"第 {attempt + 1} 次（IOC 未成交单已自动撤销）")
                    break

            # ---- 批次收尾 ----
            if batch.state in (B_NAKED, B_UNCERTAIN):
                stop_all = True
            elif not accepted:
                stop_all = True
            if batch.state in (B_NAKED, B_UNCERTAIN):
                break
            if accepted and idx < len(child_usds) - 1 and self.pause_s > 0:
                time.sleep(self.pause_s)

        # ---------- 汇总 ----------
        report.total_ms = (time.perf_counter() - t_start) * 1000.0
        report.filled_qty_base = (base_long + base_short) / 2.0
        report.filled_qty_base_long = base_long
        report.filled_qty_base_short = base_short
        report.filled_notional_long_usd = usd_long
        report.filled_notional_short_usd = usd_short
        if uncertain_detail:
            report.state = UNCERTAIN
            report.detail = uncertain_detail
            mark(f"结果 UNCERTAIN：{uncertain_detail}")
            return report

        if naked_detail:
            report.state = NAKED
            report.detail = naked_detail
            mark(f"结果 NAKED：{naked_detail}")
            return report

        if base_long > eps_base and base_short > eps_base:
            report.state = HEDGED
            avg_base_long = usd_long / base_long
            avg_base_short = usd_short / base_short
            report.avg_spread_pct = spread_pct(avg_base_long, avg_base_short)
            report.avg_price_long = avg_base_long * q_long_m
            report.avg_price_short = avg_base_short * q_short_m
            report.filled_notional_usd = (usd_long + usd_short) / 2.0
            pos_l = abs(c_long.position_qty(sym[long_ex]))
            pos_s = abs(c_short.position_qty(sym[short_ex]))
            report.qty_long = pos_l if pos_l > 0 else base_long / m_long
            report.qty_short = pos_s if pos_s > 0 else base_short / m_short
            filled_n = sum(1 for b in report.batches if b.state in (B_FILLED, B_PARTIAL))
            base_txt = (f"币本位 多 {base_long:g} / 空 {base_short:g} 币"
                        if abs(base_long - base_short) > max(step_base_l, step_base_s, 1e-12) * 0.5
                        else f"币本位 多空各 {base_long:g} 币")
            usd_txt = f"{base_txt}（按成交价≈多 ${usd_long:.2f} / 空 ${usd_short:.2f}）"
            if filled_n >= len(child_usds):
                report.detail = (f"目标全部成交（{filled_n}/{len(child_usds)} 批，{usd_txt}），"
                                 f"合并价差 {report.avg_spread_pct:+.4f}%")
            else:
                report.detail = (f"部分成交（{filled_n}/{len(child_usds)} 批，{usd_txt}），"
                                 f"合并价差 {report.avg_spread_pct:+.4f}%")
            mark(f"结果 HEDGED：{report.detail}")
            return report

        if unwound_any:
            report.state = RECOVERED
            report.detail = "单腿成交已回撤干净，未留下任何仓位"
        else:
            report.state = NO_FILL
            executed = [b for b in report.batches
                        if b.long_result is not None or b.short_result is not None]
            if executed:
                first = executed[0]
                report.detail = (f"所有批次均未成交，无仓位（第 {first.index} 批共尝试 "
                                 f"{self.retries + 1} 次，IOC 未成交单均已自动撤销；后续批次未执行）")
            else:
                report.detail = "所有批次均未成交，无仓位"
        mark(f"结果 {report.state}：{report.detail}")
        return report
