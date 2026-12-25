"""分批建仓（scale-in）执行器自检（全纸面客户端，不联网、不下真单）。

场景：
  1. 正常盘口：拆成 5 批全部成交 → HEDGED，均价价差 ≥ 下限，两腿币本位数量完全相同
  2. 合约乘数 1000 倍（binance 1x / bybit 1000x）：按两腿公共步长取整后币本位数量完全相同
  3. 开仓后盘口向不利方向移动：下一批限价容忍度自动收紧（按累计开仓均价重算）
  4. 盘口价差跌破下限：停止后续批次，保留已建的部分仓位（HEDGED 部分成交，不追价）
  5. 单腿被拒：已成交腿立刻 reduce-only 回撤干净 → RECOVERED，无裸仓、无仓位
  6. 两腿成交量不齐（空头只成一半）：多头多余部分立刻回撤 → 保留对冲部分，HEDGED
  7. 两腿都挂不进：重试后 NO_FILL，无任何成交
  8. 参数/规格不合法：REJECTED；低于最小名义额：不发单、NO_FILL
"""
from __future__ import annotations

import sys
import threading
import time
from unittest.mock import patch

from config.console import ensure_utf8_stdout
from executor.clients.base import BUY, OrderResult
from executor.clients.paper import PaperClient
from executor.scale_in import (B_FILLED, B_NO_FILL, B_PARTIAL, B_RECOVERED, HEDGED, NAKED, NO_FILL,
                               RECOVERED, REJECTED, ScaledHedgeExecutor)


class BookClient(PaperClient):
    """可设定买卖一的纸面客户端；fill_at_limit=True 时按限价成交（模拟最坏成交）。"""

    def __init__(self, name: str, bid: float, ask: float, price_tick: float = 0.0,
                 fill_at_limit: bool = False, **kw) -> None:
        super().__init__(name, latency_ms=0.2, price_tick=price_tick, **kw)
        self.bid, self.ask = float(bid), float(ask)
        self.fill_at_limit = fill_at_limit
        self.on_fill = None
        self.set_price((self.bid + self.ask) / 2.0)

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        return self.bid, self.ask

    def set_book(self, bid: float, ask: float) -> None:
        self.bid, self.ask = float(bid), float(ask)
        self.set_price((self.bid + self.ask) / 2.0)

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False) -> OrderResult:
        r = super().place_ioc_limit(symbol, side, qty, price, reduce_only=reduce_only)
        if r.filled and self.fill_at_limit:
            r.avg_price = float(price)
        if r.filled and self.on_fill is not None:
            self.on_fill(self)
        return r


class HalfClient(PaperClient):
    """限价单只成交 ratio 比例的数量（模拟两腿成交量不齐）。"""

    def __init__(self, name: str, price: float, ratio: float = 0.5, **kw) -> None:
        super().__init__(name, price=price, latency_ms=0.2, **kw)
        self.ratio = ratio

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False) -> OrderResult:
        t0 = time.perf_counter()
        latency = self._sleep(t0)
        with self._lock:
            rej = self._reject(side, symbol, qty, reduce_only, t0, latency)
            if rej is not None:
                return rej
            mark = self._mark(symbol)
            crosses = price >= mark if side == BUY else price <= mark
            if not crosses:
                res = OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                                  error="PAPER_LIMIT_NO_FILL", latency_ms=latency, ts=time.time())
                self.calls.append(res)
                return res
            part = qty * self.ratio
            filled = self._apply_fill(symbol, side, part, price, reduce_only)
            res = OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                              filled_qty=filled, avg_price=price if filled else 0.0,
                              order_id=f"paper-{len(self.calls) + 1}", latency_ms=latency, ts=time.time())
            self.calls.append(res)
            return res


class RetryBookClient(BookClient):
    """首单必不成交（IOC 自动撤销），随后把盘口切换到新价，模拟等待后按最新盘口重挂。"""

    def __init__(self, name: str, bid: float, ask: float, next_bid: float, next_ask: float,
                 price_tick: float = 0.0, **kw) -> None:
        super().__init__(name, bid, ask, price_tick=price_tick, **kw)
        self.fail_limit = True
        self.next_bid, self.next_ask = float(next_bid), float(next_ask)
        self.first_price: float | None = None
        self._switched = False

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False) -> OrderResult:
        if not self._switched:
            self.first_price = float(price)
        r = super().place_ioc_limit(symbol, side, qty, price, reduce_only=reduce_only)
        if not self._switched:
            self._switched = True
            self.fail_limit = False
            self.set_book(self.next_bid, self.next_ask)
        return r


def expect(results: list[bool], title: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    mark = "✓" if cond else "✗"
    print(f"  {mark} {title}" + (f"  ({detail})" if detail else ""))


class FillGate:
    """两腿都成交后只触发一次动作（用于在批间确定性地修改盘口，避免并发竞态）。"""

    def __init__(self, n: int, action) -> None:
        self.n = n
        self.action = action
        self.count = 0
        self.done = False
        self.lock = threading.Lock()

    def arrive(self, _client=None) -> None:
        fire = False
        with self.lock:
            self.count += 1
            if not self.done and self.count >= self.n:
                self.done = True
                fire = True
        if fire:
            self.action()


def _flat(clients: dict[str, PaperClient]) -> bool:
    return all(abs(q) < 1e-9 for c in clients.values() for q in c.positions.values())


def _mk_exec(clients: dict[str, PaperClient], **kw) -> ScaledHedgeExecutor:
    opts = dict(batches=5, slip_tol_pct=0.3, batch_tol_bps=10.0, retries=1, pause_s=0.0,
                no_fill_wait_s=0.0, hard_limit=0.5, logger=lambda *_: None)
    opts.update(kw)
    return ScaledHedgeExecutor(clients, **opts)


# ====================================================================== 1
def scenario_full_fill(results: list[bool]) -> None:
    print("\n场景 1：正常盘口 5 批全部成交")
    c_l = BookClient("binance", 0.999, 1.000, price_tick=0.001)
    c_s = BookClient("bybit", 1.010, 1.011, price_tick=0.001)
    ex = _mk_exec({"binance": c_l, "bybit": c_s})
    rep = ex.execute("A", "binance", "bybit", 250.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 0.9995, "bybit": 1.0105})
    expect(results, "全部成交 → HEDGED 5/5 批",
           rep.state == HEDGED and rep.ok and rep.filled_batches == 5 and len(rep.batches) == 5
           and all(b.state == B_FILLED for b in rep.batches),
           f"state={rep.state} batches={[(b.index, b.state, b.long_limit, b.short_limit) for b in rep.batches]}")
    expect(results, "初始价差/下限记录正确",
           rep.init_spread_pct is not None and abs(rep.init_spread_pct - 1.0) < 1e-9
           and rep.floor_spread_pct is not None and abs(rep.floor_spread_pct - 0.7) < 1e-9
           and rep.avg_spread_pct is not None and rep.avg_spread_pct >= rep.floor_spread_pct - 1e-9,
           f"init={rep.init_spread_pct} floor={rep.floor_spread_pct} avg={rep.avg_spread_pct}")
    exp_base = 250.0 / 1.005
    exp_l_px = 0.9997
    exp_s_px = 1.0103
    expect(results, "两腿币本位数量完全相同（Delta 中性）且与客户端持仓一致",
           abs(rep.qty_long - rep.qty_short) < 1e-9
           and abs(rep.filled_qty_base_long - rep.filled_qty_base_short) < 1e-9
           and abs(c_l.position_qty("AUSDT") - rep.qty_long) < 1e-9
           and abs(c_s.position_qty("AUSDT") + rep.qty_short) < 1e-9,
           f"qty_long={rep.qty_long:g} qty_short={rep.qty_short:g} "
           f"usd={rep.filled_notional_long_usd:.2f}/{rep.filled_notional_short_usd:.2f} "
           f"pos={c_l.position_qty('AUSDT'):g}/{c_s.position_qty('AUSDT'):g}")
    expect(results, "按参考价换算共同币数；名义额按各自成交价折算，平均 ≈ $250（价差导致一高一低）",
           abs(rep.filled_qty_base - exp_base) < 1e-3
           and abs(rep.filled_notional_usd - 250.0) < 0.5
           and abs(rep.filled_notional_long_usd - exp_base * exp_l_px) < 0.05
           and abs(rep.filled_notional_short_usd - exp_base * exp_s_px) < 0.05,
           f"filled_base={rep.filled_qty_base:g} notional={rep.filled_notional_usd:.2f} "
           f"多/空={rep.filled_notional_long_usd:.2f}/{rep.filled_notional_short_usd:.2f}")
    # 成交价：买在 mark*(1+滑点) 与限价较优者、卖在 mark*(1-滑点) 与限价较优者
    exp_l = min(1.001, 0.9995 * 1.0002)
    exp_s = max(1.009, 1.0105 * 0.9998)
    expect(results, "批1=单批让价上限；后续批次按累计均价收紧到不劣于初始价差",
           abs(rep.avg_price_long - exp_l) < 1e-6 and abs(rep.avg_price_short - exp_s) < 1e-6
           and abs(rep.batches[0].long_limit - 1.001) < 1e-9
           and abs(rep.batches[0].short_limit - 1.009) < 1e-9
           and all(abs(b.long_limit - 1.000) < 1e-9 and abs(b.short_limit - 1.010) < 1e-9
                   for b in rep.batches[1:]),
           f"avg=({rep.avg_price_long:g},{rep.avg_price_short:g}) limits={[(b.long_limit, b.short_limit) for b in rep.batches]}")
    expect(results, "汇总说明/时间线齐全", "目标全部成交" in rep.detail and len(rep.timeline) > 0,
           rep.detail)


# ====================================================================== 2
def scenario_multiplier(results: list[bool]) -> None:
    print("\n场景 2：合约乘数 1000 倍（binance 1x / bybit 1000x）")
    px = 6.77e-5
    px1000 = px * 1000
    c_l = BookClient("binance", px * 0.999, px * 1.001, qty_step=1, price_tick=0.0)
    c_s = BookClient("bybit", px1000 * 0.999, px1000 * 1.001, qty_step=1, price_tick=0.0)
    ex = _mk_exec({"binance": c_l, "bybit": c_s})
    rep = ex.execute("T", "binance", "bybit", 250.0,
                     symbol_map={"binance": "TUSDT", "bybit": "TUSDT"},
                     price_map={"binance": px, "bybit": px1000},
                     mult_map={"binance": 1.0, "bybit": 1000.0})
    ql = c_l.position_qty("TUSDT")
    qs = c_s.position_qty("TUSDT")
    usd_l = rep.qty_long * rep.avg_price_long
    usd_s = rep.qty_short * rep.avg_price_short
    expect(results, "全部成交且两腿币本位数量完全相同（按公共步长 1000 币对齐）",
           rep.state == HEDGED and rep.ok and rep.filled_batches == 5
           and abs(ql + qs * 1000.0) < 1e-6 and abs(usd_l - usd_s) < 2.0
           and ql > 1e5 and abs(qs) < 1e4,
           f"state={rep.state} ql={ql:g} qs={qs:g} usd={usd_l:.2f}/{usd_s:.2f}")
    expect(results, "目标数量按两腿公共步长 1000 币取整、每腿名义额 ≈ $250",
           abs(rep.filled_notional_usd - 250.0) < 0.5
           and abs(rep.filled_notional_long_usd - 250.0) < 2.0
           and abs(rep.filled_notional_short_usd - 250.0) < 2.0
           and rep.qty_long == ql and rep.qty_short == abs(qs)
           and abs(qs - round(qs)) < 1e-9,
           f"base={rep.filled_qty_base:g} notional={rep.filled_notional_usd:.2f} 张数={rep.qty_long:g}/{rep.qty_short:g}")
    expect(results, "合并价差（按每币价格换算，吃买一/卖一后）在合理区间",
           rep.avg_spread_pct is not None and rep.avg_spread_pct >= rep.floor_spread_pct - 1e-9
           and abs(rep.avg_spread_pct - (-0.04)) < 0.02,
           f"avg_spread={rep.avg_spread_pct} floor={rep.floor_spread_pct}")


# ====================================================================== 3
def scenario_tighten(results: list[bool]) -> None:
    print("\n场景 3：开仓后盘口收窄 → 下一批限价让价自动收紧（按累计均价重算）")
    c_l = BookClient("binance", 0.999, 1.000, fill_at_limit=True)
    c_s = BookClient("bybit", 1.010, 1.011, fill_at_limit=True)

    def after_first() -> None:
        c_l.set_book(0.9996, 1.0006)
        c_s.set_book(1.0098, 1.0104)

    gate = FillGate(2, after_first)
    c_l.on_fill = gate.arrive
    c_s.on_fill = gate.arrive
    ex = _mk_exec({"binance": c_l, "bybit": c_s}, batches=5, slip_tol_pct=0.1, batch_tol_bps=10.0)
    rep = ex.execute("A", "binance", "bybit", 250.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 0.9995, "bybit": 1.0105})
    b1, b2 = rep.batches[0], rep.batches[1]
    tol1 = b1.long_limit / 1.000 - 1.0
    tol2 = b2.long_limit / 1.0006 - 1.0
    expect(results, "第 1 批：盘口 1.0%，让价受下限约束选中 2.5bps 档（而非 5bps 档）",
           abs(tol1 - 0.00025) < 1e-9 and b1.state == B_FILLED,
           f"tol1={tol1:.6f} limit=({b1.long_limit:g},{b1.short_limit:g})")
    expect(results, "盘口收窄到 0.919% 后，第 2 批让价收紧到 ≈0.97bps",
           b2.state == B_FILLED and 0 < tol2 < tol1 * 0.6,
           f"tol2={tol2:.6f} tol1={tol1:.6f} limit2=({b2.long_limit:g},{b2.short_limit:g})")
    expect(results, "全部成交且合并均价价差仍 ≥ 下限 0.9%",
           rep.state == HEDGED and rep.filled_batches == 5
           and rep.avg_spread_pct is not None and rep.avg_spread_pct >= rep.floor_spread_pct - 1e-9,
           f"state={rep.state} avg={rep.avg_spread_pct} floor={rep.floor_spread_pct}")


# ====================================================================== 4
def scenario_adverse_stop(results: list[bool]) -> None:
    print("\n场景 4：盘口价差跌破下限 → 停止加仓，保留已建部分仓位")
    c_l = BookClient("binance", 0.999, 1.000, fill_at_limit=True)
    c_s = BookClient("bybit", 1.010, 1.011, fill_at_limit=True)

    def after_first() -> None:
        c_l.set_book(1.000, 1.001)
        c_s.set_book(1.008, 1.009)

    gate = FillGate(2, after_first)
    c_l.on_fill = gate.arrive
    c_s.on_fill = gate.arrive
    ex = _mk_exec({"binance": c_l, "bybit": c_s}, batches=5, slip_tol_pct=0.1, batch_tol_bps=10.0)
    rep = ex.execute("A", "binance", "bybit", 250.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 0.9995, "bybit": 1.0105})
    b1, b2 = rep.batches[0], rep.batches[1]
    expect(results, "只成交第 1 批，第 2 批起因参考价差低于下限而停止",
           rep.state == HEDGED and rep.filled_batches == 1 and b1.state == B_FILLED
           and b2.state == B_NO_FILL and b2.long_result is None and "低于下限" in b2.detail,
           f"state={rep.state} filled={rep.filled_batches} b2={b2.state} {b2.detail}")
    exp_base = 50.0 / 1.005
    expect(results, "保留部分仓位：约 1/5 目标、两腿币本位完全相同、无裸仓",
           rep.protected and abs(rep.qty_long - exp_base) < 1e-6
           and abs(rep.qty_short - exp_base) < 1e-6
           and abs(c_l.position_qty("AUSDT") - exp_base) < 1e-6
           and abs(c_s.position_qty("AUSDT") + exp_base) < 1e-6
           and abs(rep.filled_notional_usd - 50.0) < 0.2
           and abs(rep.filled_qty_base_long - rep.filled_qty_base_short) < 1e-9
           and rep.avg_spread_pct is not None and rep.avg_spread_pct >= rep.floor_spread_pct - 1e-9
           and "部分成交" in rep.detail,
           f"qty={rep.qty_long:g}/{rep.qty_short:g} pos={c_l.position_qty('AUSDT'):g}/{c_s.position_qty('AUSDT'):g} "
           f"usd={rep.filled_notional_long_usd:.2f}/{rep.filled_notional_short_usd:.2f} avg={rep.avg_spread_pct}")


# ====================================================================== 5
def scenario_one_leg_rejected(results: list[bool]) -> None:
    print("\n场景 5：空头腿首单被拒（单腿成交）→ 多头立刻回撤 → RECOVERED")
    c_l = BookClient("binance", 0.999, 1.000)
    c_s = BookClient("bybit", 1.010, 1.011)
    c_s.reject("SELL", times=1)
    ex = _mk_exec({"binance": c_l, "bybit": c_s})
    rep = ex.execute("A", "binance", "bybit", 250.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 0.9995, "bybit": 1.0105})
    b1 = rep.batches[0]
    expect(results, "两腿合计成交 0，状态 RECOVERED（不是 HEDGED）",
           rep.state == RECOVERED and not rep.ok and rep.protected
           and rep.filled_qty_base == 0 and rep.qty_long == 0 and rep.qty_short == 0,
           f"state={rep.state} filled={rep.filled_qty_base} detail={rep.detail}")
    expect(results, "单腿回撤单已发出（reduce-only 市价），客户端全部归零、无裸仓",
           b1.state == B_RECOVERED and len(b1.unwind) == 1 and b1.unwind[0].ok
           and b1.unwind[0].reduce_only and _flat({"binance": c_l, "bybit": c_s}),
           f"b1={b1.state} unwind={[(u.ok, u.side, u.filled_qty) for u in b1.unwind]} pos={c_l.position_qty('AUSDT'):g}/{c_s.position_qty('AUSDT'):g}")
    expect(results, "后续批次不再发单", len(rep.batches) == 5
           and all(b.state == B_NO_FILL and b.long_result is None for b in rep.batches[1:]),
           str([b.state for b in rep.batches]))


# ====================================================================== 6
def scenario_mismatch(results: list[bool]) -> None:
    print("\n场景 6：两腿成交不齐（空头只成一半）→ 多头多余部分立刻回撤，保留对冲部分")
    c_l = BookClient("binance", 0.999, 1.000)
    c_s = HalfClient("bybit", 1.0105, ratio=0.5)
    ex = _mk_exec({"binance": c_l, "bybit": c_s})
    rep = ex.execute("A", "binance", "bybit", 250.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 0.9995, "bybit": 1.0105})
    expect(results, "每批回撤多头多余部分后仍是对冲仓 → HEDGED 5/5 批",
           rep.state == HEDGED and rep.ok and rep.filled_batches == 5
           and all(b.state == B_PARTIAL and len(b.unwind) == 1 for b in rep.batches),
           f"state={rep.state} batches={[(b.state, len(b.unwind)) for b in rep.batches]}")
    expect(results, "最终两腿币本位完全相同且只保留匹配部分（≈目标一半，名义额按价差略差）",
           abs(rep.filled_qty_base_long - rep.filled_qty_base_short) < 1e-9
           and abs(rep.qty_long - rep.qty_short) < 1e-9
           and abs(rep.filled_notional_usd - 125.0) < 2.0
           and abs(rep.filled_notional_long_usd - rep.filled_notional_short_usd) < 2.0
           and abs(rep.qty_long - rep.filled_qty_base_long) < 1e-6
           and abs(rep.qty_short - rep.filled_qty_base_short) < 1e-6
           and abs(rep.filled_qty_base - (rep.filled_qty_base_long + rep.filled_qty_base_short) / 2.0) < 1e-6
           and rep.qty_long > 0 and rep.qty_short > 0,
           f"qty={rep.qty_long:g}/{rep.qty_short:g} usd={rep.filled_notional_long_usd:.2f}/"
           f"{rep.filled_notional_short_usd:.2f} pos={c_l.position_qty('AUSDT'):g}/{c_s.position_qty('AUSDT'):g}")


# ====================================================================== 7
def scenario_no_fill(results: list[bool]) -> None:
    print("\n场景 7：两腿限价都挂不进 → 重试后 NO_FILL")
    c_l = BookClient("binance", 0.999, 1.000)
    c_s = BookClient("bybit", 1.010, 1.011)
    c_l.fail_limit = True
    c_s.fail_limit = True
    ex = _mk_exec({"binance": c_l, "bybit": c_s}, retries=1)
    rep = ex.execute("A", "binance", "bybit", 250.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 0.9995, "bybit": 1.0105})
    expect(results, "所有批次重试后仍未成交 → NO_FILL，无仓位",
           rep.state == NO_FILL and rep.protected and not rep.ok and rep.filled_batches == 0
           and _flat({"binance": c_l, "bybit": c_s}) and c_l.position_qty("AUSDT") == 0,
           f"state={rep.state} detail={rep.detail}")
    expect(results, "首批重试 1 次（共 2 次限价/腿）后停止后续批次",
           all(b.state == B_NO_FILL for b in rep.batches)
           and "第 2 次" in rep.batches[0].detail
           and all(b.long_result is None for b in rep.batches[1:])
           and len(c_l.calls) == 2 and len(c_s.calls) == 2,
           f"calls={len(c_l.calls)}/{len(c_s.calls)} b0={rep.batches[0].detail}")


# ====================================================================== 7b
def scenario_retry_latest_book(results: list[bool]) -> None:
    print("\n场景 7b：两腿未成交（IOC 自动撤销）→ 等待 → 按最新盘口重算限价重挂")
    # 首次挂单必不成交；随后盘口上移，重试必须使用最新盘口价格而不是旧价
    c_l = RetryBookClient("binance", 0.999, 1.000, 1.002, 1.003, price_tick=0.001)
    c_s = RetryBookClient("bybit", 1.010, 1.011, 1.013, 1.014, price_tick=0.001)
    logs: list[str] = []
    ex = _mk_exec({"binance": c_l, "bybit": c_s}, retries=1, no_fill_wait_s=0.25,
                  logger=lambda *a: logs.append(" ".join(str(x) for x in a)))
    with patch("executor.scale_in.time.sleep") as fake_sleep:
        rep = ex.execute("A", "binance", "bybit", 250.0,
                         symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                         price_map={"binance": 0.9995, "bybit": 1.0105})
    b1 = rep.batches[0]
    expect(results, "首次未成交：两腿各发 1 次 IOC 限价单且无成交（IOC 自动撤销，无遗留挂单）",
           c_l.first_price is not None and c_s.first_price is not None
           and abs(c_l.first_price - 1.001) < 1e-9 and abs(c_s.first_price - 1.009) < 1e-9
           and len(c_l.calls) == 6 and len(c_s.calls) == 6
           and not c_l.calls[0].ok and not c_s.calls[0].ok
           and c_l.calls[0].filled_qty == 0 and c_s.calls[0].filled_qty == 0
           and c_l.calls[0].error == "PAPER_LIMIT_NO_FILL" and c_s.calls[0].error == "PAPER_LIMIT_NO_FILL",
           f"first={c_l.first_price}/{c_s.first_price} calls={len(c_l.calls)}/{len(c_s.calls)}")
    waits = [c[0][0] for c in fake_sleep.call_args_list if len(c[0]) and c[0][0] == 0.25]
    expect(results, "未成交后先等待再重试（等待 0.25s 且日志明确 IOC 自动撤销/重挂）",
           len(waits) == 1
           and any("IOC 未成交单已自动撤销，无遗留挂单" in x and "按最新盘口重新挂单" in x for x in logs),
           f"waits={waits} logs={logs[:4]}")
    expect(results, "重试按等待后的最新盘口重算限价：批1 限价与成交价均使用新价格",
           b1.state == B_FILLED and abs(b1.long_limit - 1.004) < 1e-9
           and abs(b1.short_limit - 1.012) < 1e-9
           and b1.long_result is not None and b1.short_result is not None
           and b1.long_result.ok and b1.short_result.ok
           and abs(b1.avg_price_long - 1.0027) < 1e-5
           and abs(b1.avg_price_short - 1.0133) < 1e-5,
           f"b1={b1.state} limits=({b1.long_limit},{b1.short_limit}) "
           f"avg=({b1.avg_price_long},{b1.avg_price_short})")
    expect(results, "重挂后全部成交 → HEDGED，两腿币本位对齐且价差仍 ≥ 下限",
           rep.state == HEDGED and rep.ok and rep.filled_batches == 5
           and abs(rep.filled_qty_base_long - rep.filled_qty_base_short) < 1e-9
           and rep.avg_spread_pct is not None and rep.avg_spread_pct >= rep.floor_spread_pct - 1e-9,
           f"state={rep.state} filled={rep.filled_batches} avg={rep.avg_spread_pct} floor={rep.floor_spread_pct}")

    # 未成交后盘口价差跌破下限 → 不追价，不再发第二次单
    a_l = RetryBookClient("binance", 0.999, 1.000, 1.000, 1.001, price_tick=0.001)
    a_s = RetryBookClient("bybit", 1.010, 1.011, 1.002, 1.003, price_tick=0.001)
    ex2 = _mk_exec({"binance": a_l, "bybit": a_s}, retries=1, no_fill_wait_s=0.25)
    with patch("executor.scale_in.time.sleep") as fake_sleep2:
        rep2 = ex2.execute("A", "binance", "bybit", 250.0,
                           symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                           price_map={"binance": 0.9995, "bybit": 1.0105})
    expect(results, "未成交后价差跌破下限：不追价、只发过首批 1 次单，最终 NO_FILL 且无仓位",
           rep2.state == NO_FILL and rep2.filled_batches == 0
           and _flat({"binance": a_l, "bybit": a_s})
           and len(a_l.calls) == 1 and len(a_s.calls) == 1
           and rep2.batches[0].state == B_NO_FILL
           and "不追价" in rep2.batches[0].detail
           and len([c for c in fake_sleep2.call_args_list if len(c[0]) and c[0][0] == 0.25]) == 1
           and all(b.long_result is None for b in rep2.batches[1:])
           and "IOC 未成交单均已自动撤销" in rep2.detail
           and "后续批次未执行" in rep2.detail,
           f"state={rep2.state} calls={len(a_l.calls)}/{len(a_s.calls)} waits={[c[0][0] for c in fake_sleep2.call_args_list if len(c[0]) and c[0][0] == 0.25]} "
           f"b0={rep2.batches[0].detail} detail={rep2.detail}")


# ====================================================================== 8
def scenario_rejected(results: list[bool]) -> None:
    print("\n场景 8：参数/规格不合法被拒；低于最小名义额不发单")
    c_l = BookClient("binance", 0.999, 1.000)
    c_s = BookClient("bybit", 1.010, 1.011)
    ex = _mk_exec({"binance": c_l, "bybit": c_s})
    r_same = ex.execute("A", "binance", "binance", 250.0, price_map={"binance": 1.0})
    r_miss = ex.execute("A", "binance", "okx", 250.0,
                        price_map={"binance": 1.0, "okx": 1.0})
    r_zero = ex.execute("A", "binance", "bybit", 0.0, price_map={"binance": 1.0, "bybit": 1.0})
    r_nopx = ex.execute("A", "binance", "bybit", 250.0)
    expect(results, "同所/缺客户端/规模为 0/缺参考价 → REJECTED 且不发单",
           all(r.state == REJECTED and not r.ok for r in (r_same, r_miss, r_zero, r_nopx))
           and len(c_l.calls) == 0 and len(c_s.calls) == 0,
           f"{[r.detail for r in (r_same, r_miss, r_zero, r_nopx)]}")

    c_l2 = BookClient("binance", 0.999, 1.000, min_notional=10_000.0)
    c_s2 = BookClient("bybit", 1.010, 1.011)
    ex2 = _mk_exec({"binance": c_l2, "bybit": c_s2})
    r_small = ex2.execute("A", "binance", "bybit", 250.0,
                          symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                          price_map={"binance": 0.9995, "bybit": 1.0105})
    expect(results, "单批低于最小名义额 → 不发出任何订单，最终 NO_FILL",
           r_small.state == NO_FILL and r_small.filled_qty_base == 0
           and len(c_l2.calls) == 0 and len(c_s2.calls) == 0
           and r_small.batches[0].state == B_NO_FILL and "最小下单量" in r_small.batches[0].detail,
           f"state={r_small.state} calls={len(c_l2.calls)}/{len(c_s2.calls)} detail={r_small.batches[0].detail}")

    # 单批数量低于最小下单量（min_qty=1000 > 单批 50）→ 不发单
    c_l3 = BookClient("binance", 0.999, 1.000, min_qty=1000.0)
    c_s3 = BookClient("bybit", 1.010, 1.011)
    ex3 = _mk_exec({"binance": c_l3, "bybit": c_s3})
    r_tiny = ex3.execute("A", "binance", "bybit", 250.0,
                         symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                         price_map={"binance": 0.9995, "bybit": 1.0105})
    expect(results, "最小下单量 1000 > 单批 50 → 不满足最小下单量，不发单",
           r_tiny.state == NO_FILL and r_tiny.filled_batches == 0 and len(c_l3.calls) == 0,
           f"state={r_tiny.state} detail={r_tiny.batches[0].detail}")



def scenario_execution_book(results: list[bool]) -> None:
    print("\n场景 9：执行限价优先按执行侧（demo/testnet）盘口计算，不用主网行情盘口")
    class ExecBookClient(BookClient):
        def __init__(self, name, bid, ask, exec_bid, exec_ask, symbol, **kw):
            super().__init__(name, bid, ask, **kw)
            self.exec_bid, self.exec_ask = float(exec_bid), float(exec_ask)
            self.set_price((self.exec_bid + self.exec_ask) / 2.0, symbol)

        def execution_best_bid_ask(self, symbol):
            return self.exec_bid, self.exec_ask

    # 主网行情盘口价差约 0.9%，demo/testnet 执行盘口价差约 2.9%：限价必须按 demo 盘口
    c_l = ExecBookClient("binance", 1.000, 1.001, 0.990, 0.991, "AUSDT", price_tick=0.0001)
    c_s = ExecBookClient("bybit", 1.010, 1.011, 1.020, 1.021, "AUSDT", price_tick=0.0001)
    ex = _mk_exec({"binance": c_l, "bybit": c_s}, batches=1, no_fill_wait_s=0.0)
    rep = ex.execute("A", "binance", "bybit", 100.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 1.0005, "bybit": 1.0105})
    b0 = rep.batches[0] if rep.batches else None
    expect(results, "执行盘口与主网盘口不同时：初始价差/首批限价/成交均使用执行侧盘口",
           rep.state == HEDGED and rep.ok and b0 is not None
           and abs(b0.long_limit - 0.9919) < 1e-9 and abs(b0.short_limit - 1.019) < 1e-9
           and abs(rep.init_spread_pct - ((1.020 - 0.991) / 0.991 * 100.0)) < 1e-6,
           f"state={rep.state} init={rep.init_spread_pct} "
           f"limits={(b0.long_limit, b0.short_limit) if b0 else None}")

    class LegacyClient:
        def best_bid_ask(self, symbol):
            return 2.0, 2.1

    ex2 = _mk_exec({"binance": c_l, "bybit": c_s}, batches=1)
    top_legacy = ex2._top(LegacyClient(), "X", 1.0)
    expect(results, "无 execution_best_bid_ask 的客户端回退 best_bid_ask",
           top_legacy == (2.0, 2.1), str(top_legacy))


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_full_fill, scenario_multiplier, scenario_tighten, scenario_adverse_stop,
               scenario_one_leg_rejected, scenario_mismatch, scenario_no_fill,
               scenario_retry_latest_book, scenario_rejected, scenario_execution_book):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
