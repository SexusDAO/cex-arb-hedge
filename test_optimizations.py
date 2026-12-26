"""本轮小资金优化自检：启动强对账、开仓前实时复验/深度、单号幂等/结果不明、单向告警、收益腿 TTF 保护。

全离线：仅纸面客户端 / 本地假客户端与假时钟，不联网、不下真单。
"""
from __future__ import annotations

import io
import json
import sys
import tempfile
import time
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from pathlib import Path

import requests

import engine as engine_mod
from config import settings
from config.console import ensure_utf8_stdout
from core.alerts import AlertManager
from core.cashflow import record_settlement, schedule_income_sync
from core.ledger import LEDGER_FILE, AuditLedger
from core.maintenance import (HedgeCheck, profit_leg_ttf_guard, reconcile_positions_runtime,
                              reconcile_state_on_startup)
from core.policy import (RotationPolicy, funding_both_legs_settled,
                         scheduled_funding_income_usd)
from core.state import Position, StateStore
from engine import depth_vwap_impact_bps
from executor.clients.base import (BUY, SELL, LiveClientUnavailable, OrderResult, OrderState,
                                   is_uncertain_error, make_client_order_id,
                                   normalize_exchange_ts, resolve_uncertain_order_result)
from executor.clients.binance import BinanceClient
from executor.clients.bitget import BitgetClient
from executor.clients.bybit import BybitClient
from executor.clients.gate import GateClient
from executor.clients.okx import OkxClient
from executor.clients.paper import PaperClient
from executor.atomic_order import (AtomicHedgeExecutor, CLOSE_NAKED, CLOSED, CloseReport,
                                   PARTIAL_UNCERTAIN)
from executor.scale_in import (B_UNCERTAIN, HEDGED, NAKED, UNCERTAIN, ScaleInReport,
                               ScaledHedgeExecutor)
from test_engine import (BASE_T, Clock, _sym, build_engine, expect, is_flat, make_opp,
                         make_price_opp, make_quote)

# 让开仓前复验/深度/轮换测试不受本机 .env 差异影响
ENTRY_DEFAULTS = dict(
    CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=0.0, MARGIN_BUFFER_PCT=0.0,
    ENTRY_REQUIRE_BOOK=True, ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT=1.0,
    ENTRY_DEPTH_CHECK=True, ENTRY_DEPTH_LIMIT=20, ENTRY_MAX_DEPTH_IMPACT_BPS=50.0,
    ENTRY_BLACKLIST_COINS=[], ENTRY_BLACKLIST_SYMBOLS=[], MAX_LEG_SPREAD_PCT=2.0,
    PROFIT_LEG_TTF_GUARD_S=0.0, RECONCILE_TOL_PCT=0.01,
    MAX_BOOK_AGE_MS=2000.0, MAX_CROSS_EXCHANGE_SKEW_MS=1000.0,
)


@contextmanager
def settings_override(**kw):
    old = {k: getattr(settings, k) for k in kw}
    try:
        for k, v in kw.items():
            setattr(settings, k, v)
        yield
    finally:
        for k, v in old.items():
            setattr(settings, k, v)


def make_position(coin: str = "A", long_exchange: str = "binance", short_exchange: str = "bybit",
                  qty_long: float = 100.0, qty_short: float | None = None,
                  long_symbol: str | None = None, short_symbol: str | None = None,
                  **kw) -> Position:
    qn = float(qty_long)
    qs = qn if qty_short is None else float(qty_short)
    base = dict(
        id=f"pos-{coin}-1", coin=coin,
        long_exchange=long_exchange, long_symbol=long_symbol or _sym(long_exchange, coin),
        short_exchange=short_exchange, short_symbol=short_symbol or _sym(short_exchange, coin),
        qty=qn, notional_usd=qn, entry_ts=BASE_T,
        entry_price_long=1.0, entry_price_short=1.0,
        entry_gap_8h_pct=-1.0, entry_apr_pct=400.0,
        qty_long=qn, qty_short=qs, qty_long_base=qn, qty_short_base=qs,
        qty_mult_long=1.0, qty_mult_short=1.0,
        last_gap_8h_pct=1.0, last_apr_pct=400.0,
        last_long_rate_8h_pct=-1.0, last_short_rate_8h_pct=0.0,
        funding_interval_long_h=8.0, funding_interval_short_h=8.0,
    )
    base.update(kw)
    return Position(**base)


class FakeAlerts:
    def __init__(self) -> None:
        self.items: list[tuple[str, str, str]] = []
        self.enabled = True

    def notify(self, text: str, *, key: str = "", level: str = "WARN", force: bool = False) -> bool:
        self.items.append((key, level, text))
        return True

    def describe(self) -> str:
        return "fake"

    def close(self, timeout: float = 2.0) -> None:
        pass


class FakeLive:
    live = True
    live_tested = True

    def __init__(self, name: str, positions=None, error: Exception | None = None) -> None:
        self.name = name
        self.positions = positions
        self.error = error
        self.calls = 0

    def open_positions(self):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return self.positions


# ====================================================================== 1 深度 VWAP
def scenario_depth_helper(results: list[bool]) -> None:
    print("\n优化 1：盘口深度 / VWAP 冲击计算")
    ok, impact, filled, vwap = depth_vwap_impact_bps(([], [(1.0, 10.0)]), BUY, 5.0)
    expect(results, "BUY 吃首档：深度足、冲击 0、VWAP=首档价",
           ok and abs(impact) < 1e-9 and abs(filled - 5.0) < 1e-9 and abs(vwap - 1.0) < 1e-9,
           f"{ok} impact={impact} filled={filled} vwap={vwap}")

    ok, impact, filled, vwap = depth_vwap_impact_bps(([], [(1.0, 10.0)]), BUY, 20.0)
    expect(results, "BUY 深度不足：返回 enough=False + inf 冲击",
           (not ok) and impact == float("inf") and abs(filled - 10.0) < 1e-9,
           f"{ok} impact={impact} filled={filled}")

    ok, impact, filled, vwap = depth_vwap_impact_bps(
        ([(1.0, 100.0), (0.98, 100.0)], [(1.01, 100.0)]), SELL, 150.0)
    exp_vwap = (100.0 * 1.0 + 50.0 * 0.98) / 150.0
    exp_impact = (1.0 - exp_vwap) * 10000.0
    expect(results, "SELL 吃多档：VWAP 按档位加权，冲击 bps 正确",
           ok and abs(vwap - exp_vwap) < 1e-9 and abs(impact - exp_impact) < 1e-6 and abs(filled - 150.0) < 1e-9,
           f"vwap={vwap:.6f} impact={impact:.4f}bps")

    bad = [
        depth_vwap_impact_bps(([], []), BUY, 1.0),
        depth_vwap_impact_bps(([(1.0, 10.0)], [(1.0, 10.0)]), BUY, 0.0),
        depth_vwap_impact_bps(([(0.0, 10.0)], [(0.0, 10.0)]), SELL, 1.0),
    ]
    expect(results, "空盘口/非法目标/无效价：返回 enough=False",
           all(not x[0] and x[1] == float("inf") for x in bad))


# ====================================================================== 2 开仓前复验
def scenario_preflight(results: list[bool]) -> None:
    print("\n优化 2：开仓前实时盘口复验 / 漂移 / 保本下限 / 深度 VWAP / 黑名单")
    with settings_override(**ENTRY_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        notional = settings.per_leg_notional_usd()

        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        why = eng._preflight(cand, notional)
        expect(results, "正常盘口/深度/余额：预检通过", why == "", why)

        # ---- 实时盘口缺失：默认 fail-closed；关闭开关后跳过 ----
        orig_ba = clients["binance"].best_bid_ask
        clients["binance"].best_bid_ask = lambda symbol: None
        why = eng._preflight(cand, notional)
        expect(results, "实时盘口不可用：fail-closed 拒绝开仓",
               "实时盘口不可用" in why and "fail-closed" in why, why)
        with settings_override(ENTRY_REQUIRE_BOOK=False):
            why = eng._preflight(cand, notional)
        expect(results, "ENTRY_REQUIRE_BOOK=false：缺失盘口时跳过实时复验并放行",
               why == "", why)
        clients["binance"].best_bid_ask = orig_ba

        # ---- 实时价差相对信号价差漂移 ----
        orig_bin_ba = clients["binance"].best_bid_ask
        orig_by_ba = clients["bybit"].best_bid_ask
        clients["binance"].best_bid_ask = lambda symbol: (1.000, 1.006)
        clients["bybit"].best_bid_ask = lambda symbol: (0.990, 0.996)
        why = eng._preflight(cand, notional)
        expect(results, "实时价差漂移超上限：拒绝开仓（信号过期/盘口变化）",
               "漂移" in why and "上限" in why and "拒绝开仓" in why, why)
        clients["binance"].best_bid_ask = orig_bin_ba
        clients["bybit"].best_bid_ask = orig_by_ba

        # ---- 实时净期望：资费仓基差不计入成本、无价差保本下限，仅要求净期望 > 0 ----
        weak = make_opp("W", "binance", -0.05, "bybit", 0.0, price=1.0, price_gap=0.1)
        why = eng._preflight(weak, notional)
        expect(results, "资费仓实时净期望≤0（24h 资费不够覆盖往返交易成本）：拒绝开仓",
               "实时净期望" in why and "基差按中性不计入" in why and "拒绝开仓" in why
               and "保本下限" not in why, why)

        # ---- 价差模式：多头入场价差必须 > 0 ----
        price_cand = make_price_opp("P", "binance", -1.0, "bybit", 2.0, price_gap=0.8, long_price=1.0)
        clients["binance"].set_price(1.0, symbol=price_cand.long.symbol)
        clients["bybit"].set_price(0.999, symbol=price_cand.short.symbol)
        why = eng._preflight(price_cand, notional)
        expect(results, "价差模式实时多头入场价差≤0：拒绝开仓",
               "价差模式要求实时多头入场价差 > 0" in why, why)

        # ---- 盘口深度：不足 / VWAP 冲击 / 查询异常 / 开关关闭 ----
        tiny = 1e-6
        clients["binance"].order_book = lambda symbol, limit=20: ([(1.0, tiny)], [(1.0, tiny)])
        why = eng._preflight(cand, notional)
        expect(results, "盘口深度不足（前 N 档吃不下整笔目标）：拒绝开仓",
               "盘口深度不足" in why and "拒绝开仓" in why, why)

        def _impact_book(symbol, limit=20):
            return ([(0.999, notional * 2.0)],
                    [(1.0, notional * 0.4), (1.02, notional * 0.8)])

        clients["binance"].order_book = _impact_book
        why = eng._preflight(cand, notional)
        expect(results, "盘口 VWAP 冲击超上限：拒绝开仓",
               "VWAP 冲击" in why and "120.00bps" in why and "上限" in why, why)

        def _raise_book(symbol, limit=20):
            raise RuntimeError("book timeout")

        clients["binance"].order_book = _raise_book
        why = eng._preflight(cand, notional)
        expect(results, "盘口深度查询异常：fail-closed 拒绝开仓",
               "盘口深度查询异常" in why and "fail-closed" in why, why)

        clients["binance"].order_book = lambda symbol, limit=20: None
        why = eng._preflight(cand, notional)
        expect(results, "盘口深度不可用：fail-closed 拒绝开仓",
               "盘口深度不可用" in why and "fail-closed" in why, why)
        with settings_override(ENTRY_DEPTH_CHECK=False):
            why = eng._preflight(cand, notional)
        expect(results, "ENTRY_DEPTH_CHECK=false：跳过深度检查放行", why == "", why)

        # 恢复纸面深度
        clients["binance"].order_book = lambda symbol, limit=20: (
            [(1.0 * (1.0 - i * 0.0005), 1e12) for i in range(max(1, int(limit)))],
            [(1.0 * (1.0 + i * 0.0005), 1e12) for i in range(max(1, int(limit)))],
        )

        # ---- 黑名单：预检 + 候选过滤 ----
        with settings_override(ENTRY_BLACKLIST_COINS=["a"]):
            why = eng._preflight(cand, notional)
            eligible = eng.policy.eligible_candidates([cand], [], store, clock.now())
        expect(results, "币种黑名单：预检拒绝且候选列表过滤",
               "黑名单" in why and eligible == [], f"{why} eligible={len(eligible)}")
        with settings_override(ENTRY_BLACKLIST_SYMBOLS=["ausdt"]):
            why = eng._preflight(cand, notional)
            eligible = eng.policy.eligible_candidates([cand], [], store, clock.now())
        expect(results, "合约黑名单：预检拒绝且候选列表过滤",
               "黑名单" in why and eligible == [], f"{why} eligible={len(eligible)}")
        eligible = eng.policy.eligible_candidates([cand], [], store, clock.now())
        expect(results, "未命中黑名单：候选正常保留", len(eligible) == 1 and eligible[0].coin == "A")


# ====================================================================== 3 分批执行器
class _UncertainClient(PaperClient):
    def __init__(self, name: str, *, raise_timeout: bool = False) -> None:
        super().__init__(name, price=1.0, latency_ms=0.1, slippage_bps=0.0)
        self.raise_timeout = raise_timeout
        self.limit_cids: list[str] = []

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        cid = client_order_id or make_client_order_id("unc")
        self.limit_cids.append(cid)
        if self.raise_timeout:
            raise TimeoutError("simulated order timeout")
        return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           error="order timeout", client_order_id=cid, uncertain=True, ts=time.time())


def scenario_scale_in_floor_uncertain(results: list[bool]) -> None:
    print("\n优化 3：分批执行器绝对保本下限 + 下单结果不明（禁止重试/回撤）")
    c_l = PaperClient("binance", price=1.0, latency_ms=0.1, slippage_bps=0.0)
    c_s = PaperClient("bybit", price=1.0, latency_ms=0.1, slippage_bps=0.0)
    ex = ScaledHedgeExecutor({"binance": c_l, "bybit": c_s}, batches=2, slip_tol_pct=0.3,
                             batch_tol_bps=10.0, retries=0, pause_s=0.0, hard_limit=0.5,
                             logger=lambda *_: None)
    rep = ex.execute("A", "binance", "bybit", 100.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 1.0, "bybit": 1.0}, min_spread_pct=0.1)
    expect(results, "初始价差未高于绝对保本下限：REJECTED 且不发任何单",
           rep.state == "REJECTED" and rep.floor_spread_pct == 0.1
           and "绝对保本下限" in rep.detail and len(c_l.calls) == 0 and len(c_s.calls) == 0,
           f"{rep.state} floor={rep.floor_spread_pct} detail={rep.detail}")

    rep2 = ex.execute("A", "binance", "bybit", 100.0,
                      symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                      price_map={"binance": 1.0, "bybit": 1.0}, min_spread_pct=-0.05)
    expect(results, "绝对下限低于初始价差：floor=max(初始-容忍, 下限) 并正常分批成交",
           rep2.state == HEDGED and abs((rep2.floor_spread_pct or 0.0) - (-0.05)) < 1e-9
           and len(rep2.batches) == 2 and len(c_l.calls) == 2 and len(c_s.calls) == 2,
           f"{rep2.state} floor={rep2.floor_spread_pct} batches={len(rep2.batches)}")

    # ---- 结果不明：一腿返回 uncertain，一腿抛超时 → UNCERTAIN，只发 1 批，不重试不回撤 ----
    u_l = _UncertainClient("binance")
    u_s = _UncertainClient("bybit", raise_timeout=True)
    ex_u = ScaledHedgeExecutor({"binance": u_l, "bybit": u_s}, batches=3, slip_tol_pct=0.3,
                               batch_tol_bps=10.0, retries=2, pause_s=0.0, hard_limit=0.5,
                               logger=lambda *_: None)
    rep3 = ex_u.execute("A", "binance", "bybit", 100.0,
                        symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                        price_map={"binance": 1.0, "bybit": 1.0})
    expect(results, "下单结果不明：标记 UNCERTAIN/protected，禁止自动重试/回撤并提示人工核对",
           rep3.state == UNCERTAIN and rep3.protected
           and "禁止自动重试/回撤" in rep3.detail and "需人工核对" in rep3.detail,
           f"{rep3.state} protected={rep3.protected} detail={rep3.detail}")
    expect(results, "结果不明只执行首批、不重试不回撤、保留幂等单号",
           len(rep3.batches) == 1 and rep3.batches[0].state == B_UNCERTAIN
           and len(u_l.limit_cids) == 1 and len(u_s.limit_cids) == 1
           and u_l.limit_cids[0] and u_s.limit_cids[0]
           and len(u_l.calls) == 0 and len(u_s.calls) == 0,
           f"batches={len(rep3.batches)} cids={u_l.limit_cids}/{u_s.limit_cids} "
           f"unwind_calls={len(u_l.calls)}/{len(u_s.calls)}")


# ====================================================================== 4 引擎停机告警
def scenario_engine_open_alerts(results: list[bool]) -> None:
    print("\n优化 4：引擎开仓 UNCERTAIN / NAKED 停机与 CRITICAL 告警")
    with settings_override(**ENTRY_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        for state_name, key_name, word in (
            (UNCERTAIN, "open-uncertain-A", "结果不明"),
            (NAKED, "open-naked-A", "裸仓"),
        ):
            eng, src, clients, store, logs = build_engine(tmp, clock)
            alerts = FakeAlerts()
            eng.alerts = alerts
            cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
            stub = ScaleInReport(state=state_name, symbol="A", long_exchange="binance",
                                 short_exchange="bybit", target_notional_usd=250.0,
                                 detail=f"stub {word}")
            eng.scaled.execute = lambda *a, **k: stub
            report = eng._open(cand, clock.now())
            match = [x for x in alerts.items if x[0] == key_name]
            expect(results, f"开仓 {state_name}：引擎停机 + 不新增持仓 + 告警 {key_name} CRITICAL",
                   report.state == state_name and store.halted
                   and word in store.halt_reason and len(store.positions) == 0
                   and len(match) == 1 and match[0][1] == "CRITICAL",
                   f"halted={store.halted} reason={store.halt_reason} alerts={alerts.items}")


# ====================================================================== 5 启动对账（直接）
def scenario_reconcile_direct(results: list[bool]) -> None:
    print("\n优化 5：启动强制对账（账本 vs 交易所实际持仓，只核对不自动改）")
    with settings_override(RECONCILE_TOL_PCT=0.01), tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        pos = make_position("A", "binance", "bybit", qty_long=100.0, qty_short=50.0)
        store.add_position(pos)

        b_ok = FakeLive("binance", {"AUSDT": 100.0})
        s_ok = FakeLive("bybit", {"AUSDT": -50.0})
        logs: list[str] = []
        res = reconcile_state_on_startup(store, {"binance": b_ok, "bybit": s_ok}, log_fn=logs.append)
        expect(results, "实际持仓与账本一致：通过并统计核对腿数",
               res.ok and not res.skipped and res.checked_legs == 2
               and res.checked_exchanges == ["binance", "bybit"] and not res.issues
               and "一致" in res.summary() and any("启动对账通过" in x for x in logs),
               res.summary())

        b_near = FakeLive("binance", {"AUSDT": 100.005})
        res_near = reconcile_state_on_startup(store, {"binance": b_near, "bybit": FakeLive("bybit", {"AUSDT": -50.0})})
        expect(results, "0.01% 容差内微小数量差：通过（不误杀正常取整/费率残差）",
               res_near.ok, res_near.summary())

        b_bad = FakeLive("binance", {"AUSDT": 100.5})
        res_bad = reconcile_state_on_startup(store, {"binance": b_bad, "bybit": FakeLive("bybit", {"AUSDT": -50.0})})
        expect(results, "数量不一致：失败并报告交易所/差额/容差",
               (not res_bad.ok) and any("持仓不一致" in x and "AUSDT" in x and "容差" in x
                                        for x in res_bad.issues),
               res_bad.summary())

        b_orphan = FakeLive("binance", {"AUSDT": 100.0})
        s_orphan = FakeLive("bybit", {"AUSDT": -50.0, "CUSDT": -5.0})
        res_or = reconcile_state_on_startup(store, {"binance": b_orphan, "bybit": s_orphan})
        expect(results, "交易所存在账本未记录的孤立持仓：失败并报告",
               (not res_or.ok) and any("孤立持仓" in x and "CUSDT" in x for x in res_or.issues),
               res_or.summary())

        b_miss = FakeLive("binance", {})
        res_miss = reconcile_state_on_startup(store, {"binance": b_miss, "bybit": FakeLive("bybit", {"AUSDT": -50.0})})
        expect(results, "账本有仓但交易所实际无持仓（强平/人工平）：失败并报告",
               (not res_miss.ok) and any("实际无持仓" in x and "AUSDT" in x for x in res_miss.issues),
               res_miss.summary())

        b_err = FakeLive("binance", error=RuntimeError("query timeout"))
        res_err = reconcile_state_on_startup(store, {"binance": b_err, "bybit": FakeLive("bybit", {"AUSDT": -50.0})})
        expect(results, "交易所持仓查询异常：fail-closed 失败",
               (not res_err.ok) and any("查询异常" in x and "binance" in x for x in res_err.issues),
               res_err.summary())

        res_uns = reconcile_state_on_startup(store, {"binance": FakeLive("binance", {"AUSDT": 100.0}),
                                                     "bybit": FakeLive("bybit", None)})
        expect(results, "客户端不支持全量持仓查询（返回 None）：fail-closed 失败",
               (not res_uns.ok) and any("不支持/无法获取全量持仓" in x for x in res_uns.issues),
               res_uns.summary())

        store2 = StateStore(Path(tmp) / "state2.json")
        store2.add_position(make_position("B", "okx", "bybit", qty_long=10.0, qty_short=5.0,
                                          long_symbol="B-USDT-SWAP", short_symbol="BUSDT"))
        res_missing_client = reconcile_state_on_startup(
            store2, {"binance": FakeLive("binance", {}), "bybit": FakeLive("bybit", {"BUSDT": -5.0})})
        expect(results, "账本持仓所在交易所缺少真实客户端：fail-closed 失败",
               (not res_missing_client.ok)
               and any("okx" in x and "缺少真实客户端" in x for x in res_missing_client.issues),
               res_missing_client.summary())

        paper_clients = {"binance": PaperClient("binance", price=1.0),
                         "bybit": PaperClient("bybit", price=1.0)}
        res_paper = reconcile_state_on_startup(store, paper_clients)
        expect(results, "纸面模式（无 live 客户端）：跳过对账且不报错",
               res_paper.ok and res_paper.skipped and res_paper.checked_legs == 0
               and not res_paper.issues and "跳过启动对账" in res_paper.summary(),
               res_paper.summary())
        expect(results, "对账只读：账本仓位与交易所持仓均未被自动修改",
               len(store.positions) == 1 and store.positions[0].qty_long == 100.0
               and b_bad.positions == {"AUSDT": 100.5} and s_orphan.positions == {"AUSDT": -50.0, "CUSDT": -5.0})


# ====================================================================== 6 启动对账（main）
class FakeSymbolLive(FakeLive):
    """支持轻量指定 symbol 查询的运行期对账假客户端。"""

    def __init__(self, name: str, positions=None, *, error: Exception | None = None,
                 get_result=None) -> None:
        super().__init__(name, positions, error=error)
        self.get_calls: list[list[str]] = []
        self.get_error = error
        self.get_result = get_result

    def get_positions(self, symbols=None):
        self.get_calls.append(list(symbols or []))
        if self.get_error is not None:
            raise self.get_error
        if self.get_result is not None:
            return self.get_result
        return {s: float((self.positions or {}).get(s, 0.0)) for s in (symbols or [])}


def scenario_runtime_reconcile(results: list[bool]) -> None:
    print("\n优化 5.1：运行期持续对账（轻量指定 symbol 扫描外部孤立持仓/幽灵仓 + 立即停机告警）")
    with settings_override(RECONCILE_TOL_PCT=0.01, RUNTIME_RECONCILE_MIN_LOT_QTY=0.0,
                           RUNTIME_RECONCILE_ENABLED=True,
                           RUNTIME_RECONCILE_INTERVAL_S=60.0), tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        store.add_position(make_position("A", "binance", "bybit", qty_long=100.0, qty_short=100.0))
        b = FakeSymbolLive("binance", {"AUSDT": 100.0})
        y = FakeSymbolLive("bybit", {"AUSDT": -100.0})
        lfn = lambda client, sym: 0.01
        res = reconcile_positions_runtime(store, {"binance": b, "bybit": y}, min_lot_fn=lfn)
        expect(results, "两腿实际与账本一致：运行期对账通过且仅按腿 symbol 轻量查询",
               res.ok and not res.skipped and res.mode == "runtime" and not res.tampered
               and b.get_calls == [["AUSDT"]] and y.get_calls == [["AUSDT"]]
               and "运行期对账通过" in res.summary(),
               f"{res.summary()} calls={b.get_calls}/{y.get_calls}")

        b_small = FakeSymbolLive("binance", {"AUSDT": 100.005})
        res_small = reconcile_positions_runtime(
            store, {"binance": b_small, "bybit": FakeSymbolLive("bybit", {"AUSDT": -100.0})},
            min_lot_qty=0.01)
        expect(results, "差异小于 Min_Lot_Size：视为正常取整残差，不误杀",
               res_small.ok and not res_small.tampered, res_small.summary())

        b_bad = FakeSymbolLive("binance", {"AUSDT": 90.0})
        res_bad = reconcile_positions_runtime(
            store, {"binance": b_bad, "bybit": FakeSymbolLive("bybit", {"AUSDT": -100.0})},
            min_lot_qty=0.01)
        expect(results, "Δ 超过 Min_Lot_Size：判外部篡改，残余孤立持仓涵盖两腿实际持仓",
               (not res_bad.ok) and res_bad.tampered and len(res_bad.mismatches) == 1
               and any("持仓不一致" in x for x in res_bad.issues)
               and {r["side"] for r in res_bad.residuals} == {"long", "short"}
               and "运行期对账异常" in res_bad.summary(),
               f"{res_bad.issues} residuals={res_bad.residuals}")

        b_none = FakeSymbolLive("binance", {"AUSDT": 100.0})
        y_none = FakeSymbolLive("bybit", {"AUSDT": -100.0}, get_result=None)
        y_none.get_error = RuntimeError("query timeout")
        res_err = reconcile_positions_runtime(store, {"binance": b_none, "bybit": y_none}, min_lot_fn=lfn)
        expect(results, "查询异常/返回 None：仅记 query_errors，不误判为篡改",
               (not res_err.tampered) and res_err.query_errors and not res_err.mismatches
               and res_err.checked_legs == 2, res_err.summary())

        res_skip = reconcile_positions_runtime(store, {"binance": PaperClient("binance"), "bybit": PaperClient("bybit")})
        expect(results, "纸面模式（无 live 客户端）：直接跳过运行期对账",
               res_skip.ok and res_skip.skipped and not res_skip.tampered, res_skip.summary())

        # 引擎接入：run_once 开头对账发现单腿消失 → 立即市价平残余 + HALTED + 审计 + CRITICAL 告警，不再拉信号
        clock = Clock()
        eng, src, paper, store2, logs = build_engine(tmp, clock)
        pos = make_position("A", "binance", "bybit", qty_long=100.0, qty_short=100.0)
        store2.add_position(pos)
        paper["binance"].positions["AUSDT"] = 100.0
        paper["bybit"].positions["AUSDT"] = 0.0
        eng.clients = {
            "binance": FakeSymbolLive("binance", {"AUSDT": 100.0}),
            "bybit": FakeSymbolLive("bybit", {"AUSDT": 0.0}),
        }
        alerts = FakeAlerts()
        eng.alerts = alerts
        led_dir = Path(tmp) / "ledger_rt"
        eng.ledger = AuditLedger(led_dir, enabled=True, clock=clock.now)
        polled: list[int] = []
        orig_poll = eng.listener.poll_all

        def _poll(*a, **k):
            polled.append(1)
            return orig_poll(*a, **k)

        eng.listener.poll_all = _poll
        out = eng.run_once()
        ev = [json.loads(line) for line in eng.ledger.event_path.read_text(encoding="utf-8").splitlines()
              if line.strip()]
        ev = [e for e in ev if e.get("type") == "EXTERNAL_POSITION_TAMPERED"]
        expect(results, "run_once 对账发现单腿消失：HALTED + EXTERNAL_POSITION_TAMPERED + 残余告警",
               out.get("halted") and store2.halted
               and "外部持仓篡改" in (store2.halt_reason or "")
               and len(ev) == 1 and ev[0]["data"].get("source") == "runtime_reconcile"
               and any("residual_orphans" in ev[0]["data"] and ev[0]["data"]["residual_orphans"])
               and any(k == "external-position-tampered" and lv == "CRITICAL"
                       and "残余孤立持仓" in txt and "long binance AUSDT" in txt
                       for k, lv, txt in alerts.items),
               f"halted={store2.halted} reason={store2.halt_reason} alerts={alerts.items}")
        expect(results, "对账停机后不进入策略信号拉取；残余多腿已立即市价平掉",
               not polled and len(store2.positions) == 0
               and abs(paper["binance"].positions.get("AUSDT", 0.0)) < 1e-9,
               f"polled={len(polled)} positions={len(store2.positions)} paper={paper['binance'].positions}")


class FakeWatchdogMonitor:
    """只返回预设巡检快照的 Watchdog 假监控（验证双线程隔离/触发条件，不触网）。"""

    def __init__(self, chk: HedgeCheck) -> None:
        self.chk = chk
        self.calls = 0

    def check(self, pos, now: float) -> HedgeCheck:
        self.calls += 1
        return self.chk


def scenario_watchdog(results: list[bool]) -> None:
    print("\n优化 5.2：独立 Watchdog 线程（单腿/净敞口异常或强平消耗超阈值 → 标志位 + 直接市价全平）")

    def _mk_chk(actual_short: float = -100.0, liq_l: float = 12.0, liq_s: float = 15.0) -> HedgeCheck:
        return HedgeCheck(position_id="pos-A-1", coin="A", ts=BASE_T, data_ok=True,
                          actual_long_base=100.0, actual_short_base=actual_short,
                          expected_long_base=100.0, expected_short_base=-100.0,
                          liq_dist_long_pct=liq_l, liq_dist_short_pct=liq_s,
                          mark_long=1.0, mark_short=1.0, current_gap_pct=0.0, entry_gap_pct=0.0)

    base_kw = dict(WATCHDOG_ENABLED=True, WATCHDOG_INTERVAL_S=0.05, WATCHDOG_MAIN_STALE_S=12.0,
                   DELEVER_ENABLED=True, DELEVER_TRIGGER_CONSUMED_PCT=30.0,
                   DELEVER_MAX_STEPS=3, HEDGE_DELTA_CLOSE_PCT=1.0)
    with settings_override(**base_kw), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.alerts = FakeAlerts()
        led_dir = Path(tmp) / "ledger_wd"
        eng.ledger = AuditLedger(led_dir, enabled=True, clock=clock.now)
        clients["binance"].positions["AUSDT"] = 100.0
        clients["bybit"].positions["AUSDT"] = -100.0
        now = clock.now()
        pos = make_position("A", "binance", "bybit", qty_long=100.0, qty_short=100.0,
                            init_liq_dist_long_pct=20.0, init_liq_dist_short_pct=20.0,
                            last_monitor_ts=now - 1.0)
        store.add_position(pos)
        chk = _mk_chk()

        # 主线程巡检新鲜（1s 前）：消耗 40% 仍交给主线程 30% 分级减仓，Watchdog 不抢跑
        why = eng._watchdog_risk_reason(pos, chk, now)
        fired = eng.watchdog_tick(monitor=FakeWatchdogMonitor(chk), now=now)
        expect(results, "主线程巡检新鲜：消耗 40% 不抢跑（保留 30% 分级减仓语义），不误触发全平",
               why == "" and not fired and not eng.emergency_flag and len(store.positions) == 1
               and abs(clients["binance"].positions["AUSDT"] - 100.0) < 1e-9,
               f"why={why} fired={len(fired)} flag={eng.emergency_flag}")

        # 主线程巡检停滞（20s 前）：消耗 40% ≥ 30% → Watchdog 直接全平
        stale_pos = store.positions[0]
        stale_pos.last_monitor_ts = now - 20.0
        fired = eng.watchdog_tick(monitor=FakeWatchdogMonitor(chk), now=now)
        ev = [json.loads(line) for line in eng.ledger.event_path.read_text(encoding="utf-8").splitlines()
              if line.strip()]
        wd_ev = [e for e in ev if e.get("type") == "WATCHDOG_TRIGGER"]
        expect(results, "主线程停滞且强平消耗 ≥ DELEVER_TRIGGER_CONSUMED_PCT：标志位+直接市价全平+审计告警",
               len(fired) == 1 and fired[0]["closed"] and not store.positions
               and abs(clients["binance"].positions["AUSDT"]) < 1e-9
               and abs(clients["bybit"].positions["AUSDT"]) < 1e-9
               and eng.emergency_flag and bool(getattr(store, "emergency_flag", False))
               and eng.watchdog_status()["trigger_count"] == 1
               and len(wd_ev) == 1 and "强平缓冲消耗" in wd_ev[0]["data"]["reason"]
               and any("Watchdog 最高优先风控" in l for l in logs),
               f"fired={fired and fired[0]['reason']} flag={eng.emergency_flag} ev={len(wd_ev)}")

        polled: list[int] = []
        orig_poll = eng.listener.poll_all
        eng.listener.poll_all = lambda *a, **k: (polled.append(1), orig_poll(*a, **k))[1]
        out = eng.run_once()
        expect(results, "主线程检查到 emergency_flag：立即中断本轮，不拉信号/不决策/不开仓",
               out.get("watchdog_interrupted") and out["actions"][0].type == "NONE"
               and not polled and eng.emergency_flag,
               f"out={out.get('watchdog_interrupted')} polled={len(polled)}")
        eng.acknowledge_watchdog()
        expect(results, "主线程确认后清除紧急标志位（下一轮按冷却/暂停恢复）",
               not eng.emergency_flag and not bool(getattr(store, "emergency_flag", True)))

    # 单腿消失：即使主线程巡检新鲜也立即全平（暴风骤雨式净敞口）
    with settings_override(**base_kw), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.alerts = FakeAlerts()
        now = clock.now()
        pos = make_position("A", "binance", "bybit", qty_long=100.0, qty_short=100.0,
                            init_liq_dist_long_pct=20.0, init_liq_dist_short_pct=20.0,
                            last_monitor_ts=now - 1.0)
        store.add_position(pos)
        clients["binance"].positions["AUSDT"] = 100.0
        clients["bybit"].positions["AUSDT"] = 0.0
        fired = eng.watchdog_tick(monitor=FakeWatchdogMonitor(_mk_chk(actual_short=0.0)), now=now)
        expect(results, "单腿缺失（净敞口 200%）→ Watchdog 无需等待主线程，立即市价平掉残余腿",
               len(fired) == 1 and fired[0]["closed"] and not store.positions
               and "单腿/净敞口异常" in fired[0]["reason"]
               and abs(clients["binance"].positions["AUSDT"]) < 1e-9
               and eng.emergency_flag, f"fired={fired and fired[0]['reason']} pend={len(store.positions)}")

    # 独立线程生命周期：启动 → 自动巡检触发 → 停止/join 干净
    with settings_override(**base_kw), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.alerts = FakeAlerts()
        now = clock.now()
        pos = make_position("A", "binance", "bybit", qty_long=100.0, qty_short=100.0,
                            init_liq_dist_long_pct=20.0, init_liq_dist_short_pct=20.0,
                            last_monitor_ts=now - 30.0)
        store.add_position(pos)
        clients["binance"].positions["AUSDT"] = 100.0
        clients["bybit"].positions["AUSDT"] = -100.0
        mon = FakeWatchdogMonitor(_mk_chk())
        eng._watchdog_monitor_factory = lambda: mon
        started = eng.start_watchdog(force=True)
        deadline = time.time() + 1.5
        while time.time() < deadline and not eng.emergency_flag:
            time.sleep(0.02)
        alive_before = eng.watchdog_status()["alive"]
        stopped = eng.stop_watchdog(timeout=1.0)
        after = eng.watchdog_status()
        expect(results, "Watchdog 独立线程：后台自动巡检触发紧急平仓，退出时 join 干净无残留线程",
               started and alive_before and mon.calls >= 1
               and not after["alive"] and stopped and len(store.positions) == 0,
               f"started={started} alive_before={alive_before} after={after} stopped={stopped} calls={mon.calls}")


class FakeIncomeLive:
    """只读资金费流水假客户端（live=True，可设置失败/返回行；不触网）。"""

    live = True
    live_tested = True

    def __init__(self, name: str, rows=None, error: Exception | None = None) -> None:
        self.name = name
        self.rows = list(rows or [])
        self.error = error
        self.calls: list[dict] = []

    def funding_income_history(self, symbol: str, start_ts: float, end_ts: float,
                               limit: int = 100):
        self.calls.append({"symbol": symbol, "start_ts": float(start_ts),
                           "end_ts": float(end_ts), "limit": int(limit)})
        if self.error is not None:
            raise self.error
        return list(self.rows)


def _income_row(ts: float, income: float, symbol: str = "AUSDT", iid: str = "") -> dict:
    return {"ts": float(ts), "income": float(income), "symbol": symbol,
            "type": "FUNDING_FEE", "income_id": iid}


def scenario_income_sync(results: list[bool]) -> None:
    print("\n优化 5.4：结算点真实资金费流水（五所只读接口 + 延迟 1~2 分钟触发一次 + 校准账本/审计）")
    # ---------- 1) 五所流水接口解析统一格式 ----------
    b = FakeBinance("key", "secret", timeout=9.0, order_timeout=2.5)

    def b_inc(method, path, params, signed, timeout):
        if path == "/fapi/v1/income":
            return [
                {"symbol": "AUSDT", "incomeType": "FUNDING_FEE", "income": "0.35",
                 "asset": "USDT", "time": 1800000600000, "tranId": "b1"},
                {"symbol": "AUSDT", "incomeType": "FUNDING_FEE", "income": "-0.12",
                 "asset": "USDT", "time": 1800000605000, "tranId": "b2"},
            ]
        raise AssertionError(path)

    b.handler = b_inc
    b_rows = b.funding_income_history("AUSDT", 1800000000.0, 1800001000.0, limit=50)
    b_req = b.reqs[-1]
    expect(results, "Binance /fapi/v1/income 解析 FUNDING_FEE 收支并带毫秒窗口/limit",
           b_rows and len(b_rows) == 2
           and abs(b_rows[0]["ts"] - 1800000600.0) < 1e-6 and abs(b_rows[0]["income"] - 0.35) < 1e-9
           and abs(b_rows[1]["income"] + 0.12) < 1e-9
           and b_req["params"].get("incomeType") == "FUNDING_FEE"
           and b_req["params"].get("startTime") == 1800000000000
           and b_req["params"].get("endTime") == 1800001000000
           and b_req["params"].get("limit") == 50 and b_req["signed"] is True,
           f"rows={b_rows} req={b_req['params']}")

    by = FakeBybit("key", "secret", timeout=9.0, order_timeout=2.5)

    def by_inc(method, path, params, timeout):
        if path == "/v5/account/transaction-log":
            return {"list": [
                {"id": "y1", "symbol": "AUSDT", "transactionTime": "1800000600000",
                 "type": "SETTLEMENT", "funding": "0.28", "currency": "USDT"},
                {"id": "y2", "symbol": "AUSDT", "transactionTime": "1800000610000",
                 "type": "TRADE", "funding": "99", "currency": "USDT"},
                {"id": "y3", "symbol": "AUSDT", "transactionTime": "1800000620000",
                 "type": "SETTLEMENT", "funding": "", "currency": "USDT"},
            ]}
        raise AssertionError(path)

    by.handler = by_inc
    by_rows = by.funding_income_history("AUSDT", 1800000000.0, 1800001000.0, limit=50)
    by_req = by.calls[-1]
    expect(results, "Bybit transaction-log 仅取资金费结算行（funding 字段带符号）",
           len(by_rows) == 1 and abs(by_rows[0]["income"] - 0.28) < 1e-9
           and abs(by_rows[0]["ts"] - 1800000600.0) < 1e-6
           and by_req["params"].get("category") == "linear"
           and by_req["params"].get("symbol") == "AUSDT"
           and by_req["params"].get("startTime") == 1800000000000,
           f"rows={by_rows} req={by_req['params']}")

    gt = FakeGate("key", "secret", timeout=9.0, order_timeout=2.5)

    def gt_inc(method, path, query, body, signed, timeout):
        if path.endswith("/account_book"):
            return [{"id": 1, "time": 1800000600.5, "change": "0.15", "type": "fund",
                     "contract": "A_USDT", "asset": "USDT"}]
        raise AssertionError(path)

    gt.handler = gt_inc
    gt_rows = gt.funding_income_history("A_USDT", 1800000000.0, 1800001000.0, limit=50)
    gt_req = gt.reqs[-1]
    expect(results, "Gate account_book(type=fund) 解析 change 带符号资金费",
           len(gt_rows) == 1 and abs(gt_rows[0]["income"] - 0.15) < 1e-9
           and gt_req["query"].get("type") == "fund"
           and gt_req["query"].get("contract") == "A_USDT"
           and gt_req["query"].get("from") == 1800000000
           and gt_req["query"].get("to") == 1800001000,
           f"rows={gt_rows} req={gt_req['query']}")

    bg = FakeBitget("key", "secret", "pass", timeout=9.0, order_timeout=2.5)

    def bg_inc(method, path, query, body, signed, timeout):
        if path == "/api/v3/account/bills":
            return {"list": [
                {"billId": "g1", "symbol": "AUSDT", "billType": "funding_fee",
                 "income": "-0.07", "cTime": "1800000600000", "coin": "USDT"},
                {"billId": "g2", "symbol": "AUSDT", "billType": "trade",
                 "income": "88", "cTime": "1800000610000", "coin": "USDT"},
            ]}
        raise AssertionError(path)

    bg.handler = bg_inc
    bg_rows = bg.funding_income_history("AUSDT", 1800000000.0, 1800001000.0, limit=50)
    bg_req = bg.reqs[-1]
    expect(results, "Bitget account/bills 仅解析资金费类账单（忽略 trade 行）",
           len(bg_rows) == 1 and abs(bg_rows[0]["income"] + 0.07) < 1e-9
           and bg_req["query"].get("category") == "USDT-FUTURES"
           and bg_req["query"].get("symbol") == "AUSDT"
           and bg_req["query"].get("startTime") == 1800000000000,
           f"rows={bg_rows} req={bg_req['query']}")

    ox = _okx_client()

    def ox_inc(method, path, query, body, signed, timeout):
        if path == "/api/v5/account/bills":
            return [{"billId": "o1", "instId": "A-USDT-SWAP", "ts": "1800000600000",
                     "balChg": "0.11", "type": "8", "ccy": "USDT"}]
        raise AssertionError(path)

    ox.handler = ox_inc
    ox_rows = ox.funding_income_history("A-USDT-SWAP", 1800000000.0, 1800001000.0, limit=50)
    ox_req = ox.reqs[-1]
    expect(results, "OKX account/bills(type=8) 解析 balChg 带符号资金费",
           len(ox_rows) == 1 and abs(ox_rows[0]["income"] - 0.11) < 1e-9
           and ox_req["query"].get("type") == "8"
           and ox_req["query"].get("instId") == "A-USDT-SWAP"
           and ox_req["query"].get("begin") == 1800000000000
           and ox_req["query"].get("end") == 1800001000000,
           f"rows={ox_rows} req={ox_req['query']}")

    sync_kw = dict(FUNDING_INCOME_SYNC_ENABLED=True, FUNDING_INCOME_SYNC_DELAY_S=90.0,
                   FUNDING_INCOME_SYNC_RETRY_S=60.0, FUNDING_INCOME_SYNC_MAX_ATTEMPTS=3,
                   FUNDING_INCOME_SYNC_MATCH_TOL_S=900.0)

    def _prep(tmp: str, clock: Clock):
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.ledger = AuditLedger(Path(tmp) / "ledger_inc", enabled=True, clock=clock.now)
        settle_ts = BASE_T + 600.0
        pos = make_position("A", "binance", "bybit", qty_long=100.0, qty_short=100.0,
                            entry_ts=BASE_T, notional_usd=100.0,
                            next_funding_long_ts=settle_ts, next_funding_short_ts=settle_ts,
                            funding_interval_long_h=8.0, funding_interval_short_h=8.0,
                            funding_accrued_until=BASE_T,
                            last_gap_8h_pct=1.5, last_apr_pct=164.25,
                            last_long_rate_8h_pct=-2.0, last_short_rate_8h_pct=-0.5,
                            last_settlement_long_ts=0.0, last_settlement_short_ts=0.0)
        store.add_position(pos)
        detect_now = settle_ts + 5.0
        clock.t = detect_now
        src.quotes = {"A": [make_quote("A", [
            ("binance", -2.0, 1.0, 1.0, 8.0, settle_ts + 28800.0),
            ("bybit", -0.5, 1.0, 1.0, 8.0, settle_ts + 28800.0),
        ])]}
        eng._refresh_positions(detect_now)
        return eng, store, pos, logs, settle_ts, detect_now

    # ---------- 2) 结算点前进 → 延迟 90s 只触发一次；真实流水替换估算 + 校准持仓估算 ----------
    with settings_override(**sync_kw), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, store, pos, logs, settle_ts, detect_now = _prep(tmp, clock)
        sts = pos.cashflow_settlements
        expect(results, "结算点前进即登记 2 笔待校准事件（状态 pending、90s 后到期、保留估算值）",
               len(sts) == 2 and all(e.get("history_sync_status") == "pending" for e in sts)
               and all(abs(float(e.get("history_sync_due_ts") or 0.0) - (detect_now + 90.0)) < 1e-6
                       for e in sts)
               and abs(sts[0]["estimated_usd"] - 2.0) < 1e-6
               and abs(sts[1]["estimated_usd"] + 0.5) < 1e-6
               and any("实际流水将于 90s 后拉取校准" in l for l in logs),
               f"sts={sts}")
        fund_before = pos.funding_est_usd
        fb = FakeIncomeLive("binance", [_income_row(settle_ts + 2.0, 2.10, iid="b1")])
        fy = FakeIncomeLive("bybit", [_income_row(settle_ts + 1.0, -0.42, iid="y1")])
        eng.clients = {"binance": fb, "bybit": fy}

        clock.t = detect_now + 30.0
        eng._sync_funding_income(clock.now())
        expect(results, "到期前（结算后 35s）不触发拉取，仍保留估算",
               not fb.calls and not fy.calls
               and all(e.get("history_sync_status") == "pending" for e in sts)
               and abs(pos.funding_est_usd - fund_before) < 1e-9,
               f"calls={len(fb.calls)}/{len(fy.calls)} funding={pos.funding_est_usd}")

        clock.t = detect_now + 95.0
        done = eng._sync_funding_income(clock.now())
        expect(results, "到期（结算后约 100s）触发一次：两腿各拉一次真实流水，按腿 symbol 查询",
               len(done) == 2 and len(fb.calls) == 1 and len(fy.calls) == 1
               and fb.calls[0]["symbol"] == "AUSDT" and fy.calls[0]["symbol"] == "AUSDT"
               and fb.calls[0]["start_ts"] <= settle_ts <= fb.calls[0]["end_ts"],
               f"done={len(done)} calls={fb.calls}/{fy.calls}")
        expect(results, "估算结算被真实流水替换：actual_usd/estimated_usd/source/差额字段齐全",
               all(e.get("history_sync_status") == "synced" for e in sts)
               and all(e.get("source") == "exchange_income_history" for e in sts)
               and abs(sts[0]["actual_usd"] - 2.10) < 1e-6
               and abs(sts[0]["estimated_usd"] - 2.0) < 1e-6
               and abs(sts[0]["calibration_delta_usd"] - 0.10) < 1e-6
               and abs(sts[1]["actual_usd"] + 0.42) < 1e-6
               and abs(sts[1]["estimated_usd"] + 0.5) < 1e-6
               and abs(sts[1]["calibration_delta_usd"] - 0.08) < 1e-6
               and sts[0]["kind"] == "income" and sts[1]["kind"] == "expense",
               f"sts={sts}")
        expect(results, "持仓账本 funding_est_usd 按真实差额校准（+0.10 +0.08 = +0.18）",
               abs(pos.funding_est_usd - (fund_before + 0.18)) < 1e-6,
               f"before={fund_before} after={pos.funding_est_usd}")
        evs = [json.loads(line) for line in eng.ledger.event_path.read_text(encoding="utf-8").splitlines()
               if line.strip()]
        sync_ev = [e for e in evs if e.get("type") == "FUNDING_INCOME_SYNC"]
        expect(results, "真实收入作为基准事件写入审计链：FUNDING_INCOME_SYNC 2 条含估算/实际/校准差额/来源",
               len(sync_ev) == 2 and all(
                   e["trade_id"] == pos.id and e["data"].get("status") == "synced"
                   and e["data"].get("basis") == "exchange_income_history"
                   and e["data"].get("source") == "exchange_income_history"
                   and e["data"].get("estimated_usd") is not None
                   and e["data"].get("actual_usd") is not None
                   and e["data"].get("calibration_delta_usd") is not None
                   and e["data"].get("ledger_scope") == "position_funding_est"
                   for e in sync_ev)
               and any("资金费真实流水校准 pos-A-1" in l and "估算" in l for l in logs)
               and eng.ledger.verify().get("ok"),
               f"n={len(sync_ev)} verify={eng.ledger.verify()}")

        clock.t = detect_now + 190.0
        eng._sync_funding_income(clock.now())
        expect(results, "已同步事件不重复拉取/不重复校准（只触发一次）",
               len(fb.calls) == 1 and len(fy.calls) == 1
               and abs(pos.funding_est_usd - (fund_before + 0.18)) < 1e-6,
               f"calls={len(fb.calls)}/{len(fy.calls)} funding={pos.funding_est_usd}")

    # ---------- 3) 查询失败：保留估算并重试；恢复后补齐校准 ----------
    with settings_override(**sync_kw), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, store, pos, logs, settle_ts, detect_now = _prep(tmp, clock)
        sts = pos.cashflow_settlements
        fund_before = pos.funding_est_usd
        fb = FakeIncomeLive("binance", [_income_row(settle_ts + 2.0, 2.10, iid="b1")])
        fy = FakeIncomeLive("bybit", error=RuntimeError("bybit timeout"))
        eng.clients = {"binance": fb, "bybit": fy}
        clock.t = detect_now + 95.0
        due = clock.now()
        eng._sync_funding_income(due)
        expect(results, "单腿流水拉取失败：另一腿正常校准，失败腿保留估算并 60s 后重试（1/3）",
               sts[0].get("history_sync_status") == "synced"
               and sts[1].get("history_sync_status") == "pending"
               and int(sts[1].get("history_sync_attempts") or 0) == 1
               and abs(float(sts[1].get("history_sync_next_ts") or 0.0) - (due + 60.0)) < 1e-3
               and abs(sts[1]["actual_usd"] + 0.5) < 1e-6
               and abs(pos.funding_est_usd - (fund_before + 0.10)) < 1e-6
               and any("保留估算值，60s 后重试（1/3）" in l for l in logs),
               f"sts={sts} funding={pos.funding_est_usd}")
        fy.error = None
        fy.rows = [_income_row(settle_ts + 1.0, -0.42, iid="y1")]
        clock.t = due + 61.0
        eng._sync_funding_income(clock.now())
        expect(results, "重试成功补齐该腿真实收入并校准（总差额 +0.18），不重复拉取已同步腿",
               sts[1].get("history_sync_status") == "synced"
               and abs(sts[1]["actual_usd"] + 0.42) < 1e-6
               and abs(pos.funding_est_usd - (fund_before + 0.18)) < 1e-6
               and len(fb.calls) == 1 and len(fy.calls) == 2,
               f"sts={sts} funding={pos.funding_est_usd} calls={len(fb.calls)}/{len(fy.calls)}")

    # ---------- 4) 纸面客户端：标记 unsupported，保留估算且不发请求 ----------
    with settings_override(**sync_kw), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, store, pos, logs, settle_ts, detect_now = _prep(tmp, clock)
        fund_before = pos.funding_est_usd
        clock.t = detect_now + 95.0
        eng._sync_funding_income(clock.now())
        expect(results, "纸面模式无真实流水接口：事件标记 unsupported，保留估算、不报错不触网",
               all(e.get("history_sync_status") == "unsupported" for e in pos.cashflow_settlements)
               and abs(pos.funding_est_usd - fund_before) < 1e-9,
               f"sts={pos.cashflow_settlements}")

    # ---------- 5) 结算后~同步前已平仓：校准累计账本与成交记录 ----------
    with settings_override(**sync_kw), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, store, pos, logs, settle_ts, detect_now = _prep(tmp, clock)
        pos.qty_long = 100.0
        pos.qty_short = 100.0
        pos.qty_long_base = 100.0
        pos.qty_short_base = 100.0
        pos.qty_mult_long = 1.0
        pos.qty_mult_short = 1.0
        fund_before = pos.funding_est_usd
        rep = CloseReport(state=CLOSED, coin="A", long_exchange="binance", short_exchange="bybit",
                          long_symbol=pos.long_symbol, short_symbol=pos.short_symbol,
                          long_close=OrderResult(ok=True, exchange="binance", symbol=pos.long_symbol,
                                                 side=SELL, qty=100.0, filled_qty=100.0, avg_price=1.0),
                          short_close=OrderResult(ok=True, exchange="bybit", symbol=pos.short_symbol,
                                                  side=BUY, qty=100.0, filled_qty=100.0, avg_price=1.0))
        eng._realize(pos, rep, detect_now + 10.0, "测试平仓")
        store.positions.clear()
        trade = store.trades[-1]
        expect(results, "平仓时把待校准结算事件移入持久化待同步队列（成交先按估算入账）",
               len(store.pending_income_sync) == 2
               and abs(store.funding_usd - fund_before) < 1e-6
               and abs(trade["funding_est_usd"] - fund_before) < 1e-6,
               f"pending={len(store.pending_income_sync)} store_funding={store.funding_usd} "
               f"trade_funding={trade['funding_est_usd']}")
        store_funding_old = store.funding_usd
        store_realized_old = store.realized_usd
        trade_funding_old = trade["funding_est_usd"]
        trade_total_old = trade["total_est_usd"]
        fb = FakeIncomeLive("binance", [_income_row(settle_ts + 2.0, 2.10, iid="b1")])
        fy = FakeIncomeLive("bybit", [_income_row(settle_ts + 1.0, -0.42, iid="y1")])
        eng.clients = {"binance": fb, "bybit": fy}
        clock.t = detect_now + 95.0
        eng._sync_funding_income(clock.now())
        legs = trade.get("funding_settlements") or []
        expect(results, "已平仓结算流水校准：store 累计 funding/realized 与成交记录同步 +0.18",
               not store.pending_income_sync
               and abs(store.funding_usd - (store_funding_old + 0.18)) < 1e-6
               and abs(store.realized_usd - (store_realized_old + 0.18)) < 1e-6
               and abs(trade["funding_est_usd"] - (trade_funding_old + 0.18)) < 1e-6
               and abs(trade["total_est_usd"] - (trade_total_old + 0.18)) < 1e-6
               and len(legs) == 2
               and all(x.get("source") == "exchange_income_history" for x in legs),
               f"store_f={store.funding_usd} old={store_funding_old} store_r={store.realized_usd} "
               f"old_r={store_realized_old} trade={trade['funding_est_usd']}/{trade['total_est_usd']} legs={legs}")
        evs = [json.loads(line) for line in eng.ledger.event_path.read_text(encoding="utf-8").splitlines()
               if line.strip()]
        sync_ev = [e for e in evs if e.get("type") == "FUNDING_INCOME_SYNC"]
        expect(results, "已平仓校准写入审计链（ledger_scope=closed_store_ledger）且哈希链校验通过",
               len(sync_ev) == 2 and all(e["data"].get("ledger_scope") == "closed_store_ledger"
                                         and e["data"].get("status") == "synced" for e in sync_ev)
               and eng.ledger.verify().get("ok"),
               f"n={len(sync_ev)} verify={eng.ledger.verify()}")


def scenario_main_reconcile(results: list[bool]) -> None:
    print("\n优化 6：main 启动强对账 —— --reconcile 仅复检、正常启动不一致 fail-closed 停机、纸面跳过")
    saved_build = engine_mod.build_clients
    saved_alert_cls = engine_mod.AlertManager

    def _disabled_alert(**kw):
        return AlertManager(webhook_url="", telegram_bot_token="", telegram_chat_id="",
                            discord_webhook_url="", wecom_webhook_url="", log_fn=kw.get("log_fn"))

    engine_mod.AlertManager = _disabled_alert
    try:
        with settings_override(DRY_RUN=True, SANDBOX=False), tempfile.TemporaryDirectory() as tmp:
            # --reconcile：不一致返回 2，不改账本、不置 halted；一致返回 0
            st_path = Path(tmp) / "reconcile_cli.json"
            st = StateStore(st_path)
            st.add_position(make_position("A", "binance", "bybit", qty_long=100.0, qty_short=50.0))
            st.save()
            fake_bad = {"binance": FakeLive("binance", {"AUSDT": 100.0}),
                        "bybit": FakeLive("bybit", {"AUSDT": -60.0})}
            engine_mod.build_clients = lambda: fake_bad
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = engine_mod.main(["--reconcile", "--state", str(st_path), "--no-log-file"])
            out = buf.getvalue()
            reloaded = StateStore(st_path)
            expect(results, "--reconcile 不一致：退出码 2、只打印问题不改账本/不停机",
                   rc == 2 and "对账未通过" in out and "持仓不一致" in out
                   and not reloaded.halted and len(reloaded.positions) == 1
                   and reloaded.positions[0].qty_long == 100.0,
                   f"rc={rc} halted={reloaded.halted}")

            engine_mod.build_clients = lambda: {
                "binance": FakeLive("binance", {"AUSDT": 100.0}),
                "bybit": FakeLive("bybit", {"AUSDT": -50.0}),
            }
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = engine_mod.main(["--reconcile", "--state", str(st_path), "--no-log-file"])
            out = buf.getvalue()
            expect(results, "--reconcile 一致：退出码 0 且报告核对腿数",
                   rc == 0 and "启动对账通过" in out and "核对 2 条腿" in out, out.strip()[-160:])

            # 正常启动遇到不一致：fail-closed 停机并持久化，不进入交易
            st_path2 = Path(tmp) / "startup_fail.json"
            st2 = StateStore(st_path2)
            st2.add_position(make_position("A", "binance", "bybit", qty_long=100.0, qty_short=50.0))
            st2.save()
            fake_bad2 = {"binance": FakeLive("binance", {"AUSDT": 100.0}),
                         "bybit": FakeLive("bybit", {"AUSDT": -70.0})}
            engine_mod.build_clients = lambda: fake_bad2
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = engine_mod.main(["--iterations", "1", "--state", str(st_path2), "--no-log-file"])
            out = buf.getvalue()
            reloaded2 = StateStore(st_path2)
            expect(results, "正常启动对账失败：halted 持久化 + 日志提示人工核对（fail-closed）",
                   rc == 0 and reloaded2.halted
                   and "启动对账失败" in reloaded2.halt_reason
                   and "持仓不一致" in reloaded2.halt_reason
                   and "fail-closed" in reloaded2.halt_reason
                   and "已停机" in out and len(reloaded2.positions) == 1
                   and fake_bad2["binance"].calls >= 1 and fake_bad2["bybit"].calls >= 1,
                   f"rc={rc} halted={reloaded2.halted} reason={reloaded2.halt_reason}")

            # 纸面跳过启动对账（DRY_RUN=true）
            engine_mod.build_clients = saved_build
            st_path3 = Path(tmp) / "paper_skip.json"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = engine_mod.main(["--reconcile", "--state", str(st_path3), "--no-log-file"])
            out = buf.getvalue()
            expect(results, "DRY_RUN 纸面模式：--reconcile 跳过对账并正常退出 0",
                   rc == 0 and "跳过启动对账" in out, out.strip()[-160:])
    finally:
        engine_mod.build_clients = saved_build
        engine_mod.AlertManager = saved_alert_cls


# ====================================================================== 7 单向告警
def scenario_alerts(results: list[bool]) -> None:
    print("\n优化 7：单向 Webhook 告警（未配置禁用 / 异步去重 / 脱敏日志 / 关闭）")
    disabled = AlertManager(webhook_url="", telegram_bot_token="", telegram_chat_id="",
                            discord_webhook_url="", wecom_webhook_url="")
    expect(results, "未配置任何渠道：完全禁用（无线程、notify=False、describe 不泄露配置）",
           not disabled.enabled and disabled._thread is None
           and disabled.describe() == "告警：未配置（关闭）"
           and disabled.notify("x") is False and disabled.flush() is True,
           disabled.describe())
    tg_only = AlertManager(webhook_url="", telegram_bot_token="secret-tok", telegram_chat_id="",
                           discord_webhook_url="", wecom_webhook_url="")
    expect(results, "Telegram 仅填 token 缺 chat_id：视为未配置且 describe 不出现 token",
           not tg_only.enabled and "secret-tok" not in tg_only.describe() and "未配置" in tg_only.describe())
    disabled.close()

    clock = [100.0]
    logs: list[str] = []
    sent: list[tuple[str, dict, float]] = []

    def fake_sender(url: str, payload: dict, timeout: float) -> None:
        sent.append((url, payload, timeout))

    mgr = AlertManager(
        webhook_url="https://hook.example/abc",
        telegram_bot_token="tg-secret",
        telegram_chat_id="12345",
        discord_webhook_url="https://discord.example/api/webhooks/d",
        wecom_webhook_url="https://wecom.example/w",
        timeout_s=1.25, dedup_s=60.0, sender=fake_sender, log_fn=logs.append,
        now_fn=lambda: clock[0],
    )
    desc = mgr.describe()
    ok = mgr.notify("紧急平仓 A", key="k1", level="CRITICAL")
    flushed = mgr.flush(2.0)
    expect(results, "四渠道配置：describe 仅列渠道名、notify 异步入队并全部发送",
           mgr.enabled and desc == "告警：webhook/telegram/discord/wecom"
           and "tg-secret" not in desc and "hook.example" not in desc
           and ok and flushed and mgr.sent_count == 4 and len(sent) == 4,
           f"enabled={mgr.enabled} desc={desc} sent={mgr.sent_count}")
    by_url = {u: (p, t) for u, p, t in sent}
    tg_p, tg_t = by_url["https://api.telegram.org/bottg-secret/sendMessage"]
    hook_p, hook_t = by_url["https://hook.example/abc"]
    disc_p, _ = by_url["https://discord.example/api/webhooks/d"]
    wecom_p, _ = by_url["https://wecom.example/w"]
    body_ok = all("[CEX套利][CRITICAL]" in str(p.get("text") or p.get("content") or
                                               (p.get("text") or {}).get("content", ""))
                  for p in (tg_p, hook_p, disc_p, wecom_p))
    expect(results, "各渠道 payload 格式正确、文本含级别/内容、webhook 保留 key/ts/level",
           body_ok and tg_p["chat_id"] == "12345" and tg_p["disable_web_page_preview"] is True
           and "content" in disc_p and len(disc_p["content"]) <= 1900
           and wecom_p.get("msgtype") == "text"
           and "紧急平仓 A" in wecom_p["text"]["content"]
           and hook_p["source"] == "cex-arb-hedge" and hook_p["level"] == "CRITICAL"
           and hook_p["key"] == "k1" and hook_p["ts"] == 100.0
           and all(abs(t - 1.25) < 1e-9 for t in (tg_t, hook_t)),
           f"tg_chat={tg_p.get('chat_id')} hook_keys={sorted(hook_p.keys())}")
    mgr.close(timeout=1.0)
    expect(results, "close 后不再接收新告警", mgr.notify("after close", key="k2") is False)

    # ---- 去重与 force ----
    clock2 = [100.0]
    sent2: list[tuple[str, dict, float]] = []
    logs2: list[str] = []
    dedup = AlertManager(
        webhook_url="https://hook.example/dedup", telegram_bot_token="", telegram_chat_id="",
        discord_webhook_url="", wecom_webhook_url="", timeout_s=1.0, dedup_s=60.0,
        sender=lambda u, p, t: sent2.append((u, p, t)), log_fn=logs2.append,
        now_fn=lambda: clock2[0],
    )
    ok1 = dedup.notify("same", key="same-key", level="WARN")
    dedup.flush(1.0)
    ok2 = dedup.notify("same", key="same-key", level="WARN")
    clock2[0] = 130.0
    ok3 = dedup.notify("same", key="same-key", level="WARN")
    clock2[0] = 161.0
    ok4 = dedup.notify("same", key="same-key", level="WARN")
    dedup.flush(1.0)
    clock2[0] = 162.0
    ok5 = dedup.notify("same", key="same-key", level="WARN", force=True)
    dedup.flush(1.0)
    expect(results, "同 key 在去重窗口内丢弃；超过窗口可再发；force=True 绕过去重",
           ok1 and not ok2 and not ok3 and ok4 and ok5
           and dedup.dropped_count == 2 and dedup.sent_count == 3 and len(sent2) == 3,
           f"ok={ok1,ok2,ok3,ok4,ok5} dropped={dedup.dropped_count} sent={dedup.sent_count}")
    dedup.close(timeout=1.0)

    # ---- 脱敏日志 ----
    logs3: list[str] = []
    bad_http = AlertManager(
        webhook_url="https://hooks.example.invalid/secret-token-abc", telegram_bot_token="",
        telegram_chat_id="", discord_webhook_url="", wecom_webhook_url="",
        timeout_s=1.0, dedup_s=60.0,
        sender=lambda u, p, t: (_ for _ in ()).throw(
            RuntimeError("HTTP 502 https://hooks.example.invalid/secret-token-abc")),
        log_fn=logs3.append,
    )
    bad_http.notify("fail http", key="e1", level="CRITICAL")
    bad_http.flush(1.0)
    joined3 = "\n".join(logs3)
    expect(results, "HTTP 失败日志只保留状态码：不输出 URL/token",
           bad_http.error_count == 1 and "告警发送失败[webhook]：HTTP 502" in joined3
           and "secret-token-abc" not in joined3 and "hooks.example.invalid" not in joined3,
           joined3)
    bad_http.close(timeout=1.0)

    logs4: list[str] = []
    bad_generic = AlertManager(
        webhook_url="https://hook.example/generic", telegram_bot_token="", telegram_chat_id="",
        discord_webhook_url="", wecom_webhook_url="", timeout_s=1.0, dedup_s=60.0,
        sender=lambda u, p, t: (_ for _ in ()).throw(ValueError("secret-value-xyz")),
        log_fn=logs4.append,
    )
    bad_generic.notify("fail generic", key="e2", level="WARN")
    bad_generic.flush(1.0)
    joined4 = "\n".join(logs4)
    expect(results, "其他异常日志只保留异常类型：不输出异常文本/敏感值",
           bad_generic.error_count == 1 and "告警发送失败[webhook]：ValueError" in joined4
           and "secret-value-xyz" not in joined4,
           joined4)
    bad_generic.close(timeout=1.0)


# ====================================================================== 8 TTF 保护
def scenario_ttf_guard(results: list[bool]) -> None:
    print("\n优化 8：收益腿临近结算 TTF 保护（直接 + 引擎普通离场延后 + 紧急风控绕过）")
    with settings_override(PROFIT_LEG_TTF_GUARD_S=0.0, EXIT_SETTLE_PRE_S=60.0,
                           EXIT_SETTLE_POST_S=180.0):
        pos = make_position("A", "binance", "bybit", qty_long=250.0, qty_short=250.0)
        pos.notional_usd = 250.0
        pos.last_long_rate_8h_pct = -1.0
        pos.last_short_rate_8h_pct = 0.0
        pos.next_funding_long_ts = BASE_T + 100.0
        pos.next_funding_short_ts = 0.0
        deferred, why, until = profit_leg_ttf_guard(pos, BASE_T, ttf_s=200.0, post_s=180.0)
        expect(results, "多腿为收益腿且临近结算：延后普通离场，until=结算+post",
               deferred and "收益腿" in why and "多腿 binance" in why
               and "距结算 100s" in why and "保护窗口 200s" in why
               and abs(until - (BASE_T + 280.0)) < 1e-6,
               f"deferred={deferred} until-now={until - BASE_T:.0f} {why}")

        pos.last_long_rate_8h_pct = 0.0
        pos.last_short_rate_8h_pct = 1.0
        pos.next_funding_long_ts = 0.0
        pos.next_funding_short_ts = BASE_T + 150.0
        deferred, why, until = profit_leg_ttf_guard(pos, BASE_T, ttf_s=200.0, post_s=180.0)
        expect(results, "空腿为收益腿：识别空腿并延后到空腿结算+post",
               deferred and "空腿 bybit" in why and "距结算 150s" in why
               and abs(until - (BASE_T + 330.0)) < 1e-6,
               f"deferred={deferred} until-now={until - BASE_T:.0f} {why}")

        pos.last_long_rate_8h_pct = -1.0
        pos.last_short_rate_8h_pct = 1.0
        pos.next_funding_long_ts = BASE_T + 100.0
        pos.next_funding_short_ts = BASE_T + 150.0
        deferred, why, until = profit_leg_ttf_guard(pos, BASE_T, ttf_s=200.0, post_s=180.0)
        expect(results, "两腿都是收益腿：取最晚结算时间 + post",
               deferred and "多腿 binance" in why and "空腿 bybit" in why
               and abs(until - (BASE_T + 330.0)) < 1e-6,
               f"until-now={until - BASE_T:.0f} {why}")

        pos.last_long_rate_8h_pct = -1.0
        pos.last_short_rate_8h_pct = -0.98
        pos.next_funding_long_ts = BASE_T + 100.0
        pos.next_funding_short_ts = BASE_T + 100.0
        deferred, why, _until = profit_leg_ttf_guard(pos, BASE_T, ttf_s=200.0, post_s=180.0)
        expect(results, "同时结算净收入>0：只保护实际收款腿（不把付费腿算收益腿）",
               deferred and "多腿 binance" in why and "空腿" not in why and "净收入预估 $+0.0500" in why,
               why.replace("\n", " "))

    with settings_override(PROFIT_LEG_TTF_GUARD_S=0.0):
        pos = make_position("A", "binance", "bybit", qty_long=250.0, qty_short=250.0)
        pos.notional_usd = 250.0
        pos.next_funding_long_ts = BASE_T + 100.0
        pos.next_funding_short_ts = BASE_T + 100.0
        pos.last_long_rate_8h_pct = -1.0
        pos.last_short_rate_8h_pct = 0.0
        cases = [
            ("保护窗口外（ttf=50s，距结算 100s）", profit_leg_ttf_guard(pos, BASE_T, ttf_s=50.0, post_s=180.0)),
            ("保护窗口=0（关闭）", profit_leg_ttf_guard(pos, BASE_T, ttf_s=0.0, post_s=180.0)),
        ]
        pos2 = make_position("A", "binance", "bybit", qty_long=250.0, qty_short=250.0)
        pos2.notional_usd = 250.0
        pos2.last_long_rate_8h_pct = 1.0
        pos2.last_short_rate_8h_pct = 0.5
        pos2.next_funding_long_ts = BASE_T + 100.0
        pos2.next_funding_short_ts = BASE_T + 100.0
        cases.append(("下一笔资费净收入≤0（付费腿更贵）",
                      profit_leg_ttf_guard(pos2, BASE_T, ttf_s=200.0, post_s=180.0)))
        pos3 = make_position("A", "binance", "bybit", qty_long=250.0, qty_short=250.0)
        pos3.notional_usd = 250.0
        pos3.last_long_rate_8h_pct = -1.0
        pos3.next_funding_long_ts = 0.0
        cases.append(("缺少收益腿结算时间戳",
                      profit_leg_ttf_guard(pos3, BASE_T, ttf_s=200.0, post_s=180.0)))
        expect(results, "窗口外/关闭/净收入≤0/缺时间戳：不延后离场",
               all((not d) and w == "" and u == 0.0 for _name, (d, w, u) in cases),
               "; ".join(f"{n}:{d}" for n, (d, _w, _u) in cases))

        pos4 = make_position("A", "binance", "bybit", qty_long=250.0, qty_short=250.0,
                             funding_interval_long_h=1.0)
        pos4.notional_usd = 250.0
        pos4.last_long_rate_8h_pct = -1.0
        pos4.last_short_rate_8h_pct = 0.0
        # 时间戳已过期（now-3500s），按 1h 周期滚动到下一结算 now+100s
        pos4.next_funding_long_ts = BASE_T - 3500.0
        deferred, why, until = profit_leg_ttf_guard(pos4, BASE_T, ttf_s=200.0, post_s=180.0)
        expect(results, "过期结算时间戳按周期滚动到下一次结算再判断",
               deferred and "距结算 100s" in why and abs(until - (BASE_T + 280.0)) < 1e-6,
               f"deferred={deferred} {why}")

    # ---- 引擎集成：普通 CLOSE 延后；紧急风控绕过 TTF ----
    with settings_override(**{**ENTRY_DEFAULTS, "PROFIT_LEG_TTF_GUARD_S": 200.0,
                              "EXIT_SETTLE_PRE_S": 60.0, "EXIT_SETTLE_POST_S": 180.0}), \
            tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "TTF 集成前置：A 正常开仓", bool(out["reports"]) and pos is not None)

        # 资费翻转为亏损(gap≤0)且多腿为收益腿（1h 周期、负费率收到资费）→ 策略 CLOSE；
        # 但距多腿结算 160s ≤ TTF 保护窗口 200s，且下一笔净收入>0 → 普通离场延后
        src.opps = []
        pos.funding_interval_long_h = 1.0
        pos.funding_interval_short_h = 1.0
        next_long_ts = BASE_T + 220.0
        next_short_ts = BASE_T + 8 * 3600.0
        src.quotes = {"A": [make_quote("A", [
            ("binance", -0.5, 1.0, 1.0, 1.0, next_long_ts),
            ("bybit", -0.5, 1.0, 1.0, 1.0, next_short_ts),
        ])]}
        clock.advance(60.0)  # now = BASE_T+60，距多腿结算 160s，TTF 窗口 200s
        logs.clear()
        out2 = eng.run_once()
        act2 = out2["actions"][0]
        deferred_logs = [l for l in logs if "离场保护" in l]
        expect(results, "TTF 集成：资费翻转为亏损应 CLOSE 但落在收益腿保护窗口 → 普通离场延后、持仓保留、不发平仓单",
               act2.type == "CLOSE" and "资费翻转为亏损" in act2.reason
               and out2["reports"] == []
               and len(store.positions) == 1 and len(store.trades) == 0
               and any("收益腿" in l and "多腿 binance" in l and "普通/轮换离场延后" in l
                       for l in deferred_logs),
               f"{act2.type} reason={act2.reason} deferred={deferred_logs[:1]}")

        alerts = FakeAlerts()
        eng.alerts = alerts
        clients["bybit"].positions[pos.short_symbol] = 0.0   # 模拟空腿被强平/ADL
        eng.run_guard_once()
        expect(results, "TTF 保护期间紧急风控仍立即双腿市价平仓并触发 CRITICAL 告警（不受 TTF 限制）",
               len(store.positions) == 0 and len(store.trades) == 1
               and is_flat(clients)
               and any(k == "emergency-A" and lvl == "CRITICAL" for k, lvl, _t in alerts.items),
               f"pos={len(store.positions)} trades={len(store.trades)} alerts={[(k, l) for k, l, _ in alerts.items]}")


# ====================================================================== 8.5 旧状态结算时间迁移
def scenario_legacy_settlement_infer(results: list[bool]) -> None:
    print("\n优化 8.5：旧版状态缺少 next_funding_* 时，刷新能补认开仓后已发生的结算")
    with tempfile.TemporaryDirectory() as tmp, settings_override(
            ENTRY_BLACKLIST_COINS=[], ENTRY_BLACKLIST_SYMBOLS=[], EXIT_SETTLE_PRE_S=60.0,
            EXIT_SETTLE_POST_S=180.0):
        entry = BASE_T + 26 * 60.0          # 基准小时 +26m 开仓
        clock = Clock(entry + 9 * 60.0)     # +35m：尚未到下一个整点结算
        eng, src, clients, store, _logs = build_engine(tmp, clock)
        pos = make_position("GALA", "binance", "bybit", qty_long=250.0, qty_short=250.0,
                            entry_ts=entry,
                            entry_price_long=0.001002, entry_price_short=0.0009914,
                            entry_price_gap_pct=-1.0579,
                            funding_interval_long_h=8.0, funding_interval_short_h=8.0,
                            next_funding_long_ts=0.0, next_funding_short_ts=0.0,
                            last_settlement_long_ts=0.0, last_settlement_short_ts=0.0,
                            last_long_rate_8h_pct=None, last_short_rate_8h_pct=None)
        pos.notional_usd = 250.0
        store.positions = [pos]

        # 结算前刷新：反推的上一周期早于 entry_ts，不能误记为已结算
        src.quotes = {"GALA": [make_quote("GALA", [("binance", -1.0, 1.0, 1.0, 8.0, BASE_T + 2 * 3600.0),
                                                   ("bybit", 0.0, 1.0, 1.0, 1.0, BASE_T + 3600.0)])]}
        eng._refresh_positions(clock.now())
        expect(results, "结算前刷新旧状态：不误记已结算，仍等待结算",
               pos.last_settlement_long_ts == 0.0 and pos.last_settlement_short_ts == 0.0
               and not funding_both_legs_settled(pos),
               f"last={pos.last_settlement_long_ts}/{pos.last_settlement_short_ts} "
               f"next={pos.next_funding_long_ts}/{pos.next_funding_short_ts}")

        # 结算后重启：旧状态仍为 next=0，且空腿周期已由 8h 变为 1h
        pos.next_funding_long_ts = 0.0
        pos.next_funding_short_ts = 0.0
        pos.funding_interval_short_h = 8.0
        pos.last_settlement_long_ts = 0.0
        pos.last_settlement_short_ts = 0.0
        now1 = BASE_T + 2 * 3600.0 + 65 * 60.0   # 结算后 65 分钟
        src.quotes = {"GALA": [make_quote("GALA", [("binance", -1.0, 1.0, 1.0, 8.0, BASE_T + 10 * 3600.0),
                                                   ("bybit", 0.0, 1.0, 1.0, 1.0, BASE_T + 4 * 3600.0)])]}
        eng._refresh_positions(now1)
        expect(results, "结算后重启旧状态：按当前周期反推 08:00 多腿与 09:00 空腿已结算，并记录周期变化",
               abs(pos.last_settlement_long_ts - (BASE_T + 2 * 3600.0)) < 1e-6
               and abs(pos.last_settlement_short_ts - (BASE_T + 3 * 3600.0)) < 1e-6
               and pos.next_funding_long_ts == BASE_T + 10 * 3600.0
               and pos.next_funding_short_ts == BASE_T + 4 * 3600.0
               and pos.funding_interval_short_h == 1.0 and pos.interval_changed_ts > 0,
               f"last={pos.last_settlement_long_ts}/{pos.last_settlement_short_ts} "
               f"next={pos.next_funding_long_ts}/{pos.next_funding_short_ts} iv={pos.funding_interval_long_h}/"
               f"{pos.funding_interval_short_h}")

        # 补认结算后：当前时薪约 $0.3125/h，更优候选约 $0.47/h → 应 ROTATE 而非继续等 16:00
        cand = make_opp("DIA", "binance", -3.3, "bybit", -1.6, price=1.0, price_gap=-0.3)
        actions = eng.policy.decide(positions=[pos], opps=[cand], store=store, now=now1)
        act = actions[0]
        expect(results, "旧状态补认结算后可立即比较时薪：更优候选 → ROTATE（不再空等下一 8h 结算）",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "DIA"
               and act.current_hourly_usd is not None and act.current_hourly_usd > 0.3
               and act.best_hourly_usd is not None and act.best_hourly_usd > act.current_hourly_usd,
               f"{act.type} {act.reason}")


# ====================================================================== 9 客户端幂等/超时/结果不明
def _okx_client():
    c = FakeOkx("key", "secret", "pass", timeout=9.0, order_timeout=2.5)
    c._pos_mode = "net_mode"
    return c


class FakeBinance(BinanceClient):
    def _sync_time(self) -> None:
        self._offset = 0.0

    def __init__(self, *args, **kwargs):
        self.reqs = []
        super().__init__(*args, **kwargs)

    def _request(self, method, path, params, signed, timeout=None):
        self.reqs.append({"method": method, "path": path, "params": dict(params),
                          "signed": signed, "timeout": timeout})
        return self.handler(method, path, params, signed, timeout)


class FakeBybit(BybitClient):
    def _sync_time(self) -> None:
        self._offset = 0.0

    def __init__(self, *args, **kwargs):
        self.calls = []
        super().__init__(*args, **kwargs)

    def _call(self, method, path, params=None, timeout=None):
        self.calls.append({"method": method, "path": path, "params": dict(params or {}),
                           "timeout": timeout})
        return self.handler(method, path, params or {}, timeout)


class _FakeReq:
    def __init__(self, *args, **kwargs):
        self.reqs = []
        super().__init__(*args, **kwargs)

    def _request(self, method, path, query=None, body=None, signed=False, timeout=None):
        self.reqs.append({"method": method, "path": path, "query": dict(query or {}),
                          "body": dict(body) if isinstance(body, dict) else body,
                          "signed": signed, "timeout": timeout})
        return self.handler(method, path, query, body, signed, timeout)


class FakeGate(_FakeReq, GateClient):
    pass


class FakeBitget(_FakeReq, BitgetClient):
    pass


class FakeOkx(_FakeReq, OkxClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._pos_mode = "net_mode"


def scenario_client_orders(results: list[bool]) -> None:
    print("\n优化 9：五所客户端 clientOrderId 幂等单号 / 下单-查询分离超时 / 结果不明语义")
    # 单号与异常分类
    cid_a = make_client_order_id("L00!")
    cid_b = make_client_order_id("L00")
    expect(results, "make_client_order_id：字母数字、≤24 字符、标签清洗、生成的单号不重复",
           cid_a.isalnum() and len(cid_a) <= 24 and cid_a.startswith("l00")
           and cid_b.startswith("l00") and cid_a != cid_b
           and make_client_order_id("$$").startswith("arb"),
           f"{cid_a} / {cid_b}")
    classify = [
        (TimeoutError("t"), True),
        (ConnectionError("c"), True),
        (requests.exceptions.Timeout("t"), True),
        (requests.exceptions.ConnectionError("c"), True),
        (requests.exceptions.ChunkedEncodingError("x"), True),
        (LiveClientUnavailable("binance /fapi/v1/order HTTP 503: down"), True),
        (LiveClientUnavailable("binance /fapi/v1/order 非 JSON 响应: <html>"), True),
        (LiveClientUnavailable("binance /fapi/v1/order HTTP 400: bad"), False),
        (ValueError("bad request"), False),
    ]
    bad_cls = [(type(e).__name__, str(e), exp, is_uncertain_error(e))
               for e, exp in classify if is_uncertain_error(e) is not exp]
    expect(results, "is_uncertain_error：超时/断连/5xx/非JSON=结果不明；明确 4xx/普通异常=确定失败",
           not bad_cls, str(bad_cls))

    # ---- Binance ----
    b = FakeBinance("key", "secret", timeout=9.0, order_timeout=2.5)
    b.handler = lambda method, path, params, signed, timeout: {
        "orderId": 11, "symbol": params["symbol"], "executedQty": "2.5",
        "avgPrice": "1.2", "status": "FILLED",
    }
    r = b.place_ioc_limit("AUSDT", BUY, 2.5, 1.2, client_order_id="bin_limit")
    rq = b.reqs[-1]
    expect(results, "Binance 限价 IOC：带 newClientOrderId + 使用下单短超时，回填 cid/成交量",
           r.ok and r.filled_qty == 2.5 and r.avg_price == 1.2 and r.client_order_id == "bin_limit"
           and not r.uncertain and rq["params"].get("newClientOrderId") == "bin_limit"
           and rq["params"].get("timeInForce") == "IOC" and rq["timeout"] == 2.5,
           f"ok={r.ok} cid={r.client_order_id} timeout={rq['timeout']}")
    r2 = b.place_ioc_market("AUSDT", SELL, 1.0, client_order_id="bin_mkt")
    expect(results, "Binance 市价单同样带 newClientOrderId 与下单短超时",
           r2.ok and b.reqs[-1]["params"].get("newClientOrderId") == "bin_mkt"
           and b.reqs[-1]["timeout"] == 2.5, str(b.reqs[-1]["params"]))
    b.handler = lambda *a: (_ for _ in ()).throw(requests.exceptions.Timeout("read timeout"))
    rt = b.place_ioc_market("AUSDT", BUY, 1.0, client_order_id="bin_timeout")
    b.handler = lambda *a: (_ for _ in ()).throw(
        LiveClientUnavailable("binance /fapi/v1/order HTTP 400: invalid qty"))
    rj = b.place_ioc_market("AUSDT", BUY, 1.0, client_order_id="bin_reject")
    b.handler = lambda *a: (_ for _ in ()).throw(
        LiveClientUnavailable("binance /fapi/v1/order 非 JSON 响应: <html>"))
    rnj = b.place_ioc_market("AUSDT", BUY, 1.0, client_order_id="bin_nonjson")
    expect(results, "Binance 异常：超时/非JSON=uncertain，明确 4xx=确定失败，均保留 cid",
           rt.uncertain and not rt.ok and rt.client_order_id == "bin_timeout"
           and (not rj.uncertain) and rj.client_order_id == "bin_reject"
           and rnj.uncertain and rnj.client_order_id == "bin_nonjson",
           f"timeout={rt.uncertain} reject={rj.uncertain} nonjson={rnj.uncertain}")

    # Binance 双向持仓模式：下单自动带 positionSide，平多仓 SELL+LONG+reduceOnly
    hb = FakeBinance("key", "secret", timeout=9.0, order_timeout=2.5)

    def hb_handler(method, path, params, signed, timeout):
        if path == "/fapi/v1/positionSide/dual":
            return {"dualSidePosition": True}
        return {"orderId": 12, "symbol": params.get("symbol"), "executedQty": "2.5",
                "avgPrice": "1.2", "status": "FILLED"}

    hb.handler = hb_handler
    ho = hb.place_ioc_limit("AUSDT", BUY, 2.5, 1.2, client_order_id="bin_hedge_open")
    hq = [r for r in hb.reqs if r["path"] == "/fapi/v1/order"][-1]
    hc = hb.place_ioc_market("AUSDT", SELL, 2.5, reduce_only=True, client_order_id="bin_hedge_close")
    hqc = [r for r in hb.reqs if r["path"] == "/fapi/v1/order"][-1]
    expect(results, "Binance 双向持仓模式：开多带 positionSide=LONG；平多 SELL+positionSide=LONG 且不带 reduceOnly",
           ho.ok and hq["params"].get("positionSide") == "LONG"
           and "reduceOnly" not in hq["params"]
           and hc.ok and hqc["params"].get("side") == "SELL"
           and hqc["params"].get("positionSide") == "LONG"
           and "reduceOnly" not in hqc["params"],
           f"open={hq['params']} close={hqc['params']}")

    # ---- Bybit ----
    by = FakeBybit("key", "secret", timeout=9.0, order_timeout=2.5)

    def by_handler(method, path, params, timeout):
        if path == "/v5/order/create":
            return {"orderId": "by-ord-1"}
        if path == "/v5/order/realtime":
            return {"list": [{"cumExecQty": "3", "avgPrice": "2.0", "orderStatus": "Filled"}]}
        raise AssertionError(path)

    by.handler = by_handler
    r = by.place_ioc_limit("AUSDT", BUY, 3.0, 2.0, client_order_id="by_limit")
    post_call = by.calls[0]
    detail_call = by.calls[1]
    expect(results, "Bybit 限价 IOC：orderLinkId/Limit/Ioc/price + 下单短超时，回查用默认查询超时",
           r.ok and r.filled_qty == 3.0 and r.avg_price == 2.0 and r.order_id == "by-ord-1"
           and r.client_order_id == "by_limit" and not r.uncertain
           and post_call["path"] == "/v5/order/create"
           and post_call["params"].get("orderLinkId") == "by_limit"
           and post_call["params"].get("orderType") == "Limit"
           and post_call["params"].get("timeInForce") == "Ioc"
           and post_call["params"].get("price") == "2" and post_call["timeout"] == 2.5
           and detail_call["path"] == "/v5/order/realtime" and detail_call["timeout"] is None,
           f"ok={r.ok} cid={r.client_order_id} post_timeout={post_call['timeout']} "
           f"detail_timeout={detail_call['timeout']}")
    r_mkt = by.place_ioc_market("AUSDT", SELL, 1.0, client_order_id="by_mkt")
    expect(results, "Bybit 市价单同样带 orderLinkId/下单短超时",
           r_mkt.ok and by.calls[2]["params"].get("orderLinkId") == "by_mkt"
           and by.calls[2]["timeout"] == 2.5, str(by.calls[2]))

    by.calls.clear()
    by.handler = lambda method, path, params, timeout: (_ for _ in ()).throw(
        requests.exceptions.Timeout("post timeout"))
    rt = by.place_ioc_limit("AUSDT", BUY, 1.0, 2.0, client_order_id="by_timeout")
    by.handler = lambda method, path, params, timeout: (
        {"orderId": "by-ord-2"} if path == "/v5/order/create" else
        (_ for _ in ()).throw(TimeoutError("detail timeout")))
    rd = by.place_ioc_limit("AUSDT", BUY, 1.0, 2.0, client_order_id="by_detail_fail")
    by.handler = lambda method, path, params, timeout: (_ for _ in ()).throw(
        LiveClientUnavailable("bybit /v5/order/create HTTP 400: bad"))
    rj = by.place_ioc_limit("AUSDT", BUY, 1.0, 2.0, client_order_id="by_reject")
    expect(results, "Bybit 异常：POST 超时=uncertain；已提交但回查失败=uncertain+orderId；明确 4xx=失败",
           rt.uncertain and rt.client_order_id == "by_timeout"
           and rd.uncertain and rd.order_id == "by-ord-2" and rd.client_order_id == "by_detail_fail"
           and "订单已提交但回查失败" in rd.error
           and (not rj.uncertain) and rj.client_order_id == "by_reject",
           f"timeout={rt.uncertain} detail={rd.uncertain} reject={rj.uncertain}")

    # Bybit 对冲模式：首次不带 positionIdx 被明确拒绝后识别并带 positionIdx 重试（仅限明确未下单）
    byh = FakeBybit("key", "secret", timeout=9.0, order_timeout=2.5)

    def byh_handler(method, path, params, timeout):
        if path == "/v5/order/create":
            if "positionIdx" not in params:
                raise LiveClientUnavailable("bybit /v5/order/create retCode=10001 position idx not match position mode")
            return {"orderId": "by-h-" + str(params.get("positionIdx"))}
        if path == "/v5/order/realtime":
            return {"list": [{"cumExecQty": "1", "avgPrice": "2.0", "orderStatus": "Filled"}]}
        raise AssertionError(path)

    byh.handler = byh_handler
    byh.place_ioc_market("AUSDT", BUY, 1.0, client_order_id="by_h_open_long")
    byh.place_ioc_market("AUSDT", SELL, 1.0, reduce_only=True, client_order_id="by_h_close_long")
    byh.place_ioc_market("AUSDT", SELL, 1.0, client_order_id="by_h_open_short")
    byh.place_ioc_market("AUSDT", BUY, 1.0, reduce_only=True, client_order_id="by_h_close_short")
    byh_posts = [c["params"] for c in byh.calls if c["path"] == "/v5/order/create"]
    expect(results, "Bybit 对冲模式：识别 position mode 错误后带 positionIdx 重试，开/平多=1、开/平空=2",
           len(byh_posts) == 5
           and "positionIdx" not in byh_posts[0]
           and byh_posts[1].get("positionIdx") == 1 and byh_posts[2].get("positionIdx") == 1
           and byh_posts[2].get("reduceOnly") is True
           and byh_posts[3].get("positionIdx") == 2
           and byh_posts[4].get("positionIdx") == 2 and byh_posts[4].get("reduceOnly") is True,
           f"posts={byh_posts}")

    # ---- Gate ----
    gt = FakeGate("key", "secret", timeout=9.0, order_timeout=2.5)
    gt.handler = lambda method, path, query, body, signed, timeout: {
        "id": "gt-ord-1", "size": 4, "left": 0, "fill_price": "2.5", "status": "finished",
    }
    r = gt.place_ioc_limit("A_USDT", BUY, 4.0, 2.5, client_order_id="gate_limit")
    rq = gt.reqs[-1]
    expect(results, "Gate 限价 IOC：body.text=t-<cid> + 下单短超时，回填 cid/成交量",
           r.ok and r.filled_qty == 4.0 and r.avg_price == 2.5 and r.order_id == "gt-ord-1"
           and r.client_order_id == "gate_limit" and not r.uncertain
           and rq["body"].get("text") == "t-gate_limit" and rq["body"].get("tif") == "ioc"
           and rq["timeout"] == 2.5,
           f"ok={r.ok} cid={r.client_order_id} text={rq['body'].get('text')} timeout={rq['timeout']}")
    r_mkt = gt.place_ioc_market("A_USDT", SELL, 4.0, client_order_id="gate_mkt")
    expect(results, "Gate 市价单同样带 text 幂等单号与下单短超时",
           r_mkt.ok and gt.reqs[-1]["body"].get("text") == "t-gate_mkt"
           and gt.reqs[-1]["body"].get("price") == "0" and gt.reqs[-1]["timeout"] == 2.5,
           str(gt.reqs[-1]["body"]))
    gt.handler = lambda *a: (_ for _ in ()).throw(TimeoutError("gate timeout"))
    rt = gt.place_ioc_limit("A_USDT", BUY, 1.0, 2.0, client_order_id="gate_timeout")
    gt.handler = lambda *a: (_ for _ in ()).throw(
        LiveClientUnavailable("gate /api/v4/futures/usdt/orders HTTP 400: bad"))
    rj = gt.place_ioc_limit("A_USDT", BUY, 1.0, 2.0, client_order_id="gate_reject")
    expect(results, "Gate 异常：超时=uncertain，明确 4xx=确定失败，均保留 cid",
           rt.uncertain and rt.client_order_id == "gate_timeout"
           and (not rj.uncertain) and rj.client_order_id == "gate_reject",
           f"timeout={rt.uncertain} reject={rj.uncertain}")

    # ---- Bitget ----
    bg = FakeBitget("key", "secret", "pass", timeout=9.0, order_timeout=2.5)

    def bg_handler(method, path, query, body, signed, timeout):
        if path == "/api/v3/account/settings":
            return {"holdMode": "one_way_mode"}
        if path == "/api/v3/trade/place-order":
            return {"orderId": "bg-ord-1"}
        if path == "/api/v3/trade/order-info":
            return {"cumExecQty": "4", "avgPrice": "3.0", "orderStatus": "filled"}
        raise AssertionError(path)

    bg.handler = bg_handler
    r = bg.place_ioc_limit("AUSDT", BUY, 4.0, 3.0, client_order_id="bg_limit")
    post_call = [x for x in bg.reqs if x["path"] == "/api/v3/trade/place-order"][-1]
    detail_call = [x for x in bg.reqs if x["path"] == "/api/v3/trade/order-info"][-1]
    expect(results, "Bitget 限价 IOC：clientOid + 下单短超时，回查用默认查询超时",
           r.ok and r.filled_qty == 4.0 and r.avg_price == 3.0 and r.order_id == "bg-ord-1"
           and r.client_order_id == "bg_limit" and not r.uncertain
           and post_call["body"].get("clientOid") == "bg_limit"
           and post_call["body"].get("orderType") == "limit"
           and post_call["body"].get("timeInForce") == "ioc"
           and post_call["timeout"] == 2.5
           and detail_call["path"] == "/api/v3/trade/order-info" and detail_call["timeout"] is None,
           f"ok={r.ok} cid={r.client_order_id} post_timeout={post_call['timeout']} "
           f"detail_timeout={detail_call['timeout']}")
    r_mkt = bg.place_ioc_market("AUSDT", SELL, 1.0, client_order_id="bg_mkt")
    mkt_call = [x for x in bg.reqs if x["path"] == "/api/v3/trade/place-order"][-1]
    expect(results, "Bitget 市价单同样带 clientOid/下单短超时",
           r_mkt.ok and mkt_call["body"].get("clientOid") == "bg_mkt"
           and mkt_call["body"].get("orderType") == "market"
           and mkt_call["timeout"] == 2.5, str(mkt_call["body"]))

    bg.reqs.clear()
    bg.handler = lambda *a: (_ for _ in ()).throw(requests.exceptions.Timeout("bg timeout"))
    rt = bg.place_ioc_market("AUSDT", BUY, 1.0, client_order_id="bg_timeout")
    bg.handler = lambda method, path, query, body, signed, timeout: (
        {"orderId": "bg-ord-2"} if path == "/api/v3/trade/place-order" else
        (_ for _ in ()).throw(TimeoutError("detail timeout")))
    rd = bg.place_ioc_market("AUSDT", BUY, 1.0, client_order_id="bg_detail_fail")
    bg.handler = lambda *a: (_ for _ in ()).throw(
        LiveClientUnavailable("bitget /api/v3/trade/place-order HTTP 400: bad"))
    rj = bg.place_ioc_market("AUSDT", BUY, 1.0, client_order_id="bg_reject")
    expect(results, "Bitget 异常：POST 超时=uncertain；回查失败=uncertain+orderId；明确 4xx=失败",
           rt.uncertain and rt.client_order_id == "bg_timeout"
           and rd.uncertain and rd.order_id == "bg-ord-2" and rd.client_order_id == "bg_detail_fail"
           and "订单已提交但回查失败" in rd.error
           and (not rj.uncertain) and rj.client_order_id == "bg_reject",
           f"timeout={rt.uncertain} detail={rd.uncertain} reject={rj.uncertain}")

    # Bitget 双向(hedge)持仓：下单按开/平与方向带 posSide，不平仓时也正确
    bgh = FakeBitget("key", "secret", "pass", timeout=9.0, order_timeout=2.5)

    def bgh_handler(method, path, query, body, signed, timeout):
        if path == "/api/v3/account/settings":
            return {"holdMode": "hedge_mode"}
        if path == "/api/v3/trade/place-order":
            return {"orderId": "bg-h-ord"}
        if path == "/api/v3/trade/order-info":
            return {"cumExecQty": "4", "avgPrice": "3.0", "orderStatus": "filled"}
        raise AssertionError(path)

    bgh.handler = bgh_handler
    bgh.place_ioc_market("AUSDT", BUY, 4.0, client_order_id="bg_h_open_long")
    bgh.place_ioc_market("AUSDT", SELL, 4.0, reduce_only=True, client_order_id="bg_h_close_long")
    bgh.place_ioc_market("AUSDT", SELL, 4.0, client_order_id="bg_h_open_short")
    bgh.place_ioc_market("AUSDT", BUY, 4.0, reduce_only=True, client_order_id="bg_h_close_short")
    bgh_posts = [x["body"] for x in bgh.reqs if x["path"] == "/api/v3/trade/place-order"]
    expect(results, "Bitget hedge_mode：开多/平多 long，开空/平空 short，且不带 reduceOnly",
           len(bgh_posts) == 4
           and bgh_posts[0].get("side") == "buy" and bgh_posts[0].get("posSide") == "long"
           and "reduceOnly" not in bgh_posts[0]
           and bgh_posts[1].get("side") == "sell" and bgh_posts[1].get("posSide") == "long"
           and "reduceOnly" not in bgh_posts[1]
           and bgh_posts[2].get("side") == "sell" and bgh_posts[2].get("posSide") == "short"
           and "reduceOnly" not in bgh_posts[2]
           and bgh_posts[3].get("side") == "buy" and bgh_posts[3].get("posSide") == "short"
           and "reduceOnly" not in bgh_posts[3],
           f"posts={bgh_posts}")

    # ---- OKX ----
    ox = _okx_client()
    ox.handler = lambda method, path, query, body, signed, timeout: (
        [{"ordId": "ok-ord-1", "sCode": "0", "sMsg": ""}] if path == "/api/v5/trade/order"
        and method == "POST" else
        [{"accFillSz": "6", "avgPx": "2.5", "state": "filled"}])
    r = ox.place_ioc_limit("A-USDT-SWAP", BUY, 6.0, 2.5, client_order_id="ok_limit")
    post_call, detail_call = ox.reqs[0], ox.reqs[1]
    expect(results, "OKX 限价 IOC：clOrdId + 下单短超时，回查用默认查询超时",
           r.ok and r.filled_qty == 6.0 and r.avg_price == 2.5 and r.order_id == "ok-ord-1"
           and r.client_order_id == "ok_limit" and not r.uncertain
           and post_call["body"].get("clOrdId") == "ok_limit"
           and post_call["body"].get("ordType") == "ioc"
           and post_call["timeout"] == 2.5
           and detail_call["path"] == "/api/v5/trade/order" and detail_call["timeout"] is None,
           f"ok={r.ok} cid={r.client_order_id} post_timeout={post_call['timeout']} "
           f"detail_timeout={detail_call['timeout']}")
    r_mkt = ox.place_ioc_market("A-USDT-SWAP", SELL, 1.0, client_order_id="ok_mkt")
    expect(results, "OKX 市价单同样带 clOrdId/下单短超时",
           r_mkt.ok and ox.reqs[2]["body"].get("clOrdId") == "ok_mkt"
           and ox.reqs[2]["body"].get("ordType") == "market"
           and ox.reqs[2]["timeout"] == 2.5, str(ox.reqs[2]["body"]))

    ox.reqs.clear()
    ox.handler = lambda *a: (_ for _ in ()).throw(requests.exceptions.Timeout("okx timeout"))
    rt = ox.place_ioc_market("A-USDT-SWAP", BUY, 1.0, client_order_id="ok_timeout")
    ox.handler = lambda method, path, query, body, signed, timeout: (
        [{"ordId": "ok-ord-2", "sCode": "0"}] if method == "POST" else
        (_ for _ in ()).throw(TimeoutError("detail timeout")))
    rd = ox.place_ioc_market("A-USDT-SWAP", BUY, 1.0, client_order_id="ok_detail_fail")
    ox.handler = lambda method, path, query, body, signed, timeout: (
        [{"sCode": "51008", "sMsg": "insufficient margin"}] if method == "POST" else
        (_ for _ in ()).throw(AssertionError("should not query detail after sCode reject")))
    rj = ox.place_ioc_market("A-USDT-SWAP", BUY, 1.0, client_order_id="ok_reject")
    expect(results, "OKX 异常：POST 超时=uncertain；回查失败=uncertain；sCode 明确拒单=确定失败",
           rt.uncertain and rt.client_order_id == "ok_timeout"
           and rd.uncertain and rd.order_id == "ok-ord-2" and rd.client_order_id == "ok_detail_fail"
           and "订单已提交但回查失败" in rd.error
           and (not rj.uncertain) and rj.client_order_id == "ok_reject"
           and "51008" in rj.error,
           f"timeout={rt.uncertain} detail={rd.uncertain} reject={rj.uncertain} err={rj.error}")

    # OKX 双向持仓：开平多/空用 side+posSide，不携带 reduceOnly
    oxh = FakeOkx("key", "secret", "pass", timeout=9.0, order_timeout=2.5)
    oxh._pos_mode = "long_short_mode"
    oxh.handler = lambda method, path, query, body, signed, timeout: (
        [{"ordId": "ok-h-ord", "sCode": "0", "sMsg": ""}] if path == "/api/v5/trade/order"
        and method == "POST" else
        [{"accFillSz": "6", "avgPx": "2.5", "state": "filled"}])
    oxh.place_ioc_market("A-USDT-SWAP", BUY, 6.0, client_order_id="ok_h_open_long")
    oxh.place_ioc_market("A-USDT-SWAP", SELL, 6.0, reduce_only=True, client_order_id="ok_h_close_long")
    oxh.place_ioc_market("A-USDT-SWAP", SELL, 6.0, client_order_id="ok_h_open_short")
    oxh.place_ioc_market("A-USDT-SWAP", BUY, 6.0, reduce_only=True, client_order_id="ok_h_close_short")
    oxh_posts = [x["body"] for x in oxh.reqs if x["path"] == "/api/v5/trade/order"
                 and x["method"] == "POST"]
    expect(results, "OKX 双向持仓：开多/平多 posSide=long，开空/平空 posSide=short，且不带 reduceOnly",
           len(oxh_posts) == 4
           and oxh_posts[0].get("side") == "buy" and oxh_posts[0].get("posSide") == "long"
           and "reduceOnly" not in oxh_posts[0]
           and oxh_posts[1].get("side") == "sell" and oxh_posts[1].get("posSide") == "long"
           and "reduceOnly" not in oxh_posts[1]
           and oxh_posts[2].get("side") == "sell" and oxh_posts[2].get("posSide") == "short"
           and "reduceOnly" not in oxh_posts[2]
           and oxh_posts[3].get("side") == "buy" and oxh_posts[3].get("posSide") == "short"
           and "reduceOnly" not in oxh_posts[3],
           f"posts={oxh_posts}")


def scenario_client_books_positions(results: list[bool]) -> None:
    print("\n优化 10：五所客户端全量持仓 open_positions 与深度盘口 order_book（对账/深度检查数据源）")
    b = FakeBinance("key", "secret", timeout=9.0, order_timeout=2.5)

    def b_handler(method, path, params, signed, timeout):
        if path == "/fapi/v2/positionRisk":
            return [{"symbol": "AUSDT", "positionAmt": "10"},
                    {"symbol": "AUSDT", "positionAmt": "-2.5"},
                    {"symbol": "BUSDT", "positionAmt": "0"}]
        if path == "/fapi/v1/depth":
            return {"bids": [["1.0", "5"], ["0", "1"]], "asks": [["1.1", "3"]]}
        raise AssertionError(path)

    b.handler = b_handler
    b_pos = b.open_positions()
    b_book = b.order_book("AUSDT", limit=15)
    expect(results, "Binance open_positions 聚合带符号净张数；order_book 过滤无效档位",
           b_pos == {"AUSDT": 7.5} and b_book == ([(1.0, 5.0)], [(1.1, 3.0)])
           and b.reqs[-1]["params"].get("limit") == 15,
           f"pos={b_pos} book={b_book}")
    b.handler = lambda *a: (_ for _ in ()).throw(RuntimeError("net down"))
    expect(results, "Binance 持仓/盘口接口异常：返回 None（由上层 fail-closed）",
           b.open_positions() is None and b.order_book("AUSDT") is None)

    by = FakeBybit("key", "secret", timeout=9.0, order_timeout=2.5)

    def by_handler2(method, path, params, timeout):
        if path == "/v5/position/list":
            return {"list": [
                {"symbol": "AUSDT", "size": "10", "side": "Buy"},
                {"symbol": "BUSDT", "size": "4", "side": "Sell"},
                {"symbol": "CUSDT", "size": "3", "posSide": "short"},
            ]}
        if path == "/v5/market/orderbook":
            return {"b": [["1.0", "5"]], "a": [["1.1", "3"]]}
        raise AssertionError(path)

    by.handler = by_handler2
    by_pos = by.open_positions()
    by_book = by.order_book("AUSDT", limit=15)
    pos_req = next(x for x in by.calls if x["path"] == "/v5/position/list")
    expect(results, "Bybit open_positions 处理 Buy/Sell 与 posSide；order_book 解析 b/a",
           by_pos == {"AUSDT": 10.0, "BUSDT": -4.0, "CUSDT": -3.0}
           and by_book == ([(1.0, 5.0)], [(1.1, 3.0)])
           and pos_req["params"].get("settleCoin") == "USDT" and pos_req["params"].get("limit") == 200,
           f"pos={by_pos} book={by_book}")
    by.handler = lambda *a: (_ for _ in ()).throw(RuntimeError("net down"))
    expect(results, "Bybit 持仓/盘口接口异常：返回 None",
           by.open_positions() is None and by.order_book("AUSDT") is None)

    gt = FakeGate("key", "secret", timeout=9.0, order_timeout=2.5)

    def gt_handler(method, path, query, body, signed, timeout):
        if path.endswith("/positions"):
            return {"positions": [{"contract": "A_USDT", "size": 5},
                                  {"contract": "B_USDT", "size": -2},
                                  {"contract": "C_USDT", "size": 0}]}
        if path.endswith("/order_book"):
            return {"bids": [{"p": "1.0", "s": "5"}], "asks": [[1.1, 3]]}
        raise AssertionError(path)

    gt.handler = gt_handler
    gt_pos = gt.open_positions()
    gt_book = gt.order_book("A_USDT", limit=15)
    expect(results, "Gate open_positions 解析 positions 字典；order_book 兼容 dict/list 档位",
           gt_pos == {"A_USDT": 5.0, "B_USDT": -2.0}
           and gt_book == ([(1.0, 5.0)], [(1.1, 3.0)]), f"pos={gt_pos} book={gt_book}")
    gt.handler = lambda *a: (_ for _ in ()).throw(RuntimeError("net down"))
    expect(results, "Gate 持仓/盘口接口异常：返回 None",
           gt.open_positions() is None and gt.order_book("A_USDT") is None)

    gt2 = FakeGate("key", "secret", timeout=9.0, order_timeout=2.5)

    def gt2_handler(method, path, query, body, signed, timeout):
        if path.endswith("/accounts"):
            return {"in_dual_mode": True, "position_mode": "dual"}
        if "/dual_comp/positions/" in path:
            return [{"contract": "A_USDT", "size": "5", "mode": "dual_long"},
                    {"contract": "A_USDT", "size": "2", "mode": "dual_short"}]
        raise AssertionError(path)

    gt2.handler = gt2_handler
    expect(results, "Gate 双向持仓：position_qty 走 dual_comp 并按 long/short 带符号汇总",
           abs(gt2.position_qty("A_USDT") - 3.0) < 1e-9, str(gt2.position_qty("A_USDT")))

    bg = FakeBitget("key", "secret", "pass", timeout=9.0, order_timeout=2.5)

    def bg_handler2(method, path, query, body, signed, timeout):
        if path == "/api/v3/position/current-position":
            return {"list": [
                {"symbol": "AUSDT", "total": "5", "posSide": "long"},
                {"symbol": "BUSDT", "total": "3", "posSide": "short"},
                {"symbol": "CUSDT", "total": "0", "posSide": "long"},
                {"symbol": "DUSDT", "total": "2", "posSide": "net", "holdSide": "short"},
                {"symbol": "EUSDT", "total": "-4", "posSide": "net"},
            ]}
        if path == "/api/v3/market/orderbook":
            return {"b": [[1.0, 5]], "a": [["1.1", "3"]]}
        raise AssertionError(path)

    bg.handler = bg_handler2
    bg_pos = bg.open_positions()
    bg_book = bg.order_book("AUSDT", limit=15)
    pos_req = next(x for x in bg.reqs if x["path"] == "/api/v3/position/current-position")
    book_req = next(x for x in bg.reqs if x["path"] == "/api/v3/market/orderbook")
    expect(results, "Bitget open_positions 兼容 posSide/holdSide/net 净持仓给符号；order_book 走 UTA v3 orderbook 并解析 b/a",
           bg_pos == {"AUSDT": 5.0, "BUSDT": -3.0, "DUSDT": -2.0, "EUSDT": -4.0}
           and bg_book == ([(1.0, 5.0)], [(1.1, 3.0)])
           and "symbol" not in pos_req["query"]
           and book_req["query"].get("category") == "USDT-FUTURES"
           and book_req["query"].get("symbol") == "AUSDT",
           f"pos={bg_pos} book={bg_book} query={pos_req['query']} book_query={book_req['query']}")
    bg.handler = lambda *a: (_ for _ in ()).throw(RuntimeError("net down"))
    expect(results, "Bitget 持仓/盘口接口异常：返回 None",
           bg.open_positions() is None and bg.order_book("AUSDT") is None)

    ox = _okx_client()

    def ox_handler(method, path, query, body, signed, timeout):
        if path == "/api/v5/account/positions":
            return [{"instId": "A-USDT-SWAP", "pos": "5", "posSide": "net"},
                    {"instId": "B-USDT-SWAP", "pos": "3", "posSide": "short"},
                    {"instId": "C-USDT-SWAP", "pos": "0", "posSide": "long"}]
        if path == "/api/v5/market/books":
            return [{"bids": [["1.0", "5", "0", "1"]], "asks": [["1.1", "3", "0", "1"]]}]
        raise AssertionError(path)

    ox.handler = ox_handler
    ox_pos = ox.open_positions()
    ox_book = ox.order_book("A-USDT-SWAP", limit=15)
    expect(results, "OKX open_positions 解析 net/short；order_book 解析 data[0] 档位",
           ox_pos == {"A-USDT-SWAP": 5.0, "B-USDT-SWAP": -3.0}
           and ox_book == ([(1.0, 5.0)], [(1.1, 3.0)]), f"pos={ox_pos} book={ox_book}")
    ox.handler = lambda *a: (_ for _ in ()).throw(RuntimeError("net down"))
    expect(results, "OKX 持仓/盘口接口异常：返回 None",
           ox.open_positions() is None and ox.order_book("A-USDT-SWAP") is None)


# ====================================================================== 11 订单超时/查单恢复
class _OpenOrderClient(PaperClient):
    """查单返回挂单、撤单返回终态的假客户端，用于覆盖「先撤再查」路径。"""

    def __init__(self, name: str = "gate", *, cancel_fill: float = 0.0) -> None:
        super().__init__(name, price=1.0, latency_ms=0.1, slippage_bps=0.0)
        self.cancel_fill = float(cancel_fill)
        self.cancels: list[str] = []

    def query_order(self, client_order_id: str, symbol: str) -> OrderState:
        return OrderState(found=True, exchange=self.name, symbol=symbol,
                          client_order_id=client_order_id, status="live", qty=1.0,
                          filled_qty=0.0, ts=time.time())

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState:
        self.cancels.append(client_order_id)
        return OrderState(found=True, exchange=self.name, symbol=symbol,
                          client_order_id=client_order_id, status="canceled", qty=1.0,
                          filled_qty=self.cancel_fill,
                          avg_price=1.0 if self.cancel_fill > 0 else 0.0, ts=time.time())


def _paper_pair() -> dict[str, PaperClient]:
    return {
        "binance": PaperClient("binance", price=1.0, latency_ms=0.1, slippage_bps=0.0),
        "bybit": PaperClient("bybit", price=1.0, latency_ms=0.1, slippage_bps=0.0),
    }


def _atomic_pair() -> dict[str, PaperClient]:
    return {
        "binance": PaperClient("binance", price=0.94, latency_ms=0.1, slippage_bps=0.0),
        "gate": PaperClient("gate", price=0.94, latency_ms=0.1, slippage_bps=0.0),
    }


ATOMIC_SYMS = {"binance": "BTWUSDT", "gate": "BTW_USDT"}
ATOMIC_PX = {"binance": 0.94, "gate": 0.94}


def scenario_uncertain_order_recovery(results: list[bool]) -> None:
    print("\n优化 11：订单超时/不确定结果查单恢复（纸面超时模拟 + 原子/分批执行器）")
    # ---- 纸面客户端：回包超时但实际已成交 → 查单确认 ----
    p = PaperClient("binance", price=1.0, latency_ms=0.1, slippage_bps=0.0)
    p.timeout(BUY, filled=True)
    msg = ""
    try:
        p.place_ioc_market("AUSDT", BUY, 2.0, client_order_id="cid_fill_to")
    except TimeoutError as exc:
        msg = str(exc)
    st = p.query_order("cid_fill_to", "AUSDT")
    expect(results, "纸面超时(已成交)：抛 TimeoutError 但实际落账且可按 cid 查到 FILLED",
           "已成交" in msg and st.found and st.kind == "filled" and st.terminal
           and abs(st.filled_qty - 2.0) < 1e-9 and abs(p.position_qty("AUSDT") - 2.0) < 1e-9,
           f"msg={msg} st={st.status} filled={st.filled_qty}")

    # ---- 纸面客户端：请求超时未成交 → 查无此单 → 保留 uncertain ----
    p2 = PaperClient("binance", price=1.0, latency_ms=0.1, slippage_bps=0.0)
    p2.timeout(BUY, filled=False)
    msg2 = ""
    try:
        p2.place_ioc_market("AUSDT", BUY, 2.0, client_order_id="cid_nofill_to")
    except TimeoutError as exc:
        msg2 = str(exc)
    st2 = p2.query_order("cid_nofill_to", "AUSDT")
    pending = OrderResult(ok=False, exchange="binance", symbol="AUSDT", side=BUY, qty=2.0,
                          error="timeout", client_order_id="cid_nofill_to", uncertain=True)
    resolved_pending = resolve_uncertain_order_result(p2, pending, attempts=2, delay=0.0)
    expect(results, "纸面超时(未成交)：查无此单，resolve 保留 uncertain 并注明原因",
           "请求超时" in msg2 and not st2.found and abs(p2.position_qty("AUSDT")) < 1e-12
           and resolved_pending.uncertain and "查单未确认（查无此单）" in resolved_pending.error,
           f"found={st2.found} err={resolved_pending.error}")

    # ---- 缺少 cid / 挂单先撤再查 ----
    no_cid = OrderResult(ok=False, exchange="binance", symbol="AUSDT", side=BUY, qty=1.0,
                         error="timeout", uncertain=True)
    r_nocid = resolve_uncertain_order_result(p2, no_cid, attempts=1, delay=0.0)
    open_client = _OpenOrderClient("gate", cancel_fill=0.0)
    r_open = resolve_uncertain_order_result(
        open_client, OrderResult(ok=False, exchange="gate", symbol="AUSDT", side=SELL, qty=1.0,
                                 error="timeout", client_order_id="cid_open", uncertain=True),
        attempts=1, delay=0.0)
    open_partial = _OpenOrderClient("gate", cancel_fill=0.4)
    r_partial = resolve_uncertain_order_result(
        open_partial, OrderResult(ok=False, exchange="gate", symbol="AUSDT", side=SELL, qty=1.0,
                                  error="timeout", client_order_id="cid_open_p", uncertain=True),
        attempts=1, delay=0.0)
    expect(results, "查单确认：缺 cid 保留 uncertain；挂单先撤再查（撤单未成交/部分成交）",
           r_nocid.uncertain and "缺少幂等单号" in r_nocid.error
           and open_client.cancels == ["cid_open"] and not r_open.uncertain and not r_open.ok
           and "查单确认未成交（canceled）" in r_open.error
           and open_partial.cancels == ["cid_open_p"] and not r_partial.uncertain and r_partial.ok
           and abs(r_partial.filled_qty - 0.4) < 1e-9 and abs(r_partial.avg_price - 1.0) < 1e-9,
           f"nocid={r_nocid.uncertain} cancels={open_client.cancels} partial={r_partial.filled_qty}")

    # ---- 分批执行器：首腿回包超时但已成交 → 查单恢复并继续后续批次 ----
    c = _paper_pair()
    c["binance"].timeout(BUY, filled=True)
    ex = ScaledHedgeExecutor(c, batches=2, slip_tol_pct=0.3, batch_tol_bps=10.0, retries=0,
                             pause_s=0.0, hard_limit=0.5, logger=lambda *_: None)
    rep = ex.execute("A", "binance", "bybit", 100.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 1.0, "bybit": 1.0})
    b0 = rep.batches[0] if rep.batches else None
    expect(results, "分批执行器：批1多头回包超时但已成交，查单确认后继续批2并保持币数对齐",
           rep.state == HEDGED and rep.filled_batches == 2 and len(rep.batches) == 2
           and b0 is not None and b0.long_result is not None and not b0.long_result.uncertain
           and abs(b0.long_result.filled_qty - 50.0) < 1e-9
           and abs(rep.filled_qty_base_long - 100.0) < 1e-9
           and abs(rep.filled_qty_base_short - 100.0) < 1e-9
           and abs(c["binance"].position_qty("AUSDT") - 100.0) < 1e-9
           and abs(c["bybit"].position_qty("AUSDT") + 100.0) < 1e-9
           and not c["binance"].timeout_plan.get(BUY),
           f"state={rep.state} batches={len(rep.batches)} pos_long={c['binance'].position_qty('AUSDT')} "
           f"pos_short={c['bybit'].position_qty('AUSDT')} detail={rep.detail}")

    # ---- 分批执行器：请求超时未成交 → 查无此单 → UNCERTAIN，禁止重试/回撤 ----
    c = _paper_pair()
    c["binance"].timeout(BUY, filled=False)
    ex = ScaledHedgeExecutor(c, batches=2, slip_tol_pct=0.3, batch_tol_bps=10.0, retries=0,
                             pause_s=0.0, hard_limit=0.5, logger=lambda *_: None)
    rep = ex.execute("A", "binance", "bybit", 100.0,
                     symbol_map={"binance": "AUSDT", "bybit": "AUSDT"},
                     price_map={"binance": 1.0, "bybit": 1.0})
    b0 = rep.batches[0] if rep.batches else None
    expect(results, "分批执行器：批1多头请求超时未成交且查无此单 → UNCERTAIN，不重试/不回撤/不开批2",
           rep.state == UNCERTAIN and len(rep.batches) == 1 and b0 is not None
           and b0.state == B_UNCERTAIN and "禁止自动重试/回撤" in b0.detail
           and "查单未确认（查无此单）" in b0.detail
           and abs(c["binance"].position_qty("AUSDT")) < 1e-12
           and abs(c["bybit"].position_qty("AUSDT") + 50.0) < 1e-9
           and len(c["binance"].calls) == 0 and len(c["bybit"].calls) == 1,
           f"state={rep.state} batches={len(rep.batches)} detail={rep.detail} "
           f"bin_calls={len(c['binance'].calls)} by_calls={len(c['bybit'].calls)}")

    # ---- 原子执行器开仓：回包超时但已成交 → 查单恢复 HEDGED ----
    c = _atomic_pair()
    c["binance"].timeout(BUY, filled=True)
    ex = AtomicHedgeExecutor(c, hard_limit=0.5, leg_timeout=1.0, logger=lambda *_: None)
    rep = ex.execute("BTW", "binance", "gate", 200.0, symbol_map=ATOMIC_SYMS, price_map=ATOMIC_PX)
    q = 200.0 / 0.94
    expect(results, "原子执行器：多头回包超时但已成交，查单确认后判定 HEDGED 且两腿对齐",
           rep.state == HEDGED and rep.long_result is not None and not rep.long_result.uncertain
           and abs(rep.long_result.filled_qty - q) < 1e-6
           and abs(c["binance"].position_qty("BTWUSDT") - q) < 1e-6
           and abs(c["gate"].position_qty("BTW_USDT") + q) < 1e-6
           and rep.residual_qty < 1e-6,
           f"state={rep.state} detail={rep.detail} net={rep.residual_qty}")

    # ---- 原子执行器开仓：请求超时未成交 → UNCERTAIN，不盲目回撤空头 ----
    c = _atomic_pair()
    c["binance"].timeout(BUY, filled=False)
    ex = AtomicHedgeExecutor(c, hard_limit=0.5, leg_timeout=1.0, logger=lambda *_: None)
    rep = ex.execute("BTW", "binance", "gate", 200.0, symbol_map=ATOMIC_SYMS, price_map=ATOMIC_PX)
    expect(results, "原子执行器：多头请求超时未成交且查无此单 → UNCERTAIN，禁止自动重试/回撤",
           rep.state == UNCERTAIN and "禁止自动重试/回撤" in rep.detail
           and "查单未确认（查无此单）" in rep.detail and not rep.unwind
           and abs(c["binance"].position_qty("BTWUSDT")) < 1e-12
           and abs(c["gate"].position_qty("BTW_USDT") + q) < 1e-6,
           f"state={rep.state} detail={rep.detail} short_pos={c['gate'].position_qty('BTW_USDT')}")

    # ---- 原子执行器平仓：回包超时但已成交 → 查单恢复 CLOSED ----
    c = _atomic_pair()
    ex = AtomicHedgeExecutor(c, hard_limit=0.5, leg_timeout=1.0, logger=lambda *_: None)
    ex.execute("BTW", "binance", "gate", 200.0, symbol_map=ATOMIC_SYMS, price_map=ATOMIC_PX)
    c["binance"].timeout(SELL, filled=True)
    cr = ex.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT")
    expect(results, "原子执行器平仓：多头回包超时但实际已成交，查单确认后 CLOSED",
           cr.state == CLOSED and cr.long_close is not None and not cr.long_close.uncertain
           and cr.long_close.filled and abs(cr.residual_long) < 1e-9
           and abs(cr.residual_short) < 1e-9
           and abs(c["binance"].position_qty("BTWUSDT")) < 1e-9
           and abs(c["gate"].position_qty("BTW_USDT")) < 1e-9,
           f"state={cr.state} res_long={cr.residual_long} res_short={cr.residual_short} detail={cr.detail}")

    # ---- 原子执行器平仓：请求超时未成交 → 查无此单 → CLOSE_NAKED，禁止自动补单 ----
    c = _atomic_pair()
    ex = AtomicHedgeExecutor(c, hard_limit=0.5, leg_timeout=1.0, logger=lambda *_: None)
    ex.execute("BTW", "binance", "gate", 200.0, symbol_map=ATOMIC_SYMS, price_map=ATOMIC_PX)
    calls_before = len(c["binance"].calls)
    c["binance"].timeout(SELL, filled=False)
    cr = ex.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT")
    expect(results, "原子执行器平仓：多头请求超时未成交且查无此单 → CLOSE_NAKED，禁止盲目补单需人工核对",
           cr.state == CLOSE_NAKED and "平仓下单结果不明（long 腿）" in cr.detail
           and "禁止自动补单" in cr.detail and "需人工核对" in cr.detail
           and cr.long_close is not None and cr.long_close.uncertain
           and "查单未确认（查无此单）" in cr.long_close.error
           and not cr.retries and len(c["binance"].calls) == calls_before
           and abs(cr.residual_long - q) < 1e-6 and abs(cr.residual_short) < 1e-9,
           f"state={cr.state} detail={cr.detail} retries={len(cr.retries)}")

    # ---- 原子执行器分级减仓：请求超时未成交 → PARTIAL_UNCERTAIN，无市价补单/回撤 ----
    c = _atomic_pair()
    ex = AtomicHedgeExecutor(c, hard_limit=0.5, leg_timeout=1.0, logger=lambda *_: None)
    ex.execute("BTW", "binance", "gate", 200.0, symbol_map=ATOMIC_SYMS, price_map=ATOMIC_PX)
    calls_before = len(c["binance"].calls)
    c["binance"].timeout(SELL, filled=False)
    pr = ex.close_partial("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT", close_fraction=0.3,
                          fallback_price_long=0.94, fallback_price_short=0.94)
    expect(results, "原子执行器分级减仓：多头请求超时未成交 → PARTIAL_UNCERTAIN，禁止补单/回撤",
           pr.state == PARTIAL_UNCERTAIN and "分级减仓下单结果不明" in pr.detail
           and "禁止自动补单/回撤" in pr.detail and "需人工核对" in pr.detail
           and not pr.fallback_results and not pr.retries
           and len(c["binance"].calls) == calls_before
           and abs(c["binance"].position_qty("BTWUSDT") - q) < 1e-6
           and abs(c["gate"].position_qty("BTW_USDT") + q * 0.7) < 1e-6,
           f"state={pr.state} detail={pr.detail} fb={len(pr.fallback_results)} retries={len(pr.retries)}")


# ====================================================================== 12b 普通平仓限价IOC优先
class _RecordingCloseClient(PaperClient):
    """记录平仓实际走的是 IOC 限价还是市价，并可自定义执行侧盘口。"""

    def __init__(self, name: str, price: float = 0.94, bid: float | None = None,
                 ask: float | None = None, latency_ms: float = 0.1) -> None:
        super().__init__(name, price=price, latency_ms=latency_ms, slippage_bps=0.0)
        self.exec_bid = price if bid is None else float(bid)
        self.exec_ask = price if ask is None else float(ask)
        self.limit_orders: list[tuple[str, float, float]] = []
        self.market_orders: list[tuple[str, float]] = []

    def execution_best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        return self.exec_bid, self.exec_ask

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        self.limit_orders.append((side, qty, price))
        return super().place_ioc_limit(symbol, side, qty, price, reduce_only, client_order_id)

    def place_ioc_market(self, symbol: str, side: str, qty: float,
                         reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        self.market_orders.append((side, qty))
        return super().place_ioc_market(symbol, side, qty, reduce_only, client_order_id)


class _NoBboCloseClient(_RecordingCloseClient):
    def execution_best_bid_ask(self, symbol: str):
        return None

    def best_bid_ask(self, symbol: str):
        return None


def _close_pair_clients(cls=_RecordingCloseClient, **kw) -> dict[str, PaperClient]:
    c_l = cls("binance", **kw)
    c_s = cls("gate", **kw)
    c_l.positions["BTWUSDT"] = 100.0
    c_s.positions["BTW_USDT"] = -100.0
    return {"binance": c_l, "gate": c_s}


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows: list[dict] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception:  # noqa: BLE001
            continue
        if isinstance(obj, dict):
            rows.append(obj)
    return rows


def scenario_close_limit_first(results: list[bool]) -> None:
    print("\n优化 12b：普通平仓 执行侧盘口 IOC 限价优先 + 滑点封顶 + 限价刷新 + 市价兜底")
    limit_cfg = dict(CLOSE_LIMIT_FIRST=True, CLOSE_LIMIT_SLIPPAGE_BPS=5.0,
                     CLOSE_LIMIT_RETRIES=1, CLOSE_LIMIT_RETRY_PAUSE_S=0.01)

    # 1) 正常盘口：两腿按 bid*(1-tol) / ask*(1+tol) 并发限价成交，不走市价
    with settings_override(**limit_cfg):
        c = _close_pair_clients(bid=0.940, ask=0.942)
        c["binance"].price = 0.941
        c["gate"].price = 0.941
        ex = AtomicHedgeExecutor(c, hard_limit=2.0, leg_timeout=1.0, logger=lambda *_: None)
        cr = ex.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT")
        lp_l = 0.940 * (1.0 - 5.0 / 1e4)
        lp_s = 0.942 * (1.0 + 5.0 / 1e4)
        expect(results, "限价优先：两腿均发 reduce-only IOC 限价，价格=执行侧盘口±5bps，零市价兜底",
               cr.state == CLOSED and cr.closed and cr.close_mode == "limit_first"
               and cr.long_limit_price == lp_l and cr.short_limit_price == lp_s
               and len(c["binance"].limit_orders) == 1 and len(c["gate"].limit_orders) == 1
               and not c["binance"].market_orders and not c["gate"].market_orders
               and c["binance"].limit_orders[0][0] == SELL and c["binance"].limit_orders[0][2] == lp_l
               and c["gate"].limit_orders[0][0] == BUY and c["gate"].limit_orders[0][2] == lp_s
               and not cr.retries and cr.limit_retry_count == 0 and cr.market_fallback_count == 0
               and abs(cr.residual_long) < 1e-9 and abs(cr.residual_short) < 1e-9
               and "模式 限价IOC优先" in cr.summary(),
               f"state={cr.state} lp={cr.long_limit_price:g}/{cr.short_limit_price:g} "
               f"lim={len(c['binance'].limit_orders)}/{len(c['gate'].limit_orders)} "
               f"mkt={len(c['binance'].market_orders)}/{len(c['gate'].market_orders)}")

    # 2) 两腿限价均不成交：刷新盘口再限价重试 1 次 → 仍不成交 → 市价兜底补齐
    with settings_override(**limit_cfg):
        c = _close_pair_clients()
        c["binance"].fail_limit = True
        c["gate"].fail_limit = True
        ex = AtomicHedgeExecutor(c, hard_limit=2.0, leg_timeout=1.0, logger=lambda *_: None)
        cr = ex.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT")
        fails = [r for r in cr.retries if not r.ok]
        mkt_fills = [r for r in cr.retries if r.ok and r.filled and r.avg_price > 0]
        expect(results, "两腿限价未成交：每腿限价重试 1 次后转市价 reduce-only 补齐，状态 CLOSED 残余 0",
               cr.state == CLOSED and cr.closed and cr.close_mode == "limit_first"
               and cr.limit_retry_count == 2 and cr.market_fallback_count == 2
               and len(c["binance"].limit_orders) == 2 and len(c["gate"].limit_orders) == 2
               and len(c["binance"].market_orders) == 1 and len(c["gate"].market_orders) == 1
               and len(cr.retries) == 4 and len(fails) == 2 and len(mkt_fills) == 2
               and all(r.error == "PAPER_LIMIT_NO_FILL" for r in fails)
               and abs(cr.residual_long) < 1e-9 and abs(cr.residual_short) < 1e-9,
               f"state={cr.state} limit_retry={cr.limit_retry_count} fallback={cr.market_fallback_count} "
               f"retries={[(r.ok, r.filled, r.error) for r in cr.retries]}")

    # 3) 仅空腿限价不成交：另一腿已限价成交，空腿限价重试后仅它转市价补齐
    with settings_override(**limit_cfg):
        c = _close_pair_clients()
        c["gate"].fail_limit = True
        ex = AtomicHedgeExecutor(c, hard_limit=2.0, leg_timeout=1.0, logger=lambda *_: None)
        cr = ex.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT")
        expect(results, "单腿限价未成交：多头腿限价成交，空腿限价重试 1 次后单腿市价补齐，仍等币数归零",
               cr.state == CLOSED and cr.closed
               and cr.long_close is not None and cr.long_close.filled
               and cr.short_close is not None and not cr.short_close.ok
               and cr.limit_retry_count == 1 and cr.market_fallback_count == 1
               and len(c["binance"].limit_orders) == 1 and not c["binance"].market_orders
               and len(c["gate"].limit_orders) == 2 and len(c["gate"].market_orders) == 1
               and len(cr.retries) == 2 and not cr.retries[0].ok and cr.retries[1].ok
               and abs(cr.residual_long) < 1e-9 and abs(cr.residual_short) < 1e-9,
               f"state={cr.state} limit_retry={cr.limit_retry_count} fallback={cr.market_fallback_count} "
               f"retries={[(r.ok, r.filled, r.error) for r in cr.retries]}")

    # 4) 执行侧盘口不可用（两腿都无法取价）：不阻塞平仓，首轮直接市价兜底
    with settings_override(**limit_cfg):
        c = _close_pair_clients(cls=_NoBboCloseClient)
        ex = AtomicHedgeExecutor(c, hard_limit=2.0, leg_timeout=1.0, logger=lambda *_: None)
        cr = ex.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT")
        expect(results, "执行侧盘口缺失：限价价=0 时首轮自动降级市价，仍全部平干净",
               cr.state == CLOSED and cr.closed and cr.close_mode == "limit_first"
               and cr.limit_retry_count == 0 and cr.market_fallback_count == 2
               and not c["binance"].limit_orders and not c["gate"].limit_orders
               and len(c["binance"].market_orders) == 1 and len(c["gate"].market_orders) == 1
               and abs(cr.residual_long) < 1e-9 and abs(cr.residual_short) < 1e-9,
               f"state={cr.state} limit_retry={cr.limit_retry_count} fallback={cr.market_fallback_count}")

    # 5) 纯市价模式（prefer_limit=False 或配置关闭）：只发市价单
    with settings_override(**{**limit_cfg, "CLOSE_LIMIT_FIRST": False}):
        c = _close_pair_clients()
        ex = AtomicHedgeExecutor(c, hard_limit=2.0, leg_timeout=1.0, logger=lambda *_: None)
        cr_cfg = ex.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT")
        c2 = _close_pair_clients()
        ex2 = AtomicHedgeExecutor(c2, hard_limit=2.0, leg_timeout=1.0, logger=lambda *_: None)
        cr_arg = ex2.close_position("BTW", "binance", "BTWUSDT", "gate", "BTW_USDT",
                                    prefer_limit=False)
        expect(results, "CLOSE_LIMIT_FIRST=false / prefer_limit=False：纯市价 reduce-only，无任何限价单",
               cr_cfg.state == CLOSED and cr_cfg.close_mode == "market"
               and cr_arg.state == CLOSED and cr_arg.close_mode == "market"
               and not c["binance"].limit_orders and not c["gate"].limit_orders
               and len(c["binance"].market_orders) == 1 and len(c["gate"].market_orders) == 1
               and cr_cfg.limit_retry_count == 0 and cr_cfg.market_fallback_count == 0
               and "模式 市价" in cr_cfg.summary(),
               f"cfg=({cr_cfg.close_mode},{cr_cfg.limit_retry_count},{cr_cfg.market_fallback_count}) "
               f"arg={cr_arg.close_mode}")

    # 6) 引擎普通平仓：默认限价优先，成交均价/已实现盈亏与账本审计 exit_orders 一致
    with settings_override(**limit_cfg), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=2.0)
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        pos = store.positions[0]
        clock.advance(60)
        limit_hits: list[tuple[str, str, float]] = []
        market_hits: list[str] = []
        for name in ("binance", "bybit"):
            cli = clients[name]
            orig_lim = cli.place_ioc_limit
            orig_mkt = cli.place_ioc_market

            def wrap_lim(symbol, side, qty, price, reduce_only=False, client_order_id="",
                         _cli=cli, _name=name, _orig=orig_lim):
                limit_hits.append((_name, side, float(price)))
                return _orig(symbol, side, qty, price, reduce_only=reduce_only,
                             client_order_id=client_order_id)

            def wrap_mkt(symbol, side, qty, reduce_only=False, client_order_id="",
                         _name=name, _orig=orig_mkt):
                market_hits.append(_name)
                return _orig(symbol, side, qty, reduce_only=reduce_only,
                             client_order_id=client_order_id)

            cli.place_ioc_limit = wrap_lim
            cli.place_ioc_market = wrap_mkt
        src.opps = []
        src.quotes = {"A": [make_quote("A", [("binance", -2.0, 1.0), ("bybit", -2.0, 1.0)])]}
        out = eng.run_once()
        rep = out["reports"][0]
        trade = store.trades[-1] if store.trades else {}
        rows = _read_jsonl(Path(tmp) / "audit" / LEDGER_FILE)
        ev = next((r for r in rows if r.get("type") == "CLOSE"), {})
        eo = (ev.get("data") or {}).get("exit_orders") or {}
        expect(results, "引擎普通平仓：默认限价优先并发下单，零市价单，两腿残余清零并记账",
               rep.state == CLOSED and rep.closed and rep.close_mode == "limit_first"
               and len(limit_hits) == 2 and not market_hits
               and {h[0] for h in limit_hits} == {"binance", "bybit"}
               and {h[1] for h in limit_hits} == {SELL, BUY}
               and len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1,
               f"state={rep.state} limit={limit_hits} market={market_hits} pos={len(store.positions)}")
        expect(results, "引擎已实现价用限价成交均价：多腿≈0.9998 / 空腿≈1.0002（taker 滑点模型不变）",
               abs(float(trade.get("exit_price_long", 0)) - 0.9998) < 1e-9
               and abs(float(trade.get("exit_price_short", 0)) - 1.0002) < 1e-9,
               f"exit_long={trade.get('exit_price_long')} exit_short={trade.get('exit_price_short')}")
        expect(results, "审计 CLOSE exit_orders 记录模式/限价/重试/兜底计数，且账本哈希链有效",
               ev.get("type") == "CLOSE"
               and eo.get("mode") == "limit_first"
               and abs(float(eo.get("long_limit_price", 0)) - 0.9995) < 1e-9
               and abs(float(eo.get("short_limit_price", 0)) - 1.0005) < 1e-9
               and eo.get("limit_retries") == 0 and eo.get("market_fallbacks") == 0
               and set(eo) >= {"long", "short", "retries"}
               and eng.ledger.verify()["ok"] is True,
               f"exit_orders={ {k: v for k, v in eo.items() if k not in ('long', 'short', 'retries')} }")

    # 7) 紧急风控：即使全局 CLOSE_LIMIT_FIRST=True 也必须纯市价立即平仓
    with settings_override(**limit_cfg), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=2.0)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        pos = store.positions[0]
        clock.advance(60)
        limit_hits: list[str] = []
        for name in ("binance", "bybit"):
            cli = clients[name]
            orig_lim = cli.place_ioc_limit

            def forbid_lim(symbol, side, qty, price, reduce_only=False, client_order_id="",
                           _name=name, _orig=orig_lim):
                limit_hits.append(_name)
                return _orig(symbol, side, qty, price, reduce_only=reduce_only,
                             client_order_id=client_order_id)

            cli.place_ioc_limit = forbid_lim
        rep = eng._emergency_close(pos, clock.now(), "测试紧急纯市价")
        expect(results, "紧急风控始终纯市价：不调用任何限价单，平仓完成并清仓/停机状态收敛",
               rep.closed and rep.close_mode == "market" and not limit_hits
               and len(store.positions) == 0 and is_flat(clients)
               and any("纯市价" in l for l in logs),
               f"state={rep.state} mode={rep.close_mode} limit_hits={limit_hits} "
               f"pos={len(store.positions)}")

    # 8) --reset-state 保护：实盘（非 DRY_RUN 且非 SANDBOX）拒绝且不删状态文件
    with tempfile.TemporaryDirectory() as tmp:
        p = Path(tmp) / "state.json"
        p.write_text("{}", encoding="utf-8")
        buf = io.StringIO()
        orig_build = engine_mod.build_clients
        orig_clock = engine_mod.clock_sync.bootstrap_from_settings

        def _forbid(*_a, **_kw):
            raise AssertionError("实盘 --reset-state 必须在构建客户端/校准时钟前被拒绝")

        engine_mod.build_clients = _forbid
        engine_mod.clock_sync.bootstrap_from_settings = _forbid
        try:
            with settings_override(DRY_RUN=False, SANDBOX=False), redirect_stderr(buf):
                allowed_live = engine_mod.reset_state_allowed()
                rc = engine_mod.main(["--state", str(p), "--reset-state", "--no-log-file"])
        finally:
            engine_mod.build_clients = orig_build
            engine_mod.clock_sync.bootstrap_from_settings = orig_clock
        expect(results, "实盘 --reset-state 被拒绝（不触网/不删状态文件），纸面或模拟盘才允许",
               rc == 2 and p.exists() and "拒绝 --reset-state" in buf.getvalue()
               and allowed_live is False,
               f"rc={rc} exists={p.exists()} err={buf.getvalue().strip()}")
    with settings_override(DRY_RUN=True, SANDBOX=False):
        dry_ok = engine_mod.reset_state_allowed()
    with settings_override(DRY_RUN=False, SANDBOX=True):
        sb_ok = engine_mod.reset_state_allowed()
    expect(results, "reset_state_allowed：DRY_RUN 或 SANDBOX 任一为 true 即允许", dry_ok is True and sb_ok is True)


# ====================================================================== 13 五所查单/撤单
def scenario_client_query_cancel(results: list[bool]) -> None:
    print("\n优化 12：五所客户端按幂等单号查单 / 撤单归一化（订单状态机数据源）")
    # ---- Binance ----
    b = FakeBinance("key", "secret", timeout=5.0)

    def b_q(method, path, params, signed, timeout):
        if method == "GET":
            return {"orderId": 321, "symbol": params["symbol"], "clientOrderId": "cid_bin_q",
                    "status": "FILLED", "origQty": "10", "executedQty": "10",
                    "avgPrice": "2.5", "reduceOnly": False}
        return {"orderId": 321, "symbol": params["symbol"], "clientOrderId": "cid_bin_q",
                "status": "CANCELED", "origQty": "10", "executedQty": "0",
                "avgPrice": "0", "reduceOnly": True}

    b.handler = b_q
    st = b.query_order("cid_bin_q", "AUSDT")
    q_req = b.reqs[-1]
    stc = b.cancel_order("cid_bin_q", "AUSDT")
    c_req = b.reqs[-1]
    b.handler = lambda *a: (_ for _ in ()).throw(LiveClientUnavailable(
        "binance /fapi/v1/order HTTP 400: {'code': -2013, 'msg': 'Order does not exist.'}"))
    st_nf = b.query_order("missing", "AUSDT")
    expect(results, "Binance 查单/撤单：origClientOrderId、FILLED/CANCELED 归一化、-2013 视为查无此单",
           st.found and st.kind == "filled" and st.terminal and abs(st.filled_qty - 10.0) < 1e-9
           and abs(st.avg_price - 2.5) < 1e-9 and st.order_id == "321"
           and q_req["path"] == "/fapi/v1/order" and q_req["params"].get("origClientOrderId") == "cid_bin_q"
           and stc.found and stc.kind == "canceled" and stc.terminal and stc.reduce_only
           and c_req["method"] == "DELETE" and c_req["params"].get("origClientOrderId") == "cid_bin_q"
           and not st_nf.found,
           f"q={st.kind}/{st.filled_qty} c={stc.kind} nf={st_nf.found}")

    # ---- Bybit ----
    by = FakeBybit("key", "secret", timeout=5.0)

    def by_q(method, path, params, timeout):
        if path == "/v5/order/realtime":
            return {"list": [{"symbol": "AUSDT", "orderLinkId": "cid_by_q", "orderId": "by1",
                              "orderStatus": "Filled", "qty": "5", "cumExecQty": "5",
                              "avgPrice": "3.1", "reduceOnly": True}]}
        if path == "/v5/order/cancel":
            return {}
        raise AssertionError(path)

    by.handler = by_q
    st = by.query_order("cid_by_q", "AUSDT")
    q_call = by.calls[-1]
    stc = by.cancel_order("cid_by_q", "AUSDT")
    c_call = next(c for c in reversed(by.calls) if c["path"] == "/v5/order/cancel")
    by.handler = lambda *a: {"list": []}
    st_nf = by.query_order("missing", "AUSDT")
    expect(results, "Bybit 查单/撤单：orderLinkId、realtime/cancel 路径、空 list 查无此单",
           st.found and st.kind == "filled" and abs(st.filled_qty - 5.0) < 1e-9
           and abs(st.avg_price - 3.1) < 1e-9 and st.reduce_only and st.order_id == "by1"
           and q_call["params"].get("orderLinkId") == "cid_by_q"
           and q_call["params"].get("category") == "linear"
           and stc.found and stc.kind == "filled"
           and c_call["method"] == "POST" and c_call["params"].get("orderLinkId") == "cid_by_q"
           and not st_nf.found,
           f"q={st.kind}/{st.filled_qty} c={stc.kind} nf={st_nf.found}")

    # ---- Gate ----
    gt = FakeGate("key", "secret", timeout=5.0)

    def gt_q(method, path, query, body, signed, timeout):
        if method == "GET":
            if query.get("status") == "open":
                return []
            return [{"id": "g1", "contract": "A_USDT", "text": "t-cid_gt_q", "size": 4,
                     "left": 0, "fill_price": "2.5", "status": "finished",
                     "finish_as": "filled", "is_reduce_only": True}]
        raise AssertionError(path)

    gt.handler = gt_q
    st = gt.query_order("cid_gt_q", "A_USDT")
    stc = gt.cancel_order("cid_gt_q", "A_USDT")

    def gt_cancel(method, path, query, body, signed, timeout):
        if method == "GET":
            return [{"id": "g1", "contract": "A_USDT", "text": "t-cid_gt_q", "size": 4,
                     "left": 4, "fill_price": "0", "status": "open", "is_reduce_only": True}]
        return {"id": "g1", "contract": "A_USDT", "text": "t-cid_gt_q", "size": 4,
                "left": 4, "fill_price": "0", "status": "finished",
                "finish_as": "cancelled", "is_reduce_only": True}

    gt.reqs.clear()
    gt.handler = gt_cancel
    st_open = gt.query_order("cid_gt_q", "A_USDT")
    st_canceled = gt.cancel_order("cid_gt_q", "A_USDT")
    del_call = next(r for r in gt.reqs if r["method"] == "DELETE")
    gt.handler = lambda *a: []
    st_nf = gt.query_order("missing", "A_USDT")
    expect(results, "Gate 查单/撤单：open→finished 列表匹配 t- 前缀单号、撤单 DELETE、查无此单",
           st.found and st.kind == "filled" and abs(st.filled_qty - 4.0) < 1e-9
           and abs(st.avg_price - 2.5) < 1e-9 and st.client_order_id == "cid_gt_q"
           and st.order_id == "g1" and st.reduce_only
           and st_open.kind == "open" and not st_open.terminal
           and st_canceled.kind == "canceled" and st_canceled.terminal
           and del_call["path"].endswith("/orders/g1") and not st_nf.found,
           f"q={st.kind}/{st.filled_qty} open={st_open.kind} c={st_canceled.kind} nf={st_nf.found}")

    # ---- Bitget ----
    bg = FakeBitget("key", "secret", "pass", timeout=5.0)

    def bg_q(method, path, query, body, signed, timeout):
        if path == "/api/v3/trade/order-info":
            return {"orderId": "bg1", "symbol": "AUSDT", "clientOid": "cid_bg_q",
                    "orderStatus": "filled", "qty": "4", "cumExecQty": "4",
                    "avgPrice": "3.0", "reduceOnly": "no"}
        if path == "/api/v3/trade/cancel-order":
            return {}
        raise AssertionError(path)

    bg.handler = bg_q
    st = bg.query_order("cid_bg_q", "AUSDT")
    q1 = bg.reqs[-1]
    st2 = bg.query_order("cid_bg_q", "AUSDT")
    q2 = bg.reqs[-1]
    stc = bg.cancel_order("cid_bg_q", "AUSDT")
    c_req = next(r for r in reversed(bg.reqs) if r["path"] == "/api/v3/trade/cancel-order")
    bg.handler = lambda *a: (_ for _ in ()).throw(LiveClientUnavailable(
        "bitget /api/v3/trade/order-info HTTP 400: order does not exist"))
    st_nf = bg.query_order("missing", "AUSDT")
    expect(results, "Bitget 查单/撤单：首查用 clientOid、回填 orderId 后改用 orderId、查无此单",
           st.found and st.kind == "filled" and abs(st.filled_qty - 4.0) < 1e-9
           and abs(st.avg_price - 3.0) < 1e-9 and st.order_id == "bg1"
           and q1["query"].get("clientOid") == "cid_bg_q"
           and q1["query"].get("symbol") == "AUSDT"
           and st2.found and q2["query"].get("orderId") == "bg1"
           and "clientOid" not in q2["query"]
           and c_req["body"].get("orderId") == "bg1" and stc.found
           and not st_nf.found,
           f"q={st.kind}/{st.filled_qty} q1={q1['query']} q2={q2['query']} nf={st_nf.found}")

    # ---- OKX ----
    ox = _okx_client()

    def ox_q(method, path, query, body, signed, timeout):
        if path == "/api/v5/trade/order" and method == "GET":
            return [{"instId": "A-USDT-SWAP", "clOrdId": "cid_ok_q", "ordId": "ok1",
                     "state": "filled", "sz": "6", "accFillSz": "6", "avgPx": "2.5",
                     "reduceOnly": "false"}]
        if path == "/api/v5/trade/cancel-order":
            return [{"ordId": "ok1", "clOrdId": "cid_ok_q", "sCode": "0", "sMsg": ""}]
        raise AssertionError(path)

    ox.handler = ox_q
    st = ox.query_order("cid_ok_q", "A-USDT-SWAP")
    q_req = ox.reqs[-1]
    stc = ox.cancel_order("cid_ok_q", "A-USDT-SWAP")
    c_req = next(r for r in ox.reqs if r["path"] == "/api/v5/trade/cancel-order")
    ox.handler = lambda *a: (_ for _ in ()).throw(LiveClientUnavailable(
        "okx /api/v5/trade/order HTTP 400 code=51603: Order does not exist"))
    st_nf = ox.query_order("missing", "A-USDT-SWAP")
    expect(results, "OKX 查单/撤单：clOrdId、instId 查询、cancel-order 后回查、51603 查无此单",
           st.found and st.kind == "filled" and abs(st.filled_qty - 6.0) < 1e-9
           and abs(st.avg_price - 2.5) < 1e-9 and not st.reduce_only and st.order_id == "ok1"
           and q_req["path"] == "/api/v5/trade/order" and q_req["query"].get("clOrdId") == "cid_ok_q"
           and q_req["query"].get("instId") == "A-USDT-SWAP"
           and c_req["body"].get("clOrdId") == "cid_ok_q"
           and stc.found and stc.kind == "filled" and not st_nf.found,
           f"q={st.kind}/{st.filled_qty} c={stc.kind} nf={st_nf.found}")


# ====================================================================== 13 行情数据质量
def scenario_quote_quality(results: list[bool]) -> None:
    print("\n优化 13：盘口数据质量（交易所时间戳采集 + 接收年龄/两腿时间偏差 fail-closed）")
    # ---- 时间戳归一化 ----
    norm_ok = (abs(normalize_exchange_ts(1700000000) - 1700000000.0) < 1e-9
               and abs(normalize_exchange_ts(1700000000000) - 1700000000.0) < 1e-9
               and abs(normalize_exchange_ts(1700000000000000) - 1700000000.0) < 1e-9
               and abs(normalize_exchange_ts("1700000000500") - 1700000000.5) < 1e-9
               and normalize_exchange_ts("bad") == 0.0 and normalize_exchange_ts(0) == 0.0)
    expect(results, "normalize_exchange_ts：秒/毫秒/微秒/字符串归一化，非法值=0", norm_ok)

    # ---- PaperClient 记录元数据 ----
    p = PaperClient("paperx", price=2.0, latency_ms=0.1)
    ba = p.best_bid_ask("AUSDT")
    pm = p.quote_meta("AUSDT")
    expect(results, "PaperClient 盘口记录 quote_meta（exchange_ts/received_ts/source）",
           ba == (2.0, 2.0) and isinstance(pm, dict) and pm.get("exchange") == "paperx"
           and pm.get("symbol") == "AUSDT" and pm.get("source") == "paper"
           and pm.get("exchange_ts", 0) > 0 and pm.get("received_ts", 0) > 0
           and abs(pm["exchange_ts"] - pm["received_ts"]) < 0.5, str(pm))

    # ---- 五所假客户端采集 exchange_ts ----
    b = FakeBinance("key", "secret", timeout=5.0)

    def b_meta(method, path, params, signed, timeout):
        if path == "/fapi/v1/ticker/bookTicker":
            return {"bidPrice": "1.0", "askPrice": "1.1", "time": 1700000000000}
        if path == "/fapi/v1/depth":
            return {"E": 1700000000123, "bids": [["1.0", "5"]], "asks": [["1.1", "3"]]}
        raise AssertionError(path)

    b.handler = b_meta
    b.best_bid_ask("AUSDT")
    mb = b.quote_meta("AUSDT")
    b.order_book("AUSDT")
    mb2 = b.quote_meta("AUSDT")
    expect(results, "Binance bookTicker/depth 记录 exchange_ts（毫秒归一化）与 source",
           mb and mb2 and mb.get("source") == "bookTicker"
           and abs(mb.get("exchange_ts", 0) - 1700000000.0) < 1e-9
           and mb2.get("source") == "depth"
           and abs(mb2.get("exchange_ts", 0) - 1700000000.123) < 1e-6, f"{mb} / {mb2}")

    by = FakeBybit("key", "secret", timeout=5.0)

    def by_meta(method, path, params, timeout):
        if path == "/v5/market/tickers":
            return {"list": [{"bid1Price": "1.0", "ask1Price": "1.1", "time": 1700000000000}]}
        if path == "/v5/market/orderbook":
            return {"ts": 1700000000456, "b": [["1.0", "5"]], "a": [["1.1", "3"]]}
        raise AssertionError(path)

    by.handler = by_meta
    by.best_bid_ask("AUSDT")
    mby = by.quote_meta("AUSDT")
    by.order_book("AUSDT")
    mby2 = by.quote_meta("AUSDT")
    expect(results, "Bybit tickers/orderbook 记录 exchange_ts 与 source",
           mby and mby2 and mby.get("source") == "tickers"
           and abs(mby.get("exchange_ts", 0) - 1700000000.0) < 1e-9
           and mby2.get("source") == "orderbook"
           and abs(mby2.get("exchange_ts", 0) - 1700000000.456) < 1e-6, f"{mby} / {mby2}")

    gt = FakeGate("key", "secret", timeout=5.0)

    def gt_meta(method, path, query, body, signed, timeout):
        if path.endswith("/order_book"):
            return {"bids": [{"p": "1.0", "s": "5"}], "asks": [{"p": "1.1", "s": "3"}],
                    "current": 1700000000000}
        raise AssertionError(path)

    gt.handler = gt_meta
    gt.best_bid_ask("A_USDT")
    mgt = gt.quote_meta("A_USDT")
    expect(results, "Gate order_book 记录 current 时间戳与 source",
           mgt and mgt.get("source") == "order_book"
           and abs(mgt.get("exchange_ts", 0) - 1700000000.0) < 1e-9, str(mgt))

    bg = FakeBitget("key", "secret", "pass", timeout=5.0)

    def bg_meta(method, path, query, body, signed, timeout):
        if path == "/api/v3/market/tickers":
            return {"bid1Price": "1.0", "ask1Price": "1.1", "ts": "1700000000000"}
        if path == "/api/v3/market/orderbook":
            return {"ts": 1700000000789, "b": [[1.0, 5]], "a": [[1.1, 3]]}
        raise AssertionError(path)

    bg.handler = bg_meta
    bg.best_bid_ask("AUSDT")
    mbg = bg.quote_meta("AUSDT")
    bg.order_book("AUSDT")
    mbg2 = bg.quote_meta("AUSDT")
    expect(results, "Bitget tickers/orderbook 记录 ts（字符串毫秒归一化）与 source",
           mbg and mbg2 and mbg.get("source") == "tickers"
           and abs(mbg.get("exchange_ts", 0) - 1700000000.0) < 1e-9
           and mbg2.get("source") == "orderbook"
           and abs(mbg2.get("exchange_ts", 0) - 1700000000.789) < 1e-6, f"{mbg} / {mbg2}")

    ox = _okx_client()

    def ox_meta(method, path, query, body, signed, timeout):
        if path == "/api/v5/market/ticker":
            return [{"bidPx": "1.0", "askPx": "1.1", "ts": "1700000000000"}]
        if path == "/api/v5/market/books":
            return [{"ts": 1700000000111, "bids": [["1.0", "5"]], "asks": [["1.1", "3"]]}]
        raise AssertionError(path)

    ox.handler = ox_meta
    ox.best_bid_ask("A-USDT-SWAP")
    mox = ox.quote_meta("A-USDT-SWAP")
    ox.order_book("A-USDT-SWAP")
    mox2 = ox.quote_meta("A-USDT-SWAP")
    expect(results, "OKX ticker/books 记录 ts 与 source",
           mox and mox2 and mox.get("source") == "ticker"
           and abs(mox.get("exchange_ts", 0) - 1700000000.0) < 1e-9
           and mox2.get("source") == "books"
           and abs(mox2.get("exchange_ts", 0) - 1700000000.111) < 1e-6, f"{mox} / {mox2}")

    # ---- _check_quote_freshness 单测 ----
    now = 1_700_000_000.0
    legs = [("binance", "BTWUSDT"), ("gate", "BTW_USDT")]

    def meta(recv: float, exch: float) -> dict:
        return {"received_ts": recv, "exchange_ts": exch}

    with settings_override(MAX_BOOK_AGE_MS=2000.0, MAX_CROSS_EXCHANGE_SKEW_MS=1000.0):
        why_ok = engine_mod.ArbEngine._check_quote_freshness(
            legs, {"binance": meta(now - 0.1, now - 0.1), "gate": meta(now - 0.1, now - 0.1)}, now)
        why_recv = engine_mod.ArbEngine._check_quote_freshness(
            legs, {"binance": meta(now - 2.5, now - 0.1), "gate": meta(now - 0.1, now - 0.1)}, now)
        why_exch = engine_mod.ArbEngine._check_quote_freshness(
            legs, {"binance": meta(now - 0.1, now - 3.5), "gate": meta(now - 0.1, now - 0.1)}, now)
        why_skew = engine_mod.ArbEngine._check_quote_freshness(
            legs, {"binance": meta(now - 0.1, now - 1.8), "gate": meta(now - 0.1, now - 0.1)}, now)
        expect(results, "_check_quote_freshness：新鲜通过；接收过期/交易所时间戳过期/两腿偏差均拒绝",
               why_ok == "" and "binance BTWUSDT 盘口数据过期" in why_recv and "拒绝开仓" in why_recv
               and "binance BTWUSDT 交易所盘口时间戳过期" in why_exch
               and "上限 3000ms" in why_exch
               and "两腿盘口时间偏差" in why_skew and "拒绝开仓" in why_skew,
               f"ok={why_ok!r} recv={why_recv!r} exch={why_exch!r} skew={why_skew!r}")
        with settings_override(MAX_BOOK_AGE_MS=0.0, MAX_CROSS_EXCHANGE_SKEW_MS=0.0):
            why_off = engine_mod.ArbEngine._check_quote_freshness(
                legs, {"binance": meta(now - 99.0, now - 99.0),
                       "gate": meta(now - 0.1, now - 99.0)}, now)
        expect(results, "数据质量开关=0：关闭检查直接放行", why_off == "", why_off)

    # ---- _preflight 集成：盘口元数据过期/偏差即 fail-closed ----
    with settings_override(**ENTRY_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        notional = settings.per_leg_notional_usd()
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        syms = {"binance": cand.long.symbol, "bybit": cand.short.symbol}
        clients["binance"].best_bid_ask = lambda symbol: (1.0, 1.0)
        clients["bybit"].best_bid_ask = lambda symbol: (1.0, 1.0)
        now = time.time()
        clients["binance"]._record_quote_meta(syms["binance"], now - 0.1, now - 0.1, "test")
        clients["bybit"]._record_quote_meta(syms["bybit"], now - 0.1, now - 0.1, "test")
        why = eng._preflight(cand, notional)
        expect(results, "预检集成：新鲜盘口元数据正常通过", why == "", why)

        now = time.time()
        clients["binance"]._record_quote_meta(syms["binance"], now - 0.1, now - 3.0, "test")
        clients["bybit"]._record_quote_meta(syms["bybit"], now - 0.1, now - 0.1, "test")
        why = eng._preflight(cand, notional)
        expect(results, "预检集成：多头腿接收时间过期 → 拒绝开仓",
               "盘口数据过期" in why and "拒绝开仓" in why, why)

        now = time.time()
        clients["binance"]._record_quote_meta(syms["binance"], now - 3.6, now - 0.05, "test")
        clients["bybit"]._record_quote_meta(syms["bybit"], now - 0.05, now - 0.05, "test")
        why = eng._preflight(cand, notional)
        expect(results, "预检集成：多头腿交易所时间戳过期 → 拒绝开仓",
               "交易所盘口时间戳过期" in why and "拒绝开仓" in why, why)

        now = time.time()
        clients["binance"]._record_quote_meta(syms["binance"], now - 1.8, now - 0.05, "test")
        clients["bybit"]._record_quote_meta(syms["bybit"], now - 0.05, now - 0.05, "test")
        why = eng._preflight(cand, notional)
        expect(results, "预检集成：两腿交易所时间戳偏差超限 → 拒绝开仓",
               "两腿盘口时间偏差" in why and "拒绝开仓" in why, why)

        now = time.time()
        clients["binance"]._record_quote_meta(syms["binance"], now - 0.05, now - 1.8, "test")
        clients["bybit"]._record_quote_meta(syms["bybit"], now - 0.05, now - 0.05, "test")
        with settings_override(MAX_BOOK_AGE_MS=0.0, MAX_CROSS_EXCHANGE_SKEW_MS=0.0):
            why = eng._preflight(cand, notional)
        expect(results, "预检集成：数据质量开关=0 时放行", why == "", why)



# ====================================================================== 需求 5：最后窗口现金流排序
def scenario_cashflow_score(results: list[bool]) -> None:
    print("\n需求 5：Score_1h / 有效现金流时薪 / <=45min Cashflow Boost / 4h·8h 最后窗口估值")
    FEE = {"binance": 5.0, "bybit": 5.5, "gate": 5.0}

    def cf_policy(**kw) -> RotationPolicy:
        base = dict(
            fee_bps=dict(FEE), slippage_bps=2.0, horizon_h=24.0, cost_mult=1.5,
            exit_min_apr=60.0, exit_confirm_cycles=2, min_hold_min=0.0,
            max_positions=1, max_opens_per_day=12,
            rotate_min_advantage_usd=0.0, rotate_min_advantage_pct=0.0,
            basis_decision_enabled=False,
            cashflow_rank_enabled=True, cashflow_score_window_s=3600.0,
            cashflow_boost_window_s=2700.0, cashflow_boost_mult=1.35,
            cashflow_min_horizon_s=60.0,
        )
        base.update(kw)
        return RotationPolicy(**base)

    now = BASE_T
    n = 250.0
    pol = cf_policy()
    fast = make_opp("FAST", "binance", -4.0, "bybit", 0.0,
                    long_next_ts=now + 1800, short_next_ts=now + 1800)
    m = pol.funding_cashflow_metrics(fast, now=now, notional_usd=n)
    friction = pol.roundtrip_cost_pct(fast) / 100.0 * n
    expect(results, "Score_1h 公式精确：Next_Funding - Roundtrip_Friction",
           abs(friction - 0.725) < 1e-9
           and abs(m["next_funding_usd"] - 10.0) < 1e-9
           and abs(m["roundtrip_friction_usd"] - friction) < 1e-9
           and abs(m["score_1h_usd"] - 9.275) < 1e-9,
           f"next={m['next_funding_usd']} friction={m['roundtrip_friction_usd']} score={m['score_1h_usd']}")
    expect(results, "旧指标不破：expected_net_pct / net_horizon_pct = 11.71，annualized_net_pct = 4274.15",
           abs(pol.expected_net_pct(fast) - 11.71) < 1e-9
           and abs(pol.net_horizon_pct(fast, now=now) - 11.71) < 1e-9
           and abs(pol.annualized_net_pct(fast) - 4274.15) < 1e-6,
           f"exp={pol.expected_net_pct(fast):.6f} ann={pol.annualized_net_pct(fast):.6f}")
    expect(results, "有效持有期 = TTF（0.5h），有效时薪 = Score/持有期 = 18.55/h",
           m["ranking_source"] == "cashflow_1h" and m["in_final_window"] and m["covers_friction"]
           and abs(m["ttf_s"] - 1800.0) < 1e-9
           and abs(m["effective_holding_hours"] - 0.5) < 1e-9
           and abs(m["effective_hourly_cashflow_usd"] - 18.55) < 1e-9
           and abs(m["effective_annualized_pct"] - 64999.2) < 1e-6,
           f"hour={m['effective_hourly_cashflow_usd']} ann={m['effective_annualized_pct']}")
    expect(results, "TTF <= 45min 命中 Cashflow Boost：排行分 = 未加成排行分 × 1.35；展示时薪不加成",
           m["boost_applied"] is True and abs(m["boost_mult"] - 1.35) < 1e-9
           and abs(m["boosted_hourly_cashflow_usd"] - 18.55 * 1.35) < 1e-9
           and abs(pol.ranking_score(fast, now=now, notional_usd=n) - 64999.2 * 1.35) < 1e-6
           and abs(pol.expected_hourly_net_usd(fast, n, now=now) - 18.55) < 1e-9,
           f"rank={pol.ranking_score(fast, now=now, notional_usd=n):.2f} hourly={pol.expected_hourly_net_usd(fast, n, now=now):.4f}")

    p_base = cf_policy(cashflow_boost_mult=1.0)
    edge = make_opp("EDGE", "binance", -4.0, "bybit", 0.0,
                    long_next_ts=now + 2700, short_next_ts=now + 2700)
    over = make_opp("OVER", "binance", -4.0, "bybit", 0.0,
                    long_next_ts=now + 2701, short_next_ts=now + 2701)
    m_edge = pol.funding_cashflow_metrics(edge, now=now, notional_usd=n)
    m_over = pol.funding_cashflow_metrics(over, now=now, notional_usd=n)
    expect(results, "Boost 阈值精确：TTF=2700s 命中且排行分 ×1.35；2701s 不命中且无加成",
           m_edge["boost_applied"] is True and m_over["boost_applied"] is False
           and abs(pol.ranking_score(edge, now=now, notional_usd=n)
                   - p_base.ranking_score(edge, now=now, notional_usd=n) * 1.35) < 1e-6
           and abs(pol.ranking_score(over, now=now, notional_usd=n)
                   - p_base.ranking_score(over, now=now, notional_usd=n)) < 1e-6,
           f"edge={m_edge['boost_applied']} over={m_over['boost_applied']}")

    low = make_opp("LOW", "binance", -0.2, "bybit", 0.0,
                   long_next_ts=now + 1500, short_next_ts=now + 1500)
    m_low = pol.funding_cashflow_metrics(low, now=now, notional_usd=n)
    expect(results, "窗口内但 Score_1h<0（未覆盖摩擦）不 Boost，严格退化旧年化排序",
           m_low["ranking_source"] == "annualized_fallback"
           and m_low["in_final_window"] is True and m_low["covers_friction"] is False
           and m_low["boost_applied"] is False
           and abs(m_low["score_1h_usd"] + 0.225) < 1e-9
           and abs(pol.ranking_score(low, now=now, notional_usd=n)
                   - pol.annualized_net_pct(low)) < 1e-9,
           f"score={m_low['score_1h_usd']:.3f} rank={pol.ranking_score(low, now=now, notional_usd=n):.2f}")

    slow = make_opp("SLOWHI", "binance", -4.0, "bybit", 0.0,
                    long_next_ts=now + 3601, short_next_ts=now + 3601)
    m_slow = pol.funding_cashflow_metrics(slow, now=now, notional_usd=n)
    expect(results, "TTF=3601s > 1h：不入现金流排序（Score_1h=-摩擦），退化旧年化",
           m_slow["ranking_source"] == "annualized_fallback" and not m_slow["in_final_window"]
           and abs(m_slow["score_1h_usd"] + friction) < 1e-9
           and abs(pol.ranking_score(slow, now=now, notional_usd=n)
                   - pol.annualized_net_pct(slow)) < 1e-9
           and abs(pol.expected_hourly_net_usd(slow, n, now=now)
                   - pol.expected_net_usd(slow, n) / 24.0) < 1e-9,
           f"rank={pol.ranking_score(slow, now=now, notional_usd=n):.2f}")

    long_term = make_opp("LONGX", "binance", -5.0, "bybit", 0.0,
                         long_next_ts=now + 7200, short_next_ts=now + 7200)
    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        order = [o.coin for o in pol.eligible_candidates([long_term, fast], [], store, now)]
        expect(results, "候选排序：FAST 旧年化(4274%) < LONGX(5369%)，但最后窗口现金流排序 FAST 优先",
               pol.annualized_net_pct(fast) < pol.annualized_net_pct(long_term)
               and pol.ranking_score(fast, now=now) > pol.ranking_score(long_term, now=now)
               and order == ["FAST", "LONGX"],
               f"old_ann={pol.annualized_net_pct(fast):.1f}/{pol.annualized_net_pct(long_term):.1f} "
               f"new_rank={pol.ranking_score(fast, now=now):.1f}/{pol.ranking_score(long_term, now=now):.1f} order={order}")

        none4 = make_opp("N4", "binance", -4.0, "bybit", 0.0)
        none5 = make_opp("N5", "binance", -5.0, "bybit", 0.0)
        order_none = [o.coin for o in pol.eligible_candidates([none4, none5], [], store, now)]
        expect(results, "缺 next_ts 候选退化旧年化：N5 优先于 N4",
               order_none == ["N5", "N4"]
               and pol.funding_cashflow_metrics(none4, now=now)["ranking_source"] == "annualized_fallback",
               f"order={order_none}")

        p_off = cf_policy(cashflow_rank_enabled=False)
        order_off = [o.coin for o in p_off.eligible_candidates([fast, long_term], [], store, now)]
        expect(results, "关闭现金流排序开关：完全退化旧年化，LONGX 优先于 FAST",
               order_off == ["LONGX", "FAST"]
               and abs(p_off.ranking_score(fast, now=now) - p_off.annualized_net_pct(fast)) < 1e-9,
               f"order={order_off}")

    # 4h/8h 最后 1 小时：按真实结算点计入完整一笔资费，而非平均时薪线性外推
    fast4h = make_opp("FAST4H", "binance", -1.0, "bybit", 0.0,
                      long_interval_h=4.0, short_interval_h=4.0,
                      long_next_ts=now + 1800, short_next_ts=now + 1800)
    sched8 = scheduled_funding_income_usd(
        long_rate_8h_pct=fast.long.rate_8h_pct, short_rate_8h_pct=fast.short.rate_8h_pct,
        notional_usd=n, long_next_ts=fast.long.next_funding_ts,
        short_next_ts=fast.short.next_funding_ts,
        long_interval_h=8.0, short_interval_h=8.0, horizon_h=1.0, now=now)
    sched4 = scheduled_funding_income_usd(
        long_rate_8h_pct=fast4h.long.rate_8h_pct, short_rate_8h_pct=fast4h.short.rate_8h_pct,
        notional_usd=n, long_next_ts=fast4h.long.next_funding_ts,
        short_next_ts=fast4h.short.next_funding_ts,
        long_interval_h=4.0, short_interval_h=4.0, horizon_h=1.0, now=now)
    old_linear_1h = fast4h.gap_8h_pct * 1.0 / 8.0 / 100.0 * n
    expect(results, "8h/4h 最后 1h 入场：窗口内吃到完整下一笔结算（8h=$10、4h=$1.25），远高于旧线性 $0.3125",
           abs(sched8 - 10.0) < 1e-9 and abs(sched4 - 1.25) < 1e-9
           and abs(old_linear_1h - 0.3125) < 1e-9 and sched4 > old_linear_1h * 3.0,
           f"8h={sched8} 4h={sched4} old_linear={old_linear_1h}")

    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        pos = make_position("HOLDX", "binance", "bybit", qty_long=250.0, notional_usd=250.0)
        sw1 = pol.switch_window_usd(pos, fast, horizon_h=1.0, now=now)
        sw24 = pol.switch_window_usd(pos, fast, horizon_h=24.0, now=now)
        old_exit = pol.old_exit_cost_usd(pos)
        expect(results, "轮换估值：最后窗口按真实结算表（1h=9.275、24h=29.275）并同口径扣旧仓退出成本",
               abs(sw1 - (9.275 - old_exit)) < 1e-9
               and abs(sw24 - (29.275 - old_exit)) < 1e-9,
               f"sw1={sw1} sw24={sw24} old_exit={old_exit}")
        expect(results, "effective_horizon_h：最后窗口资费候选按有效持有期 0.5h；普通候选仍 24h",
               abs(pol.effective_horizon_h(fast, now=now) - 0.5) < 1e-9
               and abs(pol.effective_horizon_h(slow, now=now) - 24.0) < 1e-9,
               f"fast={pol.effective_horizon_h(fast, now=now)} slow={pol.effective_horizon_h(slow, now=now)}")

        # 轮换 Boost 优先级：B 真实窗口增量更高，但 A 命中 <=45min Boost，排序优先 A；展示仍为真实 adv
        pos.last_quote_ts = now
        pos.entry_ts = now - 3600.0
        pos.last_long_rate_8h_pct = -1.0
        pos.last_short_rate_8h_pct = 0.0
        pos.last_gap_8h_pct = 1.0
        pos.last_apr_pct = 400.0
        boost_a = make_opp("BOOSTA", "binance", -4.0, "bybit", 0.0,
                           long_next_ts=now + 1500, short_next_ts=now + 1500)
        slow_b = make_opp("SLOWB", "binance", -4.1, "bybit", 0.0,
                          long_next_ts=now + 3000, short_next_ts=now + 3000)
        hold = pol.hold_window_usd(pos, now=now)
        adv_a = pol.rotate_advantage_usd(pos, boost_a, now=now)
        adv_b = pol.rotate_advantage_usd(pos, slow_b, now=now)
        acts = pol.decide([pos], [slow_b, boost_a], store, now)
        rot = next((a for a in acts if a.type == "ROTATE"), None)
        expect(results, "轮换 Cashflow Boost：A 真实增量(22.14) 略低于 B(22.89)，但 A 命中 Boost(×1.35) 优先被选",
               adv_b > adv_a > 0
               and rot is not None and rot.candidate is not None and rot.candidate.coin == "BOOSTA"
               and abs((rot.advantage_usd or 0.0) - adv_a) < 1e-4
               and rot.cashflow_boost_applied is True,
               f"hold={hold:.4f} advA={adv_a:.4f} advB={adv_b:.4f} "
               f"cand={getattr(rot.candidate, 'coin', None) if rot else None}")
        p_plain = cf_policy(cashflow_boost_mult=1.0)
        acts_plain = p_plain.decide([pos], [slow_b, boost_a], store, now)
        rot_plain = next((a for a in acts_plain if a.type == "ROTATE"), None)
        expect(results, "关闭 Boost（mult=1.0）：无权重加成时按真实增量选 B",
               rot_plain is not None and rot_plain.candidate is not None
               and rot_plain.candidate.coin == "SLOWB",
               f"cand={getattr(rot_plain.candidate, 'coin', None) if rot_plain else None}")

    # 引擎空仓 OPEN：按新排序选 FAST，Action/日志带 Score_1h 与 Boost
    with settings_override(**ENTRY_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(
            tmp, clock, basis_decision_enabled=False,
            cashflow_rank_enabled=True, cashflow_score_window_s=3600.0,
            cashflow_boost_window_s=2700.0, cashflow_boost_mult=1.35,
            cashflow_min_horizon_s=60.0)
        t0 = clock.now()
        fast_e = make_opp("FAST", "binance", -4.0, "bybit", 0.0,
                          long_next_ts=t0 + 1800, short_next_ts=t0 + 1800)
        long_e = make_opp("LONGX", "binance", -5.0, "bybit", 0.0,
                          long_next_ts=t0 + 7200, short_next_ts=t0 + 7200)
        src.opps = [long_e, fast_e]
        src.quotes = {
            "FAST": [make_quote("FAST", [("binance", -4.0, 1.0, 1.0, 8.0, t0 + 1800),
                                         ("bybit", 0.0, 1.0, 1.0, 8.0, t0 + 1800)])],
            "LONGX": [make_quote("LONGX", [("binance", -5.0, 1.0, 1.0, 8.0, t0 + 7200),
                                           ("bybit", 0.0, 1.0, 1.0, 8.0, t0 + 7200)])],
        }
        out = eng.run_once()
        opens = [a for a in out.get("actions") or [] if a.type == "OPEN"]
        act = opens[0] if opens else None
        joined = "\n".join(logs)
        expect(results, "引擎空仓：FAST 优先级高于 LONGX 并开仓，Action 携带 Score_1h/时薪/TTF/Boost/有效持有期",
               act is not None and act.candidate is not None and act.candidate.coin == "FAST"
               and abs((act.score_1h_usd or 0.0) - 9.275) < 1e-6
               and abs((act.effective_hourly_usd or 0.0) - 18.55) < 1e-6
               and abs((act.cashflow_ttf_s or 0.0) - 1800.0) < 1e-6
               and act.cashflow_boost_applied is True
               and abs((act.effective_horizon_h or 0.0) - 0.5) < 1e-6
               and "Score_1h" in joined and "Cashflow Boost" in joined
               and len(store.positions) == 1 and store.positions[0].coin == "FAST",
               f"act={act.type if act else None}/{getattr(act.candidate, 'coin', None) if act else None} "
               f"score={getattr(act, 'score_1h_usd', None)} hourly={getattr(act, 'effective_hourly_usd', None)}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    scenario_depth_helper(results)
    scenario_preflight(results)
    scenario_scale_in_floor_uncertain(results)
    scenario_engine_open_alerts(results)
    scenario_reconcile_direct(results)
    scenario_main_reconcile(results)
    scenario_runtime_reconcile(results)
    scenario_watchdog(results)
    scenario_income_sync(results)
    scenario_cashflow_score(results)
    scenario_alerts(results)
    scenario_ttf_guard(results)
    scenario_legacy_settlement_infer(results)
    scenario_client_orders(results)
    scenario_client_books_positions(results)
    scenario_uncertain_order_recovery(results)
    scenario_close_limit_first(results)
    scenario_client_query_cancel(results)
    scenario_quote_quality(results)
    passed = sum(1 for x in results if x)
    print(f"\n{'=' * 70}\n优化自检结果：{passed}/{len(results)} 通过")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
