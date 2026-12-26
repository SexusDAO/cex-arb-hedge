"""开仓前按需补足资金（两腿本金拉平）自检（全离线，纸面客户端，不联网）。

场景：
  1. Bybit 充足 / OKX 空 → 首选 OKX-Bybit 仅因 OKX 余额被拒 → 由 Bybit 补 OKX 至两腿≈相等，到账后自动开仓
  2. Binance 31 / Bybit 68 / OKX 空 → 首选 OKX-Binance → 由闲置 Bybit 补 OKX 至与 Binance≈相等
  3. 两腿都缺 + 闲置所有余 → 多轮补足（先 OKX 再 Binance），全部到账后开仓且两腿≈相等
  4. 两腿余额充足 → 不发起任何补足，直接开仓
  5. 补足任务进行中 → run_once 返回 NONE，不尝试开仓
  6. 安全护栏：结果不明/已提交后失败 / 失败冷却 / 当日上限 / 划转关闭 / 余额查询失败 / 网络全暂停 / 无资金时保留冷却
  7. run_forever 空仓时每拍推进补足划转，到账后立即触发下一轮决策（不等轮询间隔）
"""
from __future__ import annotations

import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.alerts import AlertManager
from core.policy import RotationPolicy
from core.state import StateStore
from engine import ArbEngine
from executor.atomic_order import AtomicHedgeExecutor
from executor.clients.paper import PaperClient
from signals.listener import SignalListener
from signals.models import Leg, Opportunity, PairQuote
from signals.sources.base import SignalSource

BASE_T = 1_800_000_000.0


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


class Clock:
    def __init__(self, t: float = BASE_T) -> None:
        self.t = t

    def now(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


class FakeSource(SignalSource):
    name = "fake"

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.opps: list[Opportunity] = []
        self.quotes: dict[str, list[PairQuote]] = {}

    def fetch(self, mode: str = "funding", min_apr: float = 0.0, pages: int = 1) -> list[Opportunity]:
        out = []
        for o in self.opps:
            o.ts = self.clock.now()
            if o.mode != mode:
                continue
            if mode == "funding" and o.apr_pct < min_apr:
                continue
            out.append(o)
        return out

    def fetch_pair_quotes(self, coins: list[str]) -> dict[str, list[PairQuote]]:
        return {c: self.quotes.get(c, []) for c in coins}


def _sym(ex: str, coin: str) -> str:
    return f"{coin}_USDT" if ex == "gate" else f"{coin}USDT"


def make_leg(coin: str, exchange: str, rate_8h: float, price: float = 1.0) -> Leg:
    return Leg(exchange=exchange, symbol=_sym(exchange, coin), price=price,
               funding_rate=rate_8h / 100.0, funding_interval_h=8.0, next_funding_ts=None,
               volume_usd=50_000_000.0, mult=1.0)


def make_opp(coin: str, long_ex: str, long_rate: float, short_ex: str, short_rate: float) -> Opportunity:
    return Opportunity(coin=coin,
                       long=make_leg(coin, long_ex, long_rate),
                       short=make_leg(coin, short_ex, short_rate),
                       source="fake", key=f"{long_ex}:{coin}|{short_ex}:{coin}",
                       mode="funding", price_gap_pct=-0.05)


def make_quote(coin: str, legs: list[tuple]) -> PairQuote:
    return PairQuote(coin=coin, legs={
        ex: make_leg(coin, ex, rate, price) for ex, rate, price in legs
    })


def expect(results: list[bool], title: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    print(f"  {'✓' if cond else '✗'} {title}" + (f"  ({detail})" if detail else ""))


def build_env(tmp: str, clock: Clock, balances: dict[str, float]):
    src = FakeSource(clock)
    listener = SignalListener(sources=[src], exchanges=["binance", "bybit", "okx"],
                              min_apr=200, min_vol_usd=5e6, min_gap_8h=0.02,
                              max_age_s=180, fee_bps=settings.TAKER_FEE_BPS)
    clients = {ex: PaperClient(ex, latency_ms=1.0, balance_usd=bal) for ex, bal in balances.items()}
    executor = AtomicHedgeExecutor(clients, hard_limit=1.0, logger=lambda *_: None)
    store = StateStore(Path(tmp) / "state.json")
    policy = RotationPolicy(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0,
                            cost_mult=1.5, exit_min_apr=60.0, exit_confirm_cycles=2,
                            min_hold_min=15.0, max_positions=1, max_opens_per_day=12)
    logs: list[str] = []
    alerts = AlertManager(webhook_url="", telegram_bot_token="", telegram_chat_id="",
                          discord_webhook_url="", wecom_webhook_url="", log_fn=logs.append)
    eng = ArbEngine(listener, executor, clients, store, policy, source=src, now_fn=clock.now,
                    log_fn=logs.append, log_file=None, pages=1, alerts=alerts)
    return eng, src, clients, store, logs


def set_signal(src: FakeSource, opp: Opportunity) -> None:
    src.opps = [opp]
    lx, sx = opp.long.exchange, opp.short.exchange
    src.quotes = {opp.coin: [make_quote(opp.coin, [
        (lx, opp.long.rate_8h_pct, 1.0), (sx, opp.short.rate_8h_pct, 1.0)])]}


def req_min_for(eng: ArbEngine, ex: str, notional: float) -> float:
    fee_bps = float(eng.fee_bps.get(ex, settings.TAKER_FEE_BPS.get(ex, 6.0)) or 0.0)
    max_lev = max(float(eng.leverage or 1.0), float(settings.MAX_LEVERAGE or 0.0), 1e-9)
    buf = 1.0 + max(0.0, float(settings.MARGIN_BUFFER_PCT)) / 100.0
    return notional * buf / max_lev + notional * fee_bps / 10000.0 + settings.REBALANCE_TOPUP_BUFFER_USDT


def total_orders(clients: dict[str, PaperClient]) -> int:
    return sum(len(c.calls) for c in clients.values())


def rb_tasks(store: StateStore) -> list[dict]:
    return [t for t in store.transfers if str(t.get("position_id") or "").startswith("rebalance")]


# ====================================================================== 1
def scenario_bybit_to_okx(results: list[bool]) -> None:
    print("\n1) Bybit 68 / OKX 空 / Binance 31：首选 OKX-Bybit → 单笔 Bybit→OKX 拉平两腿 → 到账自动开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            notified: list[tuple[str, str, str]] = []

            class _Alerts:
                def notify(self, text, **kw):
                    notified.append((str(text), str(kw.get("key") or ""), str(kw.get("level") or "")))
                    return True

            eng.alerts = _Alerts()
            opp = make_opp("A", "okx", -1.5, "bybit", 0.5)
            set_signal(src, opp)
            out = eng.run_once()
            tasks = rb_tasks(store)
            fee = settings.transfer_fee_for("bybit", "POLYGON")
            exp_net = (68.1023 - 0.0048 - fee) / 2.0
            exp_gross = exp_net + fee
            expect(results, "首选决策 OPEN 但 OKX 余额不足 → 不直接开仓（0 持仓、0 下单）",
                   out["actions"] and out["actions"][0].type == "OPEN"
                   and len(store.positions) == 0 and total_orders(clients) == 0,
                   f"actions={[a.type for a in out['actions']]} pos={len(store.positions)}")
            expect(results, "只发起 1 笔补足：bybit→okx，金额=两腿拉平所需",
                   len(tasks) == 1 and tasks[0]["source_exchange"] == "bybit"
                   and tasks[0]["dest_exchange"] == "okx"
                   and abs(float(tasks[0]["amount_usd"]) - exp_gross) < 0.01
                   and abs(float(tasks[0]["net_est_usd"]) - exp_net) < 0.01
                   and tasks[0]["state"] == "CREATED"
                   and tasks[0]["network"] == "POLYGON",
                   str({k: tasks[0].get(k) for k in ("source_exchange", "dest_exchange", "amount_usd",
                                                     "net_est_usd", "state", "network")}))
            expect(results, "候选 5 分钟冷却已清除（到账后可立即重评估）",
                   not store.candidate_in_cooldown("A", "okx", "bybit", clock.now()))
            expect(results, "发起补足时有日志与告警通知",
                   any("资金补足已发起" in s for s in logs)
                   and any("开仓资金补足已发起" in t and k.startswith("rebalance-start-")
                           for t, k, _lv in notified),
                   f"notified={[(k, lv) for _t, k, lv in notified]}")
            # 第 2 轮：巡检推进划转至 COMPLETED，同一轮继续决策并成功开仓
            clock.advance(60)
            set_signal(src, make_opp("A", "okx", -1.5, "bybit", 0.5))
            out2 = eng.run_once()
            expect(results, "补足到账后自动开仓：OKX 多 / Bybit 空，双腿成交",
                   len(store.positions) == 1 and store.positions[0].long_exchange == "okx"
                   and store.positions[0].short_exchange == "bybit"
                   and clients["okx"].position_qty("AUSDT") > 0
                   and abs(clients["okx"].position_qty("AUSDT")
                           + clients["bybit"].position_qty("AUSDT")) < 1e-9,
                   f"pos={[(p.coin, p.long_exchange, p.short_exchange) for p in store.positions]}")
            expect(results, "补足任务 COMPLETED，到账有通知",
                   tasks[0]["state"] == "COMPLETED"
                   and any("资金补足到账" in t and k.startswith("rebalance-done-")
                           for t, k, _lv in notified),
                   f"notified={[(k, lv) for _t, k, lv in notified]}")
            okx_bal, bybit_bal = clients["okx"].available_usd(), clients["bybit"].available_usd()
            expect(results, "两腿交易所本金基本一致（≈34.02）",
                   abs(okx_bal - bybit_bal) < 0.02 and abs(okx_bal - 34.0185) < 0.05,
                   f"okx={okx_bal:.4f} bybit={bybit_bal:.4f}")
            rmin = max(req_min_for(eng, "okx", settings.per_leg_notional_usd()),
                       req_min_for(eng, "bybit", settings.per_leg_notional_usd()))
            expect(results, "两腿到账后余额均高于最低可用（保证金+手续费+缓冲）",
                   okx_bal >= rmin and bybit_bal >= rmin, f"req_min={rmin:.3f}")


# ====================================================================== 2
def scenario_idle_bybit_to_okx(results: list[bool]) -> None:
    print("\n2) Binance 31.44 / Bybit 68.10 / OKX 空：首选 OKX-Binance → 闲置 Bybit 补 OKX 至与 Binance≈相等")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            set_signal(src, make_opp("B", "okx", -1.5, "binance", 0.5))
            out = eng.run_once()
            tasks = rb_tasks(store)
            fee = settings.transfer_fee_for("bybit", "POLYGON")
            exp_gross = (31.4409 - 0.0048) + fee
            expect(results, "只发起 1 笔：bybit→okx（闲置所），目标与另一腿 Binance 拉平",
                   out["actions"] and out["actions"][0].type == "OPEN" and len(tasks) == 1
                   and tasks[0]["source_exchange"] == "bybit" and tasks[0]["dest_exchange"] == "okx"
                   and abs(float(tasks[0]["amount_usd"]) - exp_gross) < 0.01,
                   str({k: tasks[0].get(k) for k in ("source_exchange", "dest_exchange", "amount_usd")}))
            expect(results, "Binance 未被抽走、未直接开仓",
                   abs(clients["binance"].available_usd() - 31.4409) < 1e-9
                   and len(store.positions) == 0 and total_orders(clients) == 0)
            clock.advance(60)
            set_signal(src, make_opp("B", "okx", -1.5, "binance", 0.5))
            eng.run_once()
            expect(results, "到账后开仓 OKX 多 / Binance 空",
                   len(store.positions) == 1 and store.positions[0].long_exchange == "okx"
                   and store.positions[0].short_exchange == "binance")
            okx_bal, bnc_bal, byb_bal = (clients["okx"].available_usd(),
                                         clients["binance"].available_usd(),
                                         clients["bybit"].available_usd())
            expect(results, "OKX 与 Binance 余额≈31.44 基本一致；Bybit 保留闲置余额",
                   abs(okx_bal - bnc_bal) < 0.02 and abs(okx_bal - 31.4409) < 0.05
                   and abs(byb_bal - (68.1023 - exp_gross)) < 0.05,
                   f"okx={okx_bal:.4f} binance={bnc_bal:.4f} bybit={byb_bal:.4f}")


# ====================================================================== 3
def scenario_multi_round_both_short(results: list[bool]) -> None:
    print("\n3) Binance 12 / Bybit 80 / OKX 空：两腿都缺 → 第1轮补 OKX，第2轮补 Binance，第3轮开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 12.0, "bybit": 80.0, "okx": 0.0048})
            opp = lambda: make_opp("C", "okx", -1.5, "binance", 0.5)
            set_signal(src, opp())
            eng.run_once()
            t1 = rb_tasks(store)
            notional = settings.per_leg_notional_usd()
            need_okx = req_min_for(eng, "okx", notional) - 0.0048
            expect(results, "第1轮：最大缺口在 OKX → 从闲置 Bybit 补 OKX 至最低可用",
                   len(t1) == 1 and t1[0]["source_exchange"] == "bybit"
                   and t1[0]["dest_exchange"] == "okx"
                   and abs(float(t1[0]["net_est_usd"]) - need_okx) < 0.02,
                   str({k: t1[0].get(k) for k in ("source_exchange", "dest_exchange", "amount_usd", "net_est_usd")}))
            clock.advance(60)
            set_signal(src, opp())
            eng.run_once()
            t2 = rb_tasks(store)
            need_bnc = req_min_for(eng, "binance", notional) - 12.0
            expect(results, "第2轮：OKX 到账后 Binance 仍缺 → 从闲置 Bybit 补 Binance；仍未开仓",
                   len(t2) == 2 and t2[0]["state"] == "COMPLETED"
                   and t2[1]["source_exchange"] == "bybit" and t2[1]["dest_exchange"] == "binance"
                   and abs(float(t2[1]["net_est_usd"]) - need_bnc) < 0.02
                   and len(store.positions) == 0 and total_orders(clients) == 0,
                   str([(t["dest_exchange"], t["net_est_usd"], t["state"]) for t in t2]))
            clock.advance(60)
            set_signal(src, opp())
            eng.run_once()
            expect(results, "第3轮：两任务均 COMPLETED，开仓 OKX 多 / Binance 空",
                   len(rb_tasks(store)) == 2 and all(t["state"] == "COMPLETED" for t in rb_tasks(store))
                   and len(store.positions) == 1 and store.positions[0].long_exchange == "okx"
                   and store.positions[0].short_exchange == "binance",
                   f"tasks={[t['state'] for t in rb_tasks(store)]} pos={len(store.positions)}")
            okx_bal, bnc_bal = clients["okx"].available_usd(), clients["binance"].available_usd()
            expect(results, "两腿余额均≥最低可用且基本一致",
                   okx_bal >= need_okx - 1e-6 and bnc_bal >= need_bnc - 1e-6
                   and abs(okx_bal - bnc_bal) < 0.35,
                   f"okx={okx_bal:.4f} binance={bnc_bal:.4f}")


# ====================================================================== 4
def scenario_sufficient_no_transfer(results: list[bool]) -> None:
    print("\n4) 两腿余额充足：不发起补足，直接开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 40.0, "bybit": 40.0, "okx": 40.0})
            set_signal(src, make_opp("D", "okx", -1.5, "bybit", 0.5))
            eng.run_once()
            expect(results, "直接开仓且 0 笔补足任务",
                   len(store.positions) == 1 and len(rb_tasks(store)) == 0
                   and total_orders(clients) > 0 and not any("资金补足" in s for s in logs),
                   f"pos={len(store.positions)} rb_tasks={len(rb_tasks(store))}")


# ====================================================================== 4b
def scenario_parity_btw_style(results: list[bool]) -> None:
    print("\n4b) BTW 场景复现：Binance 31.44 / Bybit 68.10 都够保证金但本金不一致 → 先 bybit→binance 拉平再开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            set_signal(src, make_opp("BTW", "binance", -1.5, "bybit", 0.5))
            out = eng.run_once()
            tasks = rb_tasks(store)
            fee = settings.transfer_fee_for("bybit", "POLYGON")
            exp_net = (68.1023 - 31.4409 - fee) / 2.0
            expect(results, "两腿余额都≥最低可用但差 36.66U → 不直接开仓，只发起 1 笔 bybit→binance 本金拉平",
                   len(store.positions) == 0 and total_orders(clients) == 0 and len(tasks) == 1
                   and tasks[0]["source_exchange"] == "bybit" and tasks[0]["dest_exchange"] == "binance"
                   and abs(float(tasks[0]["net_est_usd"]) - exp_net) < 0.01
                   and tasks[0].get("rebalance_candidate", {}).get("coin") == "BTW",
                   str({k: tasks[0].get(k) for k in ("source_exchange", "dest_exchange", "amount_usd",
                                                     "net_est_usd", "state")}) if tasks else "no task")
            clock.advance(60)
            set_signal(src, make_opp("BTW", "binance", -1.5, "bybit", 0.5))
            eng.run_once()
            bnc_bal, byb_bal = clients["binance"].available_usd(), clients["bybit"].available_usd()
            expect(results, "到账后自动开仓 Binance 多 / Bybit 空，两腿本金≈49.74 基本一致",
                   len(store.positions) == 1 and store.positions[0].coin == "BTW"
                   and store.positions[0].long_exchange == "binance"
                   and store.positions[0].short_exchange == "bybit"
                   and abs(bnc_bal - byb_bal) < 0.02 and abs(bnc_bal - 49.7366) < 0.05,
                   f"binance={bnc_bal:.4f} bybit={byb_bal:.4f} pos={len(store.positions)}")


# ====================================================================== 4c
def scenario_parity_tolerance(results: list[bool]) -> None:
    print("\n4c) 两腿本金差异在容忍度内：不划转，直接开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.44, "bybit": 32.0, "okx": 40.0})
            set_signal(src, make_opp("T", "binance", -1.5, "bybit", 0.5))
            eng.run_once()
            expect(results, "差 0.56U ≤ 容忍 3.2U → 0 笔划转、直接开仓",
                   len(store.positions) == 1 and len(rb_tasks(store)) == 0,
                   f"pos={len(store.positions)} rb={len(rb_tasks(store))}")


# ====================================================================== 4d
def scenario_parity_unfixable_blocks_open(results: list[bool]) -> None:
    print("\n4d) 本金不一致且无通道可拉平（Bybit 提现暂停 + 无闲置资金）→ 拒绝开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0})
            clients["bybit"].withdraw_network_available = lambda network=None: False
            clients["binance"].withdraw_network_available = lambda network=None: False
            clients["okx"].withdraw_network_available = lambda network=None: False
            set_signal(src, make_opp("U", "binance", -1.5, "bybit", 0.5))
            out = eng.run_once()
            expect(results, "本金差 36.66U 且无法划转 → 不开仓、0 笔任务、候选冷却",
                   len(store.positions) == 0 and total_orders(clients) == 0
                   and len(rb_tasks(store)) == 0
                   and store.candidate_in_cooldown("U", "binance", "bybit", clock.now())
                   and any("资金调度未完成" in s or "资金补足未发起" in s for s in logs),
                   f"pos={len(store.positions)} orders={total_orders(clients)} "
                   f"cd={store.candidate_in_cooldown('U', 'binance', 'bybit', clock.now())}")


# ====================================================================== 5
def scenario_active_blocks_run_once(results: list[bool]) -> None:
    print("\n5) 补足划转进行中：run_once 返回 NONE 且不尝试开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            set_signal(src, make_opp("E", "okx", -1.5, "bybit", 0.5))
            eng.run_once()
            tasks = rb_tasks(store)
            expect(results, "前置：补足任务已创建（CREATED）",
                   len(tasks) == 1 and tasks[0]["state"] == "CREATED")
            orig = eng.funding.process_task
            eng.funding.process_task = lambda task, now, persist=None: True  # 模拟链路仍在处理中
            try:
                clock.advance(60)
                set_signal(src, make_opp("E", "okx", -1.5, "bybit", 0.5))
                orders0 = total_orders(clients)
                out = eng.run_once()
                expect(results, "活跃补足期间动作=NONE，日志提示进行中，无下单",
                       len(out["actions"]) == 1 and out["actions"][0].type == "NONE"
                       and "资金补足划转进行中" in out["actions"][0].reason
                       and len(store.positions) == 0 and total_orders(clients) == orders0
                       and tasks[0]["state"] == "CREATED",
                       f"actions={[(a.type, a.reason[:40]) for a in out['actions']]}")
            finally:
                eng.funding.process_task = orig


# ====================================================================== 6
def scenario_guards(results: list[bool]) -> None:
    print("\n6) 安全护栏：不明确认/失败冷却/当日上限/划转关闭/余额查询失败/网络暂停/无资金保持冷却")
    notional = settings.per_leg_notional_usd()
    cand = make_opp("F", "okx", -1.5, "bybit", 0.5)

    # 6.1 ambiguous 任务 → 永久禁止自动补足，需人工核对
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            bad = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                          source_exchange="bybit", dest_exchange="okx",
                                          amount_usd=10.0, now=clock.now() - 7200)
            bad.update({"state": "FAILED", "ambiguous": True, "withdraw_id": "wd-1",
                        "last_error": "提现提交异常"})
            store.transfers.append(bad)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "存在结果不明补足任务 → 不发起且提示需人工核对",
                   res["created"] is False and "结果不明" in res["reason"]
                   and "人工核对" in res["reason"] and len(rb_tasks(store)) == 1,
                   res["reason"])

    # 6.2 已提交后失败（无 ambiguous 标志）→ 同样禁止自动重试
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            bad = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                          source_exchange="bybit", dest_exchange="okx",
                                          amount_usd=10.0, now=clock.now() - 7200)
            bad.update({"state": "FAILED", "withdraw_id": "wd-2", "last_error": "提现被拒"})
            store.transfers.append(bad)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "提现已提交后失败 → 禁止自动重试",
                   res["created"] is False and "人工核对" in res["reason"]
                   and len(rb_tasks(store)) == 1, res["reason"])

    # 6.3 同目标所失败冷却
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            bad = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                          source_exchange="bybit", dest_exchange="okx",
                                          amount_usd=10.0, now=clock.now() - 60)
            bad.update({"state": "FAILED", "last_error": "提现失败"})
            bad["updated_ts"] = clock.now() - 60
            store.transfers.append(bad)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "同目标所失败冷却中 → 不发起",
                   res["created"] is False and "冷却中" in res["reason"]
                   and len(rb_tasks(store)) == 1, res["reason"])
            res2 = eng._maybe_rebalance_for_open(cand, clock.now() + settings.REBALANCE_FAIL_COOLDOWN_S + 1, notional)
            expect(results, "冷却期满（未到当日上限）→ 恢复可发起",
                   res2["created"] is True and len(rb_tasks(store)) == 2, res2["reason"])

    # 6.4 当日上限
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            for i in range(int(settings.REBALANCE_MAX_PER_DAY)):
                t = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                            source_exchange="bybit", dest_exchange="binance",
                                            amount_usd=10.0, now=clock.now() - (i + 1) * 60)
                t.update({"state": "COMPLETED", "updated_ts": clock.now() - (i + 1) * 60})
                store.transfers.append(t)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "当日补足达到上限 → 不发起",
                   res["created"] is False and "上限" in res["reason"]
                   and len(rb_tasks(store)) == int(settings.REBALANCE_MAX_PER_DAY), res["reason"])

    # 6.5 TRANSFER_ENABLED=false
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=False):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "直连划转关闭 → 不发起",
                   res["created"] is False and "TRANSFER_ENABLED=false" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])

    # 6.6 REBALANCE_ENABLED=false
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=False, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "自动补足关闭 → 不发起",
                   res["created"] is False and "REBALANCE_ENABLED=false" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])

    # 6.7 余额查询失败
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            def _boom():
                raise RuntimeError("api down")
            clients["okx"].available_usd = _boom
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "余额查询失败 → 放弃补足并记录原因",
                   res["created"] is False and "余额查询失败" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])

    # 6.8 所有提现网络被暂停
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            clients["bybit"].withdraw_network_available = lambda net: False
            clients["binance"].withdraw_network_available = lambda net: False
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "提现网络全暂停 → 不发起（无可用补足通道）",
                   res["created"] is False and "无可用补足通道" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])

    # 6.9 全所都没钱 → 不创建任务，且保留候选 5 分钟冷却（走完整 run_once）
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 0.0, "bybit": 0.0, "okx": 0.0})
            set_signal(src, make_opp("G", "okx", -1.5, "bybit", 0.5))
            out = eng.run_once()
            expect(results, "全所无资金：不创建任务、无仓位、候选冷却保留",
                   len(rb_tasks(store)) == 0 and len(store.positions) == 0
                   and total_orders(clients) == 0
                   and store.candidate_in_cooldown("G", "okx", "bybit", clock.now())
                   and any("资金补足未发起" in s for s in logs),
                   f"tasks={len(rb_tasks(store))} cd={store.candidate_in_cooldown('G', 'okx', 'bybit', clock.now())}")


# ====================================================================== 7
def scenario_run_forever_fast_forward(results: list[bool]) -> None:
    print("\n7) run_forever 空仓：每拍推进补足划转，到账后立即触发下一轮（不等 20s 轮询间隔）")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               WATCHDOG_ENABLED=False, CLOCK_SYNC_ENABLED=False):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            t = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                        source_exchange="bybit", dest_exchange="okx",
                                        amount_usd=31.5, now=clock.now())
            t["state"] = "WITHDRAW_PENDING"
            t["withdraw_id"] = "wd-pending"
            store.transfers.append(t)
            calls: list[float] = []

            def fake_process(task, now, persist=None):
                if task.get("state") in ("COMPLETED", "FAILED", "SKIPPED"):
                    return False
                task["state"] = "COMPLETED"
                task["net_amount"] = 31.43
                task["updated_ts"] = float(now)
                return True

            def fake_run_once():
                calls.append(time.monotonic())
                return {"ts": clock.now(), "halted": len(calls) >= 2, "actions": [], "reports": []}

            eng.funding.process_task = fake_process
            eng.run_once = fake_run_once
            t0 = time.monotonic()
            eng.run_forever(iterations=None, interval=20.0)
            elapsed = time.monotonic() - t0
            expect(results, "第 1 次 run_once 返回后空仓拍完成划转并立即触发第 2 次 run_once（远快于 20s 间隔）",
                   len(calls) == 2 and elapsed < 3.0 and t["state"] == "COMPLETED",
                   f"calls={len(calls)} elapsed={elapsed:.2f}s state={t['state']}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    scenario_bybit_to_okx(results)
    scenario_idle_bybit_to_okx(results)
    scenario_multi_round_both_short(results)
    scenario_sufficient_no_transfer(results)
    scenario_parity_btw_style(results)
    scenario_parity_tolerance(results)
    scenario_parity_unfixable_blocks_open(results)
    scenario_active_blocks_run_once(results)
    scenario_guards(results)
    scenario_run_forever_fast_forward(results)
    ok = all(results)
    print(f"\n结果：{sum(results)}/{len(results)} 通过" + ("" if ok else "  ← 存在失败"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
