"""币安中心协调资金调度自检（全离线，纸面客户端，不联网）。

场景：
  1. 平仓后自动回笼 Bybit→Binance，再由 Binance 按动态资金池向两腿各转整数 49U（名义 245 @5x），到账后开仓
  2. 持续空仓回笼：Bybit/OKX 余额全部归集到 Binance 现货，不留遗漏
  3. 中心所本身是腿（Binance/Bybit 信号）：回笼后中心所现货内部划入期货并只给 Bybit 转 49U
  4. 资金调度门禁直接校验：两腿已一致/容忍度内不划转；闲置所先回笼；动态仓位不足拦截；hub 不足先归集
  5. 划转进行中：run_once 返回 NONE，不尝试开仓（回笼/分配两种）
  6. 安全护栏：结果不明/已提交后失败/失败冷却/当日上限/划转关闭/调度关闭/余额查询失败/网络暂停/全所无资金
  7. run_forever 空仓时每拍推进调度划转，到账后立即触发下一轮决策（不等轮询间隔）
  8. 动态每腿本金：B=97.9→48/240、101→50/250、88.06→44/220；已到位两腿动态 funded
  9. 历史 FAILED（已到账 hub 现货）任务迁移 COMPLETED，不重复提现且不阻塞分配
 10. 中心所资金归拢失败硬阻断本轮开仓/分配，恢复后自动继续
 11. 最小下单名义/数量门槛：动态名义低于交易所 min_notional/min_qty×乘数×价格时拒绝
 12. 确认方案后先实时拉取标记价/资金费率复验，翻转/偏离则拒绝且绝不先转账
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


class _LivePaper(PaperClient):
    """测试用实盘形态客户端：live=True，按配置返回实时标记价/资金费率快照。"""
    live = True

    def __init__(self, name: str, **kw):
        super().__init__(name, **kw)
        self.snap_funding: float = 0.0
        self.snap_mark: float | None = None
        self.snap_none: bool = False

    def live_derivatives_snapshot(self, symbol: str):
        if self.snap_none:
            return None
        m = float(self.snap_mark if self.snap_mark is not None else self._mark(symbol))
        return {"exchange": self.name, "symbol": symbol, "mark_price": m, "index_price": m,
                "funding_rate": float(self.snap_funding), "funding_interval_h": 8.0,
                "next_funding_ts": None, "ts": time.time(), "live": True}


def build_env(tmp: str, clock: Clock, balances: dict[str, float], client_cls=PaperClient):
    src = FakeSource(clock)
    listener = SignalListener(sources=[src], exchanges=["binance", "bybit", "okx"],
                              min_apr=200, min_vol_usd=5e6, min_gap_8h=0.02,
                              max_age_s=180, fee_bps=settings.TAKER_FEE_BPS)
    clients = {ex: client_cls(ex, latency_ms=1.0, balance_usd=bal) for ex, bal in balances.items()}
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
    max_lev = float(settings.open_exchange_leverage())
    buf = 1.0 + max(0.0, float(settings.MARGIN_BUFFER_PCT)) / 100.0
    return notional * buf / max_lev + notional * fee_bps / 10000.0 + settings.REBALANCE_TOPUP_BUFFER_USDT


def total_orders(clients: dict[str, PaperClient]) -> int:
    return sum(len(c.calls) for c in clients.values())


def rb_tasks(store: StateStore) -> list[dict]:
    return [t for t in store.transfers if str(t.get("position_id") or "").startswith("rebalance")]


class _NotifyStub:
    def __init__(self) -> None:
        self.items: list[tuple[str, str, str]] = []

    def notify(self, text, **kw):
        self.items.append((str(text), str(kw.get("key") or ""), str(kw.get("level") or "")))
        return True


# ====================================================================== 1
def scenario_sweep_then_split_integer(results: list[bool]) -> None:
    print("\n1) Binance 31.44 / Bybit 68.10 / OKX 0.0048 空仓：先回笼 Bybit→Binance，再各转 49U 给两腿，到账开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            stub = _NotifyStub()
            eng.alerts = stub
            opp = lambda: make_opp("A", "okx", -1.5, "bybit", 0.5)
            set_signal(src, opp())
            # 第 1 轮：空仓自动回笼 Bybit→Binance
            out1 = eng.run_once()
            t1 = rb_tasks(store)
            exp_sweep_gross = 68.10  # 保留到分
            expect(results, "第1轮：不直接开仓，只发起 1 笔回笼 bybit→binance $68.10（OKX dust 跳过），hub 合约归拢到现货",
                   out1["actions"] and out1["actions"][0].type == "NONE"
                   and "资金归拢到中心所进行中" in out1["actions"][0].reason
                   and len(t1) == 1 and t1[0]["rebalance_kind"] == "sweep"
                   and t1[0]["source_exchange"] == "bybit" and t1[0]["dest_exchange"] == "binance"
                   and abs(float(t1[0]["amount_usd"]) - exp_sweep_gross) < 1e-9
                   and t1[0]["state"] == "CREATED" and t1[0]["network"] == "POLYGON"
                   and abs(clients["binance"].spot_available_usd() - 31.44) < 1e-9
                   and abs(clients["binance"].available_usd() - 0.0009) < 1e-9
                   and len(store.positions) == 0 and total_orders(clients) == 0,
                   f"actions={[(a.type, a.reason[:30]) for a in out1['actions']]} tasks={len(t1)}")
            expect(results, "回笼发起有日志与通知",
                   any("平仓后资金回笼已发起" in s for s in logs)
                   and any("平仓后资金回笼已发起" in t and k.startswith("rebalance-start-")
                           for t, k, _lv in stub.items),
                   f"notified={[(k, lv) for _t, k, lv in stub.items]}")
            # 第 2 轮：回笼到账，Binance 成为协调池（≈99.47），向两腿各转整数 49U
            clock.advance(60)
            set_signal(src, opp())
            out2 = eng.run_once()
            t2 = rb_tasks(store)
            splits = [t for t in t2 if t.get("rebalance_kind") != "sweep"]
            expect(results, "第2轮：回笼 COMPLETED，到账通知‘资金回笼到账’",
                   t1[0]["state"] == "COMPLETED"
                   and any("资金回笼到账" in t and k.startswith("rebalance-done-")
                           for t, k, _lv in stub.items),
                   f"state={t1[0]['state']}")
            expect(results, "第2轮：Binance 向 okx/bybit 各转 $49.03（净 49.00），plan=49/245，仍未开仓",
                   any("资金调度：" in s for s in logs)
                   and len(splits) == 2
                   and {t["dest_exchange"] for t in splits} == {"okx", "bybit"}
                   and all(t["source_exchange"] == "binance"
                           and abs(float(t["amount_usd"]) - 49.03) < 1e-9
                           and abs(float(t["net_est_usd"]) - 49.00) < 1e-9
                           and abs(float(t.get("plan_principal_usd") or 0.0) - 49.0) < 1e-9
                           and abs(float(t.get("plan_notional_usd") or 0.0) - 245.0) < 1e-9
                           for t in splits)
                   and len(store.positions) == 0 and total_orders(clients) == 0,
                   str([(t["source_exchange"], t["dest_exchange"], t["amount_usd"], t["net_est_usd"])
                        for t in splits]))
            expect(results, "候选 5 分钟冷却已清除（到账后可立即重评估）",
                   not store.candidate_in_cooldown("A", "okx", "bybit", clock.now()))
            # 第 3 轮：两笔分配到账，合并校验通过后自动开仓 OKX 多 / Bybit 空
            clock.advance(60)
            set_signal(src, opp())
            eng.run_once()
            expect(results, "第3轮：两笔分配 COMPLETED 后自动开仓 OKX 多 / Bybit 空，双腿成交",
                   len(store.positions) == 1 and store.positions[0].long_exchange == "okx"
                   and store.positions[0].short_exchange == "bybit"
                   and clients["okx"].position_qty("AUSDT") > 0
                   and abs(clients["okx"].position_qty("AUSDT")
                           + clients["bybit"].position_qty("AUSDT")) < 1e-9
                   and all(t["state"] == "COMPLETED" for t in rb_tasks(store)),
                   f"pos={[(p.coin, p.long_exchange, p.short_exchange) for p in store.positions]} "
                   f"tasks={[t['state'] for t in rb_tasks(store)]}")
            okx_bal, byb_bal, bnc_bal = (clients["okx"].available_usd(),
                                         clients["bybit"].available_usd(),
                                         clients["binance"].available_usd())
            bnc_spot = clients["binance"].spot_available_usd()
            rmin = max(req_min_for(eng, "okx", 245.0),
                       req_min_for(eng, "bybit", 245.0))
            expect(results, "两腿到账后≈49.00 基本一致且≥最低可用(43.98)；Binance 现货余≈1.41、合约仅余 dust",
                   abs(okx_bal - 49.0048) < 0.01 and abs(byb_bal - 49.0023) < 0.01
                   and abs(okx_bal - byb_bal) < 0.02
                   and okx_bal >= rmin and byb_bal >= rmin
                   and abs(bnc_bal - 0.0009) < 0.001
                   and abs(bnc_spot - 1.41) < 0.02,
                   f"okx={okx_bal:.4f} bybit={byb_bal:.4f} binance_fut={bnc_bal:.4f} "
                   f"binance_spot={bnc_spot:.4f} rmin={rmin:.3f}")


# ====================================================================== 2
def scenario_flat_sweep_no_leak(results: list[bool]) -> None:
    print("\n2) 空仓无信号也持续回笼：Bybit/OKX 余额全部归集回 Binance，不留资金遗漏")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 99.0, "bybit": 48.97, "okx": 48.9748})
            src.opps = []
            out = eng.run_once()
            tasks = rb_tasks(store)
            expect(results, "空仓触发 2 笔回笼：bybit→binance $48.97、okx→binance $48.97（保留到分）",
                   out["actions"] and out["actions"][0].type == "NONE"
                   and len(tasks) == 2
                   and {(t["source_exchange"], t["dest_exchange"], float(t["amount_usd"]),
                         t["rebalance_kind"]) for t in tasks}
                   == {("bybit", "binance", 48.97, "sweep"), ("okx", "binance", 48.97, "sweep")}
                   and len(store.positions) == 0,
                   str([(t["source_exchange"], t["amount_usd"], t["state"]) for t in tasks]))
            clock.advance(60)
            eng.run_once()
            expect(results, "下一轮到账：两笔均 COMPLETED，Binance 现货≈196.87（合约 0），Bybit 归零、OKX 仅余找零 dust",
                   all(t["state"] == "COMPLETED" for t in tasks)
                   and len(rb_tasks(store)) == 2
                   and abs(clients["bybit"].available_usd()) < 1e-9
                   and abs(clients["okx"].available_usd() - 0.0048) < 1e-9
                   and abs(clients["binance"].available_usd()) < 1e-9
                   and abs(clients["binance"].spot_available_usd() - (99.0 + 48.90 + 48.9669)) < 0.01,
                   f"bnc_fut={clients['binance'].available_usd():.4f} "
                   f"bnc_spot={clients['binance'].spot_available_usd():.4f} "
                   f"byb={clients['bybit'].available_usd():.4f} okx={clients['okx'].available_usd():.4f}")
            clock.advance(60)
            eng.run_once()
            expect(results, "再下一轮无新增回笼任务（无资金遗漏、不重复提现）",
                   len(rb_tasks(store)) == 2)


# ====================================================================== 3
def scenario_hub_is_leg(results: list[bool]) -> None:
    print("\n3) 信号 Binance/Bybit（中心所本身是腿）：回笼后中心所现货 49U 内部划入期货，只给 Bybit 转 49.03U")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            opp = lambda: make_opp("BTW", "binance", -1.5, "bybit", 0.5)
            set_signal(src, opp())
            eng.run_once()
            clock.advance(60)
            set_signal(src, opp())
            eng.run_once()
            splits = [t for t in rb_tasks(store) if t.get("rebalance_kind") != "sweep"]
            expect(results, "只发起 1 笔分配 binance→bybit $49.03（净 49.00；不给自己转、不给闲置 OKX 转）且中心所现货已内部划入期货",
                   len(splits) == 1 and splits[0]["dest_exchange"] == "bybit"
                   and abs(float(splits[0]["amount_usd"]) - 49.03) < 1e-9
                   and abs(float(splits[0]["net_est_usd"]) - 49.00) < 1e-9
                   and abs(clients["binance"].available_usd() - 49.0009) < 1e-9
                   and abs(clients["binance"].spot_available_usd() - 50.47) < 0.01
                   and len(store.positions) == 0,
                   str([(t["dest_exchange"], t["amount_usd"]) for t in splits])
                   + f" spot={clients['binance'].spot_available_usd():.4f}")
            clock.advance(60)
            set_signal(src, opp())
            eng.run_once()
            bnc_bal, byb_bal = clients["binance"].available_usd(), clients["bybit"].available_usd()
            bnc_spot = clients["binance"].spot_available_usd()
            expect(results, "到账后自动开仓 Binance 多 / Bybit 空，两腿期货≈49.0009/49.0023，Binance 现货余≈1.44",
                   len(store.positions) == 1 and store.positions[0].coin == "BTW"
                   and store.positions[0].long_exchange == "binance"
                   and store.positions[0].short_exchange == "bybit"
                   and abs(bnc_bal - 49.0009) < 0.01 and abs(byb_bal - 49.0023) < 0.01
                   and abs(bnc_bal - byb_bal) < 0.02
                   and abs(bnc_spot - 1.44) < 0.02,
                   f"binance_fut={bnc_bal:.4f} binance_spot={bnc_spot:.4f} "
                   f"bybit={byb_bal:.4f} pos={len(store.positions)}")


# ====================================================================== 4
def scenario_gate_direct(results: list[bool]) -> None:
    print("\n4) 门禁直接校验：一致/容忍内不划转；闲置所先回笼；动态仓位不足拦截；hub 不足先归集超额腿")
    notional = settings.per_leg_notional_usd()
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            # 4a 两腿已一致且充足
            eng, src, clients, store, logs = build_env(
                tempfile.mkdtemp(), clock, {"binance": 40.0, "bybit": 40.0, "okx": 40.0})
            res = eng._maybe_rebalance_for_open(make_opp("D", "okx", -1.5, "bybit", 0.5),
                                                clock.now(), notional)
            expect(results, "两腿分别 40/40 已一致且≥最低可用 → ok=True、不发起划转",
                   res["ok"] is True and res["needed"] is False and res["created"] is False
                   and len(rb_tasks(store)) == 0, res["reason"])
            # 4b 容忍度内
            eng, src, clients, store, logs = build_env(
                tempfile.mkdtemp(), clock, {"binance": 90.0, "bybit": 31.44, "okx": 32.0})
            res = eng._maybe_rebalance_for_open(make_opp("T", "bybit", -1.5, "okx", 0.5),
                                                clock.now(), notional)
            expect(results, "两腿差 0.56U ≤ 容忍 3.2U → ok=True、不划转",
                   res["ok"] is True and res["needed"] is False and len(rb_tasks(store)) == 0,
                   res["reason"])
            # 4c 闲置所仍有余额 → 先把 hub 合约归拢到现货并发起 bybit→hub 回笼（不直接开仓）
            eng, src, clients, store, logs = build_env(
                tempfile.mkdtemp(), clock, {"binance": 30.0, "bybit": 5.0, "okx": 0.0048})
            res = eng._maybe_rebalance_for_open(make_opp("I", "binance", -1.5, "okx", 0.5),
                                                clock.now(), notional)
            tasks_c = rb_tasks(store)
            expect(results, "闲置所 bybit $5.00 → 先归拢发起 bybit→binance 回笼 $5.00（hub 30→现货），本轮不开仓",
                   res["ok"] is False and res["needed"] is True and res["created"] is True
                   and res["action"] == "sweep" and len(tasks_c) == 1
                   and tasks_c[0]["rebalance_kind"] == "sweep"
                   and tasks_c[0]["source_exchange"] == "bybit"
                   and abs(float(tasks_c[0]["amount_usd"]) - 5.0) < 1e-9
                   and abs(clients["binance"].spot_available_usd() - 30.0) < 1e-9,
                   res["reason"])
            # 4d 回笼到账后资金池≈19.93，动态每腿净本金 9 → 名义 45，低于最低可用 10.53 → 拦截
            eng, src, clients, store, logs = build_env(
                tempfile.mkdtemp(), clock, {"binance": 10.0, "bybit": 10.0, "okx": 0.0048})
            src.opps = []
            res0 = eng._maybe_rebalance_for_open(make_opp("P", "okx", -1.5, "bybit", 0.5),
                                                 clock.now(), notional)
            expect(results, "4d 前置：bybit $10.00 先回笼到 binance（hub 合约 10→现货）",
                   res0["created"] is True and res0["action"] == "sweep"
                   and len(rb_tasks(store)) == 1
                   and abs(clients["binance"].spot_available_usd() - 10.0) < 1e-9,
                   res0["reason"])
            clock.advance(60)
            eng.run_once()
            t_after = rb_tasks(store)
            expect(results, "4d 回笼到账：bybit→binance COMPLETED，binance 现货≈19.93、bybit 归零",
                   len(t_after) == 1 and t_after[0]["state"] == "COMPLETED"
                   and abs(clients["binance"].spot_available_usd() - 19.93) < 0.01
                   and abs(clients["bybit"].available_usd()) < 1e-9,
                   f"state={t_after[0]['state']} spot={clients['binance'].spot_available_usd():.4f}")
            res = eng._maybe_rebalance_for_open(make_opp("P", "okx", -1.5, "bybit", 0.5),
                                                clock.now(), notional)
            expect(results, "动态每腿净本金 $9（名义 $45）< 最低可用 10.53 → 阻止开仓，不创建分配任务",
                   res["ok"] is False and res["created"] is False and res["action"] == "blocked"
                   and "动态仓位不足" in res["reason"] and "最低可用" in res["reason"]
                   and len(rb_tasks(store)) == 1, res["reason"])
            # 4e hub 余额不足但非中心腿有超额 → 先归集该腿回中心所
            eng, src, clients, store, logs = build_env(
                tempfile.mkdtemp(), clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            res = eng._maybe_rebalance_for_open(make_opp("X", "okx", -1.5, "bybit", 0.5),
                                                clock.now(), notional)
            tasks = rb_tasks(store)
            expect(results, "Binance 31.44 不够分而 Bybit 超额 → 先归拢 hub 合约 31.44 到现货并发起 bybit→binance 归集 $68.10",
                   res["created"] is True and res["ok"] is False and len(tasks) == 1
                   and tasks[0]["rebalance_kind"] == "sweep"
                   and tasks[0]["source_exchange"] == "bybit"
                   and tasks[0]["dest_exchange"] == "binance"
                   and abs(float(tasks[0]["amount_usd"]) - 68.10) < 1e-9
                   and abs(clients["binance"].spot_available_usd() - 31.44) < 1e-9,
                   str([(t["source_exchange"], t["dest_exchange"], t["amount_usd"], t["rebalance_kind"])
                        for t in tasks]))


# ====================================================================== 5
def scenario_active_blocks_run_once(results: list[bool]) -> None:
    print("\n5) 资金调度划转进行中：run_once 返回 NONE 且不尝试开仓（分配中 / 回笼中）")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True):
            clock = Clock()
            # 5a 分配任务进行中
            eng, src, clients, store, logs = build_env(
                tempfile.mkdtemp(), clock, {"binance": 99.4, "bybit": 0.0048, "okx": 0.0048})
            set_signal(src, make_opp("E", "okx", -1.5, "bybit", 0.5))
            eng.run_once()
            tasks = rb_tasks(store)
            expect(results, "前置：分配任务已创建（CREATED）",
                   len(tasks) == 2 and all(t["state"] == "CREATED" for t in tasks))
            orig = eng.funding.process_task
            eng.funding.process_task = lambda task, now, persist=None: True  # 模拟仍在处理中
            try:
                clock.advance(60)
                set_signal(src, make_opp("E", "okx", -1.5, "bybit", 0.5))
                orders0 = total_orders(clients)
                out = eng.run_once()
                expect(results, "活跃分配期间动作=NONE，日志提示进行中，无下单",
                       len(out["actions"]) == 1 and out["actions"][0].type == "NONE"
                       and "资金调度划转进行中" in out["actions"][0].reason
                       and "资金补足" in out["actions"][0].reason
                       and len(store.positions) == 0 and total_orders(clients) == orders0
                       and all(t["state"] == "CREATED" for t in tasks),
                       f"actions={[(a.type, a.reason[:50]) for a in out['actions']]}")
            finally:
                eng.funding.process_task = orig
            # 5b 回笼任务进行中
            eng2, src2, clients2, store2, logs2 = build_env(
                tempfile.mkdtemp(), clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            eng2.run_once()
            t2 = rb_tasks(store2)
            eng2.funding.process_task = lambda task, now, persist=None: True
            try:
                clock.advance(60)
                orders20 = total_orders(clients2)
                out2 = eng2.run_once()
                expect(results, "活跃回笼期间动作=NONE，提示资金回笼进行中，无下单",
                       len(t2) == 1 and t2[0]["rebalance_kind"] == "sweep"
                       and out2["actions"][0].type == "NONE"
                       and "资金调度划转进行中" in out2["actions"][0].reason
                       and "资金回笼" in out2["actions"][0].reason
                       and len(store2.positions) == 0 and total_orders(clients2) == orders20,
                       f"actions={[(a.type, a.reason[:50]) for a in out2['actions']]}")
            finally:
                eng2.funding.process_task = orig


# ====================================================================== 6
def scenario_guards(results: list[bool]) -> None:
    print("\n6) 安全护栏：不明确认/失败冷却/当日上限/划转关闭/调度关闭/余额查询失败/网络暂停/全所无资金")
    notional = settings.per_leg_notional_usd()
    cand = make_opp("F", "okx", -1.5, "bybit", 0.5)
    hub_bal = {"binance": 99.4, "bybit": 0.0048, "okx": 0.0048}

    # 6.1 ambiguous 任务 → 永久禁止自动调度，需人工核对
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            bad = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                          source_exchange="binance", dest_exchange="okx",
                                          amount_usd=10.0, now=clock.now() - 7200)
            bad.update({"state": "FAILED", "ambiguous": True, "withdraw_id": "wd-1",
                        "last_error": "提现提交异常"})
            store.transfers.append(bad)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "存在结果不明任务 → 不发起且提示需人工核对",
                   res["created"] is False and "结果不明" in res["reason"]
                   and "人工核对" in res["reason"] and len(rb_tasks(store)) == 1,
                   res["reason"])

    # 6.2 已提交后失败（无 ambiguous 标志）→ 同样禁止自动重试
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            bad = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                          source_exchange="binance", dest_exchange="okx",
                                          amount_usd=10.0, now=clock.now() - 7200)
            bad.update({"state": "FAILED", "withdraw_id": "wd-2", "last_error": "提现被拒"})
            store.transfers.append(bad)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "提现已提交后失败 → 禁止自动重试",
                   res["created"] is False and "人工核对" in res["reason"]
                   and len(rb_tasks(store)) == 1, res["reason"])

    # 6.3 同目标所失败冷却
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            bad = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                          source_exchange="binance", dest_exchange="okx",
                                          amount_usd=10.0, now=clock.now() - 60)
            bad.update({"state": "FAILED", "last_error": "提现失败"})
            bad["updated_ts"] = clock.now() - 60
            store.transfers.append(bad)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "同目标所失败冷却中 → 不发起",
                   res["created"] is False and "冷却中" in res["reason"]
                   and len(rb_tasks(store)) == 1, res["reason"])
            res2 = eng._maybe_rebalance_for_open(
                cand, clock.now() + settings.REBALANCE_FAIL_COOLDOWN_S + 1, notional)
            expect(results, "冷却期满（未到当日上限）→ 恢复可发起（okx/bybit 共 2 笔）",
                   res2["created"] is True and len(rb_tasks(store)) == 3, res2["reason"])

    # 6.3b 链上确认中(RW00441)属瞬时错误 → 仅短冷却，不占用 30 分钟失败冷却
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            bad = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                          source_exchange="binance", dest_exchange="okx",
                                          amount_usd=10.0, now=clock.now() - 60)
            bad.update({"state": "FAILED", "updated_ts": clock.now() - 60,
                        "last_error": "binance 提现被拒：[RW00441] still being confirmed on the blockchain"})
            store.transfers.append(bad)
            b1 = eng._rebalance_recent_block("okx", clock.now())
            b2 = eng._rebalance_recent_block(
                "okx", clock.now() + settings.REBALANCE_TRANSIENT_COOLDOWN_S + 1)
            expect(results, "RW00441 瞬时错误：60s 内短冷却、120s 后立即解除（不等 30 分钟）",
                   "秒冷却中" in b1 and b2 == "",
                   f"b1={b1} b2={b2}")

    # 6.4 当日上限
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            for i in range(int(settings.REBALANCE_MAX_PER_DAY)):
                t = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                            source_exchange="bybit", dest_exchange="binance",
                                            amount_usd=10.0, now=clock.now() - (i + 1) * 60)
                t.update({"state": "COMPLETED", "updated_ts": clock.now() - (i + 1) * 60})
                store.transfers.append(t)
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "当日调度达到上限 → 不发起",
                   res["created"] is False and "上限" in res["reason"]
                   and len(rb_tasks(store)) == int(settings.REBALANCE_MAX_PER_DAY), res["reason"])

    # 6.5 TRANSFER_ENABLED=false
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=False, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "直连划转关闭 → 不发起",
                   res["created"] is False and "TRANSFER_ENABLED=false" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])

    # 6.6 REBALANCE_ENABLED=false
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=False, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "资金调度关闭 → 不发起",
                   res["created"] is False and "REBALANCE_ENABLED=false" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])
            sw = eng._maybe_sweep_to_hub(clock.now())
            expect(results, "资金调度关闭 → 空仓也不回笼",
                   sw["created"] is False and len(rb_tasks(store)) == 0)

    # 6.7 余额查询失败
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))

            def _boom():
                raise RuntimeError("api down")
            clients["okx"].available_usd = _boom
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "余额查询失败 → 放弃调度并记录原因",
                   res["created"] is False and res["ok"] is False
                   and "余额查询失败" in res["reason"] and len(rb_tasks(store)) == 0, res["reason"])

    # 6.8 提现网络暂停
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(tmp, clock, dict(hub_bal))
            clients["binance"].withdraw_network_available = lambda net: False
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "中心所提现网络全暂停 → 不发起（无法分配）",
                   res["created"] is False and "提现网络暂不可用" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            clients["binance"].withdraw_network_available = lambda net: False
            clients["bybit"].withdraw_network_available = lambda net: False
            res = eng._maybe_rebalance_for_open(cand, clock.now(), notional)
            expect(results, "中心所钱不够且超额腿提现暂停 → 不发起（暂无法提现回笼）",
                   res["created"] is False and "暂无法提现回笼" in res["reason"]
                   and len(rb_tasks(store)) == 0, res["reason"])

    # 6.9 全所都没钱 → 不创建任务，且保留候选 5 分钟冷却（走完整 run_once）
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 0.0, "bybit": 0.0, "okx": 0.0})
            set_signal(src, make_opp("G", "okx", -1.5, "bybit", 0.5))
            out = eng.run_once()
            expect(results, "全所无资金：不创建任务、无仓位、候选冷却保留、日志说明原因",
                   len(rb_tasks(store)) == 0 and len(store.positions) == 0
                   and total_orders(clients) == 0
                   and store.candidate_in_cooldown("G", "okx", "bybit", clock.now())
                   and any("资金补足未发起" in s for s in logs),
                   f"tasks={len(rb_tasks(store))} cd={store.candidate_in_cooldown('G', 'okx', 'bybit', clock.now())}")


# ====================================================================== 8
def scenario_dynamic_sizing_examples(results: list[bool]) -> None:
    print("\n8) 动态每腿本金：B=97.9→48/240、101→50/250、88.06→44/220；已到位两腿动态 funded")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 0.0, "bybit": 0.0048, "okx": 0.0048})
            cand = make_opp("D", "okx", -1.5, "bybit", 0.5)
            for B, exp_m, exp_gross in ((97.9, 48, 48.03), (101.0, 50, 50.03), (88.06, 44, 44.03)):
                clients["binance"].spot_balance = B
                clients["binance"].balance = 0.0
                plan = eng._plan_open_funding(cand, clock.now())
                expect(results, f"B=${B:.2f} → 每腿净本金 ${exp_m}（名义 ${exp_m * 5} @5x），转 ${exp_gross:.2f} 净≈${exp_m:.2f}",
                       plan["action"] == "allocate" and plan["principal"] == exp_m
                       and abs(plan["notional"] - exp_m * 5.0) < 1e-9
                       and len(plan["plan"]) == 2
                       and all(abs(float(t[2]) - exp_gross) < 1e-9 for t in plan["plan"]),
                       f"action={plan['action']} principal={plan['principal']} notional={plan['notional']} "
                       f"plan={[(t[0], t[1], t[2]) for t in plan['plan']]}")
            # 盈亏滚动：盈利后本金 101 扩到 50/250；亏损后本金 88.06 缩到 44/220（上面已覆盖）
            # 两腿已到位且一致：不再划转，按两腿实际余额动态确定名义
            clients["binance"].spot_balance = 1.84
            clients["bybit"].balance = 48.0
            clients["okx"].balance = 48.0
            plan_f = eng._plan_open_funding(cand, clock.now())
            expect(results, "两腿已到位 48/48（差 0）→ funded，不划转，动态名义 $240",
                   plan_f["action"] == "funded" and plan_f["ok"] is True
                   and plan_f["needed"] is False and plan_f["principal"] == 48.0
                   and abs(plan_f["notional"] - 240.0) < 1e-9,
                   f"action={plan_f['action']} principal={plan_f['principal']} notional={plan_f['notional']}")


# ====================================================================== 9
def scenario_legacy_hub_task_migrates(results: list[bool]) -> None:
    print("\n9) 历史 FAILED（已到账 hub 现货、仅现货→期货失败）任务迁移 COMPLETED，不重复提现、不阻塞分配")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 50.07, "bybit": 0.0023, "okx": 0.0048})
            clients["binance"].spot_balance = 48.9
            legacy = eng.funding.create_task(
                position_id="rebalance", coin="USDT", source_exchange="bybit",
                dest_exchange="binance", amount_usd=48.97, now=clock.now() - 120)
            legacy.update({"state": "FAILED", "deposited": True, "withdraw_id": "270663334",
                           "ambiguous": False, "withdraw_inflight": False,
                           "net_amount": 48.9, "last_error": "中心所现货→期货划转失败",
                           "updated_ts": clock.now() - 120})
            store.transfers.append(legacy)
            store.save()
            migrated = eng._migrate_legacy_hub_tasks(clock.now())
            block_after = eng._rebalance_recent_block("binance", clock.now())
            expect(results, "历史任务迁移为 COMPLETED（保留 withdraw_id、标记 legacy_migrated），不再重试提现也不阻塞",
                   migrated == 1 and legacy["state"] == "COMPLETED"
                   and legacy.get("legacy_migrated") is True
                   and legacy.get("withdraw_id") == "270663334" and block_after == "",
                   f"migrated={migrated} state={legacy['state']} "
                   f"flag={legacy.get('legacy_migrated')} block={block_after}")
            set_signal(src, make_opp("L", "okx", -1.5, "bybit", 0.5))
            eng.run_once()
            tasks = rb_tasks(store)
            alloc = [t for t in tasks if t.get("id") != legacy.get("id")]
            expect(results, "迁移不阻塞分配：hub 合约 50.07 归拢现货后总池 98.97 → 各腿 $49.03（净 49.00）",
                   len(tasks) == 3 and len(alloc) == 2
                   and {t["dest_exchange"] for t in alloc} == {"okx", "bybit"}
                   and all(t.get("rebalance_kind") != "sweep"
                           and t["source_exchange"] == "binance"
                           and abs(float(t["amount_usd"]) - 49.03) < 1e-9
                           and abs(float(t["net_est_usd"]) - 49.0) < 1e-9
                           and t["state"] == "CREATED" for t in alloc)
                   and abs(clients["binance"].spot_available_usd() - 98.97) < 0.01
                   and abs(clients["binance"].available_usd()) < 1e-9,
                   str([(t["source_exchange"], t["dest_exchange"], t["amount_usd"], t["state"])
                        for t in alloc]) + f" spot={clients['binance'].spot_available_usd():.4f}")


# ====================================================================== 10
def scenario_hub_hard_block_and_funded_s2f(results: list[bool]) -> None:
    print("\n10) 中心所归拢失败硬阻断本轮；恢复后自动继续；funded 中心腿现货→期货失败阻断、成功划转")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 50.0, "bybit": 0.0048, "okx": 0.0048})
            clients["binance"].spot_balance = 48.9
            clients["binance"].fail_transfer = True
            set_signal(src, make_opp("H", "okx", -1.5, "bybit", 0.5))
            out = eng.run_once()
            expect(results, "hub 合约→现货失败 → 本轮硬阻断，不创建任务/不下单/不开仓",
                   out["actions"] and out["actions"][0].type == "NONE"
                   and "中心所资金归拢失败" in out["actions"][0].reason
                   and len(rb_tasks(store)) == 0 and len(store.positions) == 0
                   and total_orders(clients) == 0
                   and abs(clients["binance"].available_usd() - 50.0) < 1e-9
                   and abs(clients["binance"].spot_available_usd() - 48.9) < 1e-9,
                   f"actions={[(a.type, a.reason[:50]) for a in out['actions']]}")
            clients["binance"].fail_transfer = False
            clock.advance(60)
            set_signal(src, make_opp("H", "okx", -1.5, "bybit", 0.5))
            eng.run_once()
            tasks = rb_tasks(store)
            expect(results, "恢复后下一轮：hub 50.0 归拢现货（总池 98.90）→ 发起两笔 $49.03 分配",
                   len(tasks) == 2
                   and all(t.get("rebalance_kind") != "sweep" and t["source_exchange"] == "binance"
                           and abs(float(t["amount_usd"]) - 49.03) < 1e-9
                           and t["state"] == "CREATED" for t in tasks)
                   and abs(clients["binance"].spot_available_usd() - 98.9) < 0.01,
                   str([(t["source_exchange"], t["dest_exchange"], t["amount_usd"], t["state"])
                        for t in tasks]))
            # funded 且中心所本身是腿：hub 现货需内部划入期货；划转失败阻断，成功后才 ok
            eng2, src2, clients2, store2, logs2 = build_env(
                tempfile.mkdtemp(), clock, {"binance": 0.0, "bybit": 49.0, "okx": 0.0048})
            clients2["binance"].spot_balance = 50.5
            cand = make_opp("B", "binance", -1.5, "bybit", 0.5)
            clients2["binance"].fail_transfer = True
            res_bad = eng2._maybe_rebalance_for_open(cand, clock.now(), 245.0)
            expect(results, "funded 中心腿现货→期货划转失败 → ok=False 阻断开仓，余额不动",
                   res_bad["ok"] is False and res_bad["needed"] is True
                   and "现货→期货划转失败" in res_bad["reason"]
                   and abs(clients2["binance"].spot_available_usd() - 50.5) < 1e-9
                   and abs(clients2["binance"].available_usd()) < 1e-9
                   and len(rb_tasks(store2)) == 0,
                   res_bad["reason"])
            clients2["binance"].fail_transfer = False
            res_ok = eng2._maybe_rebalance_for_open(cand, clock.now(), 245.0)
            expect(results, "funded 中心腿恢复：现货内部划入期货 $49.00，剩余现货 $1.50，ok=True",
                   res_ok["ok"] is True and res_ok["action"] == "funded"
                   and abs(res_ok["principal"] - 49.0) < 1e-9
                   and abs(clients2["binance"].available_usd() - 49.0) < 1e-9
                   and abs(clients2["binance"].spot_available_usd() - 1.5) < 1e-9,
                   res_ok["reason"])


# ====================================================================== 11
def scenario_exchange_min_order_block(results: list[bool]) -> None:
    print("\n11) 交易所最小下单门槛：动态名义低于 min_notional / min_qty×乘数×价格 时拒绝")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 0.0, "bybit": 0.0048, "okx": 0.0048})
            cand = make_opp("M", "okx", -1.5, "bybit", 0.5)
            clients["bybit"].min_notional = 100.0
            clients["okx"].min_notional = 100.0
            clients["binance"].spot_balance = 36.0
            plan_small = eng._plan_open_funding(cand, clock.now())
            expect(results, "B=$36 → 每腿净 17 / 名义 $85 < min_notional $100 → blocked 且提示交易所最小下单",
                   plan_small["action"] == "blocked"
                   and "交易所最小下单名义" in plan_small["reason"]
                   and "$85" in plan_small["reason"] and "$100" in plan_small["reason"],
                   plan_small["reason"])
            clients["binance"].spot_balance = 42.0
            plan_ok = eng._plan_open_funding(cand, clock.now())
            expect(results, "B=$42 → 每腿净 20 / 名义 $100 ≥ min_notional $100 → allocate",
                   plan_ok["action"] == "allocate" and plan_ok["principal"] == 20.0
                   and abs(plan_ok["notional"] - 100.0) < 1e-9,
                   f"action={plan_ok['action']} notional={plan_ok['notional']} reason={plan_ok['reason']}")
            clients["bybit"].min_qty = 120.0
            plan_qty = eng._plan_open_funding(cand, clock.now())
            expect(results, "bybit min_qty=120×乘数1×价格1=$120 > 名义 $100 → blocked 且提示最小下单名义",
                   plan_qty["action"] == "blocked"
                   and "交易所最小下单名义" in plan_qty["reason"]
                   and "$120" in plan_qty["reason"],
                   plan_qty["reason"])


# ====================================================================== 12
def scenario_live_gate_before_transfer(results: list[bool]) -> None:
    print("\n12) 候选确认后先实时复验（标记价/资金费率/盘口）：翻转/偏离/缺失 → 拒绝且绝不先转账")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True,
                               LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0,
                               ENTRY_LIVE_GATE_ENABLED=True, ENTRY_LIVE_MARK_DRIFT_PCT=1.0):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 0.0, "bybit": 0.0, "okx": 0.0}, client_cls=_LivePaper)
            clients["binance"].spot_balance = 99.47
            clients["okx"].snap_funding = -0.015
            clients["bybit"].snap_funding = 0.005
            cand = make_opp("A", "okx", -1.5, "bybit", 0.5)
            cand.ts = clock.now()
            why_ok = eng._verify_live_before_transfer(cand, 240.0)
            expect(results, "实时快照与信号一致（资费差 +2%/8h，标记价无偏离）→ 复验通过",
                   why_ok == "" and any("转账前实时复验 A 通过" in s for s in logs),
                   f"why={why_ok}")
            clients["bybit"].snap_funding = -0.02
            why_flip = eng._verify_live_before_transfer(cand, 240.0)
            expect(results, "空腿实时资费翻负（gap≤0）→ 拒绝并提示资费方向翻转",
                   "资费方向已翻转" in why_flip and "放弃转账" in why_flip, why_flip)
            clients["bybit"].snap_funding = 0.005
            clients["okx"].snap_mark = 1.05
            why_mark = eng._verify_live_before_transfer(cand, 240.0)
            expect(results, "多腿实时标记价偏离信号价 5% > 1% → 拒绝并提示标记价偏离",
                   "标记价" in why_mark and "偏离" in why_mark and "放弃转账" in why_mark, why_mark)
            clients["okx"].snap_mark = None
            clients["okx"].snap_none = True
            why_none = eng._verify_live_before_transfer(cand, 240.0)
            expect(results, "实时快照不可用（None）→ fail-closed 拒绝转账",
                   "快照不可用" in why_none and "放弃转账" in why_none, why_none)
            clients["okx"].snap_none = False
            # 完整 run_once：资费翻负 → 不创建任何划转任务，候选冷却，继续寻找下一机会
            clients["bybit"].snap_funding = -0.02
            set_signal(src, make_opp("A", "okx", -1.5, "bybit", 0.5))
            out = eng.run_once()
            expect(results, "run_once 实时复验失败：未创建任何划转任务、无下单/持仓，候选 5 分钟冷却",
                   len(rb_tasks(store)) == 0 and len(store.positions) == 0
                   and total_orders(clients) == 0
                   and abs(clients["binance"].spot_available_usd() - 99.47) < 1e-9
                   and store.candidate_in_cooldown("A", "okx", "bybit", clock.now())
                   and any("转账前实时复验未通过" in s and "未发起任何划转/转账" in s for s in logs),
                   f"tasks={len(rb_tasks(store))} orders={total_orders(clients)} "
                   f"cd={store.candidate_in_cooldown('A', 'okx', 'bybit', clock.now())}")
            clients["bybit"].snap_funding = 0.005
            clock.advance(400)
            set_signal(src, make_opp("A", "okx", -1.5, "bybit", 0.5))
            eng.run_once()
            tasks = rb_tasks(store)
            expect(results, "实时复验通过后才发起分配：2 笔 binance→okx/bybit $49.03，未转账前不下单",
                   len(tasks) == 2
                   and {t["dest_exchange"] for t in tasks} == {"okx", "bybit"}
                   and all(t["source_exchange"] == "binance" and t["state"] == "CREATED"
                           and abs(float(t["amount_usd"]) - 49.03) < 1e-9 for t in tasks)
                   and total_orders(clients) == 0 and len(store.positions) == 0
                   and any("转账前实时复验 A 通过" in s for s in logs),
                   str([(t["source_exchange"], t["dest_exchange"], t["amount_usd"], t["state"])
                        for t in tasks]))


# ====================================================================== 7
def scenario_run_forever_fast_forward(results: list[bool]) -> None:
    print("\n7) run_forever 空仓：每拍推进回笼划转，到账后立即触发下一轮（不等 20s 轮询间隔）")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               WATCHDOG_ENABLED=False, CLOCK_SYNC_ENABLED=False):
            clock = Clock()
            eng, src, clients, store, logs = build_env(
                tmp, clock, {"binance": 31.4409, "bybit": 68.1023, "okx": 0.0048})
            t = eng.funding.create_task(position_id="rebalance", coin="USDT",
                                        source_exchange="bybit", dest_exchange="binance",
                                        amount_usd=68.10, now=clock.now())
            t["rebalance_kind"] = "sweep"
            t["state"] = "WITHDRAW_PENDING"
            t["withdraw_id"] = "wd-pending"
            store.transfers.append(t)
            calls: list[float] = []

            def fake_process(task, now, persist=None):
                if task.get("state") in ("COMPLETED", "FAILED", "SKIPPED"):
                    return False
                task["state"] = "COMPLETED"
                task["net_amount"] = 68.03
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
            expect(results, "第 1 次 run_once 返回后空仓拍完成回笼并立即触发第 2 次 run_once（远快于 20s 间隔）",
                   len(calls) == 2 and elapsed < 3.0 and t["state"] == "COMPLETED",
                   f"calls={len(calls)} elapsed={elapsed:.2f}s state={t['state']}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    scenario_sweep_then_split_integer(results)
    scenario_flat_sweep_no_leak(results)
    scenario_hub_is_leg(results)
    scenario_gate_direct(results)
    scenario_active_blocks_run_once(results)
    scenario_guards(results)
    scenario_dynamic_sizing_examples(results)
    scenario_legacy_hub_task_migrates(results)
    scenario_hub_hard_block_and_funded_s2f(results)
    scenario_exchange_min_order_block(results)
    scenario_live_gate_before_transfer(results)
    scenario_run_forever_fast_forward(results)
    ok = all(results)
    print(f"\n结果：{sum(results)}/{len(results)} 通过" + ("" if ok else "  ← 存在失败"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
