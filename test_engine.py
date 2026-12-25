"""24 小时引擎 + 轮换策略自检（全纸面 + 合成信号源 + 假时钟，不联网、不下真单）。

场景：
  A. 完整生命周期：开 A → 最短持有期内不轮换 → 换到更优 B → 优势消失 2 轮确认平仓 → 冷却 → 再开 A
  B. 候选优势不足以覆盖切换成本 → 继续持有
  C. 平仓遇单腿拒单 → 补单成功
  D. 平仓某腿持续拒单 → CLOSE_NAKED → 引擎停机且持久化
  E. 单日开仓次数上限拦截轮换
  F. 疑似假机会 / 持有期内赚不回开仓成本的候选被排除
  J/K. 价差仓：正资费约束、收敛后与资费套利比较切换、资费转负退出
  L. 资费仓：两腿都结算后才比较；1h/4h 混合周期按平均时薪轮换
  M. Listener 价差过滤：正资费先行 / 疑似阈值分离 / 综合排序 / poll_all
  N. 轮换执行前预检新候选；预检失败保留原仓，不先平旧仓
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.policy import RotationPolicy, next_funding_income_usd
from core.state import StateStore
from engine import ArbEngine
from executor.atomic_order import CLOSE_NAKED, CLOSED, AtomicHedgeExecutor
from executor.clients.base import BUY, SELL
from executor.clients.paper import PaperClient
from signals.listener import SignalListener
from signals.models import Leg, Opportunity, PairQuote
from signals.sources.base import SignalSource, SourceUnavailable

BASE_T = 1_800_000_000.0   # 假时钟起点（未来时间，保证 age_s 恒为 0）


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


def make_leg(coin: str, exchange: str, rate_8h: float, price: float = 1.0,
             interval_h: float = 8.0, vol: float = 50_000_000.0, mult: float = 1.0,
             next_ts: float | None = None) -> Leg:
    return Leg(exchange=exchange, symbol=_sym(exchange, coin), price=price,
               funding_rate=rate_8h / 100.0 * interval_h / 8.0,
               funding_interval_h=interval_h, next_funding_ts=next_ts,
               volume_usd=vol, mult=mult)


def make_opp(coin: str, long_ex: str, long_rate: float, short_ex: str, short_rate: float,
             price: float = 1.0, price_gap: float = 0.0, *, long_price: float | None = None,
             short_price: float | None = None, long_mult: float = 1.0, short_mult: float = 1.0,
             long_interval_h: float = 8.0, short_interval_h: float = 8.0,
             long_next_ts: float | None = None,
             short_next_ts: float | None = None) -> Opportunity:
    return Opportunity(coin=coin,
                       long=make_leg(coin, long_ex, long_rate, price if long_price is None else long_price,
                                     interval_h=long_interval_h, mult=long_mult, next_ts=long_next_ts),
                       short=make_leg(coin, short_ex, short_rate, price if short_price is None else short_price,
                                      interval_h=short_interval_h, mult=short_mult, next_ts=short_next_ts),
                       source="fake", key=f"{long_ex}:{coin}|{short_ex}:{coin}",
                       mode="funding", price_gap_pct=price_gap)


def make_price_opp(coin: str, long_ex: str, long_rate: float, short_ex: str, short_rate: float,
                   price_gap: float = 0.8, *, long_price: float = 1.0,
                   long_interval_h: float = 8.0, short_interval_h: float = 8.0,
                   long_next_ts: float | None = None,
                   short_next_ts: float | None = None) -> Opportunity:
    short_price = long_price * (1.0 + price_gap / 100.0)
    return Opportunity(coin=coin,
                       long=make_leg(coin, long_ex, long_rate, long_price,
                                     interval_h=long_interval_h, next_ts=long_next_ts),
                       short=make_leg(coin, short_ex, short_rate, short_price,
                                      interval_h=short_interval_h, next_ts=short_next_ts),
                       source="fake", key=f"{long_ex}:{coin}|{short_ex}:{coin}",
                       mode="price", price_gap_pct=price_gap)


def make_quote(coin: str, legs: list[tuple]) -> PairQuote:
    """legs: [(exchange, rate_8h, price[, mult[, interval_h[, next_ts]]])]"""
    return PairQuote(coin=coin, legs={
        item[0]: make_leg(coin, item[0], item[1], item[2],
                          interval_h=(item[4] if len(item) > 4 else 8.0),
                          mult=(item[3] if len(item) > 3 else 1.0),
                          next_ts=(item[5] if len(item) > 5 else None))
        for item in legs
    })


def build_engine(tmp: str, clock: Clock, *, hard_limit: float = 1.0, **policy_overrides):
    src = FakeSource(clock)
    listener = SignalListener(sources=[src], min_apr=200, min_vol_usd=5e6, min_gap_8h=0.02,
                              max_age_s=180, fee_bps=settings.TAKER_FEE_BPS)
    clients = {ex: PaperClient(ex, latency_ms=1.0) for ex in ("binance", "bybit", "gate")}
    executor = AtomicHedgeExecutor(clients, hard_limit=hard_limit, logger=lambda *_: None)
    store = StateStore(Path(tmp) / "state.json")
    policy_kwargs = dict(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0, cost_mult=1.5,
                         exit_min_apr=60.0, exit_confirm_cycles=2, min_hold_min=15.0,
                         max_positions=1, max_opens_per_day=12)
    policy_kwargs.update(policy_overrides)
    policy = RotationPolicy(**policy_kwargs)
    logs: list[str] = []
    eng = ArbEngine(listener, executor, clients, store, policy, source=src, now_fn=clock.now,
                    log_fn=logs.append, log_file=None, pages=1)
    return eng, src, clients, store, logs


def total_calls(clients: dict[str, PaperClient]) -> int:
    return sum(len(c.calls) for c in clients.values())


def is_flat(clients: dict[str, PaperClient]) -> bool:
    return all(abs(q) < 1e-9 for c in clients.values() for q in c.positions.values())


def expect(results: list[bool], title: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    mark = "✓" if cond else "✗"
    print(f"  {mark} {title}" + (f"  ({detail})" if detail else ""))


# ====================================================================== 场景 A
def scenario_lifecycle(results: list[bool]) -> None:
    print("\n场景 A：开仓 → 最短持有 → 轮换更优 → 优势消失平仓 → 冷却 → 再开仓")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)

        def opp_a():
            return make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)

        def opp_b():
            return make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05)

        # ---- 第 1 轮：A 可开；C 是疑似假机会；D 持有期内赚不回开仓成本 ----
        src.opps = [
            opp_a(),
            make_opp("C", "binance", -5.0, "bybit", 0.0, price=1.0, price_gap=-6.0),
            make_opp("D", "binance", -0.5, "bybit", 0.0, price=1.0, price_gap=-1.5),
        ]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "第一轮只开 A（C 疑似假机会 / D 净期望为负被排除）",
               [a.type for a in out["actions"]] == ["OPEN"] and out["actions"][0].coin == "A",
               str([(a.type, a.coin) for a in out["actions"]]))
        expect(results, "仓位建立：A 多 binance / 空 bybit，两腿数量对齐",
               len(store.positions) == 1 and store.positions[0].coin == "A"
               and store.positions[0].long_exchange == "binance" and store.positions[0].short_exchange == "bybit"
               and abs(clients["binance"].position_qty("AUSDT")
                       + clients["bybit"].position_qty("AUSDT")) < 1e-9
               and clients["binance"].position_qty("AUSDT") > 0,
               f"{[(p.coin, p.long_exchange, p.short_exchange, p.qty) for p in store.positions]}")

        # ---- 第 2 轮（+1min）：B 已经出现且更优，但 A 在最短持有期内 → 不轮换 ----
        clock.advance(60)
        src.opps = [opp_a(), opp_b()]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
        }
        calls0 = total_calls(clients)
        out = eng.run_once()
        pos = store.positions[0]
        expect(results, "最短持有期内不轮换（HOLD 且不下单）",
               out["actions"][0].type == "HOLD" and "最短持有期" in out["actions"][0].reason
               and total_calls(clients) == calls0,
               f"{out['actions'][0].type} {out['actions'][0].reason}")
        expected_funding = settings.per_leg_notional_usd() * 0.01 * (1.0 / 60.0) / 8.0
        expect(results, "持仓期间按费率差累计预估资费",
               abs(pos.funding_est_usd - expected_funding) < 1e-9,
               f"actual={pos.funding_est_usd:.6f} expected={expected_funding:.6f}")
        expect(results, "持仓实时 APR 已刷新", abs(pos.last_apr_pct - 1095.0) < 1e-6,
               f"{pos.last_apr_pct:.1f}%")

        # ---- 第 3 轮（+20min）：满最短持有期，B 更优且覆盖切换成本 → 平 A 开 B ----
        clock.advance(19 * 60)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "满最短持有期后判定 ROTATE A→B",
               len(out["actions"]) == 1 and act.type == "ROTATE" and act.candidate is not None
               and act.candidate.coin == "B",
               f"{act.type} {act.coin}->{act.candidate.coin if act.candidate else None}")
        expect(results, "轮换经济性：多赚 6.0% > 切换成本 0.39%×1.5",
               act.gain_pct is not None and abs(act.gain_pct - 6.0) < 1e-6
               and act.cost_pct is not None and abs(act.cost_pct - 0.39) < 1e-6,
               f"gain={act.gain_pct} cost={act.cost_pct}")
        expect(results, "旧仓 A 已平、新仓 B 已开",
               len(store.positions) == 1 and store.positions[0].coin == "B"
               and store.positions[0].long_exchange == "gate" and store.positions[0].short_exchange == "bybit"
               and abs(clients["binance"].position_qty("AUSDT")) < 1e-9
               and abs(clients["bybit"].position_qty("AUSDT")) < 1e-9
               and abs(clients["gate"].position_qty("B_USDT")) > 0
               and abs(clients["gate"].position_qty("B_USDT")
                       + clients["bybit"].position_qty("BUSDT")) < 1e-9,
               f"positions={[(p.coin, p.long_exchange, p.short_exchange) for p in store.positions]}")
        trade_a = store.trades[0] if store.trades else {}
        expect(results, "A 的平仓记录入账（原因含轮换、持有 20 分钟、含资费预估）",
               len(store.trades) == 1 and trade_a.get("coin") == "A"
               and "更优" in trade_a.get("reason", "") and abs(trade_a.get("held_min", 0) - 20.0) < 1e-6
               and trade_a.get("funding_est_usd", 0) > 0,
               str({k: trade_a.get(k) for k in ("coin", "held_min", "funding_est_usd", "reason")}))
        expect(results, "冷却与日内计数正确",
               store.in_cooldown("A", clock.now()) and not store.in_cooldown("A", clock.now() + 31 * 60)
               and store.daily.get("opens") == 2 and store.daily.get("closes") == 1
               and store.daily.get("rotations") == 1,
               f"daily={store.daily}")

        # ---- 第 4 轮（+21min）：A 在冷却，B 已持有 → HOLD 不下单 ----
        clock.advance(60)
        calls0 = total_calls(clients)
        out = eng.run_once()
        expect(results, "冷却中的 A 不会被立刻接回（HOLD）",
               out["actions"][0].type == "HOLD" and total_calls(clients) == calls0,
               f"{out['actions'][0].type} {out['actions'][0].reason}")

        # ---- 第 5 轮（+23min）：B 费率崩塌 → 第 1 轮只记 streak，不平仓 ----
        clock.advance(2 * 60)
        src.opps = []
        src.quotes = {"B": [make_quote("B", [("gate", -0.5, 2.0), ("bybit", -1.0, 2.0)])]}
        out = eng.run_once()
        expect(results, "优势消失第 1 轮：待确认，不平仓",
               out["actions"][0].type == "HOLD" and "待确认 1/2" in out["actions"][0].reason
               and len(store.positions) == 1,
               f"{out['actions'][0].type} {out['actions'][0].reason}")
        expect(results, "持仓实时 APR 转负", store.positions[0].last_apr_pct < 0,
               f"{store.positions[0].last_apr_pct:.1f}%")

        # ---- 第 6 轮（+24min）：连续第 2 轮低于阈值 → CLOSE ----
        clock.advance(60)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "优势消失连续 2 轮 → CLOSE", act.type == "CLOSE", f"{act.type} {act.reason}")
        expect(results, "B 已平仓、客户端全部归零",
               len(store.positions) == 0 and is_flat(clients),
               f"positions={len(store.positions)}")
        trade_b = store.trades[-1] if store.trades else {}
        expect(results, "B 的平仓记录入账（原因含优势消失）",
               len(store.trades) == 2 and trade_b.get("coin") == "B"
               and "优势消失" in trade_b.get("reason", "")
               and trade_b.get("funding_est_usd", 0) > 0,
               str({k: trade_b.get(k) for k in ("coin", "held_min", "funding_est_usd", "reason")}))
        expect(results, "B 进入冷却", store.in_cooldown("B", clock.now()))

        # ---- 第 7 轮（+25min）：空仓、无信号 → NONE ----
        clock.advance(60)
        src.quotes = {}
        out = eng.run_once()
        expect(results, "空仓且无候选 → NONE",
               out["actions"][0].type == "NONE" and len(store.positions) == 0,
               f"{out['actions'][0].type} {out['actions'][0].reason}")

        # ---- 第 8 轮（+56min）：A 冷却期满（到 +50min）→ 重新开仓 ----
        clock.advance(31 * 60)
        src.opps = [opp_a()]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "冷却期满后重新开仓 A（周而复始）",
               out["actions"][0].type == "OPEN" and out["actions"][0].coin == "A"
               and len(store.positions) == 1 and store.positions[0].coin == "A"
               and store.daily.get("opens") == 3,
               f"{out['actions'][0].type} {out['actions'][0].coin} daily={store.daily}")

        # ---- 状态落盘可恢复 ----
        store2 = StateStore(Path(tmp) / "state.json")
        expect(results, "state.json 可恢复：持仓/成交/冷却/计数一致",
               len(store2.positions) == 1 and store2.positions[0].coin == "A"
               and len(store2.trades) == 2 and store2.daily.get("opens") == 3
               and store2.cooldowns.get("B") == store.cooldowns.get("B")
               and store2.cooldowns.get("B", 0) > 0,
               f"positions={len(store2.positions)} trades={len(store2.trades)} daily={store2.daily} "
               f"cd_B={store2.cooldowns.get('B')}")


# ====================================================================== 场景 B
def scenario_not_worth(results: list[bool]) -> None:
    print("\n场景 B：候选只高一点点，多赚的钱不够覆盖切换成本 → 继续持有")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, _ = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        clock.advance(20 * 60)
        # B 费率差 1.1%/8h（仅比 A 高 0.1）→ 24h 多赚 0.3% < 往返成本 0.34%×1.5=0.51%
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
                    make_opp("B", "gate", -1.0, "bybit", 0.1, price=2.0, price_gap=0.0)]
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "判定 HOLD：优势不足以覆盖切换成本",
               act.type == "HOLD" and "不足以覆盖切换成本" in act.reason
               and act.gain_pct is not None and abs(act.gain_pct - 0.3) < 1e-6
               and act.cost_pct is not None and abs(act.cost_pct - 0.34) < 1e-6,
               f"{act.type} gain={act.gain_pct} cost={act.cost_pct}")
        expect(results, "继续持有 A，不下单", len(store.positions) == 1 and store.positions[0].coin == "A"
               and total_calls(clients) == calls0 and len(store.trades) == 0)


# ====================================================================== 场景 C
def scenario_close_retry(results: list[bool]) -> None:
    print("\n场景 C：平仓时空头腿第一次被拒 → 补单成功")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, _ = build_engine(tmp, clock, hard_limit=1.5)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        # 费率差归零 → 2 轮确认后平仓
        clock.advance(60)
        src.opps = []
        src.quotes = {"A": [make_quote("A", [("binance", -2.0, 1.0), ("bybit", -2.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "第 1 轮低于阈值只待确认", out["actions"][0].type == "HOLD"
               and len(store.positions) == 1)
        # 第 2 轮：bybit 平空腿的 BUY reduce-only 第一次被拒
        clients["bybit"].reject(BUY, times=1)
        clock.advance(60)
        out = eng.run_once()
        rep = out["reports"][0]
        expect(results, "首轮单腿拒单 → 补单后 CLOSED",
               rep.state == CLOSED and rep.short_close is not None and rep.short_close.ok is False
               and len(rep.retries) == 1 and rep.retries[0].ok is True,
               f"state={rep.state} first_short_ok={rep.short_close.ok if rep.short_close else None} "
               f"retries={[(r.ok, r.error) for r in rep.retries]}")
        expect(results, "仓位清零且记录入账",
               len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1
               and not store.halted)


# ====================================================================== 场景 D
def scenario_close_naked_halt(results: list[bool]) -> None:
    print("\n场景 D：平仓某腿持续拒单 → CLOSE_NAKED → 停机并持久化")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, _ = build_engine(tmp, clock, hard_limit=0.4)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        clock.advance(60)
        src.opps = []
        src.quotes = {"A": [make_quote("A", [("binance", -2.0, 1.0), ("bybit", -2.0, 1.0)])]}
        eng.run_once()
        clock.advance(60)
        clients["bybit"].reject(BUY, times=10 ** 6)   # bybit 空头腿永远平不掉
        out = eng.run_once()
        rep = out["reports"][0]
        expect(results, "持续拒单 → CLOSE_NAKED，多头腿已平、残余仅空头腿",
               rep.state == CLOSE_NAKED and abs(rep.residual_long) < 1e-9 and rep.residual_short < 0,
               f"state={rep.state} residual={rep.residual_long:+g}/{rep.residual_short:+g}")
        expect(results, "引擎停机、仓位标 CLOSE_NAKED、未入账",
               store.halted and len(store.positions) == 1 and store.positions[0].status == "CLOSE_NAKED"
               and len(store.trades) == 0,
               f"halted={store.halted} status={store.positions[0].status if store.positions else None}")
        calls0 = total_calls(clients)
        out2 = eng.run_once()
        expect(results, "停机后拒绝继续交易（不再发任何单）",
               out2["halted"] is True and total_calls(clients) == calls0, f"halted={out2['halted']}")
        store2 = StateStore(Path(tmp) / "state.json")
        expect(results, "停机标志与残余仓位已持久化（重启仍需人工）",
               store2.halted and store2.positions and store2.positions[0].status == "CLOSE_NAKED")


# ====================================================================== 场景 E
def scenario_daily_cap(results: list[bool]) -> None:
    print("\n场景 E：单日开仓上限拦截轮换")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, _ = build_engine(tmp, clock, max_opens_per_day=1)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        clock.advance(20 * 60)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
                    make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05)]
        src.quotes["B"] = [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])]
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "候选 B 很优但单日次数已满 → HOLD 不轮换",
               act.type == "HOLD" and "单日开仓已达上限" in act.reason
               and len(store.positions) == 1 and store.positions[0].coin == "A" and len(store.trades) == 0,
               f"{act.type} {act.reason}")


# ====================================================================== 场景 F
def scenario_filters(results: list[bool]) -> None:
    print("\n场景 F：假机会 / 净期望为负的候选不会开仓")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, _ = build_engine(tmp, clock)
        # C：盘口价差 -6% → listener 标记疑似；D：APR 够高但 24h 赚不回入场价差
        src.opps = [
            make_opp("C", "binance", -5.0, "bybit", 0.0, price=1.0, price_gap=-6.0),
            make_opp("D", "binance", -0.5, "bybit", 0.0, price=1.0, price_gap=-1.5),
        ]
        out = eng.run_once()
        expect(results, "C（疑似）与 D（净期望为负）均被排除 → 不开仓",
               out["actions"][0].type == "NONE" and len(store.positions) == 0 and is_flat(clients),
               f"{out['actions'][0].type} {out['actions'][0].reason}")
        pol = eng.policy
        d = make_opp("D", "binance", -0.5, "bybit", 0.0, price=1.0, price_gap=-1.5)
        expect(results, "成本模型：D 的 24h 净期望 < 0、A 的 > 0",
               pol.net_horizon_pct(d) < 0
               and pol.net_horizon_pct(make_opp("A", "binance", -1.0, "bybit", 0.0,
                                               price=1.0, price_gap=-0.1)) > 0,
               f"D={pol.net_horizon_pct(d):+.3f}%")


# ====================================================================== 场景 G
def scenario_multiplier(results: list[bool]) -> None:
    print("\n场景 G：合约乘数 1000 倍差异（如 TOSHI: binance 1x vs bybit 1000x）端到端开平")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, _ = build_engine(tmp, clock)
        px_unit, px_1000 = 6.77e-05, 0.0678
        src.opps = [make_opp("T", "binance", -2.0, "bybit", 1.0, price_gap=-0.1,
                             long_price=px_unit, long_mult=1.0, short_price=px_1000, short_mult=1000.0)]
        src.quotes = {"T": [make_quote("T", [("binance", -2.0, px_unit, 1.0),
                                             ("bybit", 1.0, px_1000, 1000.0)])]}
        out = eng.run_once()
        ql = clients["binance"].position_qty("TUSDT")       # 币本位
        qs = clients["bybit"].position_qty("TUSDT")         # 1000 币/张
        pos = store.positions[0] if store.positions else None
        exp_notional = settings.per_leg_notional_usd()
        long_base = abs(ql)
        short_base = abs(qs) * 1000.0
        usd_l = pos.qty_long_base * pos.entry_price_long if pos else 0.0
        usd_s = pos.qty_short_base * pos.entry_price_short if pos else 0.0
        expect(results, "开仓后两腿美元名义额对齐（各自≈$250，币本位因报价差自然略有不同）",
               out["actions"][0].type == "OPEN" and pos is not None
               and abs(ql) > 1e5 and abs(qs) < 1e4
               and abs(usd_l - exp_notional) < 4.0 and abs(usd_s - exp_notional) < 4.0
               and abs(usd_l - usd_s) < exp_notional * 0.02
               and abs(long_base - short_base) / max(long_base, short_base) < 0.02,
               f"ql={ql:g} qs={qs:g} 币本位差={long_base - short_base:+.2f} "
               f"美元=多${usd_l:.2f}/空${usd_s:.2f}")
        expect(results, f"仓位记录：两腿币本位 qty/原生张数正确、qty 为两腿均值、名义额≈${exp_notional:g}",
               pos is not None and abs(pos.qty_long - abs(ql)) < 1e-6
               and abs(pos.qty_short - abs(qs)) < 1e-6
               and abs(pos.qty_long_base - long_base) < 1e-3
               and abs(pos.qty_short_base - short_base) < 1e-3
               and abs(pos.qty - (long_base + short_base) / 2.0) < 1e-3
               and abs(pos.notional_usd - exp_notional) < 4.0,
               f"qty={pos.qty:g} 多/空={pos.qty_long_base:g}/{pos.qty_short_base:g} "
               f"notional={pos.notional_usd:.2f}" if pos else "no pos")
        # 费率差归零 2 轮 → 平仓，两腿各自归零
        clock.advance(60)
        src.opps = []
        src.quotes = {"T": [make_quote("T", [("binance", -1.0, px_unit, 1.0),
                                             ("bybit", -1.0, px_1000, 1000.0)])]}
        eng.run_once()
        clock.advance(60)
        out = eng.run_once()
        rep = out["reports"][0] if out["reports"] else None
        expect(results, "乘数不同的仓位也能干净平掉（两腿归零、有成交记录）",
               rep is not None and rep.state == CLOSED and len(store.positions) == 0
               and abs(clients["binance"].position_qty("TUSDT")) < 1e-9
               and abs(clients["bybit"].position_qty("TUSDT")) < 1e-9 and len(store.trades) == 1,
               f"state={rep.state if rep else None}")


# ====================================================================== 场景 H
def scenario_preflight(results: list[bool]) -> None:
    print("\n场景 H：开仓前检查（接口连通 → 余额够不够/划转 → 设置杠杆）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        notional = settings.per_leg_notional_usd()
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        why = eng._preflight(cand, notional)
        expect(results, "正常：检查通过，两腿都设置 5x 杠杆",
               why == "" and clients["binance"].leverage.get("AUSDT") == 5.0
               and clients["bybit"].leverage.get("AUSDT") == 5.0,
               f"why={why!r} lev={clients['binance'].leverage}/{clients['bybit'].leverage}")
        orig_ping = clients["binance"].ping
        clients["binance"].ping = lambda: (False, "timeout")
        why_ping = eng._preflight(cand, notional)
        clients["binance"].ping = orig_ping
        expect(results, "接口不通 → 拦截", "接口不通" in why_ping and "binance" in why_ping, why_ping)
        clients["bybit"].balance = 10.0
        why_bal = eng._preflight(cand, notional)
        expect(results, "余额不足（10U < 保证金 50U）→ 拦截并提示需划转",
               "可用余额" in why_bal and "划转" in why_bal and "bybit" in why_bal, why_bal)
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["bybit"].balance = 10.0
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        rep = out["reports"][0] if out["reports"] else None
        expect(results, "余额不足时不发任何单、不建仓、该币冷却、日志提示划转",
               rep is not None and rep.state == "REJECTED"
               and len(store.positions) == 0 and is_flat(clients) and total_calls(clients) == 0
               and store.in_cooldown("A", clock.now()) and any("划转" in l for l in logs),
               f"state={rep.state if rep else None} calls={total_calls(clients)} detail={rep.detail if rep else ''}")


# ====================================================================== 场景 I
def scenario_fee_refresh(results: list[bool]) -> None:
    print("\n场景 I：实时费率档（走交易所接口，按 TTL 刷新并同步给策略/展示）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        clients["binance"]._fee_bps = 2.0
        clients["bybit"]._fee_bps = 4.0
        clock.advance(60)
        eng.run_once()
        expect(results, "TTL 内不重复查询（保留旧费率）",
               eng.fee_bps["binance"] == settings.TAKER_FEE_BPS["binance"]
               and eng.fee_bps["bybit"] == settings.TAKER_FEE_BPS["bybit"],
               f"{eng.fee_bps}")
        clock.advance(settings.FEE_REFRESH_S + 1)
        src.opps = []
        eng.run_once()
        expect(results, "到期后按持仓腿重新查询并同步 listener/policy/日志",
               eng.fee_bps["binance"] == 2.0 and eng.fee_bps["bybit"] == 4.0
               and eng.listener.fee_bps["binance"] == 2.0 and eng.policy.fee_bps["bybit"] == 4.0
               and any("实时费率档更新" in l for l in logs),
               f"{eng.fee_bps}")


# ====================================================================== 场景 J
def scenario_price_position_switch(results: list[bool]) -> None:
    print("\n场景 J：价差仓入场；剩余价差×折算 + 下一笔资费 对比 市场最优套利")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        notional = settings.per_leg_notional_usd()
        src.opps = [make_price_opp("P", "binance", -1.0, "bybit", 0.0, price_gap=1.0)]
        src.quotes = {"P": [make_quote("P", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.01)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "正资费价差候选 → 开仓并持久化 mode=price / 时薪 / 下一笔资费 / 剩余价差",
               out["actions"][0].type == "OPEN" and pos is not None and pos.mode == "price"
               and pos.funding_hourly_usd > 0
               and abs(pos.funding_hourly_usd - 0.01 * notional / 8.0) < 1e-6
               and pos.next_funding_income_usd is not None and pos.next_funding_income_usd > 0
               and pos.last_spread_profit_usd is not None and pos.last_spread_profit_usd > 0
               and any("开仓[价差]" in l for l in logs),
               f"action={out['actions'][0].type} mode={pos.mode if pos else None} "
               f"hourly={pos.funding_hourly_usd if pos else None} "
               f"next={pos.next_funding_income_usd if pos else None}")

        # +20min：价差从 1% 收窄到 0.5%；候选 R 净期望居中（大于价差折算，小于价差+下一笔资费）
        clock.advance(20 * 60)
        src.quotes = {"P": [make_quote("P", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.005)])]}
        src.opps = [make_opp("R", "binance", -0.2, "bybit", 0.2, price=1.0, price_gap=0.0)]
        out = eng.run_once()
        act = out["actions"][0]
        raw, nf, hv, ar = (act.remaining_spread_usd, act.next_funding_usd,
                           act.hold_value_usd, act.arb_value_usd)
        expect(results, "价差已缩小：剩余价差×折算 + 下一笔资费 ≥ 最优套利 → 继续持有",
               act.type == "HOLD" and raw is not None and nf is not None
               and hv is not None and ar is not None
               and abs(hv - (raw * 0.5 + nf)) < 1e-4
               and raw * 0.5 < ar < hv
               and "≥" in act.reason and "继续持有" in act.reason,
               f"{act.type} raw={raw} adj={None if raw is None else raw * 0.5} "
               f"next={nf} hold={hv} arb={ar}")
        expect(results, "持有期内价差仓不下单、仓位数不变",
               len(store.positions) == 1 and store.positions[0].coin == "P"
               and len(store.trades) == 0)

        # +1min：候选 S 的 24h 净期望超过「剩余价差折算 + 下一笔资费」→ 平价差仓换资费套利
        clock.advance(60)
        src.opps = [make_opp("S", "binance", -0.3, "bybit", 0.3, price=1.0, price_gap=0.0)]
        out = eng.run_once()
        act = out["actions"][0]
        trade_p = store.trades[0] if store.trades else {}
        new_pos = store.positions[0] if store.positions else None
        expect(results, "剩余价差折算 + 下一笔资费 < 最优套利 → ROTATE 平价差仓、开资费仓",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "S"
               and act.hold_value_usd is not None and act.arb_value_usd is not None
               and act.hold_value_usd + 1e-9 < act.arb_value_usd
               and "平仓价差仓位，转而做套利" in act.reason
               and any("平仓价差仓位，转而做套利" in l for l in logs),
               f"{act.type} hold={act.hold_value_usd} arb={act.arb_value_usd} reason={act.reason}")
        expect(results, "旧价差仓已平并记录 mode/入场价差/出场价差；新仓为资费模式",
               new_pos is not None and new_pos.coin == "S" and new_pos.mode == "funding"
               and abs(clients["binance"].position_qty("PUSDT")) < 1e-9
               and abs(clients["bybit"].position_qty("PUSDT")) < 1e-9
               and trade_p.get("coin") == "P" and trade_p.get("mode") == "price"
               and trade_p.get("entry_price_gap_pct") is not None
               and trade_p.get("exit_price_gap_pct") is not None
               and abs(trade_p.get("entry_price_gap_pct", 0) - 1.0) < 0.05
               and abs(trade_p.get("exit_price_gap_pct", 0) - 0.5) < 0.05,
               f"new={new_pos.coin if new_pos else None}/{new_pos.mode if new_pos else None} "
               f"trade={ {k: trade_p.get(k) for k in ('coin', 'mode', 'entry_price_gap_pct', 'exit_price_gap_pct')} }")


# ====================================================================== 场景 K
def scenario_price_gate_and_carry_exit(results: list[bool]) -> None:
    print("\n场景 K：价差仓必须正资费且下一笔资费不净扣钱；资费消失确认后退出")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        # 1) 无正资费 → listener 直接丢弃
        src.opps = [make_price_opp("Z", "binance", 0.0, "bybit", 0.0, price_gap=1.2)]
        out = eng.run_once()
        expect(results, "价差候选资费差为 0 → 不开仓（丢弃：价差无正向资费）",
               out["actions"][0].type == "NONE" and len(store.positions) == 0
               and is_flat(clients) and any("价差无正向资费" in l for l in logs),
               f"{out['actions'][0].type} {out['actions'][0].reason}")

        # 2) 8h 平均资费为正，但下一笔触发由多腿先付钱 → 策略拒绝
        now = clock.now()
        bad = make_price_opp("N", "binance", 0.4, "bybit", 1.0, price_gap=1.2,
                             long_interval_h=1.0, short_interval_h=8.0,
                             long_next_ts=now + 60, short_next_ts=now + 3600)
        nc = next_funding_income_usd(long_rate_8h_pct=0.4, short_rate_8h_pct=1.0,
                                     notional_usd=1.0, long_next_ts=now + 60,
                                     short_next_ts=now + 3600, long_interval_h=1.0,
                                     short_interval_h=8.0, now=now)
        expect(results, "8h 平均 gap 为正但下一笔资费净扣钱 → 价差仓被排除",
               bad.gap_8h_pct > 0 and nc < 0
               and eng.policy.eligible_candidates([bad], [], store, now) == [],
               f"gap8h={bad.gap_8h_pct:+.3f}% next={nc:+.6f}")

        # 3) 正常价差仓开仓
        src.opps = [make_price_opp("P", "binance", -1.0, "bybit", 0.0, price_gap=1.0)]
        src.quotes = {"P": [make_quote("P", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.01)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "正资费 + 下一笔为正 → 价差仓开仓成功",
               out["actions"][0].type == "OPEN" and pos is not None and pos.mode == "price"
               and pos.price_low_funding_streak == 0,
               f"{out['actions'][0].type} mode={pos.mode if pos else None}")

        # 4) 资费转负：第 1 轮确认，不平仓
        src.opps = []
        clock.advance(60)
        src.quotes = {"P": [make_quote("P", [("binance", -1.0, 1.0), ("bybit", -1.0, 1.01)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "价差仓资费转负第 1 轮 → HOLD 待确认，仍持有并赚价差",
               out["actions"][0].type == "HOLD" and "待确认 1/2" in out["actions"][0].reason
               and pos is not None and pos.price_low_funding_streak == 1
               and len(store.trades) == 0,
               f"{out['actions'][0].type} {out['actions'][0].reason}")

        # 5) 连续第 2 轮确认，无资费替代 → CLOSE
        clock.advance(60)
        out = eng.run_once()
        act = out["actions"][0]
        trade = store.trades[0] if store.trades else {}
        expect(results, "价差仓资费转负连续 2 轮 → CLOSE，成交记录保留 mode=price 与出入场价差",
               act.type == "CLOSE" and len(store.positions) == 0 and is_flat(clients)
               and "价差仓资费转负" in act.reason
               and trade.get("mode") == "price"
               and trade.get("entry_price_gap_pct") is not None
               and trade.get("exit_price_gap_pct") is not None,
               f"{act.type} {act.reason} trade_mode={trade.get('mode')}")


# ====================================================================== 场景 L
def scenario_funding_hourly_and_settlement_gate(results: list[bool]) -> None:
    print("\n场景 L：资费仓两腿都结算后才比较；按 1h/4h 混合周期平均时薪决定是否轮换")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        notional = settings.per_leg_notional_usd()
        t_l = BASE_T + 1800.0     # 多腿 1h 结算
        t_s = BASE_T + 3600.0     # 空腿 4h 结算（首次触发都晚于开仓，避免入场保护）
        src.opps = [make_opp("F", "binance", -0.8, "bybit", 7.2, price=1.0, price_gap=0.0,
                             long_interval_h=1.0, short_interval_h=4.0,
                             long_next_ts=t_l, short_next_ts=t_s)]
        src.quotes = {"F": [make_quote("F", [("binance", -0.8, 1.0, 1.0, 1.0, t_l),
                                             ("bybit", 7.2, 1.0, 1.0, 4.0, t_s)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "开仓并记录混合结算周期与平均时薪（总时薪 $2.5/h）",
               out["actions"][0].type == "OPEN" and pos is not None
               and pos.funding_interval_long_h == 1.0 and pos.funding_interval_short_h == 4.0
               and abs(pos.funding_hourly_usd - notional * 0.08 / 8.0) < 1e-6
               and abs(pos.funding_hourly_usd - 2.5) < 1e-6,
               f"hourly={pos.funding_hourly_usd if pos else None} iv={pos.funding_interval_long_h if pos else None}/"
               f"{pos.funding_interval_short_h if pos else None}")

        # +20min：两腿都还没结算，即使市场有更高时薪候选也不比较/不换
        clock.advance(20 * 60)
        cand_b = make_opp("B", "binance", -0.4, "bybit", 7.8, price=1.0, price_gap=0.0)
        src.opps = [cand_b]
        out = eng.run_once()
        expect(results, "两腿均未结算 → HOLD 等待结算，不因更高时薪候选轮换",
               out["actions"][0].type == "HOLD" and "等待两腿都完成资费结算" in out["actions"][0].reason
               and len(store.positions) == 1 and store.positions[0].coin == "F"
               and len(store.trades) == 0,
               f"{out['actions'][0].type} {out['actions'][0].reason}")

        # +31min：多腿先结算，空腿未结算 → 仍等待
        clock.advance(t_l + 60 - clock.now())
        src.quotes = {"F": [make_quote("F", [("binance", -0.8, 1.0, 1.0, 1.0, t_l + 3600),
                                             ("bybit", 7.2, 1.0, 1.0, 4.0, t_s)])]}
        out = eng.run_once()
        pos = store.positions[0]
        expect(results, "仅多腿结算 → 仍 HOLD 等待空腿结算",
               out["actions"][0].type == "HOLD" and "等待两腿都完成资费结算" in out["actions"][0].reason
               and pos.last_settlement_long_ts >= pos.entry_ts
               and pos.last_settlement_short_ts < pos.entry_ts,
               f"last_settle={pos.last_settlement_long_ts}/{pos.last_settlement_short_ts} "
               f"entry={pos.entry_ts}")

        # +61min：空腿也结算 → 市场最优 C 的净时薪仍 ≤ 当前 $2.5/h → 不换
        clock.advance(t_s + 60 - clock.now())
        src.quotes = {"F": [make_quote("F", [("binance", -0.8, 1.0, 1.0, 1.0, t_l + 3600),
                                             ("bybit", 7.2, 1.0, 1.0, 4.0, t_s + 4 * 3600)])]}
        cand_c = make_opp("C", "binance", -0.1, "bybit", 7.8, price=1.0, price_gap=0.0)
        src.opps = [cand_c]
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "两腿都结算后：市场最优净时薪 < 当前时薪 → HOLD 不换仓",
               act.type == "HOLD" and "不足以覆盖切换成本" in act.reason
               and act.current_hourly_usd is not None and abs(act.current_hourly_usd - 2.5) < 1e-6
               and act.best_hourly_usd is not None and act.best_hourly_usd <= act.current_hourly_usd
               and len(store.positions) == 1 and store.positions[0].coin == "F"
               and len(store.trades) == 0,
               f"{act.type} current={act.current_hourly_usd} best={act.best_hourly_usd} {act.reason}")

        # 过了空腿结算后 180s 稳定窗口：候选 B 净时薪 > 当前 $2.5/h → ROTATE 换仓
        clock.advance(240)
        src.opps = [cand_b]
        out = eng.run_once()
        act = out["actions"][0]
        new_pos = store.positions[0] if store.positions else None
        trade_f = store.trades[0] if store.trades else {}
        expect(results, "两腿都结算后：市场最优净时薪 > 当前时薪 → ROTATE 到更优时薪",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "B"
               and act.current_hourly_usd is not None and abs(act.current_hourly_usd - 2.5) < 1e-6
               and act.best_hourly_usd is not None and act.best_hourly_usd > act.current_hourly_usd
               and new_pos is not None and new_pos.coin == "B"
               and trade_f.get("coin") == "F" and trade_f.get("mode") == "funding"
               and "更优时薪" in trade_f.get("reason", ""),
               f"{act.type} current={act.current_hourly_usd} best={act.best_hourly_usd} "
               f"new={new_pos.coin if new_pos else None}")


# ====================================================================== 场景 M
def scenario_listener_price_filter(results: list[bool]) -> None:
    print("\n场景 M：Listener 价差过滤 —— 正资费先于去重 / 10% 疑似阈值 / 价差+资费综合排序 / poll_all")
    listener = SignalListener(
        sources=[], exchanges=["binance", "gate", "bybit"], min_apr=200, min_vol_usd=1e6,
        min_gap_8h=0.02, max_age_s=180, fee_bps=settings.TAKER_FEE_BPS, unique_coin=True,
        suspect_gap_pct=2.0, drop_suspect=True, price_require_positive_funding=True,
        price_suspect_gap_pct=10.0, price_spread_haircut=0.5, price_score_horizon_h=24.0)

    neg = make_price_opp("X", "binance", 1.0, "bybit", 0.0, price_gap=2.0)    # 负资费但价差更大
    pos = make_price_opp("X", "binance", -1.0, "gate", 0.0, price_gap=1.0)
    kept, dropped = listener.filter([neg, pos])
    expect(results, "负资费大价差在同币去重前被丢弃，保留正资费配对",
           len(kept) == 1 and kept[0].short.exchange == "gate" and kept[0].gap_8h_pct > 0
           and dropped["价差无正向资费"] == 1 and dropped["重复"] == 0,
           f"kept={[(o.coin, o.short.exchange, round(o.price_gap_pct or 0, 2)) for o in kept]} "
           f"dropped={dict(dropped)}")

    near = make_price_opp("Y", "binance", -1.0, "bybit", 0.0, price_gap=5.0)
    trap = make_price_opp("T", "binance", -1.0, "bybit", 0.0, price_gap=12.0)
    fund_sus = make_opp("F", "binance", -1.0, "bybit", 0.0, price_gap=3.0)
    kept, dropped = listener.filter([near, trap, fund_sus])
    expect(results, "价差模式 5% 保留、12% 疑似丢弃；资费模式仍按 2% 判疑似",
           [o.coin for o in kept] == ["Y"] and dropped["疑似同名不同标的"] == 2,
           f"kept={[o.coin for o in kept]} dropped={dict(dropped)}")

    a = make_price_opp("A", "binance", -0.1, "bybit", 0.0, price_gap=1.0)   # 0.5 + 0.3
    b = make_price_opp("B", "binance", -1.0, "bybit", 1.0, price_gap=0.6)   # 0.3 + 6.0
    kept, _ = listener.filter([a, b])
    expect(results, "价差模式按 价差×折算 + 资费收益 综合排序（B 优先于 A）",
           [o.coin for o in kept] == ["B", "A"],
           f"order={[o.coin for o in kept]} scores={[round(listener._price_score(o), 3) for o in kept]}")

    clock = Clock()
    fsrc = FakeSource(clock)
    fsrc.opps = [make_opp("FA", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0),
                 make_price_opp("PB", "binance", -1.0, "bybit", 0.0, price_gap=0.8)]
    l2 = SignalListener(sources=[fsrc], min_apr=200, min_vol_usd=1e6, min_gap_8h=0.02,
                        max_age_s=180, fee_bps=settings.TAKER_FEE_BPS)
    res = l2.poll_all(pages=1)
    expect(results, "poll_all 同时拉取资费+价差模式并合并过滤",
           sorted(o.mode for o in res.opportunities) == ["funding", "price"] and res.kept == 2,
           f"modes={[o.mode for o in res.opportunities]} dropped={dict(res.dropped)}")


# ====================================================================== 场景 N
def scenario_rotate_preflight_guard(results: list[bool]) -> None:
    print("\n场景 N：轮换先确认新候选可开；预检失败保留原仓，不先平旧仓")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
                      "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])]}
        eng.run_once()
        clock.advance(20 * 60)

        # B 明显更优，但新腿 gate 余额不足；旧仓 A 只在 binance/bybit，gate 无平旧释放可补
        clients["gate"].balance = 10.0
        src.opps = [make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=0.0)]
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        pos_a = store.positions[0] if store.positions else None
        expect(results, "更优候选预检失败 → 取消轮换，保留原仓 A、不发任何单、不先平仓",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "B"
               and pos_a is not None and pos_a.coin == "A"
               and abs(clients["binance"].position_qty("AUSDT")) > 0
               and abs(clients["bybit"].position_qty("AUSDT")) > 0
               and total_calls(clients) == calls0 and len(store.trades) == 0
               and store.in_cooldown("B", clock.now())
               and any("轮换取消" in l and "保留原仓 A" in l for l in logs),
               f"pos={pos_a.coin if pos_a else None} calls={total_calls(clients)-calls0} "
               f"cooldownB={store.in_cooldown('B', clock.now())}")

        # 补足余额并等 B 的开仓失败冷却过期 → 再次比较仍更优，才平 A 开 B
        clients["gate"].balance = 1000.0
        clock.advance(6 * 60)
        out = eng.run_once()
        new_pos = store.positions[0] if store.positions else None
        expect(results, "新候选可开后正常轮换：平 A、开 B，两腿币数对齐",
               new_pos is not None and new_pos.coin == "B"
               and abs(clients["binance"].position_qty("AUSDT")) < 1e-9
               and abs(clients["bybit"].position_qty("AUSDT")) < 1e-9
               and abs(clients["gate"].position_qty("B_USDT")) > 0
               and abs(clients["gate"].position_qty("B_USDT")
                       + clients["bybit"].position_qty("BUSDT")) < 1e-9
               and len(store.trades) == 1 and store.trades[0].get("coin") == "A",
               f"new={new_pos.coin if new_pos else None} trades={len(store.trades)}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_lifecycle, scenario_not_worth, scenario_close_retry,
               scenario_close_naked_halt, scenario_daily_cap, scenario_filters, scenario_multiplier,
               scenario_preflight, scenario_fee_refresh, scenario_price_position_switch,
               scenario_price_gate_and_carry_exit, scenario_funding_hourly_and_settlement_gate,
               scenario_listener_price_filter, scenario_rotate_preflight_guard):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
