"""24 小时引擎 + 轮换策略自检（全纸面 + 合成信号源 + 假时钟，不联网、不下真单）。

场景：
  A. 完整生命周期：开 A → 最短持有期内不轮换 → 换到更优 B → 优势消失 2 轮确认平仓 → 冷却 → 再开 A
  B. 候选优势不足以覆盖切换成本 → 继续持有
  C. 平仓遇单腿拒单 → 补单成功
  D. 平仓某腿持续拒单 → CLOSE_NAKED → 引擎停机且持久化
  E. 单日开仓次数上限拦截轮换
  F. 疑似假机会 / 持有期内赚不回开仓成本的候选被排除
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.policy import RotationPolicy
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
            if o.apr_pct >= min_apr:
                out.append(o)
        return out

    def fetch_pair_quotes(self, coins: list[str]) -> dict[str, list[PairQuote]]:
        return {c: self.quotes.get(c, []) for c in coins}


def _sym(ex: str, coin: str) -> str:
    return f"{coin}_USDT" if ex == "gate" else f"{coin}USDT"


def make_leg(coin: str, exchange: str, rate_8h: float, price: float = 1.0,
             interval_h: float = 8.0, vol: float = 50_000_000.0, mult: float = 1.0) -> Leg:
    return Leg(exchange=exchange, symbol=_sym(exchange, coin), price=price,
               funding_rate=rate_8h / 100.0 * interval_h / 8.0,
               funding_interval_h=interval_h, volume_usd=vol, mult=mult)


def make_opp(coin: str, long_ex: str, long_rate: float, short_ex: str, short_rate: float,
             price: float = 1.0, price_gap: float = 0.0, *, long_price: float | None = None,
             short_price: float | None = None, long_mult: float = 1.0, short_mult: float = 1.0) -> Opportunity:
    return Opportunity(coin=coin,
                       long=make_leg(coin, long_ex, long_rate, price if long_price is None else long_price,
                                     mult=long_mult),
                       short=make_leg(coin, short_ex, short_rate, price if short_price is None else short_price,
                                      mult=short_mult),
                       source="fake", key=f"{long_ex}:{coin}|{short_ex}:{coin}",
                       mode="funding", price_gap_pct=price_gap)


def make_quote(coin: str, legs: list[tuple]) -> PairQuote:
    """legs: [(exchange, rate_8h, price[, mult])]"""
    return PairQuote(coin=coin, legs={
        item[0]: make_leg(coin, item[0], item[1], item[2], mult=(item[3] if len(item) > 3 else 1.0))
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
        expected_funding = 200.0 * 0.01 * (1.0 / 60.0) / 8.0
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
        expect(results, "轮换经济性：多赚 6.0% > 切换成本 0.365%×1.5",
               act.gain_pct is not None and abs(act.gain_pct - 6.0) < 1e-6
               and act.cost_pct is not None and abs(act.cost_pct - 0.365) < 1e-6,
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
        # B 费率差 1.1%/8h（仅比 A 高 0.1）→ 24h 多赚 0.3% < 成本 0.315%×1.5=0.4725%
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
                    make_opp("B", "gate", -1.0, "bybit", 0.1, price=2.0, price_gap=0.0)]
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "判定 HOLD：优势不足以覆盖切换成本",
               act.type == "HOLD" and "不足以覆盖切换成本" in act.reason
               and act.gain_pct is not None and abs(act.gain_pct - 0.3) < 1e-6
               and act.cost_pct is not None and abs(act.cost_pct - 0.315) < 1e-6,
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
        expect(results, "开仓后两腿币本位敞口对齐（ql + qs×1000 ≈ 0）",
               out["actions"][0].type == "OPEN" and pos is not None and abs(ql + qs * 1000.0) < 1e-3
               and abs(ql) > 1e5 and abs(qs) < 1e4,
               f"ql={ql:g} qs={qs:g} 净={ql + qs * 1000:+.6g}")
        expect(results, "仓位记录：币本位 qty 与两腿原生张数正确、名义额≈$200",
               pos is not None and abs(pos.qty - abs(ql)) < 1e-3
               and abs(pos.qty_long - abs(ql)) < 1e-6 and abs(pos.qty_short - abs(qs)) < 1e-6
               and abs(pos.notional_usd - 200.0) < 2.0,
               f"qty={pos.qty:g} notional={pos.notional_usd:.2f}" if pos else "no pos")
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


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_lifecycle, scenario_not_worth, scenario_close_retry,
               scenario_close_naked_halt, scenario_daily_cap, scenario_filters, scenario_multiplier):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
