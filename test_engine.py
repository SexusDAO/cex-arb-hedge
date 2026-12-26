"""24 小时引擎 + 轮换策略自检（全纸面 + 合成信号源 + 假时钟，不联网、不下真单）。

场景：
  A. 完整生命周期：开 A → 最短持有期内不轮换 → 换到更优 B → 资费翻转为亏损当轮平仓 → 冷却 → 再开 A
  B. 候选优势不足以覆盖切换成本 → 继续持有
  C. 平仓遇单腿拒单 → 补单成功
  D. 平仓某腿持续拒单 → CLOSE_NAKED → 引擎停机且持久化
  E. 单日开仓次数上限拦截轮换
  F. 疑似假机会 / 持有期内赚不回开仓成本的候选被排除
  J/K. 价差仓：正资费约束、收敛后与资费套利比较切换、资费转负退出
  L. 资费仓：两腿都结算后才比较；1h/4h 混合周期按平均时薪轮换
  M. Listener 价差过滤：正资费先行 / 疑似阈值分离 / 综合排序 / poll_all
  N. 轮换执行前预检新候选；预检失败保留原仓，不先平旧仓
  O. 轮换备选：首选不可开时自动按净时薪尝试次优候选；均不优于当前则保留原仓
  Q. 价差收敛按价差排名校验前 N 个；负资费计入成本按年化择优；失败 fail-closed
  U. 资费仓硬退出（未来窗口扣平仓成本净收益≤0）与轮换共同窗口最小优势
"""
from __future__ import annotations

import math
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.alerts import AlertManager
from core.policy import (RotationPolicy, basis_pnl_pct, basis_pnl_usd, basis_scenarios_usd,
                         next_funding_income_usd, trade_cost_pct)
from core.state import Position, StateStore
from engine import ArbEngine
from executor.atomic_order import CLOSE_NAKED, CLOSED, AtomicHedgeExecutor
from executor.clients.base import BUY, SELL, InstrumentRules
from executor.clients.paper import PaperClient
from executor.scale_in import ScaledHedgeExecutor
from signals.listener import SignalListener
from signals.models import Leg, Opportunity, PairQuote
from signals.sources.base import SignalSource, SourceUnavailable
from signals.spread_history import (ConvergenceEstimate, SpreadHistoryProvider,
                                    analyze_spread_series)

BASE_T = 1_800_000_000.0   # 假时钟起点（未来时间，保证 age_s 恒为 0）
# 旧用例验证余额不足时的 REJECTED/冷却/备选回退行为；开仓前自动补足与本金一致性见 test_rebalance.py
settings.REBALANCE_ENABLED = False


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


class FakeHistory:
    """可控的历史收敛估计提供者：记录被调用的币种，按配置返回结果。"""

    def __init__(self, estimates: dict | None = None) -> None:
        self.calls: list[str] = []
        self.estimates = estimates or {}

    def estimate(self, opp: Opportunity, current_gap_pct: float | None = None,
                 now: float | None = None) -> ConvergenceEstimate:
        self.calls.append(opp.coin)
        val = self.estimates.get(opp.coin, self.estimates.get("*"))
        if callable(val):
            val = val(opp)
        if val is None:
            return ConvergenceEstimate(ok=False, note="未配置收敛估计")
        return val


def conv_ok(speed_pct_h: float = 0.5, freq: float = 80.0, samples: int = 12) -> ConvergenceEstimate:
    def _make(opp: Opportunity) -> ConvergenceEstimate:
        gap = float(opp.price_gap_pct or 0.0)
        hours = gap / speed_pct_h if speed_pct_h > 0 else 0.0
        return ConvergenceEstimate(
            ok=True, speed_pct_h=speed_pct_h, hours=hours, samples=samples,
            narrow_freq_pct=freq, coverage_bars=48,
            note=f"4h 同档样本 {samples}，缩小频率 {freq:.0f}%，均速 {speed_pct_h:.3f}%/h → 预计 {hours:.1f}h 收敛",
        )
    return _make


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


def build_engine(tmp: str, clock: Clock, *, hard_limit: float = 1.0,
                 price_history=None, price_conv_top_n=None, **policy_overrides):
    src = FakeSource(clock)
    listener = SignalListener(sources=[src], exchanges=["binance", "bybit", "gate"],
                              min_apr=200, min_vol_usd=5e6, min_gap_8h=0.02,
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
    # 测试默认禁用告警，避免本机 .env 配置的 webhook 在自检中真实外发
    alerts = AlertManager(webhook_url="", telegram_bot_token="", telegram_chat_id="",
                          discord_webhook_url="", wecom_webhook_url="", log_fn=logs.append)
    eng = ArbEngine(listener, executor, clients, store, policy, source=src, now_fn=clock.now,
                    log_fn=logs.append, log_file=None, pages=1, alerts=alerts,
                    price_history=price_history, price_conv_top_n=price_conv_top_n)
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
    print("\n场景 A：开仓 → 最短持有 → 轮换更优 → 资费翻转为亏损立即平仓 → 冷却 → 再开仓")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)

        def opp_a():
            return make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)

        def opp_b():
            return make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05)

        # ---- 第 1 轮：A 可开；C 是疑似假机会；D 基差不变时年化仍低于 A ----
        src.opps = [
            opp_a(),
            make_opp("C", "binance", -5.0, "bybit", 0.0, price=1.0, price_gap=-6.0),
            make_opp("D", "binance", -0.5, "bybit", 0.0, price=1.0, price_gap=-1.5),
        ]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "第一轮只开 A（C 疑似假机会 / D 负价差不扣成本但年化低于 A）",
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
        expect(results, "轮换经济性：多赚 6.0% > 切换成本 0.34%×1.5",
               act.gain_pct is not None and abs(act.gain_pct - 6.0) < 1e-6
               and act.cost_pct is not None and abs(act.cost_pct - 0.34) < 1e-6,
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

        # ---- 第 5 轮（+23min）：B 资费直接翻转为亏损（gap -0.5≤0）→ 当轮直接 CLOSE ----
        clock.advance(2 * 60)
        src.opps = []
        src.quotes = {"B": [make_quote("B", [("gate", -0.5, 2.0), ("bybit", -1.0, 2.0)])]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "资费翻转为亏损（gap≤0）→ 当轮直接 CLOSE",
               act.type == "CLOSE" and "资费翻转为亏损" in act.reason
               and "直接平仓" in act.reason and "无合格替代" in act.reason,
               f"{act.type} {act.reason}")
        expect(results, "B 已平仓、客户端全部归零",
               len(store.positions) == 0 and is_flat(clients),
               f"positions={len(store.positions)}")
        trade_b = store.trades[-1] if store.trades else {}
        expect(results, "B 的平仓记录入账（原因含资费翻转为亏损、含资费预估）",
               len(store.trades) == 2 and trade_b.get("coin") == "B"
               and "资费翻转为亏损" in trade_b.get("reason", "")
               and trade_b.get("funding_est_usd", 0) > 0,
               str({k: trade_b.get(k) for k in ("coin", "held_min", "funding_est_usd", "reason")}))
        expect(results, "B 进入冷却", store.in_cooldown("B", clock.now()))

        # ---- 第 6 轮（+25min）：空仓、无信号 → NONE ----
        clock.advance(2 * 60)
        src.quotes = {}
        out = eng.run_once()
        expect(results, "空仓且无候选 → NONE",
               out["actions"][0].type == "NONE" and len(store.positions) == 0,
               f"{out['actions'][0].type} {out['actions'][0].reason}")

        # ---- 第 7 轮（+56min）：A 冷却期满（到 +50min）→ 重新开仓 ----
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
        # B 费率差 1.06%/8h：24h 资金费多赚 0.18%，小于切换成本 0.34%，且共同窗口（两分支均扣退出成本后）
        # 增量不足以覆盖 → 继续持有
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
                    make_opp("B", "gate", -1.0, "bybit", 0.06, price=2.0, price_gap=0.0)]
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "判定 HOLD：优势不足以覆盖切换成本",
               act.type == "HOLD" and "不足以覆盖切换成本" in act.reason
               and act.gain_pct is not None and abs(act.gain_pct - 0.18) < 1e-6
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
        # 费率差归零（gap=0 翻转为亏损）→ 当轮直接平仓；bybit 平空腿的 BUY reduce-only 第一次被拒 → 补单
        clock.advance(60)
        src.opps = []
        src.quotes = {"A": [make_quote("A", [("binance", -2.0, 1.0), ("bybit", -2.0, 1.0)])]}
        clients["bybit"].reject(BUY, times=1)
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
        # 放开 listener 阈值，验证 policy 自己会因「持有期收益 < 往返交易成本」过滤弱候选
        eng.listener.min_apr = 0.0
        eng.listener.min_gap_8h = 0.0
        # C：盘口价差 -6% → listener 标记疑似；D：基差 -1.5% 不扣成本，但 24h 资费 0.12% < 往返 0.29%
        src.opps = [
            make_opp("C", "binance", -5.0, "bybit", 0.0, price=1.0, price_gap=-6.0),
            make_opp("D", "binance", -0.04, "bybit", 0.0, price=1.0, price_gap=-1.5),
        ]
        out = eng.run_once()
        expect(results, "C（疑似）与 D（24h 资费赚不回往返成本）均被排除 → 不开仓",
               out["actions"][0].type == "NONE" and len(store.positions) == 0 and is_flat(clients),
               f"{out['actions'][0].type} {out['actions'][0].reason}")
        pol = eng.policy
        d = make_opp("D", "binance", -0.04, "bybit", 0.0, price=1.0, price_gap=-1.5)
        expect(results, "基差不扣成本：D 的净期望只由资费−往返成本决定；日收益 0.12% < 0.29% 仍为负",
               pol.net_horizon_pct(d) < 0
               and abs(pol.entry_cost_pct(d) - 0.145) < 1e-9
               and abs(pol.roundtrip_cost_pct(d) - 0.29) < 1e-9
               and pol.eligible_candidates([d], [], store, clock.now()) == []
               and pol.net_horizon_pct(make_opp("A", "binance", -1.0, "bybit", 0.0,
                                               price=1.0, price_gap=-0.1)) > 0,
               f"D={pol.net_horizon_pct(d):+.4f}% cost={pol.entry_cost_pct(d):.4f}%")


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
        # 费率差归零（gap=0 翻转亏损）→ 当轮直接平仓，两腿各自归零
        clock.advance(60)
        src.opps = []
        src.quotes = {"T": [make_quote("T", [("binance", -1.0, px_unit, 1.0),
                                             ("bybit", -1.0, px_1000, 1000.0)])]}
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
        expect(results, "正常：检查通过，两腿都设置固定 6x 杠杆",
               why == "" and clients["binance"].leverage.get("AUSDT") == 6.0
               and clients["bybit"].leverage.get("AUSDT") == 6.0,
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
               and store.candidate_in_cooldown("A", "binance", "bybit", clock.now())
               and not store.in_cooldown("A", clock.now())
               and any("划转" in l for l in logs),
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
        # 该场景验证旧的正资费硬门槛：显式开启（新默认是把负资费计入成本按年化比较）
        eng.listener.price_require_positive_funding = True
        eng.policy.price_require_positive_funding = True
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
    print("\n场景 M：Listener 价差过滤 —— 负资费不拒绝 / 原始价差排名优先 / 正资费硬门槛兼容 / 10% 疑似阈值 / poll_all")
    listener = SignalListener(
        sources=[], exchanges=["binance", "gate", "bybit"], min_apr=200, min_vol_usd=1e6,
        min_gap_8h=0.02, max_age_s=180, fee_bps=settings.TAKER_FEE_BPS, unique_coin=True,
        suspect_gap_pct=2.0, drop_suspect=True, price_require_positive_funding=True,
        price_suspect_gap_pct=10.0, price_spread_haircut=0.5, price_score_horizon_h=24.0)

    neg = make_price_opp("X", "binance", 1.0, "bybit", 0.0, price_gap=2.0)    # 负资费但价差更大
    pos = make_price_opp("X", "binance", -1.0, "gate", 0.0, price_gap=1.0)
    kept, dropped = listener.filter([neg, pos])
    expect(results, "兼容硬门槛：开启正资费要求时负资费大价差在同币去重前丢弃",
           len(kept) == 1 and kept[0].short.exchange == "gate" and kept[0].gap_8h_pct > 0
           and dropped["价差无正向资费"] == 1 and dropped["重复"] == 0,
           f"kept={[(o.coin, o.short.exchange, round(o.price_gap_pct or 0, 2)) for o in kept]} "
           f"dropped={dict(dropped)}")

    listener.price_require_positive_funding = False
    kept, dropped = listener.filter([pos, neg])
    expect(results, "组合身份去重：同币不同交易所组合均保留，按接口价差降序（负资费不再被排除）",
           len(kept) == 2 and [o.short.exchange for o in kept] == ["bybit", "gate"]
           and kept[0].gap_8h_pct < 0 and abs((kept[0].price_gap_pct or 0) - 2.0) < 1e-9
           and dropped["价差无正向资费"] == 0 and dropped["重复"] == 0,
           f"kept={[(o.coin, o.long.exchange, o.short.exchange, round(o.price_gap_pct or 0, 2)) for o in kept]} "
           f"dropped={dict(dropped)}")

    dup = make_price_opp("X", "binance", 1.0, "bybit", 0.0, price_gap=1.5)
    kept, dropped = listener.filter([neg, dup])
    expect(results, "完全相同组合仍去重（保留价差更大的一条，重复计数=1）",
           len(kept) == 1 and kept[0].short.exchange == "bybit"
           and abs((kept[0].price_gap_pct or 0) - 2.0) < 1e-9 and dropped["重复"] == 1,
           f"kept={[(o.coin, o.short.exchange, round(o.price_gap_pct or 0, 2)) for o in kept]} "
           f"dropped={dict(dropped)}")

    f1 = make_opp("Q", "binance", -1.0, "bybit", 0.0)
    f2 = make_opp("Q", "binance", -0.8, "gate", 0.0)
    kept, dropped = listener.filter([f1, f2])
    expect(results, "资费模式同币不同组合也保留（多腿相同、空腿不同交易所）",
           len(kept) == 2 and [o.short.exchange for o in kept] == ["bybit", "gate"]
           and [o.gap_8h_pct for o in kept] == [1.0, 0.8] and dropped["重复"] == 0,
           f"kept={[(o.coin, o.short.exchange, round(o.gap_8h_pct, 3)) for o in kept]} dropped={dict(dropped)}")

    near = make_price_opp("Y", "binance", -1.0, "bybit", 0.0, price_gap=5.0)
    trap = make_price_opp("T", "binance", -1.0, "bybit", 0.0, price_gap=12.0)
    fund_sus = make_opp("F", "binance", -1.0, "bybit", 0.0, price_gap=3.0)
    kept, dropped = listener.filter([near, trap, fund_sus])
    expect(results, "价差模式 5% 保留、12% 疑似丢弃；资费模式仍按 2% 判疑似",
           [o.coin for o in kept] == ["Y"] and dropped["疑似同名不同标的"] == 2,
           f"kept={[o.coin for o in kept]} dropped={dict(dropped)}")

    a = make_price_opp("A", "binance", -0.1, "bybit", 0.0, price_gap=1.0)
    b = make_price_opp("B", "binance", -1.0, "bybit", 1.0, price_gap=0.6)
    kept, _ = listener.filter([a, b])
    expect(results, "价差模式按接口价差降序（A 1.0% 优先于 B 0.6%，不在 listener 预扣资费）",
           [o.coin for o in kept] == ["A", "B"],
           f"order={[o.coin for o in kept]} gaps={[round(o.price_gap_pct or 0, 3) for o in kept]}")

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
               and store.candidate_in_cooldown("B", "gate", "bybit", clock.now())
               and not store.in_cooldown("B", clock.now())
               and any("轮换取消" in l and "保留原仓 A" in l for l in logs),
               f"pos={pos_a.coin if pos_a else None} calls={total_calls(clients)-calls0} "
               f"cooldownB={store.candidate_in_cooldown('B', 'gate', 'bybit', clock.now())}")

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


def scenario_rotate_fallback_candidate(results: list[bool]) -> None:
    print("\n场景 O：轮换首选不可开时自动改选次优；无更优备选则保留原仓")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        clock.advance(20 * 60)

        # 单仓同配优先：C 与旧仓同为 binance/bybit（净时薪次优）优先；B(gate/bybit) 为备选。
        # 让首选 C 在 binance 设杠杆失败，验证仍会自动改选备选 B 执行。
        clients["gate"].balance = 10_000.0
        clients["binance"].set_leverage = lambda sym, lev: False
        opp_b = make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=0.0)
        opp_c = make_opp("C", "binance", -1.5, "bybit", 0.5, price=1.0, price_gap=0.0)
        src.opps = [opp_b, opp_c]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
            "C": [make_quote("C", [("binance", -1.5, 1.0), ("bybit", 0.5, 1.0)])],
        }
        out = eng.run_once()
        act = out["actions"][0]
        new_pos = store.positions[0] if store.positions else None
        trade_a = store.trades[0] if store.trades else {}
        expect(results, "单仓同配优先：策略返回首选 C(binance/bybit) + 备选 B(gate/bybit)",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "C"
               and [(c.coin, c.long.exchange, c.short.exchange) for c in act.fallback_candidates]
               == [("B", "gate", "bybit")]
               and act.current_hourly_usd is not None and abs(act.current_hourly_usd - 0.3125) < 1e-6,
               f"cand={act.candidate.coin if act.candidate else None} "
               f"fallback={[(c.coin, c.long.exchange, c.short.exchange) for c in act.fallback_candidates]} "
               f"cur={act.current_hourly_usd}")
        expect(results, "首选 C 预检失败 → 冷却 C，同轮自动改选备选 B：平 A 开 B",
               new_pos is not None and new_pos.coin == "B"
               and new_pos.long_exchange == "gate" and new_pos.short_exchange == "bybit"
               and abs(clients["binance"].position_qty("AUSDT")) < 1e-9
               and abs(clients["bybit"].position_qty("AUSDT")) < 1e-9
               and abs(clients["binance"].position_qty("CUSDT")
                       + clients["bybit"].position_qty("CUSDT")) < 1e-9
               and clients["gate"].position_qty("B_USDT") > 0
               and store.candidate_in_cooldown("C", "binance", "bybit", clock.now())
               and not store.in_cooldown("C", clock.now())
               and len(store.trades) == 1 and trade_a.get("coin") == "A"
               and any("轮换备选" in l and "改选 B(gate/bybit)" in l for l in logs),
               f"new={(new_pos.coin, new_pos.long_exchange, new_pos.short_exchange) if new_pos else None} "
               f"trades={len(store.trades)} "
               f"cooldownC={store.candidate_in_cooldown('C', 'binance', 'bybit', clock.now())}")

        # 当前 B gate/bybit gap 3%/8h；D 最高但 gate 不可开；E 扣成本后时薪低于 B → 不作为备选
        clock.advance(20 * 60)
        clients["gate"].set_leverage = lambda sym, lev: False
        opp_d = make_opp("D", "gate", -4.0, "bybit", 2.0, price=2.0, price_gap=0.0)
        opp_e = make_opp("E", "binance", -1.0, "bybit", 1.0, price=1.0, price_gap=0.0)
        src.opps = [opp_d, opp_e]
        src.quotes = {
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
            "D": [make_quote("D", [("gate", -4.0, 2.0), ("bybit", 2.0, 2.0)])],
            "E": [make_quote("E", [("binance", -1.0, 1.0), ("bybit", 1.0, 1.0)])],
        }
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "首选 D 不可开且无严格更优备选 → 取消轮换，保留 B 不发单",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "D"
               and act.fallback_candidates == []
               and store.positions and store.positions[0].coin == "B"
               and abs(clients["gate"].position_qty("B_USDT")) > 0
               and abs(clients["binance"].position_qty("EUSDT")) < 1e-9
               and total_calls(clients) == calls0 and len(store.trades) == 1
               and store.candidate_in_cooldown("D", "gate", "bybit", clock.now())
               and not store.in_cooldown("D", clock.now())
               and any("轮换取消" in l and "保留原仓 B" in l for l in logs),
               f"cand={act.candidate.coin if act.candidate else None} "
               f"fallback={[c.coin for c in act.fallback_candidates]} "
               f"pos={store.positions[0].coin if store.positions else None} "
               f"calls={total_calls(clients)-calls0}")


def scenario_rotate_fallback_same_coin_other_pair(results: list[bool]) -> None:
    print("\n场景 O2：首选组合预检失败时，同币的其他交易所组合仍可作为备选被执行")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        clock.advance(20 * 60)

        clients["gate"].balance = 10_000.0
        clients["binance"].set_leverage = lambda sym, lev: False
        opp_b_gate = make_opp("B", "gate", -2.0, "bybit", 0.5, price=1.0, price_gap=-0.1)
        opp_b_binance = make_opp("B", "binance", -1.5, "bybit", 0.5, price=1.0, price_gap=-0.1)
        src.opps = [opp_b_gate, opp_b_binance]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
            "B": [make_quote("B", [("gate", -2.0, 1.0), ("binance", -1.5, 1.0),
                                   ("bybit", 0.5, 1.0)])],
        }
        out = eng.run_once()
        act = out["actions"][0]
        new_pos = store.positions[0] if store.positions else None
        expect(results, "同配优先：策略返回首选 B(binance/bybit) + 同币备选 B(gate/bybit)",
               act.type == "ROTATE" and act.candidate is not None
               and act.candidate.long.exchange == "binance"
               and [(c.coin, c.long.exchange, c.short.exchange) for c in act.fallback_candidates]
               == [("B", "gate", "bybit")],
               f"cand={act.candidate.long.exchange if act.candidate else None} "
               f"fallback={[(c.coin, c.long.exchange, c.short.exchange) for c in act.fallback_candidates]}")
        expect(results, "首选 binance 预检失败后改选同币 B(gate/bybit)：平 A 开 B(gate/bybit)",
               new_pos is not None and new_pos.coin == "B"
               and new_pos.long_exchange == "gate" and new_pos.short_exchange == "bybit"
               and abs(clients["binance"].position_qty("AUSDT")) < 1e-9
               and abs(clients["bybit"].position_qty("AUSDT")) < 1e-9
               and clients["gate"].position_qty("B_USDT") > 0
               and abs(clients["binance"].position_qty("BUSDT")) < 1e-9
               and len(store.trades) == 1 and store.trades[0].get("coin") == "A"
               and any("轮换备选" in l and "改选 B(gate/bybit)" in l for l in logs),
               f"new={((new_pos.coin, new_pos.long_exchange, new_pos.short_exchange) if new_pos else None)} "
               f"trades={len(store.trades)} logs={[l for l in logs if '轮换备选' in l][:1]}")


# ====================================================================== 场景 P
def scenario_spread_history_4h(results: list[bool]) -> None:
    print("\n场景 P：4h/5m 历史价差序列收敛估计（收敛/扩大/样本不足）与解析")
    bar = 300_000
    t0 = 1_800_000_000_000 - 48 * bar
    narrowing = [(t0 + i * bar, 3.0 - i / 48.0) for i in range(49)]   # 3.0 → 2.0
    est = analyze_spread_series(narrowing, 2.0)
    expect(results, "4h 线性收敛：均速 0.25%/h、缩小频率 100%、预计 8h 收敛",
           est.ok and est.speed_pct_h is not None and abs(est.speed_pct_h - 0.25) < 1e-9
           and est.narrow_freq_pct is not None and abs(est.narrow_freq_pct - 100.0) < 1e-9
           and est.hours is not None and abs(est.hours - 8.0) < 1e-9 and est.samples == 48,
           f"ok={est.ok} speed={est.speed_pct_h} freq={est.narrow_freq_pct} "
           f"hours={est.hours} n={est.samples} note={est.note}")

    widening = [(t0 + i * bar, 2.0 + i / 48.0) for i in range(49)]    # 2.0 → 3.0
    est_w = analyze_spread_series(widening, 3.0)
    expect(results, "4h 价差持续扩大（均速为负）→ 判定无收敛趋势 fail-closed",
           not est_w.ok and est_w.speed_pct_h is not None and est_w.speed_pct_h < 0
           and "无收敛趋势" in est_w.note,
           f"ok={est_w.ok} speed={est_w.speed_pct_h} note={est_w.note}")

    est_short = analyze_spread_series(narrowing[-20:], 2.0)
    expect(results, "窗口内对齐 K 线不足 36 根 → 不达标",
           not est_short.ok and "K线不足" in est_short.note,
           f"ok={est_short.ok} note={est_short.note}")

    few = [(t0 + i * bar, 0.5) for i in range(44)] + [(t0 + i * bar, 2.0) for i in range(44, 49)]
    est_few = analyze_spread_series(few, 2.0)
    expect(results, "同档（≥当前价差 50%）样本不足 6 个 → 不达标",
           not est_few.ok and "样本不足" in est_few.note and est_few.samples < 6,
           f"ok={est_few.ok} samples={est_few.samples} note={est_few.note}")

    out: dict[int, float] = {}
    SpreadHistoryProvider._put(out, 1_700_000_000, 2000.0, 1000.0)
    expect(results, "K 线解析：秒级时间戳自动转毫秒并按合约乘数归一成每币价格",
           1700000000000 in out and abs(out[1700000000000] - 2.0) < 1e-12,
           str(out))


# ====================================================================== 场景 Q
def scenario_price_convergence_annualized(results: list[bool]) -> None:
    print("\n场景 Q：价差收敛按价差排名校验前 N 名；负资费计入成本按年化择优；失败 fail-closed")
    # 1) 排名第一 TOP（价差 4%）负资费 -1%/8h，按 0.5%/h 收敛 → 年化远高于低资费候选 F → 开 TOP
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        hist = FakeHistory({"TOP": conv_ok(0.5, 80.0, 12)})
        eng, src, clients, store, logs = build_engine(
            tmp, clock, price_history=hist, price_spread_haircut=0.5,
            price_neg_carry_worsen_exit_pct=1.0, price_exit_confirm_cycles=2)
        eng.listener.price_require_positive_funding = False
        eng.policy.price_require_positive_funding = False
        top = make_price_opp("TOP", "binance", 0.0, "bybit", -1.0, price_gap=4.0)
        second = make_price_opp("SECOND", "binance", 0.0, "bybit", 0.0, price_gap=2.0)
        fund = make_opp("F", "binance", -0.125, "bybit", 0.125, price=1.0, price_gap=0.0)
        src.opps = [second, fund, top]      # 故意乱序：接口排名按价差从大到小取 TOP
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "按价差降序对 TOP、SECOND 各校验一次；TOP 通过、SECOND 未配置历史则未校验",
               hist.calls == ["TOP", "SECOND"] and top.conv_checked and top.conv_samples == 12
               and abs((top.conv_speed_pct_h or 0.0) - 0.5) < 1e-9
               and abs((top.conv_hours or 0.0) - 8.0) < 1e-9
               and second.conv_checked and second.conv_speed_pct_h is None,
               f"calls={hist.calls} TOP={top.conv_checked}/{top.conv_hours} "
               f"SECOND={second.conv_checked} note={top.conv_note}")
        expect(results, "负资费不直接拒绝：计入成本后年化(≈892%) > 资费候选F(≈206%) → 开 TOP[价差]",
               out["actions"][0].type == "OPEN" and pos is not None and pos.mode == "price"
               and pos.coin == "TOP" and pos.entry_gap_8h_pct < 0
               and eng.policy.annualized_net_pct(fund) < eng.policy.annualized_net_pct(top)
               and any("开仓[价差]" in l and "4h历史收敛" in l and "年化" in l for l in logs)
               and any("价差收敛[TOP" in l and "接口价差第 1/2" in l and "年化" in l for l in logs),
               f"action={out['actions'][0].type} coin={pos.coin if pos else None} "
               f"mode={pos.mode if pos else None} gap8h={pos.entry_gap_8h_pct if pos else None}")
        expect(results, "未通过/未校验的 SECOND 在收敛模式下被策略排除；TOP 校验通过可入池",
               eng.policy.eligible_candidates([second], [], store, clock.now()) == []
               and [c.coin for c in eng.policy.eligible_candidates([top], [], store, clock.now())] == ["TOP"],
               f"eligible_second={len(eng.policy.eligible_candidates([second], [], store, clock.now()))}")

    # 1b) Top N 截断：PRICE_CONV_TOP_N=2 时第三名不做历史计算，保持未校验不可开
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        hist = FakeHistory({"*": conv_ok(0.5, 80.0, 12)})
        eng, src, clients, store, logs = build_engine(
            tmp, clock, price_history=hist, price_spread_haircut=0.5, price_conv_top_n=2)
        eng.policy.price_require_positive_funding = False
        top3 = make_price_opp("TOP3", "binance", 0.0, "bybit", 0.0, price_gap=5.0)
        second3 = make_price_opp("SECOND3", "binance", 0.0, "bybit", 0.0, price_gap=3.0)
        third3 = make_price_opp("THIRD3", "binance", 0.0, "bybit", 0.0, price_gap=1.0)
        eng._estimate_price_convergence([third3, top3, second3], clock.now())
        expect(results, "Top N 截断：只校验价差前 2 名，第三名保持未校验且不可入池",
               hist.calls == ["TOP3", "SECOND3"] and top3.conv_checked and second3.conv_checked
               and not third3.conv_checked and third3.conv_speed_pct_h is None
               and eng.policy.eligible_candidates([third3], [], store, clock.now()) == []
               and any("接口价差第 1/3" in l for l in logs)
               and any("接口价差第 2/3" in l for l in logs)
               and not any("THIRD3" in l for l in logs),
               f"calls={hist.calls} THIRD3={third3.conv_checked}")

    # 2) 同样的收敛价差 TOP，但资费候选 F2 年化更高 → 按年化选 F2[资费]
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        hist = FakeHistory({"TOP": conv_ok(0.5, 80.0, 12)})
        eng, src, clients, store, logs = build_engine(
            tmp, clock, price_history=hist, price_spread_haircut=0.5,
            price_neg_carry_worsen_exit_pct=1.0)
        eng.listener.price_require_positive_funding = False
        eng.policy.price_require_positive_funding = False
        top = make_price_opp("TOP", "binance", 0.0, "bybit", -1.0, price_gap=4.0)
        high_fund = make_opp("F2", "binance", -1.5, "bybit", 1.5, price=1.0, price_gap=0.0)
        src.opps = [top, high_fund]
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "年化比较：高资费 F2(≈3217%) > 收敛价差 TOP(≈892%) → 选 F2[资费]",
               hist.calls == ["TOP"] and out["actions"][0].type == "OPEN"
               and pos is not None and pos.mode == "funding" and pos.coin == "F2"
               and eng.policy.annualized_net_pct(high_fund) > eng.policy.annualized_net_pct(top),
               f"calls={hist.calls} coin={pos.coin if pos else None} mode={pos.mode if pos else None}")

    # 3) 历史校验失败 → fail-closed 放弃该价差候选，不开任何仓
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        hist = FakeHistory({"*": ConvergenceEstimate(
            ok=False, samples=4, narrow_freq_pct=40.0, speed_pct_h=-0.1,
            note="4h 同档样本 4，缩小频率 40%，均速 -0.100%/h ≤ 0（无收敛趋势）")})
        eng, src, clients, store, logs = build_engine(
            tmp, clock, price_history=hist, price_spread_haircut=0.5)
        eng.listener.price_require_positive_funding = False
        eng.policy.price_require_positive_funding = False
        top = make_price_opp("TOP", "binance", 0.0, "bybit", 0.0, price_gap=4.0)
        second = make_price_opp("SECOND", "binance", 0.0, "bybit", 0.0, price_gap=2.0)
        src.opps = [second, top]
        out = eng.run_once()
        expect(results, "历史不达标 → Top N 候选逐个 fail-closed，全部不可开",
               out["actions"][0].type == "NONE" and len(store.positions) == 0 and is_flat(clients)
               and hist.calls == ["TOP", "SECOND"] and top.conv_checked and second.conv_checked
               and (top.conv_speed_pct_h is None or top.conv_speed_pct_h <= 0)
               and any("不达标" in l and "fail-closed" in l for l in logs)
               and eng.policy.eligible_candidates([top, second], [], store, clock.now()) == [],
               f"action={out['actions'][0].type} calls={hist.calls} checked={top.conv_checked}/{second.conv_checked}")

    # 4) 收敛估值公式：负资费作为减项；保本门槛按净系数求解
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        store = StateStore(Path(tmp) / "state.json")
        policy = RotationPolicy(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0,
                                price_spread_haircut=0.5, price_require_positive_funding=False,
                                price_convergence_enabled=True)
        neg = make_price_opp("N", "binance", 0.0, "bybit", -1.0, price_gap=4.0)
        posf = make_price_opp("P", "binance", 0.0, "bybit", 1.0, price_gap=4.0)
        for o in (neg, posf):
            o.conv_checked = True
            o.conv_ok = True
            o.conv_speed_pct_h = 0.5
            o.conv_hours = 8.0
            o.conv_samples = 12
        net_neg = policy.expected_net_pct(neg)
        net_pos = policy.expected_net_pct(posf)
        expect(results, "净收益公式：价差×0.5 + 两腿资费×T/8 − 往返成本；负资费按减项（差 2×T/8=2%）",
               abs((net_pos - net_neg) - 2.0) < 1e-9
               and abs(net_neg - (4.0 * 0.5 - 1.0 * 8.0 / 8.0 - policy.roundtrip_cost_pct(neg))) < 1e-9
               and policy.annualized_net_pct(neg) < policy.annualized_net_pct(posf),
               f"net_neg={net_neg:+.6f} net_pos={net_pos:+.6f} ann_neg={policy.annualized_net_pct(neg):.1f}%")
        probe = make_price_opp("N", "binance", 0.0, "bybit", -1.0, price_gap=0.0)
        expected_min = policy.roundtrip_cost_pct(probe) / (0.5 + (-1.0) / (8.0 * 0.5))
        min_neg = policy.min_entry_spread_pct(neg)
        strong = make_price_opp("W", "binance", 0.0, "bybit", -5.0, price_gap=4.0)
        strong.conv_checked = True
        strong.conv_ok = True
        strong.conv_speed_pct_h = 0.5
        strong.conv_hours = 8.0
        strong_min = policy.min_entry_spread_pct(strong)
        expect(results, "收敛模式保本价差（精确）与负资费系数≤0 时返回 inf",
               abs(min_neg - expected_min) < 1e-9 and min_neg > 0 and math.isinf(strong_min),
               f"min_neg={min_neg:.6f} expected={expected_min:.6f} strong_min={strong_min}")
        f = make_opp("F", "binance", -0.125, "bybit", 0.125, price=1.0, price_gap=0.0)
        ordered = policy.eligible_candidates([f, neg], [], store, clock.now())
        expect(results, "负资费收敛价差仍可入池，且与资费候选统一按年化净收益降序",
               [c.coin for c in ordered] == ["N", "F"],
               f"order={[c.coin for c in ordered]} ann={[round(policy.annualized_net_pct(c), 1) for c in ordered]}")

        # 5) ZIL 复盘三处加固：失败但均速为正的校验必须排除；折后价差需覆盖成本×安全垫；净期望下限；尖峰腿正 carry 不计
        def _mk(gap, speed, gap8h, ok=True, level=""):
            o = make_price_opp("X", "binance", 0.0, "bybit", gap8h, price_gap=gap)
            o.conv_checked = True
            o.conv_ok = ok
            o.conv_speed_pct_h = speed
            o.conv_hours = gap / speed if speed > 0 else None
            o.funding_spike_level = level
            return o

        bad = _mk(4.0, 0.5, 1.0, ok=False)
        cover = _mk(0.60, 0.60, 5.0)             # 折后 0.30 < 0.29×1.2=0.348，即使净期望 0.635 也拒绝
        tiny = _mk(0.90, 0.09, 0.0)              # 折后 0.45 覆盖 0.348，但净期望 0.45-0.29=0.16 < 0.2
        okm = _mk(1.0, 0.10, 0.0)                # 净期望 0.21 ≥ 0.2 通过
        spike = _mk(0.80, 0.08, 0.4, level="watch")  # 正常净 0.40+0.50-0.29=0.61；尖峰后 carry=0 → 0.11<0.2
        spike_neg = _mk(0.80, 0.08, -0.4, level="watch")  # 负 carry 仍计成本：0.40-0.50-0.29=-0.39
        elig = lambda o: [c.coin for c in policy.eligible_candidates([o], [], store, clock.now())] == ["X"]
        expect(results, "fail-closed：conv_ok=False（频率不足但均速为正）即使净期望为正也被排除",
               not elig(bad),
               f"bad_net={policy.price_conv_net_pct(bad):+.4f} elig={elig(bad)}")
        expect(results, "安全垫：折后价差 0.30 < 往返成本 0.29×1.2 的 ZIL 型候选被拒绝",
               not elig(cover), f"cover_net={policy.price_conv_net_pct(cover):+.4f} elig={elig(cover)}")
        expect(results, "最小净期望：0.16% < 0.2% 被拒绝，0.21% ≥ 0.2% 通过",
               not elig(tiny) and elig(okm),
               f"tiny_net={policy.price_conv_net_pct(tiny):+.4f} okm_net={policy.price_conv_net_pct(okm):+.4f}")
        expect(results, "尖峰腿正 carry 保守折算（默认 0）：0.61→0.11 不达标；负 carry 成本不变",
               abs(policy.price_conv_net_pct(spike) - (0.4 - 0.29)) < 1e-9
               and abs(policy.price_conv_net_pct(spike_neg) - (0.4 - 0.5 - 0.29)) < 1e-9
               and not elig(spike) and not elig(spike_neg),
               f"spike_net={policy.price_conv_net_pct(spike):+.4f} neg_net={policy.price_conv_net_pct(spike_neg):+.4f}")


# ====================================================================== 场景 R
def scenario_negative_carry_price_not_immediate_exit(results: list[bool]) -> None:
    print("\n场景 R：负资费价差仓不因 gap≤0 立刻退出；比入场再恶化 >1%/8h 连续 2 轮才退")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        hist = FakeHistory({"TOP": conv_ok(0.5, 80.0, 12)})
        eng, src, clients, store, logs = build_engine(
            tmp, clock, price_history=hist, price_spread_haircut=0.5,
            price_neg_carry_worsen_exit_pct=1.0, price_exit_confirm_cycles=2,
            price_exit_min_apr=0.0)
        eng.listener.price_require_positive_funding = False
        eng.policy.price_require_positive_funding = False
        src.opps = [make_price_opp("TOP", "binance", 0.0, "bybit", -1.0, price_gap=4.0)]
        out = eng.run_once()
        pos0 = store.positions[0] if store.positions else None
        expect(results, "负资费（-1%/8h）价差仓按年化择优开仓",
               out["actions"][0].type == "OPEN" and pos0 is not None and pos0.mode == "price"
               and pos0.entry_gap_8h_pct < 0,
               f"action={out['actions'][0].type} entry_gap={pos0.entry_gap_8h_pct if pos0 else None}")

        clock.advance(60)
        src.opps = []
        # 资费从 -1 恶化到 -1.8（未超过 1%/8h 阈值）→ 视为已在入场定价内，不退出
        src.quotes = {"TOP": [make_quote("TOP", [("binance", 0.0, 1.0), ("bybit", -1.8, 1.04)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "资费 -1 → -1.8%/8h（恶化 0.8 ≤ 阈值 1.0）→ 不标记退出，继续持有",
               out["actions"][0].type == "HOLD" and pos is not None
               and pos.price_low_funding_streak == 0 and len(store.trades) == 0,
               f"action={out['actions'][0].type} streak={pos.price_low_funding_streak if pos else None} "
               f"{out['actions'][0].reason}")

        clock.advance(60)
        # 恶化到 -2.5（比入场 -1 差 1.5 > 1.0）→ 第 1 轮确认，仍持有
        src.quotes = {"TOP": [make_quote("TOP", [("binance", 0.0, 1.0), ("bybit", -2.5, 1.04)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "资费恶化到 -2.5%/8h 第 1 轮 → HOLD 待确认",
               out["actions"][0].type == "HOLD" and "待确认 1/2" in out["actions"][0].reason
               and pos is not None and pos.price_low_funding_streak == 1 and len(store.trades) == 0,
               f"action={out['actions'][0].type} streak={pos.price_low_funding_streak if pos else None}")

        clock.advance(60)
        out = eng.run_once()
        trade = store.trades[0] if store.trades else {}
        expect(results, "连续第 2 轮确认 → CLOSE，成交记录保留 mode=price",
               out["actions"][0].type == "CLOSE" and len(store.positions) == 0 and is_flat(clients)
               and trade.get("mode") == "price" and "价差仓资费转负" in out["actions"][0].reason,
               f"action={out['actions'][0].type} reason={out['actions'][0].reason}")


# ====================================================================== 场景 S
def scenario_funding_rotates_to_price_convergence(results: list[bool]) -> None:
    print("\n场景 S：资费仓轮换到收敛价差仓（年化/净时薪更优）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        hist = FakeHistory({"TOP": conv_ok(1.0, 80.0, 12)})
        eng, src, clients, store, logs = build_engine(
            tmp, clock, price_history=hist, price_spread_haircut=0.5,
            price_neg_carry_worsen_exit_pct=1.0)
        eng.listener.price_require_positive_funding = False
        eng.policy.price_require_positive_funding = False
        notional = settings.per_leg_notional_usd()
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        pos_a = store.positions[0] if store.positions else None
        expect(results, "先开资费仓 A（净时薪约 $0.3125/h）",
               out["actions"][0].type == "OPEN" and pos_a is not None and pos_a.mode == "funding"
               and abs(pos_a.funding_hourly_usd - 0.01 * notional / 8.0) < 1e-6,
               f"hourly={pos_a.funding_hourly_usd if pos_a else None}")

        clock.advance(20 * 60)
        top = make_price_opp("TOP", "binance", 0.0, "bybit", -1.0, price_gap=6.0)
        src.opps = [top]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        # 模拟盘候选盘口（真实客户端直接取交易所盘口）
        eng._sync_mark("binance", "TOPUSDT", top.long.price)
        eng._sync_mark("bybit", "TOPUSDT", top.short.price)
        out = eng.run_once()
        act = out["actions"][0]
        new_pos = store.positions[0] if store.positions else None
        trade_a = store.trades[0] if store.trades else {}
        expect(results, "TOP 收敛价差年化净时薪 > 当前 A → ROTATE 到价差仓",
               out and act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "TOP"
               and act.candidate.mode == "price" and hist.calls == ["TOP"]
               and act.current_hourly_usd is not None and abs(act.current_hourly_usd - 0.3125) < 1e-6
               and act.best_hourly_usd is not None and act.best_hourly_usd > act.current_hourly_usd
               and new_pos is not None and new_pos.coin == "TOP" and new_pos.mode == "price"
               and trade_a.get("coin") == "A" and "价差" in trade_a.get("reason", ""),
               f"action={act.type} cand={act.candidate.coin if act.candidate else None} "
               f"cur={act.current_hourly_usd} best={act.best_hourly_usd} "
               f"new={new_pos.coin if new_pos else None}/{new_pos.mode if new_pos else None}")


# ====================================================================== 场景 T
def scenario_basis_neutral_funding(results: list[bool]) -> None:
    print("\n场景 T：资费仓基差不计入交易成本（负价差可开、浮盈亏单列、旧状态迁移）")
    fee_bps = {"binance": 5.0, "bybit": 5.5}
    pol = RotationPolicy(fee_bps=fee_bps, slippage_bps=2.0, horizon_h=24.0)
    d = make_opp("D", "binance", -0.5, "bybit", 0.0, price=1.0, price_gap=-1.5)
    cost = trade_cost_pct("binance", "bybit", fee_bps, 2.0)
    scen = basis_scenarios_usd(-1.5, 250.0)
    expect(results, "成本口径：负价差不扣开仓/往返成本；资费仓不设保本价差下限",
           abs(cost - 0.145) < 1e-9
           and abs(pol.entry_cost_pct(d) - 0.145) < 1e-9
           and abs(pol.roundtrip_cost_pct(d) - 0.29) < 1e-9
           and abs(pol.net_horizon_pct(d) - 1.21) < 1e-9
           and math.isinf(pol.min_entry_spread_pct(d)) and pol.min_entry_spread_pct(d) < 0,
           f"cost={pol.entry_cost_pct(d):.4f}% rt={pol.roundtrip_cost_pct(d):.4f}% "
           f"net={pol.net_horizon_pct(d):+.4f}% min_spread={pol.min_entry_spread_pct(d)}")
    expect(results, "基差情景：不变=0 / 收敛至0=亏 / 顺向=额外收益；浮盈亏方向正确",
           abs(scen["unchanged"]) < 1e-12
           and abs(scen["converge"] + 3.75) < 1e-9 and abs(scen["favorable"] - 3.75) < 1e-9
           and abs(basis_pnl_pct(-1.5, -1.0) + 0.5) < 1e-9
           and abs(basis_pnl_pct(-1.5, -2.0) - 0.5) < 1e-9
           and abs(basis_pnl_usd(-1.5, -2.0, 250.0) - 1.25) < 1e-9,
           f"scen={scen}")

    # 关闭负价差上限，单独验证「资费仓基差不计入交易成本」口径；上限由 test_microstructure_filters 覆盖
    with settings_override(ENTRY_MAX_NEG_SPREAD_PCT=0.0, MIN_FUNDING_FRICTION_RATIO=0.0), \
            tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["binance"].set_price(1.0, symbol="DUSDT")
        clients["bybit"].set_price(0.985, symbol="DUSDT")
        src.opps = [make_opp("D", "binance", -0.5, "bybit", 0.0, price=1.0, price_gap=-1.5,
                             long_price=1.0, short_price=0.985)]
        src.quotes = {"D": [make_quote("D", [("binance", -0.5, 1.0), ("bybit", 0.0, 0.985)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "负价差资费仓 D 不再因价差被拒：按年化开仓，成本仅两腿 taker+滑点",
               out["actions"][0].type == "OPEN" and pos is not None and pos.mode == "funding"
               and pos.cost_model == 2 and abs(pos.entry_cost_pct - 0.145) < 1e-9
               and pos.entry_price_gap_pct is not None and pos.entry_price_gap_pct < -1.0,
               f"action={out['actions'][0].type} reason={out['actions'][0].reason} "
               f"cost={pos.entry_cost_pct if pos else None} gap={pos.entry_price_gap_pct if pos else None}")
        expect(results, "预检与建仓日志列明基差不计入成本 + 三情景，不再出现「含不利价差」",
               any("实时复验 D" in l and "基差不计入交易成本" in l
                   and "收敛至0 $-3.75" in l and "顺向 $+3.75" in l for l in logs)
               and any("开仓交易成本" in l and "基差不计入成本" in l and "基差情景" in l
                       and "不变 $0" in l for l in logs)
               and not any("含不利价差" in l for l in logs),
               next((l for l in logs if "实时复验 D" in l), "无预检日志"))
        if pos is None:
            return

        # 基差朝有利方向变化 -1.5% → -2.5%：资费之外产生未实现基差收益
        clock.advance(60)
        src.opps = []
        clients["bybit"].set_price(0.975, symbol="DUSDT")
        src.quotes = {"D": [make_quote("D", [("binance", -0.5, 1.0), ("bybit", 0.0, 0.975)])]}
        logs.clear()
        eng.run_once()
        expect(results, "基差顺向变化（-1.5%→-2.5%）：浮盈计入未实现基差，成本不变",
               pos.last_basis_pnl_usd > 2.0 and abs(pos.entry_cost_pct - 0.145) < 1e-9
               and any("基差浮盈亏(相对入场)" in l and "未实现，不计入成本" in l for l in logs),
               f"basis_pnl={pos.last_basis_pnl_usd:+.4f}")
        expect(results, "基差顺向变化不触发止损/极端风控（正常持有）",
               len(store.positions) == 1 and len(store.trades) == 0 and not store.halted)

        # 基差向 0 收敛 -1.5% → -0.5%：未实现浮亏增加，但开仓成本不追溯增加
        clock.advance(60)
        clients["bybit"].set_price(0.995, symbol="DUSDT")
        src.quotes = {"D": [make_quote("D", [("binance", -0.5, 1.0), ("bybit", 0.0, 0.995)])]}
        logs.clear()
        eng.run_once()
        expect(results, "基差收敛（-1.5%→-0.5%）：浮亏单列在基差项，不并回开仓成本",
               pos.last_basis_pnl_usd < -2.0 and abs(pos.entry_cost_pct - 0.145) < 1e-9
               and any("基差浮盈亏(相对入场)" in l and l.count("$-") >= 1 for l in logs),
               f"basis_pnl={pos.last_basis_pnl_usd:+.4f} cost={pos.entry_cost_pct:.4f}")

    # 旧状态（如 GALA）：cost_model=1 + 旧口径 entry_cost_pct → 自动迁移为仅 taker+滑点
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        legacy = Position(
            id="legacy-gala", coin="D", long_exchange="binance", long_symbol="DUSDT",
            short_exchange="bybit", short_symbol="DUSDT", qty=250.0, notional_usd=250.0,
            entry_ts=BASE_T, entry_price_long=1.0, entry_price_short=0.985,
            entry_gap_8h_pct=0.5, entry_apr_pct=547.5,
            qty_long_base=250.0, qty_short_base=250.0,
            entry_price_gap_pct=-1.5, entry_cost_pct=1.685, cost_model=1,
        )
        store.positions = [legacy]
        src.quotes = {"D": [make_quote("D", [("binance", -0.5, 1.0), ("bybit", 0.0, 0.985)])]}
        eng._refresh_positions(clock.now())
        expect(results, "旧状态自动迁移：开仓成本 1.685% → 0.145%，cost_model=2，基差单列浮盈亏",
               legacy.cost_model == 2 and abs(legacy.entry_cost_pct - 0.145) < 1e-9
               and abs(legacy.last_basis_pnl_usd) < 1e-9
               and any("成本口径迁移" in l and "1.685%" in l and "仅taker+滑点" in l
                       for l in logs),
               f"cost={legacy.entry_cost_pct:.4f}% model={legacy.cost_model} "
               f"basis={legacy.last_basis_pnl_usd:+.4f}")


# ====================================================================== 场景 U
def scenario_funding_hard_exit_and_rotate_window(results: list[bool]) -> None:
    print("\n场景 U：资费仓硬退出（未来净收益≤0）与轮换共同窗口最小优势")
    fee_bps = settings.TAKER_FEE_BPS
    pol = RotationPolicy(fee_bps=fee_bps, slippage_bps=2.0, horizon_h=24.0,
                         exit_min_apr=0.0, exit_confirm_cycles=1)
    p_low = Position(
        id="u-low", coin="U", long_exchange="binance", long_symbol="UUSDT",
        short_exchange="bybit", short_symbol="UUSDT", qty=250.0, notional_usd=250.0,
        entry_ts=BASE_T, entry_price_long=1.0, entry_price_short=1.0,
        entry_gap_8h_pct=0.01, entry_apr_pct=10.95,
        last_gap_8h_pct=0.01, last_apr_pct=10.95,
        last_long_rate_8h_pct=-0.01, last_short_rate_8h_pct=0.0,
    )
    fwd = pol.funding_forward_net_pct(p_low)
    why_low = pol.funding_exit_reason(p_low) or ""
    expect(results, "未来净收益硬退出：APR 10.95% > exit_min_apr 0，但未来24h净收益 0.03%-0.145%=-0.115% ≤ 0",
           abs(fwd - (-0.115)) < 1e-9 and pol.funding_carry_gone(p_low)
           and "优势消失" in why_low and "未来24h扣平仓成本净收益" in why_low and "≤ 0" in why_low,
           f"fwd={fwd:+.6f}% reason={why_low}")
    p_rev = Position(
        id="u-rev", coin="U", long_exchange="binance", long_symbol="UUSDT",
        short_exchange="bybit", short_symbol="UUSDT", qty=250.0, notional_usd=250.0,
        entry_ts=BASE_T, entry_price_long=1.0, entry_price_short=1.0,
        entry_gap_8h_pct=-0.2, entry_apr_pct=-219.0,
        last_gap_8h_pct=-0.2, last_apr_pct=-219.0,
        last_long_rate_8h_pct=0.2, last_short_rate_8h_pct=0.0,
    )
    why_rev = pol.funding_exit_reason(p_rev) or ""
    expect(results, "资费反转硬退出：gap -0.2%/8h ≤ 0 即触发（不依赖 exit_min_apr）",
           pol.funding_carry_gone(p_rev) and "资费反转" in why_rev and "≤ 0" in why_rev,
           f"reason={why_rev}")

    # 引擎：资费衰减但仍为正收益 → 暂不退出，先吃完一次资费再与市场比较
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(
            tmp, clock, exit_min_apr=0.0, exit_confirm_cycles=1, min_hold_min=0.0)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "先开仓 A（gap 1.0%/8h）",
               out["actions"][0].type == "OPEN" and len(store.positions) == 1,
               f"action={out['actions'][0].type}")
        clock.advance(60)
        src.opps = []
        next_ts = BASE_T + 3600.0  # 两腿尚未完成开仓后首次结算
        src.quotes = {"A": [make_quote("A", [
            ("binance", -0.01, 1.0, 1.0, 8.0, next_ts),
            ("bybit", 0.0, 1.0, 1.0, 8.0, next_ts),
        ])]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "引擎盯市 gap=+0.01：衰减但仍为正收益且未吃资费 → HOLD 等吃完一次资费再比较",
               act.type == "HOLD" and "资费衰减但仍为正收益" in act.reason
               and "先吃完一次资费" in act.reason and "仍为正收益暂不退出" in act.reason
               and len(store.positions) == 1 and not is_flat(clients),
               f"action={act.type} reason={act.reason}")

    # 引擎：共同 24h 窗口增量净收益 + 最小优势门槛（默认 max($0.10, 0.10%×250=$0.25)）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, min_hold_min=0.0)
        notional = settings.per_leg_notional_usd()
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "先开仓 A（当前时薪 $0.3125/h，24h 持有价值 $7.5）",
               out["actions"][0].type == "OPEN" and len(store.positions) == 1,
               f"action={out['actions'][0].type}")
        clock.advance(60)
        b1 = make_opp("B", "gate", -1.0, "bybit", 0.13, price=2.0, price_gap=0.0)
        src.opps = [b1]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
            "B": [make_quote("B", [("gate", -1.0, 2.0), ("bybit", 0.13, 2.0)])],
        }
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        # 继续持有：未来资金费 − 未来退出成本（历史开仓成本/浮盈为沉没项，不计入）
        exit_cost_a = trade_cost_pct("binance", "bybit", settings.TAKER_FEE_BPS, 2.0)
        old_exit_a = notional * exit_cost_a / 100.0
        hold_usd = 0.01 * notional / 8.0 * 24.0 - old_exit_a
        switch_usd = (1.13 * 3.0 - 0.34) / 100.0 * notional - old_exit_a
        adv_usd = switch_usd - hold_usd
        min_adv = max(0.10, 0.001 * notional)
        expect(results, "B 仅优 $0.125 < 最小优势 $0.25：HOLD，不因时薪略高就换仓",
               act.type == "HOLD" and "低于最小优势" in act.reason
               and act.hold_window_h == 24.0
               and act.hold_window_usd is not None and abs(act.hold_window_usd - hold_usd) < 1e-6
               and act.switch_window_usd is not None and abs(act.switch_window_usd - switch_usd) < 1e-6
               and act.advantage_usd is not None and abs(act.advantage_usd - adv_usd) < 1e-6
               and act.min_advantage_usd is not None and abs(act.min_advantage_usd - min_adv) < 1e-9
               and total_calls(clients) == calls0 and len(store.positions) == 1,
               f"action={act.type} hold={act.hold_window_usd} switch={act.switch_window_usd} "
               f"adv={act.advantage_usd} min={act.min_advantage_usd} reason={act.reason}")
        clock.advance(60)
        b2 = make_opp("B", "gate", -1.0, "bybit", 0.2, price=2.0, price_gap=0.0)
        src.opps = [b2]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
            "B": [make_quote("B", [("gate", -1.0, 2.0), ("bybit", 0.2, 2.0)])],
        }
        out = eng.run_once()
        act = out["actions"][0]
        switch2 = (1.2 * 3.0 - 0.34) / 100.0 * notional - old_exit_a
        adv2 = switch2 - hold_usd
        expect(results, "B gap 升到 1.2%：共同窗口增量 $0.65 ≥ $0.25 → ROTATE A→B",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "B"
               and act.hold_window_usd is not None and abs(act.hold_window_usd - hold_usd) < 1e-6
               and act.switch_window_usd is not None and abs(act.switch_window_usd - switch2) < 1e-6
               and act.advantage_usd is not None and abs(act.advantage_usd - adv2) < 1e-6
               and act.advantage_pct is not None and abs(act.advantage_pct - adv2 / notional * 100.0) < 1e-3
               and "共同窗口增量" in act.reason and "最小优势" in act.reason
               and len(store.positions) == 1 and store.positions[0].coin == "B",
               f"action={act.type} cand={act.candidate.coin if act.candidate else None} "
               f"hold={act.hold_window_usd} switch={act.switch_window_usd} "
               f"adv={act.advantage_usd} min={act.min_advantage_usd} reason={act.reason}")




# ====================================================================== 场景 V
def scenario_combo_identity_and_window_rank(results: list[bool]) -> None:
    print("\n场景 V：组合身份竞争（同币不同组合替换原仓）与轮换按共同窗口增量 USD 排序")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        pos_a = store.positions[0] if store.positions else None
        expect(results, "先开 A[binance/bybit] 资费仓",
               out["actions"][0].type == "OPEN" and pos_a is not None
               and pos_a.long_exchange == "binance" and pos_a.short_exchange == "bybit",
               f"action={out['actions'][0].type} pos={pos_a.long_exchange if pos_a else None}/{pos_a.short_exchange if pos_a else None}")

        clock.advance(20 * 60)
        # 同币同组合 A（更高费率）应被 eligible_candidates 排除；同币不同组合 A² 可作为替换候选
        same_combo = make_opp("A", "binance", -9.0, "bybit", 0.0, price=1.0, price_gap=0.0)
        alt_combo = make_opp("A", "binance", -1.0, "gate", 0.8, price=1.0, price_gap=0.0)
        src.opps = [same_combo, alt_combo]
        src.quotes = {"A": [make_quote("A", [
            ("binance", -1.0, 1.0), ("bybit", 0.0, 1.0), ("gate", 0.8, 1.0)])]}
        cands = eng.policy.eligible_candidates(
            [same_combo, alt_combo], store.positions, store, clock.now())
        out = eng.run_once()
        act = out["actions"][0]
        new_pos = store.positions[0] if store.positions else None
        expect(results, "持仓同组合被排除、同币不同组合进入候选（不直接按币排掉）",
               [c.short.exchange for c in cands] == ["gate"]
               and all(c.short.exchange != "bybit" for c in cands),
               f"cands={[(c.coin, c.long.exchange, c.short.exchange) for c in cands]}")
        expect(results, "同币不同组合替换原仓：ROTATE 平旧开新，仍仅 1 个仓位",
               act.type == "ROTATE" and act.candidate is not None
               and act.candidate.short.exchange == "gate"
               and new_pos is not None and new_pos.coin == "A"
               and new_pos.long_exchange == "binance" and new_pos.short_exchange == "gate"
               and len(store.positions) == 1 and len(store.trades) == 1
               and store.trades[0].get("coin") == "A",
               f"act={act.type} cand={act.candidate.short.exchange if act.candidate else None} "
               f"new={new_pos.long_exchange if new_pos else None}/{new_pos.short_exchange if new_pos else None}")

    # 空仓多仓名额下同币多组合也不能并开
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        store = StateStore(Path(tmp) / "state.json")
        pol = RotationPolicy(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0,
                             max_positions=2, max_opens_per_day=12)
        o1 = make_opp("A", "binance", -1.0, "bybit", 0.0)
        o2 = make_opp("A", "binance", -0.9, "gate", 0.0)
        acts = pol.decide([], [o1, o2], store, clock.now())
        expect(results, "同币冲突：即使有 2 个仓位名额，同轮也最多开 1 个同币组合",
               len([a for a in acts if a.type == "OPEN"]) == 1,
               f"actions={[(a.type, a.coin) for a in acts]}")

    # 年化排序 vs 共同窗口 USD 排序不一致：价差 P 年化最高但共同窗口增量低于资费 F → 选 F
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        hist = FakeHistory({"P": conv_ok(1.0, 80.0, 12)})
        eng, src, clients, store, logs = build_engine(
            tmp, clock, price_history=hist, price_spread_haircut=0.5)
        eng.listener.price_require_positive_funding = False
        eng.policy.price_require_positive_funding = False
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        clock.advance(20 * 60)
        p = make_price_opp("P", "binance", 0.0, "bybit", 0.0, price_gap=2.0)
        f = make_opp("F", "binance", -1.4, "bybit", 0.0, price=1.0, price_gap=0.0)
        src.opps = [p, f]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
            "P": [make_quote("P", [("binance", 0.0, 1.0), ("bybit", 0.0, 1.02)])],
            "F": [make_quote("F", [("binance", -1.4, 1.0), ("bybit", 0.0, 1.0)])],
        }
        out = eng.run_once()
        act = out["actions"][0]
        new_pos = store.positions[0] if store.positions else None
        pos_a = None  # noqa: F841
        expect(results, "候选年化 P 高于 F，但共同窗口增量 USD（F 更高）决定 ROTATE 首选为 F",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "F"
               and new_pos is not None and new_pos.coin == "F"
               and [c.coin for c in act.fallback_candidates] == ["P"]
               and act.advantage_usd is not None
               and eng.policy.annualized_net_pct(p) > eng.policy.annualized_net_pct(f),
               f"act={act.type} cand={act.candidate.coin if act.candidate else None} "
               f"fallback={[c.coin for c in act.fallback_candidates]} "
               f"annP={eng.policy.annualized_net_pct(p):.0f}% annF={eng.policy.annualized_net_pct(f):.0f}% "
               f"adv={act.advantage_usd}")



# ====================================================================== 场景 W
def scenario_open_fallback_candidates(results: list[bool]) -> None:
    print("\n场景 W：空仓 OPEN 预检失败同轮切换备选；NO_FILL/入场保护不误切")
    # 1) 首选预检失败 → 备选建仓
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["gate"].balance = 10.0
        src.opps = [
            make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.1),
            make_opp("C", "binance", -1.5, "bybit", 0.5, price=1.0, price_gap=-0.1),
        ]
        src.quotes = {
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
            "C": [make_quote("C", [("binance", -1.5, 1.0), ("bybit", 0.5, 1.0)])],
        }
        out = eng.run_once()
        act = out["actions"][0] if out["actions"] else None
        reps = out["reports"]
        expect(results, "策略 OPEN 首选 B 并携带排序后备选 C",
               act is not None and act.type == "OPEN" and act.candidate is not None
               and act.candidate.coin == "B"
               and [c.coin for c in act.fallback_candidates] == ["C"],
               f"cand={act.candidate.coin if act and act.candidate else None} "
               f"fallback={[c.coin for c in act.fallback_candidates] if act else None}")
        expect(results, "首选 B 预检失败 → 当轮自动改选 C 建仓（B 冷却、不碰 gate 下单）",
               len(reps) == 2 and reps[0].state == "REJECTED" and reps[1].ok
               and len(store.positions) == 1 and store.positions[0].coin == "C"
               and store.positions[0].long_exchange == "binance"
               and store.positions[0].short_exchange == "bybit"
               and clients["binance"].position_qty("CUSDT") > 0
               and abs(clients["gate"].position_qty("B_USDT")) < 1e-9
               and store.candidate_in_cooldown("B", "gate", "bybit", clock.now())
               and not store.in_cooldown("B", clock.now())
               and not store.in_cooldown("C", clock.now())
               and any("开仓备选：首选 B(gate/bybit) 不可执行" in l
                       and "改选 C(binance/bybit) 尝试开仓" in l for l in logs),
               f"reports={[(r.state, r.symbol, r.detail[:40]) for r in reps]} "
               f"pos={[(p.coin, p.long_exchange, p.short_exchange) for p in store.positions]} "
               f"cdB={store.candidate_in_cooldown('B', 'gate', 'bybit', clock.now())}")

    # 2) 全部候选预检 REJECTED → 无仓、无单、均冷却、汇总日志
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["gate"].balance = 10.0
        clients["binance"].balance = 10.0
        src.opps = [
            make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.1),
            make_opp("C", "binance", -1.5, "bybit", 0.5, price=1.0, price_gap=-0.1),
        ]
        src.quotes = {
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
            "C": [make_quote("C", [("binance", -1.5, 1.0), ("bybit", 0.5, 1.0)])],
        }
        events_w2: list[tuple[str, dict]] = []
        eng._audit_event = lambda et, data, **kw: events_w2.append((et, data))
        out = eng.run_once()
        reps = out["reports"]
        rej_events = [d for et, d in events_w2 if et == "OPEN_REJECTED"]
        expect(results, "首选与备选预检均失败：均 REJECTED、无仓位/无下单、两候选组合冷却（币种不冷却）并输出汇总日志",
               len(reps) == 2 and all(r.state == "REJECTED" for r in reps)
               and len(store.positions) == 0 and total_calls(clients) == 0 and is_flat(clients)
               and store.candidate_in_cooldown("B", "gate", "bybit", clock.now())
               and store.candidate_in_cooldown("C", "binance", "bybit", clock.now())
               and not store.in_cooldown("B", clock.now()) and not store.in_cooldown("C", clock.now())
               and any("空仓开仓未执行：本轮候选均不可执行" in l for l in logs),
               f"reports={[r.state for r in reps]} calls={total_calls(clients)} "
               f"cd={store.cooldowns}")
        expect(results, "预检失败审计标注 cooldown_scope=candidate 与组合/重试时间",
               len(rej_events) == 2
               and all(e.get("cooldown_scope") == "candidate" and e.get("stage") == "preflight"
                       and e.get("long_exchange") and e.get("short_exchange")
                       and e.get("retry_not_before_ts", 0) > clock.now() for e in rej_events),
               f"events={[(e.get('stage'), e.get('cooldown_scope')) for e in rej_events]}")

    # 3) 首选 NO_FILL 不切换备选（避免不确定成交下重复尝试其它币）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.scaled = ScaledHedgeExecutor(clients, batches=1, retries=0, pause_s=0.0,
                                         no_fill_wait_s=0.0, logger=lambda *_: None)
        for c in clients.values():
            c.fail_limit = True
        src.opps = [
            make_opp("B", "binance", -2.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
            make_opp("C", "binance", -1.5, "bybit", 0.0, price=1.0, price_gap=-0.1),
        ]
        src.quotes = {
            "B": [make_quote("B", [("binance", -2.0, 1.0), ("bybit", 0.0, 1.0)])],
            "C": [make_quote("C", [("binance", -1.5, 1.0), ("bybit", 0.0, 1.0)])],
        }
        events_w3: list[tuple[str, dict]] = []
        eng._audit_event = lambda et, data, **kw: events_w3.append((et, data))
        with settings_override(OPEN_FAIL_COOLDOWN_MIN=5.0):
            out = eng.run_once()
        act = out["actions"][0] if out["actions"] else None
        reps = out["reports"]
        expect(results, "首选 B 已存在备选 C，但 B 为 NO_FILL → 不切换备选、只尝试 B 两腿",
               act is not None and act.candidate is not None and act.candidate.coin == "B"
               and [c.coin for c in act.fallback_candidates] == ["C"]
               and len(reps) == 1 and reps[0].state == "NO_FILL"
               and len(store.positions) == 0
               and total_calls(clients) == 2
               and store.in_cooldown("B", clock.now())
               and not store.in_cooldown("C", clock.now())
               and not any("开仓备选" in l for l in logs),
               f"reports={[r.state for r in reps]} calls={total_calls(clients)} "
               f"cd={store.cooldowns}")
        fail_ev = [d for et, d in events_w3 if et == "OPEN_FAILED"]
        batches_ev = fail_ev[0].get("batches") if fail_ev else None
        expect(results, "OPEN_FAILED 审计含两腿批次明细（order_id/error）且日志输出每腿结果",
               len(fail_ev) == 1 and fail_ev[0].get("cooldown_scope") == "coin"
               and isinstance(batches_ev, list) and len(batches_ev) == 1
               and isinstance(batches_ev[0].get("long"), dict)
               and isinstance(batches_ev[0].get("short"), dict)
               and "order_id" in batches_ev[0]["long"] and "error" in batches_ev[0]["long"]
               and "order_id" in batches_ev[0]["short"] and "error" in batches_ev[0]["short"]
               and any("批1" in l and "多 " in l and "空 " in l for l in logs),
               f"audit={[(d.get('cooldown_scope'), len(d.get('batches') or [])) for d in fail_ev]} "
               f"batch_logs={[l for l in logs if '批1' in l][:1]}")

    # 4) 全部候选处于入场保护窗口：逐个跳过、不冷却；窗口结束后正常开首选
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        # 1h 周期：结算后下一轮在 1h 后，仍处于“最后 1 小时”入场窗口，单独验证结算窗口保护
        opp_b = make_opp("B", "binance", -2.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                         long_interval_h=1.0, short_interval_h=1.0)
        opp_c = make_opp("C", "gate", -1.5, "bybit", 0.0, price=1.0, price_gap=-0.1,
                         long_interval_h=1.0, short_interval_h=1.0)
        for o in (opp_b, opp_c):
            o.long.next_funding_ts = BASE_T + 30
            o.short.next_funding_ts = BASE_T + 30
        src.opps = [opp_b, opp_c]
        src.quotes = {
            "B": [make_quote("B", [("binance", -2.0, 1.0), ("bybit", 0.0, 1.0)])],
            "C": [make_quote("C", [("gate", -1.5, 1.0), ("bybit", 0.0, 1.0)])],
        }
        out = eng.run_once()
        act = out["actions"][0] if out["actions"] else None
        expect(results, "全部候选入场保护：逐个记录跳过、不下单、不冷却、无 reports",
               act is not None and act.candidate is not None and act.candidate.coin == "B"
               and [c.coin for c in act.fallback_candidates] == ["C"]
               and len(out["reports"]) == 0 and len(store.positions) == 0
               and total_calls(clients) == 0 and store.cooldowns == {}
               and any("入场保护：B" in l for l in logs)
               and any("入场保护：C" in l for l in logs),
               f"reports={len(out['reports'])} calls={total_calls(clients)} cd={store.cooldowns}")
        clock.advance(210)
        out = eng.run_once()
        expect(results, "入场保护窗口结束后正常开启首选 B",
               len(store.positions) == 1 and store.positions[0].coin == "B",
               f"pos={[p.coin for p in store.positions]}")


    # 5) 同币不同交易所组合：首选失败只冷却该组合，同轮改选同币另一组合成功
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["gate"].balance = 10.0
        src.opps = [
            make_opp("B", "gate", -2.0, "bybit", 0.5, price=1.0, price_gap=-0.1),
            make_opp("B", "binance", -1.5, "bybit", 0.5, price=1.0, price_gap=-0.1),
        ]
        src.quotes = {
            "B": [make_quote("B", [("gate", -2.0, 1.0), ("binance", -1.5, 1.0),
                                   ("bybit", 0.5, 1.0)])],
        }
        out = eng.run_once()
        act = out["actions"][0] if out["actions"] else None
        reps = out["reports"]
        pos_b = store.positions[0] if store.positions else None
        expect(results, "同币首选 B(gate/bybit) 预检失败 → 备选含同币 B(binance/bybit) 且同轮建仓",
               act is not None and act.type == "OPEN" and act.candidate is not None
               and act.candidate.long.exchange == "gate"
               and [(c.coin, c.long.exchange, c.short.exchange) for c in act.fallback_candidates]
               == [("B", "binance", "bybit")]
               and len(reps) == 2 and reps[0].state == "REJECTED" and reps[1].ok
               and pos_b is not None and pos_b.coin == "B"
               and pos_b.long_exchange == "binance" and pos_b.short_exchange == "bybit"
               and abs(clients["gate"].position_qty("B_USDT")) < 1e-9
               and clients["binance"].position_qty("BUSDT") > 0
               and store.candidate_in_cooldown("B", "gate", "bybit", clock.now())
               and not store.in_cooldown("B", clock.now()),
               f"cand={act.candidate.long.exchange if act and act.candidate else None} "
               f"fallback={[(c.coin, c.long.exchange, c.short.exchange) for c in act.fallback_candidates] if act else None} "
               f"pos={((pos_b.long_exchange, pos_b.short_exchange) if pos_b else None)} "
               f"cd={store.cooldowns}")
        # 冷却到期后同组合可重新进入候选（不再永久冻结币种/组合）
        clock.advance(float(settings.OPEN_FAIL_COOLDOWN_MIN) * 60.0 + 5.0)
        expect(results, "候选级冷却到期后恢复（不残留币种冷却）",
               not store.candidate_in_cooldown("B", "gate", "bybit", clock.now())
               and not store.in_cooldown("B", clock.now()))


# ====================================================================== 场景 X
def scenario_sandbox_tradability_filter(results: list[bool]) -> None:
    print("\n场景 X：模拟盘可交易性过滤（正/负缓存、瞬时错误不缓存不冷却、持仓保留、审计）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        for c in clients.values():
            c.live = True
        inst_calls: dict[tuple[str, str], int] = {}
        inst_errors: dict[tuple[str, str], str | None] = {}
        for ex, client in clients.items():
            orig = client.instrument

            def make_wrap(name: str, orig_fn):
                def wrapped(symbol: str):
                    key = (name, str(symbol))
                    inst_calls[key] = inst_calls.get(key, 0) + 1
                    err = inst_errors.get(key)
                    if err:
                        raise RuntimeError(err)
                    return orig_fn(symbol)
                return wrapped
            client.instrument = make_wrap(ex, orig)
        events: list[tuple[str, dict]] = []
        eng._audit_event = lambda et, data, **kw: events.append((et, data))

        def opp(coin: str, long_ex: str = "binance", short_ex: str = "bybit"):
            return make_opp(coin, long_ex, -1.0, short_ex, 0.0, price=1.0, price_gap=-0.1)

        opps = [opp("A"), opp("B", "gate"), opp("C")]
        inst_errors[("gate", "B_USDT")] = "gate: CONTRACT_NOT_FOUND"
        inst_errors[("binance", "CUSDT")] = "binance: read timed out"
        with settings_override(SANDBOX=True, SANDBOX_TRADABLE_CACHE_S=30.0,
                               SANDBOX_UNTRADABLE_CACHE_S=30.0):
            kept = eng._filter_sandbox_tradable(opps, clock.now())
            expect(results, "按两腿 instrument 过滤：确定性不支持 B 与瞬时失败 C 均剔除，保留 A",
                   [o.coin for o in kept] == ["A"]
                   and eng._sandbox_tradability_cache[("gate", "B_USDT")][0] is False
                   and eng._sandbox_tradability_cache[("gate", "B_USDT")][2] is True
                   and ("binance", "CUSDT") not in eng._sandbox_tradability_cache
                   and eng._sandbox_tradability_cache[("binance", "AUSDT")][0] is True
                   and inst_calls.get(("gate", "B_USDT")) == 1
                   and inst_calls.get(("binance", "CUSDT")) == 1
                   and inst_calls.get(("bybit", "BUSDT")) == 1,
                   f"kept={[o.coin for o in kept]} cache={eng._sandbox_tradability_cache} calls={inst_calls}")
            expect(results, "输出 SANDBOX_TRADABILITY_FILTER 审计与日志，瞬时错误不写冷却",
                   len(events) == 1 and events[0][0] == "SANDBOX_TRADABILITY_FILTER"
                   and events[0][1].get("removed_coins") == ["B", "C"]
                   and any("模拟盘可交易性过滤" in l and "不缓存、不冷却" in l for l in logs)
                   and store.cooldowns == {},
                   f"events={len(events)} data={events[0][1].get('removed_coins') if events else None}")

            # 同一时刻+10s：A/B 走缓存；C 瞬时错误必须重试且不重复刷日志
            clock.advance(10)
            logs_before = len([l for l in logs if "模拟盘可交易性过滤" in l])
            events_before = len(events)
            kept2 = eng._filter_sandbox_tradable(opps, clock.now())
            expect(results, "缓存命中：正缓存 A/B 不重查，瞬时失败 C 下轮重试；相同结果不重复审计/日志",
                   [o.coin for o in kept2] == ["A"]
                   and inst_calls.get(("gate", "B_USDT")) == 1
                   and inst_calls.get(("binance", "AUSDT")) == 1
                   and inst_calls.get(("bybit", "BUSDT")) == 1
                   and inst_calls.get(("binance", "CUSDT")) == 2
                   and len(events) == events_before
                   and len([l for l in logs if "模拟盘可交易性过滤" in l]) == logs_before,
                   f"calls={inst_calls} events={len(events)}")

            # C 恢复：成功写入正缓存，仅 B 被剔除（签名变化触发日志/审计）
            clock.advance(10)
            inst_errors[("binance", "CUSDT")] = None
            events_before = len(events)
            logs_before = len([l for l in logs if "模拟盘可交易性过滤" in l])
            kept3 = eng._filter_sandbox_tradable(opps, clock.now())
            kept4 = eng._filter_sandbox_tradable(opps, clock.now())
            expect(results, "瞬时错误恢复后 C 正缓存并可开；B 负缓存仍剔除；缓存有效期内不重查",
                   [o.coin for o in kept3] == ["A", "C"] and [o.coin for o in kept4] == ["A", "C"]
                   and inst_calls.get(("binance", "CUSDT")) == 3
                   and inst_calls.get(("gate", "B_USDT")) == 1
                   and eng._sandbox_tradability_cache[("binance", "CUSDT")][0] is True
                   and len(events) == events_before + 1
                   and len([l for l in logs if "模拟盘可交易性过滤" in l]) == logs_before + 1,
                   f"kept3={[o.coin for o in kept3]} calls={inst_calls} events={len(events)}")

            # 超过 30s 缓存过期：B 负缓存到期后重查并恢复；过滤解除写审计
            clock.advance(11)
            inst_errors[("gate", "B_USDT")] = None
            kept5 = eng._filter_sandbox_tradable(opps, clock.now())
            expect(results, "缓存过期后重查：B 支持的标的恢复可交易，过滤解除并审计",
                   [o.coin for o in kept5] == ["A", "B", "C"]
                   and inst_calls.get(("gate", "B_USDT")) == 2
                   and len(events) == events_before + 2
                   and events[-1][1].get("cleared") is True
                   and any("过滤解除" in l for l in logs),
                   f"kept5={[o.coin for o in kept5]} calls={inst_calls} cleared={events[-1][1].get('cleared')}")

            # 已持仓币种始终保留，不查 instrument、不冷却
            store.add_position(Position(
                id="pos-H", coin="H", long_exchange="gate", long_symbol="H_USDT",
                short_exchange="bybit", short_symbol="HUSDT", qty=1.0, notional_usd=100.0,
                entry_ts=clock.now(), entry_price_long=1.0, entry_price_short=1.0,
                entry_gap_8h_pct=1.0, entry_apr_pct=100.0))
            inst_errors[("gate", "H_USDT")] = "gate: CONTRACT_NOT_FOUND"
            kept6 = eng._filter_sandbox_tradable([opp("H", "gate")], clock.now())
            expect(results, "已持仓币种保留：不做可交易性剔除、不调用 instrument",
                   [o.coin for o in kept6] == ["H"]
                   and inst_calls.get(("gate", "H_USDT"), 0) == 0
                   and store.cooldowns == {},
                   f"kept={[o.coin for o in kept6]} calls={inst_calls.get(('gate', 'H_USDT'), 0)}")

    # 集成：模拟盘 run_once 先过滤再决策，不支持的高分候选不阻塞可交易候选开仓
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        for c in clients.values():
            c.live = True
        events: list[tuple[str, dict]] = []
        eng._audit_event = lambda et, data, **kw: events.append((et, data))

        def wrap_bad(ex: str, symbol: str, msg: str):
            orig = clients[ex].instrument

            def wrapped(sym: str):
                if str(sym) == symbol:
                    raise RuntimeError(msg)
                return orig(sym)
            clients[ex].instrument = wrapped

        wrap_bad("gate", "B_USDT", "gate: CONTRACT_NOT_FOUND")
        src.opps = [
            make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.1),
            make_opp("A", "binance", -1.5, "bybit", 0.5, price=1.0, price_gap=-0.1),
        ]
        src.quotes = {
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
            "A": [make_quote("A", [("binance", -1.5, 1.0), ("bybit", 0.5, 1.0)])],
        }
        with settings_override(SANDBOX=True, SANDBOX_TRADABLE_CACHE_S=1800.0,
                               SANDBOX_UNTRADABLE_CACHE_S=1800.0):
            out = eng.run_once()
        filt_events = [e for e in events if e[0] == "SANDBOX_TRADABILITY_FILTER"]
        expect(results, "模拟盘 run_once：先过滤不可交易候选 B → 直接开可交易的 A（B 不冷却/不下单）",
               len(store.positions) == 1 and store.positions[0].coin == "A"
               and abs(clients["gate"].position_qty("B_USDT")) < 1e-9
               and "B" not in store.cooldowns
               and any("模拟盘可交易性过滤：剔除 1/2 个候选" in l for l in logs)
               and filt_events and filt_events[0][1].get("removed_coins") == ["B"],
               f"pos={[p.coin for p in store.positions]} cd={store.cooldowns} "
               f"filt={filt_events[0][1].get('removed_coins') if filt_events else None}")


    # Bitget demo 25100（Trading pair does not exist）按确定性不支持负缓存，不每轮重查
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        bc = PaperClient("bitget", latency_ms=1.0)
        bc.live = True
        clients["bitget"] = bc
        eng.clients["bitget"] = bc
        for c in clients.values():
            c.live = True
        calls: dict[str, int] = {}
        for ex, client in clients.items():
            orig = client.instrument

            def make_wrap(name: str, orig_fn):
                def wrapped(symbol: str):
                    key = f"{name}:{symbol}"
                    calls[key] = calls.get(key, 0) + 1
                    if key == "bitget:DUSDT":
                        raise RuntimeError(
                            "bitget /api/v3/market/instruments HTTP 400 code=25100: "
                            "Trading pair DUSDT does not exist")
                    return orig_fn(symbol)
                return wrapped
            client.instrument = make_wrap(ex, orig)
        opp_d = make_opp("D", "bitget", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        with settings_override(SANDBOX=True, SANDBOX_TRADABLE_CACHE_S=1800.0,
                               SANDBOX_UNTRADABLE_CACHE_S=1800.0):
            kept1 = eng._filter_sandbox_tradable([opp_d], clock.now())
            kept2 = eng._filter_sandbox_tradable([opp_d], clock.now() + 10.0)
        cache_d = eng._sandbox_tradability_cache.get(("bitget", "DUSDT"))
        expect(results, "Bitget code=25100 判定为确定性不支持：负缓存生效，下一轮不再请求",
               kept1 == [] and kept2 == []
               and cache_d is not None and cache_d[0] is False and cache_d[2] is True
               and calls.get("bitget:DUSDT") == 1
               and any("模拟盘不支持" in l and "DUSDT" in l for l in logs),
               f"kept={[len(kept1), len(kept2)]} cache={cache_d} calls={calls.get('bitget:DUSDT')}")

def scenario_contract_type_filter(results: list[bool]) -> None:
    print("\n场景 Y：候选阶段合约类型过滤（非加密剔除/查询异常 fail-closed/持仓保留/去重审计）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        for c in clients.values():
            c.live = True
        events: list[tuple[str, dict]] = []
        eng._audit_event = lambda et, data, **kw: events.append((et, data))
        calls: dict[str, int] = {}
        errors: dict[str, Exception | None] = {}
        for ex, client in clients.items():
            orig = client.instrument

            def make_wrap(name: str, orig_fn):
                def wrapped(symbol: str):
                    key = f"{name}:{symbol}"
                    calls[key] = calls.get(key, 0) + 1
                    err = errors.get(key)
                    if err is not None:
                        raise err
                    if str(symbol) == "SAMSUNGUSDT":
                        return InstrumentRules(symbol=str(symbol), contract_type="TRADIFI_PERPETUAL",
                                               underlying_type="KR_EQUITY",
                                               underlying_subtypes=("TradFi",))
                    return orig_fn(symbol)
                return wrapped
            client.instrument = make_wrap(ex, orig)

        opp_tr = make_price_opp("SAMSUNG", "binance", -0.05, "bybit", 0.0, price_gap=1.0)
        opp_ok = make_opp("A", "binance", -1.0, "bybit", 0.2, price=1.0, price_gap=-0.1)
        opp_err = make_opp("E", "gate", -1.0, "bybit", 0.2, price=1.0, price_gap=-0.1)
        errors["gate:E_USDT"] = RuntimeError("meta down")
        kept = eng._filter_contract_type([opp_tr, opp_ok, opp_err], clock.now())
        expect(results, "TradFi 候选与查询异常候选均在候选阶段剔除（fail-closed），保留加密候选",
               [o.coin for o in kept] == ["A"]
               and store.cooldowns == {}
               and len(events) == 1 and events[0][0] == "CONTRACT_TYPE_FILTER"
               and events[0][1].get("removed_coins") == ["E", "SAMSUNG"]
               and any("合约类型过滤：剔除 2/3 个" in l and "TRADIFI_PERPETUAL" in l for l in logs),
               f"kept={[o.coin for o in kept]} events={events}")

        # 相同剔除结果：不重复审计/日志；瞬时异常下轮重试（query 调用继续增加）
        calls_before = calls.get("gate:E_USDT", 0)
        kept_again = eng._filter_contract_type([opp_tr, opp_ok, opp_err], clock.now())
        expect(results, "剔除结果不变时不重复审计/日志，查询异常每轮重试且不冷却",
               [o.coin for o in kept_again] == ["A"]
               and len(events) == 1
               and calls.get("gate:E_USDT", 0) == calls_before + 1
               and store.cooldowns == {},
               f"events={len(events)} calls_E={calls.get('gate:E_USDT')}")

        # 查询恢复：E 重新进入候选，剔除签名变化 → 日志/审计（仅剩 SAMSUNG）
        errors["gate:E_USDT"] = None
        kept2 = eng._filter_contract_type([opp_tr, opp_ok, opp_err], clock.now())
        expect(results, "查询恢复后 E 恢复候选；非加密 SAMSUNG 持续剔除，签名变化写审计",
               sorted(o.coin for o in kept2) == ["A", "E"]
               and len(events) == 2
               and events[-1][1].get("removed_coins") == ["SAMSUNG"],
               f"kept={[o.coin for o in kept2]} events={len(events)}")

        # 已持仓币种保留：不查 instrument
        store.add_position(Position(
            id="pos-SAMSUNG", coin="SAMSUNG", long_exchange="binance", long_symbol="SAMSUNGUSDT",
            short_exchange="bybit", short_symbol="SAMSUNGUSDT", qty=1.0, notional_usd=100.0,
            entry_ts=clock.now(), entry_price_long=1.0, entry_price_short=1.0,
            entry_gap_8h_pct=1.0, entry_apr_pct=100.0))
        calls_before = calls.get("binance:SAMSUNGUSDT", 0)
        kept3 = eng._filter_contract_type([opp_tr], clock.now())
        expect(results, "已持仓币种保留且不调用 instrument 查询",
               [o.coin for o in kept3] == ["SAMSUNG"]
               and calls.get("binance:SAMSUNGUSDT", 0) == calls_before,
               f"kept={[o.coin for o in kept3]} calls={calls.get('binance:SAMSUNGUSDT')}")

    # 纸面客户端（live=False）：不启用过滤，候选原样通过、不写审计
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        events: list[tuple[str, dict]] = []
        eng._audit_event = lambda et, data, **kw: events.append((et, data))
        opp_tr = make_price_opp("SAMSUNG", "binance", -0.05, "bybit", 0.0, price_gap=1.0)
        kept = eng._filter_contract_type([opp_tr], clock.now())
        expect(results, "无 live 客户端时过滤不生效（纸面/测试不受影响）",
               [o.coin for o in kept] == ["SAMSUNG"] and events == [],
               f"kept={[o.coin for o in kept]} events={len(events)}")

    # 集成：run_once 候选阶段剔除 TradFi → 直接开加密候选，不对非加密候选发起尝试
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        for c in clients.values():
            c.live = True
        events: list[tuple[str, dict]] = []
        eng._audit_event = lambda et, data, **kw: events.append((et, data))
        for ex, client in clients.items():
            orig = client.instrument

            def make_wrap(name: str, orig_fn):
                def wrapped(symbol: str):
                    if str(symbol) == "SAMSUNGUSDT":
                        return InstrumentRules(symbol=str(symbol), contract_type="TRADIFI_PERPETUAL",
                                               underlying_type="KR_EQUITY",
                                               underlying_subtypes=("TradFi",))
                    return orig_fn(symbol)
                return wrapped
            client.instrument = make_wrap(ex, orig)
        src.opps = [
            make_opp("SAMSUNG", "binance", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.1),
            make_opp("A", "binance", -1.5, "bybit", 0.5, price=1.0, price_gap=-0.1),
        ]
        src.quotes = {
            "SAMSUNG": [make_quote("SAMSUNG", [("binance", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
            "A": [make_quote("A", [("binance", -1.5, 1.0), ("bybit", 0.5, 1.0)])],
        }
        out = eng.run_once()
        cte = [e for e in events if e[0] == "CONTRACT_TYPE_FILTER"]
        expect(results, "run_once 先过滤非加密候选 → 直接开加密候选 A，不尝试 SAMSUNG",
               len(store.positions) == 1 and store.positions[0].coin == "A"
               and abs(clients["binance"].position_qty("SAMSUNGUSDT")) < 1e-9
               and "SAMSUNG" not in store.cooldowns
               and any("合约类型过滤：剔除 1/2 个非加密/不可校验候选" in l for l in logs)
               and not any("开仓[资费] SAMSUNG" in l or "开仓[价差] SAMSUNG" in l for l in logs)
               and cte and cte[0][1].get("removed_coins") == ["SAMSUNG"],
               f"pos={[p.coin for p in store.positions]} cd={store.cooldowns} "
               f"cte={cte[0][1].get('removed_coins') if cte else None}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_lifecycle, scenario_not_worth, scenario_close_retry,
               scenario_close_naked_halt, scenario_daily_cap, scenario_filters, scenario_multiplier,
               scenario_preflight, scenario_fee_refresh, scenario_price_position_switch,
               scenario_price_gate_and_carry_exit, scenario_funding_hourly_and_settlement_gate,
               scenario_listener_price_filter, scenario_rotate_preflight_guard,
               scenario_rotate_fallback_candidate, scenario_rotate_fallback_same_coin_other_pair,
               scenario_spread_history_4h,
               scenario_price_convergence_annualized, scenario_negative_carry_price_not_immediate_exit,
               scenario_funding_rotates_to_price_convergence, scenario_basis_neutral_funding,
               scenario_funding_hard_exit_and_rotate_window,
               scenario_combo_identity_and_window_rank,
               scenario_open_fallback_candidates,
               scenario_sandbox_tradability_filter,
               scenario_contract_type_filter):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
