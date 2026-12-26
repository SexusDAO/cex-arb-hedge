"""资费退出规则自检：翻转直接平仓/轮换、衰减但为正先吃完一次资费、旧行为回退与价差仓不变。

全离线：假时钟 + 纸面客户端 + 合成信号源，不联网、不下真单。
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.policy import (RotationPolicy, funding_both_legs_settled, funding_carry_gone,
                         funding_decay_only, funding_flip_loss, scheduled_funding_income_usd)
from core.state import Position, StateStore
from test_engine import (BASE_T, Clock, build_engine, expect, is_flat, make_opp, make_quote,
                         settings_override)


def _pos(**kw) -> Position:
    base = dict(
        id="pos-A-1", coin="A",
        long_exchange="binance", long_symbol="AUSDT",
        short_exchange="bybit", short_symbol="AUSDT",
        qty=250.0, notional_usd=250.0, entry_ts=BASE_T - 3600.0,
        entry_price_long=1.0, entry_price_short=1.0,
        entry_gap_8h_pct=1.0, entry_apr_pct=1095.0,
        qty_long=250.0, qty_short=250.0, qty_long_base=250.0, qty_short_base=250.0,
        qty_mult_long=1.0, qty_mult_short=1.0,
        last_gap_8h_pct=1.0, last_apr_pct=1095.0,
        last_long_rate_8h_pct=-1.0, last_short_rate_8h_pct=0.0,
        funding_interval_long_h=8.0, funding_interval_short_h=8.0,
        last_quote_ts=BASE_T,
    )
    base.update(kw)
    return Position(**base)


def _policy(**kw) -> RotationPolicy:
    args = dict(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0, cost_mult=1.5,
                exit_min_apr=60.0, exit_confirm_cycles=2, min_hold_min=15.0,
                max_positions=1, max_opens_per_day=12)
    args.update(kw)
    return RotationPolicy(**args)


def _future_ts(delta_h: float = 8.0) -> float:
    # 默认 next_ts 落在 BASE_T+25min：处于 8h 结算腿“最后 1 小时”入场窗口内，
    # 又留足测试推进轮次（最长 240s），避开结算前 60s 波动保护窗口
    return BASE_T + (delta_h - 8.0) * 3600.0 + 1500.0


def _a_with_next(rate_long: float = -1.0, rate_short: float = 0.0,
                 next_l: float | None = None, next_s: float | None = None):
    nl = _future_ts() if next_l is None else next_l
    ns = _future_ts() if next_s is None else next_s
    opp = make_opp("A", "binance", rate_long, "bybit", rate_short, price=1.0, price_gap=-0.1,
                   long_next_ts=nl, short_next_ts=ns)
    quote = make_quote("A", [("binance", rate_long, 1.0, 1.0, 8.0, nl),
                             ("bybit", rate_short, 1.0, 1.0, 8.0, ns)])
    return opp, quote


def _open_a(eng, src, clock, **kw):
    opp, quote = _a_with_next(**kw)
    src.opps = [opp]
    src.quotes = {"A": [quote]}
    out = eng.run_once()
    return out, eng.store.positions[0]


def _flip_quotes(rate_long: float = -1.0, rate_short: float = -1.0):
    return {"A": [make_quote("A", [("binance", rate_long, 1.0), ("bybit", rate_short, 1.0)])]}


def _opp_b():
    return make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05)


def _quote_b():
    return make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])


# ====================================================================== A
def scenario_helpers_and_reasons(results: list[bool]) -> None:
    print("\n资费规则 A：翻转/衰减判定纯函数与退出原因文案")
    expect(results, "funding_flip_loss：gap=0 边界与负值均为翻转，正值不是",
           funding_flip_loss(0.0) and funding_flip_loss(-0.5) and not funding_flip_loss(0.0001))
    expect(results, "funding_decay_only：仅 gap>0 且（APR<min 或 未来净收益≤0）成立",
           funding_decay_only(0.01, 10.0, 60.0, 0.2)
           and funding_decay_only(0.01, 300.0, 60.0, -0.1)
           and not funding_decay_only(0.0, 0.0, 60.0, -0.1)
           and not funding_decay_only(-0.1, 10.0, 60.0, -0.1)
           and not funding_decay_only(0.5, 300.0, 60.0, 0.5))
    pol = _policy()
    p_flip = _pos(last_gap_8h_pct=0.0, last_apr_pct=0.0,
                  last_long_rate_8h_pct=-1.0, last_short_rate_8h_pct=-1.0)
    r_flip = pol.funding_flip_reason(p_flip)
    expect(results, "翻转理由：gap≤0 + 两腿方向 + APR",
           r_flip is not None and "资费翻转为亏损" in r_flip
           and "gap +0.0000%/8h ≤ 0" in r_flip
           and "多腿 binance" in r_flip and "空腿 bybit" in r_flip,
           str(r_flip))
    expect(results, "gap>0 时翻转理由为 None",
           pol.funding_flip_reason(_pos(last_gap_8h_pct=0.5, last_apr_pct=547.5)) is None)
    p_dec = _pos(last_gap_8h_pct=0.01, last_apr_pct=10.95,
                 last_long_rate_8h_pct=-0.01, last_short_rate_8h_pct=0.0)
    r_dec = pol.funding_decay_reason(p_dec)
    expect(results, "衰减理由：仍为正收益 + APR 低于阈值 + 未来净收益≤0",
           r_dec is not None and "资费衰减但仍为正收益" in r_dec
           and "APR" in r_dec and "< 60%" in r_dec and "净收益" in r_dec and "≤ 0" in r_dec,
           str(r_dec))
    expect(results, "健康仓衰减理由为 None；旧 funding_exit_reason 语义保持",
           pol.funding_decay_reason(_pos(last_gap_8h_pct=0.5, last_apr_pct=547.5)) is None
           and funding_carry_gone(10.95, 0.01, 60.0, -0.115)
           and funding_carry_gone(-684.0, -0.5, 60.0, -0.5)
           and pol.funding_exit_reason(p_flip).startswith("优势消失("))


# ====================================================================== B
def scenario_decay_waits_for_first_settlement(results: list[bool]) -> None:
    print("\n资费规则 B：衰减但仍在盈利 → 未吃完一次资费前即使超过旧确认轮数也 HOLD，不换仓")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, exit_confirm_cycles=2)
        out, pos = _open_a(eng, src, clock)
        expect(results, "先开仓 A（有未来结算时间戳，尚未结算）",
               out["actions"][0].type == "OPEN" and len(store.positions) == 1,
               f"{out['actions'][0].type} {out['actions'][0].reason}")
        # 第 1 轮衰减：gap=+0.01%/8h（仍为正），APR 10.95% < 60% 且未来 24h 净收益 ≤ 0
        for i in range(3):
            clock.advance(60)
            _, quote_dec = _a_with_next(rate_long=-0.01, rate_short=0.0)
            src.opps = [_opp_b()] if i >= 1 else []
            src.quotes = {"A": [quote_dec], "B": [_quote_b()]}
            out = eng.run_once()
            act = out["actions"][0]
            expect(results, f"衰减第 {i + 1} 轮（即使有更优候选 B）：HOLD 等吃完一次资费",
                   act.type == "HOLD" and "资费衰减但仍为正收益" in act.reason
                   and "仍为正收益暂不退出" in act.reason and "先吃完一次资费" in act.reason
                   and len(store.positions) == 1 and store.positions[0].coin == "A"
                   and len(store.trades) == 0,
                   f"{act.type} {act.reason}")
        expect(results, "旧轮数已超（low_apr_streak≥exit_confirm_cycles）且未发生翻转 streak=0",
               pos.low_apr_streak >= 3 and pos.funding_flip_streak == 0
               and not funding_both_legs_settled(pos),
               f"low_apr_streak={pos.low_apr_streak} flip_streak={pos.funding_flip_streak}")


# ====================================================================== C
def scenario_decay_after_settlement(results: list[bool]) -> None:
    print("\n资费规则 C：吃完一次资费后按共同窗口比较：无候选 HOLD / 有更优候选 ROTATE")
    # C1：两腿完成开仓后首次结算 → 无候选继续持有（理由带「已吃完一次资费」）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, exit_confirm_cycles=2)
        _open_a(eng, src, clock)
        clock.advance(60)
        _, quote_dec = _a_with_next(rate_long=-0.01, rate_short=0.0)
        src.opps = []
        src.quotes = {"A": [quote_dec]}
        out = eng.run_once()
        expect(results, "结算前衰减轮：HOLD 先吃完一次资费",
               out["actions"][0].type == "HOLD" and "先吃完一次资费" in out["actions"][0].reason)
        pos = store.positions[0]
        # 到达原下一次结算时间之后，报价 next_ts 前移一轮 → 检测到两腿均已结算
        clock.t = _future_ts(8.0) + 300.0   # 越过结算后 180s 稳定窗口，便于观察真实换仓
        _, quote_next = _a_with_next(rate_long=-0.01, rate_short=0.0,
                                     next_l=_future_ts(16.0), next_s=_future_ts(16.0))
        src.quotes = {"A": [quote_next]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "两腿结算后：衰减仍为正收益、无更优候选 → 继续 HOLD（带已吃完一次资费前缀）",
               funding_both_legs_settled(pos) and pos.last_settlement_long_ts >= pos.entry_ts
               and pos.last_settlement_short_ts >= pos.entry_ts
               and act.type == "HOLD" and "资费衰减但仍为正收益" in act.reason
               and "已吃完一次资费" in act.reason and "无更优候选" in act.reason
               and len(store.positions) == 1 and len(store.trades) == 0,
               f"ls={pos.last_settlement_long_ts:g}/{pos.last_settlement_short_ts:g} {act.type} {act.reason}")

    # C2：吃完一次资费后，有更优候选满足最小优势 → 前缀说明后 ROTATE
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, exit_confirm_cycles=2)
        _open_a(eng, src, clock)
        clock.advance(60)
        _, quote_dec = _a_with_next(rate_long=-0.01, rate_short=0.0)
        src.quotes = {"A": [quote_dec]}
        eng.run_once()
        clock.t = _future_ts(8.0) + 300.0   # 越过结算后 180s 稳定窗口，便于观察真实换仓
        _, quote_next = _a_with_next(rate_long=-0.01, rate_short=0.0,
                                     next_l=_future_ts(16.0), next_s=_future_ts(16.0))
        src.opps = [_opp_b()]
        src.quotes = {"A": [quote_next], "B": [_quote_b()]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "吃完一次资费后遇到更优 B → ROTATE，并说明已吃完一次资费",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "B"
               and "资费衰减但仍为正收益" in act.reason and "已吃完一次资费" in act.reason
               and len(store.positions) == 1 and store.positions[0].coin == "B"
               and len(store.trades) == 1,
               f"{act.type} {act.reason}")


# ====================================================================== D
def scenario_flip_exit(results: list[bool]) -> None:
    print("\n资费规则 D：资费翻转为亏损(gap≤0) 当轮直接平仓/轮换（含 =0 边界与确认轮数）")
    # D1：gap=0 边界、无候选 → 当轮 CLOSE
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        clock.advance(60)
        src.opps = []
        src.quotes = _flip_quotes(-1.0, -1.0)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "gap=+0.0 边界（多空同费率）→ 当轮 CLOSE 无合格替代",
               act.type == "CLOSE" and "资费翻转为亏损" in act.reason
               and "gap +0.0000%/8h ≤ 0" in act.reason and "连续 1 轮" in act.reason
               and "直接平仓" in act.reason and "无合格替代" in act.reason,
               f"{act.type} {act.reason}")
        expect(results, "翻转已平仓、客户端归零、持仓翻转计数=1、成交入账",
               len(store.positions) == 0 and is_flat(clients) and pos.funding_flip_streak == 1
               and len(store.trades) == 1 and "资费翻转为亏损" in store.trades[0].get("reason", ""),
               f"flip_streak={pos.funding_flip_streak} trades={store.trades}")

    # D2：gap<0 且有更优候选 → 当轮 ROTATE 到盈利机会（不受最短持有期限制）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        clock.advance(60)
        src.opps = [_opp_b()]
        src.quotes = {"A": [make_quote("A", [("binance", -0.5, 1.0), ("bybit", -1.0, 1.0)])],
                      "B": [_quote_b()]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "gap=-0.5 翻转且存在更优 B → 当轮 ROTATE 开 B",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "B"
               and "资费翻转为亏损" in act.reason and "直接平掉换盈利机会 B" in act.reason
               and len(store.positions) == 1 and store.positions[0].coin == "B"
               and len(store.trades) == 1,
               f"{act.type} {act.reason}")

    # D3：确认轮数=2 → 首轮 HOLD 待确认，回升到正收益清零，再翻转需重新确认
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, funding_flip_confirm_cycles=2)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        clock.advance(60)
        src.quotes = _flip_quotes(-1.0, -1.0)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "确认 2 轮：首轮翻转 → HOLD 待确认 1/2，仓位保留",
               act.type == "HOLD" and "资费翻转为亏损" in act.reason and "待确认 1/2" in act.reason
               and pos.funding_flip_streak == 1 and len(store.positions) == 1,
               f"{act.type} {act.reason}")
        clock.advance(60)
        _, quote_ok = _a_with_next(rate_long=-1.0, rate_short=0.0)
        src.quotes = {"A": [quote_ok]}
        out = eng.run_once()
        expect(results, "gap 回升为正 → 翻转计数清零",
               pos.funding_flip_streak == 0 and out["actions"][0].type == "HOLD"
               and len(store.positions) == 1,
               f"flip_streak={pos.funding_flip_streak} {out['actions'][0].type}")
        clock.advance(60)
        src.quotes = _flip_quotes(-1.0, -1.0)
        out = eng.run_once()
        expect(results, "再次翻转首轮 → 仍需重新确认 1/2（HOLD）",
               out["actions"][0].type == "HOLD" and "待确认 1/2" in out["actions"][0].reason
               and pos.funding_flip_streak == 1 and len(store.positions) == 1,
               f"{out['actions'][0].type} streak={pos.funding_flip_streak}")
        clock.advance(60)
        src.quotes = _flip_quotes(-1.0, -1.0)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "连续第 2 轮翻转 → CLOSE 直接平仓",
               act.type == "CLOSE" and "连续 2 轮" in act.reason and "直接平仓" in act.reason
               and len(store.positions) == 0 and is_flat(clients),
               f"{act.type} {act.reason}")


# ====================================================================== E
def scenario_flip_never_rotates_when_blocked(results: list[bool]) -> None:
    print("\n资费规则 E：翻转时若禁止开新仓（风险暂停 / 基差告警 / 单日上限）→ 只平仓不轮换")
    # 风险暂停（引擎端到端）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        clock.advance(60)
        store.risk_pause_until = clock.now() + 600.0
        src.opps = [_opp_b()]
        src.quotes = {"A": [make_quote("A", [("binance", -0.5, 1.0), ("bybit", -1.0, 1.0)])],
                      "B": [_quote_b()]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "翻转 + 风险暂停 + 有更优 B → 只 CLOSE，不开 B",
               act.type == "CLOSE" and "资费翻转为亏损" in act.reason
               and "风险暂停期间不开新仓 → 平仓" in act.reason
               and len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1,
               f"{act.type} {act.reason}")

    # 单日开仓上限（引擎端到端）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, max_opens_per_day=1)
        _open_a(eng, src, clock)
        clock.advance(60)
        src.opps = [_opp_b()]
        src.quotes = {"A": [make_quote("A", [("binance", -0.5, 1.0), ("bybit", -1.0, 1.0)])],
                      "B": [_quote_b()]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "翻转 + 单日开仓已达上限 → 只 CLOSE，不开 B",
               act.type == "CLOSE" and "单日开仓已达上限 → 平仓" in act.reason
               and len(store.positions) == 0 and is_flat(clients),
               f"{act.type} {act.reason}")

    # 基差风险告警（直接走策略层，避免巡检先清除手动注入的告警标记）
    pol = _policy()
    p = _pos(last_gap_8h_pct=-0.5, last_apr_pct=-684.375,
             last_long_rate_8h_pct=-0.5, last_short_rate_8h_pct=-1.0,
             funding_flip_streak=1, basis_warn_until=BASE_T + 600.0)
    st = StateStore(Path(tempfile.gettempdir()) / "unused_funding_rules_state.json")
    st.positions = []
    acts = pol.decide([p], [_opp_b()], st, BASE_T)
    act = acts[0]
    expect(results, "翻转 + 基差风险告警 + 有更优 B → 只 CLOSE，不开 B",
           act.type == "CLOSE" and "资费翻转为亏损" in act.reason
           and "基差风险告警期间不开新仓 → 平仓" in act.reason,
           f"{act.type} {act.reason}")


# ====================================================================== F
def scenario_flip_respects_exit_guard(results: list[bool]) -> None:
    print("\n资费规则 F：翻转平仓仍受结算窗口保护（找机会直接平仓，不盲撞结算波动）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        clock.advance(60)
        t_flip = clock.now()
        nl = t_flip + 30.0          # 30s 后结算（结算前 60s 保护窗口内）
        ns = t_flip + 8 * 3600.0
        pos.next_funding_long_ts = nl
        pos.next_funding_short_ts = ns
        pos.funding_interval_long_h = 8.0
        pos.funding_interval_short_h = 8.0
        # 两腿已结算（settle_post_bypass 已生效）时，结算前 60s 保护仍必须拦截
        pos.last_settlement_long_ts = pos.entry_ts
        pos.last_settlement_short_ts = pos.entry_ts
        src.opps = []
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0, 1.0, 8.0, nl),
                                            ("bybit", -1.0, 1.0, 1.0, 8.0, ns)])]}
        out = eng.run_once()
        expect(results, "结算前窗口内策略已判 CLOSE，但执行延后：不下单、仓位保留",
               out["actions"][0].type == "CLOSE" and "资费翻转为亏损" in out["actions"][0].reason
               and out["reports"] == [] and len(store.positions) == 1 and len(store.trades) == 0
               and is_flat(clients) is False
               and any("离场保护" in l and "普通/轮换离场延后" in l for l in logs),
               f"act={out['actions'][0].type} reports={len(out['reports'])} logs={[l for l in logs if '离场' in l]}")
        clock.advance(240.0)        # 越过 30s 结算 + 180s 稳定窗口
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0, 1.0, 8.0, nl),
                                            ("bybit", -1.0, 1.0, 1.0, 8.0, ns)])]}
        out = eng.run_once()
        expect(results, "保护窗口结束后下一轮正常执行翻转平仓",
               out["actions"][0].type == "CLOSE" and len(store.positions) == 0
               and is_flat(clients) and len(store.trades) == 1,
               f"{out['actions'][0].type} positions={len(store.positions)}")


# ====================================================================== G
def scenario_legacy_decay_fallback(results: list[bool]) -> None:
    print("\n资费规则 G：FUNDING_DECAY_WAIT_SETTLEMENT=false 回退旧衰减确认退出行为")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(
            tmp, clock, funding_decay_wait_settlement=False, exit_confirm_cycles=2)
        _open_a(eng, src, clock)
        clock.advance(60)
        _, quote_dec = _a_with_next(rate_long=-0.01, rate_short=0.0)
        src.opps = []
        src.quotes = {"A": [quote_dec]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "旧行为：衰减首轮 HOLD 待确认 1/2",
               act.type == "HOLD" and "优势消失" in act.reason and "待确认 1/2" in act.reason
               and len(store.positions) == 1,
               f"{act.type} {act.reason}")
        clock.advance(60)
        src.quotes = {"A": [quote_dec]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "旧行为：连续 2 轮确认且无候选 → CLOSE（不等结算）",
               act.type == "CLOSE" and "优势消失" in act.reason and "连续 2 轮" in act.reason
               and "无合格替代" in act.reason and len(store.positions) == 0 and is_flat(clients),
               f"{act.type} {act.reason}")


# ====================================================================== H
def scenario_price_position_unchanged(results: list[bool]) -> None:
    print("\n资费规则 H：价差仓(mode=price)行为不变，不受资费衰减/翻转新规则影响")
    pol = _policy()
    common = dict(last_gap_8h_pct=0.01, last_apr_pct=10.95,
                  last_long_rate_8h_pct=-0.01, last_short_rate_8h_pct=0.0,
                  next_funding_long_ts=BASE_T + 8 * 3600.0,
                  next_funding_short_ts=BASE_T + 8 * 3600.0,
                  last_settlement_long_ts=0.0, last_settlement_short_ts=0.0)
    st = StateStore(Path(tempfile.gettempdir()) / "unused_funding_rules_state.json")
    st.positions = []
    p_price = _pos(mode="price", entry_price_gap_pct=0.8, last_price_gap_pct=0.8,
                   entry_gap_8h_pct=1.0, price_low_funding_streak=0, **common)
    act_price = pol.decide([p_price], [], st, BASE_T)[0]
    expect(results, "价差仓遇同样的低正资费：仍走价差仓规则（价差未缩小→持有），不出现新资费规则文案",
           act_price.type == "HOLD" and "价差未缩小" in act_price.reason
           and "资费衰减" not in act_price.reason and "资费翻转为亏损" not in act_price.reason,
           f"{act_price.type} {act_price.reason}")
    p_fund = _pos(mode="funding", **common)
    act_fund = pol.decide([p_fund], [], st, BASE_T)[0]
    expect(results, "同条件资费仓则走新衰减规则：先吃完一次资费再比较",
           act_fund.type == "HOLD" and "资费衰减但仍为正收益" in act_fund.reason
           and "先吃完一次资费" in act_fund.reason,
           f"{act_fund.type} {act_fund.reason}")


# ====================================================================== I
def scenario_state_compat(results: list[bool]) -> None:
    print("\n资费规则 I：旧状态缺 funding_flip_streak 字段默认 0 兼容")
    p = _pos()
    d = p.to_dict()
    expect(results, "Position.to_dict 包含 funding_flip_streak（默认 0）",
           "funding_flip_streak" in d and d["funding_flip_streak"] == 0)
    d.pop("funding_flip_streak")
    p2 = Position.from_dict(d)
    expect(results, "旧状态 dict 缺该字段仍可恢复，默认 0",
           p2.funding_flip_streak == 0 and p2.coin == "A")


# ====================================================================== J
def scenario_flip_ignores_post_settle_guard(results: list[bool]) -> None:
    print("\n资费规则 J：资费翻转为亏损且两腿已结算 → 结算后 180s 稳定窗不再延迟离场")
    for enabled in (True, False):
        with tempfile.TemporaryDirectory() as tmp:
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            _open_a(eng, src, clock)
            pos = store.positions[0]
            t0 = float(pos.next_funding_long_ts)
            clock.t = t0 + 30.0          # 刚结算 30s，处于结算后 180s 稳定窗
            nl2 = t0 + 8 * 3600.0
            src.opps = []
            src.quotes = {"A": [make_quote("A", [
                ("binance", -1.0, 1.0, 1.0, 8.0, nl2),
                ("bybit", -1.0, 1.0, 1.0, 8.0, nl2),
            ])]}
            with settings_override(FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD=enabled):
                out = eng.run_once()
            act = out["actions"][0]
            if enabled:
                expect(results, "翻转为负 + 两腿已结算 + 结算后 30s → 当轮直接 CLOSE，不被 180s 保护窗拖延",
                       act.type == "CLOSE" and "资费翻转为亏损" in act.reason
                       and len(out["reports"]) == 1 and len(store.positions) == 0
                       and is_flat(clients) and len(store.trades) == 1
                       and not any("离场保护" in l for l in logs),
                       f"act={act.type} reports={len(out['reports'])} pos={len(store.positions)} "
                       f"logs={[l for l in logs if '离场' in l]}")
            else:
                expect(results, "关闭 FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD → 恢复旧行为，结算后保护窗仍延后",
                       act.type == "CLOSE" and "资费翻转为亏损" in act.reason
                       and out["reports"] == [] and len(store.positions) == 1
                       and len(store.trades) == 0
                       and any("离场保护" in l and "普通/轮换离场延后" in l for l in logs),
                       f"act={act.type} reports={len(out['reports'])} pos={len(store.positions)} "
                       f"logs={[l for l in logs if '离场' in l]}")


# ====================================================================== K
def scenario_flip_rotate_unexecutable_closes_old(results: list[bool]) -> None:
    print("\n资费规则 K：翻转找到候选但全部不可执行（入场保护）→ 直接平旧仓，不保留负 carry")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        clock.advance(60)
        nb = BASE_T + 7 * 3600.0          # 8h 周期距结算约 7h：不在最后 1h 入场窗口
        b = make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05,
                     long_next_ts=nb, short_next_ts=nb)
        src.opps = [b]
        src.quotes = {
            "A": _flip_quotes(-1.0, -1.0)["A"],
            "B": [make_quote("B", [("gate", -2.0, 2.0, 1.0, 8.0, nb),
                                   ("bybit", 1.0, 2.0, 1.0, 8.0, nb)])],
        }
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "策略给出 ROTATE B（资费翻转 + 更高收益候选）",
               act.type == "ROTATE" and act.candidate is not None and act.candidate.coin == "B"
               and "资费翻转为亏损" in act.reason,
               f"act={act.type} reason={act.reason[:80]}")
        expect(results, "新候选 B 被入场保护拦截 → 直接平旧仓 A，不开 B、不保留负 carry",
               len(out["reports"]) == 1 and len(store.positions) == 0
               and is_flat(clients) and len(store.trades) == 1
               and store.trades[0].get("coin") == "A"
               and abs(clients["gate"].position_qty("B_USDT")) < 1e-9
               and any("新候选不可执行" in l and "直接平仓" in l for l in logs),
               f"reports={len(out['reports'])} pos={[p.coin for p in store.positions]} "
               f"trades={len(store.trades)} logs={[l for l in logs if '轮换取消' in l or '平仓 A' in l][:2]}")


# ====================================================================== L
def scenario_basis_take_profit_bypasses_guard(results: list[bool]) -> None:
    print("\n资费规则 L：基差超额止盈 → 无视结算前 60s 保护直接平仓锁利")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        t0 = float(pos.next_funding_long_ts)
        clock.t = t0 - 30.0               # 结算前 30s：普通离场会被保护拦截
        src.opps = []
        # 多腿大涨 6%，基差浮盈约 +$15，远超 24h 预期资费 $7.5 × 1.5 = $11.25
        src.quotes = {"A": [make_quote("A", [
            ("binance", -1.0, 1.06, 1.0, 8.0, t0),
            ("bybit", 0.0, 1.00, 1.0, 8.0, t0),
        ])]}
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "策略识别基差浮盈扣平仓成本后 ≥ 预期 24h 资费 × 1.5 → CLOSE 并标记绕过保护",
               act.type == "CLOSE" and "基差超额止盈" in act.reason
               and act.bypass_exit_guard is True,
               f"act={act.type} reason={act.reason}")
        expect(results, "引擎跳过结算前保护直接平仓锁利：仓位清零、成交 1 笔、日志明确",
               len(out["reports"]) == 1 and len(store.positions) == 0
               and is_flat(clients) and len(store.trades) == 1
               and any("离场保护跳过" in l and "基差超额止盈" in l for l in logs),
               f"reports={len(out['reports'])} pos={len(store.positions)} "
               f"logs={[l for l in logs if '离场保护' in l or '基差超额止盈' in l][:3]}")


def scenario_spike_rotation_conservative(results: list[bool]) -> None:
    print("\n资费规则 H：尖峰/watch 腿候选的轮换窗口不做 horizon 倍外推（复现 00:03:11 ID 尖峰）")
    now = BASE_T + 3600.0
    n = 250.0

    def _id_cand(spiked: bool):
        o = make_opp("ID", "bybit", -13.46, "binance", -2.313, price=1.0, price_gap=-0.1,
                     long_interval_h=1.0, short_interval_h=4.0,
                     long_next_ts=now + 47 * 60.0, short_next_ts=now + 3.9 * 3600.0)
        if spiked:
            o.funding_spike_level = "spike"
            o.funding_spike_legs = {"long": {"level": "spike"}, "short": {"level": "normal"}}
        return o

    # 1) 尖峰多腿（1h 周期，正收入）只计最近一次结算；空腿负向成本不折算
    sched_spike = scheduled_funding_income_usd(
        long_rate_8h_pct=-13.46, short_rate_8h_pct=-2.313, notional_usd=n,
        long_next_ts=now + 47 * 60.0, short_next_ts=now + 3.9 * 3600.0,
        long_interval_h=1.0, short_interval_h=4.0, horizon_h=24.0, now=now,
        long_spike=True, short_spike=False, spike_carry_factor=0.0)
    expect_income = 0.1346 / 8.0 * n * 1.0 - 0.02313 * 4.0 / 8.0 * n * 6.0
    expect(results, "尖峰多腿正收入仅计 1 次（+$4.21），空腿负费成本 6 次全额（−$17.35）",
           abs(sched_spike - expect_income) < 1e-9,
           f"sched_spike={sched_spike} expect={expect_income}")
    # 2) 尖峰腿为负向成本时不折算（多腿 +13.46% → 多头付出 24 次全额）
    sched_cost = scheduled_funding_income_usd(
        long_rate_8h_pct=13.46, short_rate_8h_pct=0.0, notional_usd=n,
        long_next_ts=now + 1800.0, short_next_ts=now + 1800.0,
        long_interval_h=1.0, short_interval_h=8.0, horizon_h=24.0, now=now,
        long_spike=True, short_spike=False, spike_carry_factor=0.0)
    expect(results, "尖峰腿为负向成本时保持全额不折算（−$100.95）",
           abs(sched_cost - (-0.1346 / 8.0 * n * 24.0)) < 1e-9, f"sched_cost={sched_cost}")
    # 3) 折算系数 1.0 时退回不折算；不带尖峰标记行为不变（仍计 24 次）
    sched_full = scheduled_funding_income_usd(
        long_rate_8h_pct=-13.46, short_rate_8h_pct=-2.313, notional_usd=n,
        long_next_ts=now + 47 * 60.0, short_next_ts=now + 3.9 * 3600.0,
        long_interval_h=1.0, short_interval_h=4.0, horizon_h=24.0, now=now,
        long_spike=True, short_spike=False, spike_carry_factor=1.0)
    sched_plain = scheduled_funding_income_usd(
        long_rate_8h_pct=-13.46, short_rate_8h_pct=-2.313, notional_usd=n,
        long_next_ts=now + 47 * 60.0, short_next_ts=now + 3.9 * 3600.0,
        long_interval_h=1.0, short_interval_h=4.0, horizon_h=24.0, now=now)
    expect_exact = (0.1346 / 8.0 * n * 24.0 - 0.02313 * 4.0 / 8.0 * n * 6.0)
    expect(results, "spike_carry_factor=1.0 与不带尖峰标记同值（不折算，线性外推不受影响）",
           abs(sched_full - sched_plain) < 1e-9 and abs(sched_plain - expect_exact) < 1e-9,
           f"sched_full={sched_full} sched_plain={sched_plain}")

    # 4) 策略层：同一候选带尖峰标记 → gain/adv 不再放大为 31.76%/+$60+，判定 HOLD；不带标记旧行为 ROTATE
    pol = _policy()
    pos = _pos(last_gap_8h_pct=0.5614, last_apr_pct=615.0,
               last_long_rate_8h_pct=-0.7719, last_short_rate_8h_pct=-0.2105)
    spiked = _id_cand(True)
    plain = _id_cand(False)
    st = StateStore(Path(tempfile.gettempdir()) / "unused_funding_rules_state.json")
    st.positions = []
    act_plain = pol.decide([pos], [plain], st, now)[0]
    act_spike = pol.decide([pos], [spiked], st, now)[0]
    hold_f = pol.position_funding_window_usd(pos, 24.0, now=now)
    exp_gain_spike = (sched_spike - hold_f) / n * 100.0
    gain_spike = pol.gain_pct(pos, spiked, now=now)
    gain_plain = pol.gain_pct(pos, plain, now=now)
    expect(results, "对照组：无尖峰标记 ID 型 11.15%/8h 费率差 → 24h 多赚 31.76% → ROTATE",
           abs(gain_plain - 31.757) < 0.01 and act_plain.type == "ROTATE"
           and act_plain.candidate is not None and act_plain.candidate.coin == "ID",
           f"gain_plain={gain_plain:.3f} act={act_plain.type} adv={act_plain.advantage_usd}")
    expect(results, "尖峰标记 ID：gain 改按窗口现金流差（%.3f%%），switch 窗口增量转负 → HOLD 不轮换" % exp_gain_spike,
           abs(gain_spike - exp_gain_spike) < 1e-9 and gain_spike < 0
           and act_spike.type == "HOLD" and act_spike.candidate is None
           and act_spike.advantage_usd is not None and act_spike.advantage_usd < 0
           and act_spike.switch_window_usd is not None and act_spike.switch_window_usd < 0,
           f"gain_spike={gain_spike:.3f} act={act_spike.type} adv={act_spike.advantage_usd} "
           f"sw={act_spike.switch_window_usd} reason={act_spike.reason}")
    # 5) 开关 ROTATE_SPIKE_CARRY_FACTOR=1.0 → 不折算，恢复与无标记一致
    pol_full = RotationPolicy(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0,
                              cost_mult=1.5, exit_min_apr=0.0, exit_confirm_cycles=1,
                              min_hold_min=0.0, max_positions=1, max_opens_per_day=12,
                              rotate_spike_carry_factor=1.0)
    sw_full = pol_full.switch_window_usd(pos, spiked, now=now)
    sw_plain = pol.switch_window_usd(pos, plain, now=now)
    expect(results, "开关 rotate_spike_carry_factor=1.0：尖峰候选窗口估值恢复与无标记一致",
           abs(sw_full - sw_plain) < 1e-9, f"sw_full={sw_full} sw_plain={sw_plain}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_helpers_and_reasons, scenario_decay_waits_for_first_settlement,
               scenario_decay_after_settlement, scenario_flip_exit,
               scenario_flip_never_rotates_when_blocked, scenario_flip_respects_exit_guard,
               scenario_legacy_decay_fallback, scenario_price_position_unchanged,
               scenario_state_compat, scenario_flip_ignores_post_settle_guard,
               scenario_flip_rotate_unexecutable_closes_old,
               scenario_basis_take_profit_bypasses_guard,
               scenario_spike_rotation_conservative):
        fn(results)
    print(f"\n{'=' * 88}\n资费规则自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
