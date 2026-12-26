"""仓位维护 / 极端风控 / 结算窗口 / 往返成本自检（全纸面，不联网）。"""
from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.maintenance import (HedgeCheck, HedgeMonitor, LEVEL_EMERGENCY, LEVEL_HALT, LEVEL_OK, LEVEL_WARN,
                              entry_funding_timing_guard, entry_settlement_guard,
                              settlement_guard_until)
from executor.atomic_order import CLOSED, CloseReport
from core.policy import RotationPolicy
from core.state import Position, StateStore
from executor.clients.base import RiskInfo
from signals.listener import SignalListener
from signals.models import Opportunity, PairQuote
from signals.sources.artemon import ArtemonSource
from test_engine import (BASE_T, Clock, build_engine, expect, is_flat, make_leg, make_opp,
                         make_quote, settings_override, total_calls)


def _open_a(eng, src, clock, *, coin: str = "A", price: float = 1.0):
    src.opps = [make_opp(coin, "binance", -1.0, "bybit", 0.0, price=price, price_gap=-0.1)]
    src.quotes = {coin: [make_quote(coin, [("binance", -1.0, price), ("bybit", 0.0, price)])]}
    out = eng.run_once()
    return out, eng.store.positions[0]


def scenario_guard_normal(results: list[bool]) -> None:
    print("\n维护 1：正常双仓巡检 OK（等币数、净敞口≈0、无异常）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        out = eng.run_guard_once()
        chk = out["results"][0]
        pos = store.positions[0]
        expect(results, "5s 巡检返回 checked=1、level=OK、data_ok",
               out["checked"] == 1 and chk.level == LEVEL_OK and chk.data_ok and not chk.issues,
               f"level={chk.level} issues={chk.issues}")
        expect(results, "净敞口≈0、两腿币数一致、强平价缺失时不误报",
               chk.delta_ratio_pct is not None and chk.delta_ratio_pct < 1e-6
               and abs(chk.actual_long_base + chk.actual_short_base) < 1e-9
               and abs(chk.actual_long_base - pos.qty_long_base) < 1e-9
               and chk.liq_dist_long_pct is None,
               chk.summary())
        expect(results, "正常巡检不产生成交/不开仓/不平仓，日志有心跳",
               len(store.positions) == 1 and not store.halted and len(store.trades) == 0
               and any("巡检 A" in l for l in logs))
        expect(results, "开仓已记录 qty_mult / 结算周期字段（供 5s 巡检换算币本位）",
               pos.qty_mult_long == 1.0 and pos.qty_mult_short == 1.0
               and pos.funding_interval_long_h == 8.0 and pos.funding_interval_short_h == 8.0
               and pos.last_monitor_ts == clock.now())
        gap = float(pos.entry_price_gap_pct or 0.0)
        expect_cost = ((settings.TAKER_FEE_BPS["binance"] + settings.TAKER_FEE_BPS["bybit"]) / 100.0
                       + 0.04)
        expect(results, "开仓成本只含两腿 taker+滑点，负基差不计入成本、单列情景",
               gap < 0 and abs(pos.entry_cost_pct - expect_cost) < 1e-6 and pos.cost_model == 2
               and any("开仓交易成本" in l and "基差不计入成本" in l and "基差情景" in l
                       for l in logs)
               and not any("含不利价差" in l for l in logs),
               f"gap={gap:.4f}% entry_cost_pct={pos.entry_cost_pct:.6f} expect={expect_cost:.6f}")


def scenario_single_leg_missing(results: list[bool]) -> None:
    print("\n维护 2：单腿消失（强平/ADL/手工）→ 立即双腿市价平仓 + 长冷却 + 风险暂停")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        clients["bybit"].positions[pos.short_symbol] = 0.0   # 模拟空腿被强平/ADL
        out = eng.run_guard_once()
        chk = out["results"][0]
        expect(results, "巡检识别单腿缺失 → EMERGENCY",
               chk.level == LEVEL_EMERGENCY and any("单腿缺失" in s for s in chk.issues),
               f"{chk.level} {chk.issues}")
        expect(results, "剩余多腿已市价平掉、仓位清零、记录为紧急风控并因外部篡改停机",
               len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1
               and store.trades[0]["reason"].startswith("紧急风控")
               and store.halted and "外部持仓篡改" in (store.halt_reason or ""),
               f"positions={len(store.positions)} halted={store.halted} reason={store.halt_reason}")
        pause_need = settings.EMERGENCY_PAUSE_MIN * 60.0
        cd_need = settings.EMERGENCY_COOLDOWN_MIN * 60.0
        expect(results, "紧急平仓后同币冷却更长 + 全局风险暂停",
               store.risk_pause_until >= clock.now() + pause_need - 1e-6
               and store.cooldowns.get("A", 0.0) >= clock.now() + cd_need - 1e-6
               and any("全局暂停开新仓" in l for l in logs),
               f"pause={store.risk_pause_until - clock.now():.0f}s cd={store.cooldowns.get('A', 0) - clock.now():.0f}s")
        st2 = StateStore(Path(tmp) / "state.json")
        expect(results, "风险暂停与成交持久化",
               abs(st2.risk_pause_until - store.risk_pause_until) < 1e-6
               and len(st2.positions) == 0 and len(st2.trades) == 1)


def scenario_basis_stop_and_gap_extreme(results: list[bool]) -> None:
    print("\n维护 3：价差极端反向扩张 → 止损认亏；价差极端有利扩张 → 落袋")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        # 空腿价格上冲、多腿下跌：价差反向扩到 ~+7.4%，浮亏约 -7%
        clients["binance"].set_price(0.95, symbol=pos.long_symbol)
        clients["bybit"].set_price(1.02, symbol=pos.short_symbol)
        out = eng.run_guard_once()
        chk = out["results"][0]
        expect(results, "价差逆向浮亏触发 EMERGENCY 止损",
               chk.level == LEVEL_EMERGENCY and chk.basis_pnl_pct is not None
               and chk.basis_pnl_pct <= -settings.HEDGE_BASIS_STOP_LOSS_PCT
               and any("价差逆向浮亏" in s for s in chk.issues),
               f"pv={chk.basis_pnl_pct} issues={chk.issues}")
        expect(results, "双腿市价平仓认亏、无残余、进入风险暂停",
               len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1
               and store.risk_pause_until > clock.now()
               and store.trades[0]["price_pnl_usd"] < 0,
               f"trade={store.trades[0] if store.trades else None}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        # 多腿大涨、空腿不动：价差变动约 -9%，但组合浮盈约 +10% → 极端价差落袋
        clients["binance"].set_price(1.10, symbol=pos.long_symbol)
        clients["bybit"].set_price(1.00, symbol=pos.short_symbol)
        out = eng.run_guard_once()
        chk = out["results"][0]
        expect(results, "价差极端变动（即使浮盈）→ EMERGENCY 平仓落袋",
               chk.level == LEVEL_EMERGENCY and any("价差极端变动" in s for s in chk.issues)
               and chk.basis_pnl_pct is not None and chk.basis_pnl_pct > 0
               and len(store.positions) == 0 and is_flat(clients)
               and store.trades[0]["price_pnl_usd"] > 0,
               f"gap_change={chk.gap_change_pct} pnl={chk.basis_pnl_pct} issues={chk.issues}")


def scenario_liquidation_distance(results: list[bool]) -> None:
    print("\n维护 4：单腿强平距离过近 → 紧急市价平仓")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        orig = clients["binance"].position_risk

        def risky(symbol: str):
            r = orig(symbol)
            if r is None:
                return None
            return RiskInfo(exchange=r.exchange, symbol=r.symbol, position_qty=r.position_qty,
                            leverage=r.leverage, mark_price=r.mark_price,
                            liq_price=(r.mark_price or 1.0) * 0.93, margin_usd=r.margin_usd,
                            maintenance_usd=r.maintenance_usd, equity_usd=r.equity_usd)

        clients["binance"].position_risk = risky
        out = eng.run_guard_once()
        chk = out["results"][0]
        expect(results, "强平距离 7% ≤ 8% → EMERGENCY",
               chk.level == LEVEL_EMERGENCY
               and chk.liq_dist_long_pct is not None and abs(chk.liq_dist_long_pct - 7.0) < 1e-6
               and any("强平距离" in s for s in chk.issues),
               f"{chk.level} dist={chk.liq_dist_long_pct} issues={chk.issues}")
        expect(results, "强平前主动双腿平仓、归零并暂停",
               len(store.positions) == 0 and is_flat(clients) and store.risk_pause_until > clock.now())


def scenario_ledger_and_data_fail(results: list[bool]) -> None:
    print("\n维护 5：两腿都消失→停机对账；数据拉取失败不盲目平仓，自动暂停并恢复")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        clients["binance"].positions[pos.long_symbol] = 0.0
        clients["bybit"].positions[pos.short_symbol] = 0.0
        calls0 = total_calls(clients)
        guard = eng.run_guard_once()
        chk = guard["results"][0]
        expect(results, "两腿实际均为 0 但账本 OPEN → HALT，不发单、不删仓",
               chk.level == LEVEL_HALT and store.halted
               and "两腿实际持仓均为 0" in store.halt_reason
               and len(store.positions) == 1 and total_calls(clients) == calls0
               and len(store.trades) == 0,
               f"level={chk.level} halted={store.halted} reason={store.halt_reason}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        calls0 = total_calls(clients)
        old_warn, old_pause = settings.MONITOR_STALE_WARN_CYCLES, settings.MONITOR_STALE_PAUSE_CYCLES
        settings.MONITOR_STALE_WARN_CYCLES, settings.MONITOR_STALE_PAUSE_CYCLES = 2, 3
        try:
            bad = clients["bybit"]
            orig_risk, orig_qty = bad.position_risk, bad.position_qty

            def boom(*_a, **_k):
                raise RuntimeError("api down")

            bad.position_risk = boom
            bad.position_qty = boom
            guard = eng.run_guard_once()
            chk = guard["results"][0]
            expect(results, "偶发数据失败 → WARN，不平仓",
                   chk.level == LEVEL_WARN and not chk.data_ok and not store.halted
                   and len(store.positions) == 1 and total_calls(clients) == calls0,
                   f"level={chk.level} issues={chk.issues}")
            skipped = eng.run_once()
            expect(results, "数据不完整时交易决策自动暂缓（NONE，不发单、不停机）",
                   skipped["halted"] is False and skipped["actions"][0].type == "NONE"
                   and "数据" in skipped["actions"][0].reason and total_calls(clients) == calls0
                   and not store.halted)
            eng.run_guard_once()
            guard = eng.run_guard_once()
            expect(results, "连续失败达阈值 → 自动暂停决策（不永久停机、不盲目平仓）",
                   guard["stale_paused"] is True and eng._data_stale_paused is True
                   and not store.halted and store.halt_reason == ""
                   and len(store.positions) == 1 and total_calls(clients) == calls0
                   and any("自动暂停交易决策" in l for l in logs),
                   f"stale_paused={guard['stale_paused']} halted={store.halted} "
                   f"calls={total_calls(clients) - calls0}")
            bad.position_risk, bad.position_qty = orig_risk, orig_qty
            guard2 = eng.run_guard_once()
            expect(results, "数据恢复 → 自动解除暂停（无需人工清停机）",
                   guard2["stale_paused"] is False and eng._data_stale_paused is False
                   and not store.halted and len(store.positions) == 1
                   and any("解除数据暂停" in l for l in logs),
                   f"stale_paused={guard2['stale_paused']} halted={store.halted}")
            clock.advance(60)
            resumed = eng.run_once()
            expect(results, "恢复后下一轮交易决策自动继续",
                   resumed["halted"] is False and resumed["actions"]
                   and resumed["actions"][0].type == "HOLD" and len(store.positions) == 1,
                   f"{resumed['actions'][0].type if resumed['actions'] else None}")
        finally:
            settings.MONITOR_STALE_WARN_CYCLES, settings.MONITOR_STALE_PAUSE_CYCLES = old_warn, old_pause


def scenario_stale_reset_only_remaining(results: list[bool]) -> None:
    print("\n维护 5b：巡检陈旧计数只按剩余持仓判定（平掉一仓不掩盖另一仓数据异常）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos1 = store.positions[0]
        p2 = Position(
            id="pos-2", coin="B", long_exchange="binance", long_symbol="BUSDT",
            short_exchange="bybit", short_symbol="BUSDT", qty=1.0, notional_usd=1.0,
            entry_ts=BASE_T, entry_price_long=1.0, entry_price_short=1.0,
            entry_gap_8h_pct=1.0, entry_apr_pct=100.0, qty_long=1.0, qty_short=1.0,
            qty_long_base=1.0, qty_short_base=1.0, qty_mult_long=1.0, qty_mult_short=1.0,
            next_funding_long_ts=BASE_T + 3600.0, next_funding_short_ts=BASE_T + 3600.0,
            funding_interval_long_h=1.0, funding_interval_short_h=1.0, status="OPEN",
        )
        store.positions.append(p2)
        old_warn, old_pause = settings.MONITOR_STALE_WARN_CYCLES, settings.MONITOR_STALE_PAUSE_CYCLES
        settings.MONITOR_STALE_WARN_CYCLES, settings.MONITOR_STALE_PAUSE_CYCLES = 1, 2
        try:
            checks = {
                pos1.id: HedgeCheck(position_id=pos1.id, coin=pos1.coin, ts=clock.now(),
                                    level=LEVEL_EMERGENCY, data_ok=False,
                                    issues=["测试：强制紧急平仓"]),
                p2.id: HedgeCheck(position_id=p2.id, coin=p2.coin, ts=clock.now(),
                                  level=LEVEL_WARN, data_ok=False, issues=["测试：数据缺失"]),
            }
            eng.monitor.check = lambda p, now: checks[p.id]

            def fake_emerg(pos, now, reason, chk=None):
                store.positions = [p for p in store.positions if p.id != pos.id]
                return CloseReport(CLOSED, pos.coin, pos.long_exchange, pos.short_exchange,
                                   pos.long_symbol, pos.short_symbol)

            eng._emergency_close = fake_emerg
            g1 = eng.run_guard_once()
            expect(results, "首轮：一仓紧急平仓 + 另一仓数据缺失 → 陈旧计数照常累加、不暂停",
                   g1["closed"] and len(store.positions) == 1 and store.positions[0].id == p2.id
                   and eng._guard_stale_cycles == 1 and not eng._data_stale_paused,
                   f"closed={len(g1['closed'])} stale={eng._guard_stale_cycles} "
                   f"paused={eng._data_stale_paused}")
            g2 = eng.run_guard_once()
            expect(results, "次轮：剩余持仓仍缺数据 → 达阈值自动暂停交易决策",
                   g2["stale_paused"] is True and eng._data_stale_paused is True
                   and len(store.positions) == 1 and store.positions[0].id == p2.id
                   and not store.halted,
                   f"stale={eng._guard_stale_cycles} paused={eng._data_stale_paused} "
                   f"positions={len(store.positions)} halted={store.halted}")
        finally:
            settings.MONITOR_STALE_WARN_CYCLES, settings.MONITOR_STALE_PAUSE_CYCLES = old_warn, old_pause


def scenario_settlement_guard(results: list[bool]) -> None:
    print("\n维护 6：资费结算窗口（结算前 60s / 结算后 180s 延后开仓和普通离场；紧急不受限）")
    pos = Position(id="p", coin="A", long_exchange="binance", long_symbol="AUSDT",
                   short_exchange="bybit", short_symbol="AUSDT", qty=1, notional_usd=1,
                   entry_ts=BASE_T, entry_price_long=1, entry_price_short=1,
                   entry_gap_8h_pct=1, entry_apr_pct=100,
                   next_funding_long_ts=BASE_T, next_funding_short_ts=BASE_T,
                   funding_interval_long_h=8, funding_interval_short_h=8)
    cases = [
        ("结算前 61s → 不延后", BASE_T - 61, False),
        ("结算前 30s → 延后到结算后 180s", BASE_T - 30, True),
        ("结算时刻 → 延后（到账可能晚 1 分钟）", BASE_T, True),
        ("结算后 120s → 延后", BASE_T + 120, True),
        ("结算后 180s → 窗口结束", BASE_T + 180, False),
        ("账本 next_ts 停在上一轮（+8h 前）→ 自动推进到本轮", BASE_T + 8 * 3600 + 60, True),
    ]
    for title, now, want in cases:
        deferred, why, until = settlement_guard_until(pos, now)
        ok = deferred == want
        if want:
            expect_until = (BASE_T + 8 * 3600 + 180) if now > BASE_T + 180 else (BASE_T + 180)
            ok = ok and abs(until - expect_until) < 1e-6
        expect(results, title, ok, f"deferred={deferred} until={(until - BASE_T) / 60:.1f}min {why}")

    # 账本里的截止时间已翻到下一次结算时，结算刚过仍要保护
    pos_future = Position(**{**pos.to_dict(), "next_funding_long_ts": BASE_T + 8 * 3600,
                             "next_funding_short_ts": BASE_T + 8 * 3600})
    deferred, why, until = settlement_guard_until(pos_future, BASE_T + 60)
    expect(results, "next_ts 已是下一轮时，仍能识别刚发生过的结算后窗口",
           deferred and abs(until - (BASE_T + 180)) < 1e-6, f"deferred={deferred} until={until} {why}")

    # 两腿结算时间不同：取更晚的安全时间
    pos_diff = Position(**{**pos.to_dict(), "next_funding_long_ts": BASE_T,
                           "next_funding_short_ts": BASE_T + 30})
    deferred, why, until = settlement_guard_until(pos_diff, BASE_T)
    expect(results, "两腿结算窗口重叠时取最晚的安全时间",
           deferred and abs(until - (BASE_T + 30 + 180)) < 1e-6, f"until={until - BASE_T} {why}")

    # 资费翻转为亏损：两腿已结算后可忽略结算后稳定窗，但结算前保护仍保留
    deferred, why, _ = settlement_guard_until(pos, BASE_T + 120, ignore_post=True)
    expect(results, "ignore_post=True：结算后 120s 稳定窗不再延迟（急离场）",
           not deferred, f"deferred={deferred} {why}")
    deferred, why, until = settlement_guard_until(pos, BASE_T - 30, ignore_post=True)
    expect(results, "ignore_post=True：结算前 30s 保护仍然生效",
           deferred and abs(until - (BASE_T + 180)) < 1e-6, f"deferred={deferred} {why}")

    # 候选开仓：使用同一结算窗口，临近结算 / 刚结算后都不开新仓
    cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
    cand.long.next_funding_ts = BASE_T
    cand.short.next_funding_ts = BASE_T
    for title, now, want in (("候选结算前 30s → 入场保护", BASE_T - 30, True),
                             ("候选结算后 120s → 入场保护", BASE_T + 120, True),
                             ("候选结算后 180s → 窗口结束", BASE_T + 180, False)):
        deferred, why, until = entry_settlement_guard(cand, now)
        expect(results, title, deferred == want, f"deferred={deferred} {why}")

    # 集成：候选临近结算 → 暂不开仓、不冷却；窗口结束后正常开仓
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        # 1h 周期：结算后下一轮在 1h 后，仍处于“最后 1 小时”入场窗口，便于单独验证本保护
        opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                       long_interval_h=1.0, short_interval_h=1.0,
                       long_next_ts=BASE_T + 30, short_next_ts=BASE_T + 30)
        src.opps = [opp]
        out = eng.run_once()
        expect(results, "候选临近结算：策略 OPEN 但被入场保护拦截，不下单、不冷却",
               out["actions"][0].type == "OPEN" and len(out["reports"]) == 0
               and len(store.positions) == 0 and total_calls(clients) == 0
               and "A" not in store.cooldowns and any("入场保护" in l for l in logs),
               f"actions={[a.type for a in out['actions']]} reports={len(out['reports'])} calls={total_calls(clients)}")
        clock.advance(210)                  # BASE_T + 210：结算后窗口结束
        out = eng.run_once()
        expect(results, "结算窗口结束后候选可正常开仓",
               len(store.positions) == 1 and store.positions[0].coin == "A"
               and any("已建仓 A" in l for l in logs),
               f"positions={len(store.positions)}")

    # 集成：开关可关闭入场结算保护
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                       long_interval_h=1.0, short_interval_h=1.0,
                       long_next_ts=BASE_T + 30, short_next_ts=BASE_T + 30)
        src.opps = [opp]
        old_guard = settings.ENTRY_SETTLE_GUARD
        settings.ENTRY_SETTLE_GUARD = False
        try:
            out = eng.run_once()
        finally:
            settings.ENTRY_SETTLE_GUARD = old_guard
        expect(results, "ENTRY_SETTLE_GUARD=false 时不在开仓阶段拦截",
               len(store.positions) == 1 and not any("入场保护" in l for l in logs),
               f"positions={len(store.positions)}")

    # 集成：普通 CLOSE 落在结算后窗口 → 延后，窗口结束后再平
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        pos.next_funding_long_ts = BASE_T
        pos.next_funding_short_ts = BASE_T
        pos.funding_interval_long_h = 8.0
        pos.funding_interval_short_h = 8.0
        src.opps = []
        src.quotes = {"A": [make_quote("A", [("binance", -2.0, 1.0), ("bybit", -2.0, 1.0)])]}
        clock.advance(60)
        eng.run_once()                       # 资费翻转为亏损：策略直接 CLOSE，但落在结算后窗口被延后
        clock.advance(60)                    # t = BASE_T + 120，仍处于结算后窗口
        calls0 = total_calls(clients)
        out = eng.run_once()
        expect(results, "结算后 120s 策略要 CLOSE 但被离场保护延后，不下单、仓位保留",
               out["actions"][0].type == "CLOSE" and len(out["reports"]) == 0
               and len(store.positions) == 1 and total_calls(clients) == calls0
               and any("离场保护" in l for l in logs),
               f"actions={[a.type for a in out['actions']]} reports={len(out['reports'])}")
        clock.advance(120)                   # t = BASE_T + 240，窗口结束
        out = eng.run_once()
        expect(results, "结算后 180s 窗口结束，再次评估正常平仓成功",
               out["actions"][0].type == "CLOSE" and len(store.positions) == 0
               and is_flat(clients) and len(store.trades) == 1
               and store.risk_pause_until == 0.0,
               f"positions={len(store.positions)} trades={len(store.trades)}")

    # 紧急风控不受结算窗口限制
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        pos.next_funding_long_ts = BASE_T
        pos.next_funding_short_ts = BASE_T
        clients["bybit"].positions[pos.short_symbol] = 0.0
        out = eng.run_guard_once()
        expect(results, "紧急风控在结算后窗口内仍立即平仓（不等待）",
               len(store.positions) == 0 and is_flat(clients)
               and any("紧急风控" in l for l in logs),
               f"closed={len(out['closed'])} positions={len(store.positions)}")


def scenario_risk_pause_and_cost(results: list[bool]) -> None:
    print("\n维护 7：风险暂停拦截新开仓/轮换；往返 4 笔 taker 成本模型")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        store.risk_pause_until = clock.now() + 600
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "风险暂停期：合格候选也不开仓",
               out["actions"][0].type == "NONE" and "风险暂停" in out["actions"][0].reason
               and len(store.positions) == 0 and is_flat(clients),
               f"{out['actions'][0].type} {out['actions'][0].reason}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        clock.advance(20 * 60)
        store.risk_pause_until = clock.now() + 600
        src.opps = [make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05)]
        src.quotes = {
            "A": [make_quote("A", [("binance", -2.0, 1.0), ("bybit", -2.0, 1.0)])],
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
        }
        out = eng.run_once()
        expect(results, "风险暂停期：旧仓资费翻转为亏损当轮立即只平仓、不轮换开新仓",
               out["actions"][0].type == "CLOSE" and "资费翻转为亏损" in out["actions"][0].reason
               and "风险暂停期间不开新仓" in out["actions"][0].reason
               and len(store.positions) == 0 and is_flat(clients) and store.daily.get("opens") == 1,
               f"{out['actions'][0].type} {out['actions'][0].reason} opens={store.daily.get('opens')}")

    pol = RotationPolicy(fee_bps={"binance": 5.0, "bybit": 5.5}, slippage_bps=2.0,
                         horizon_h=24.0, cost_mult=1.5)
    opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
    # 24h 收益 3.0% - [开仓(0.105+0.04) + 平仓(0.105+0.04)] = 2.71%；基差不计入成本
    expect(results, "净期望扣完整开+平 4 笔 taker 与往返滑点（不含基差）",
           abs(pol.entry_cost_pct(opp) - 0.145) < 1e-9
           and abs(pol.roundtrip_cost_pct(opp) - 0.29) < 1e-9
           and abs(pol.net_horizon_pct(opp) - 2.71) < 1e-9
           and abs(pol.switch_cost_pct(Position(
               id="x", coin="X", long_exchange="binance", long_symbol="XUSDT",
               short_exchange="bybit", short_symbol="XUSDT", qty=1, notional_usd=1,
               entry_ts=0, entry_price_long=1, entry_price_short=1,
               entry_gap_8h_pct=1, entry_apr_pct=100), opp) - 0.29) < 1e-9,
           f"net={pol.net_horizon_pct(opp):.4f}%")


def scenario_guide_realized_and_interval(results: list[bool]) -> None:
    print("\n维护 8：外部规则评估 —— 过滤默认关闭可开关；周期变化默认仅记录，可选强平")
    src = ArtemonSource()
    row = {
        "c": "TEST",
        "a": {"v": "binance", "sym": "TESTUSDT", "mark": 1.0, "fr": -0.01, "fr_h": 8.0,
              "next_ts": BASE_T + 3600, "vol": 50_000_000.0, "mult": 1.0},
        "b": {"v": "bybit", "sym": "TESTUSDT", "mark": 1.0, "fr": 0.002, "fr_h": 8.0,
              "next_ts": BASE_T + 3600, "vol": 50_000_000.0, "mult": 1.0},
        "in": -0.1, "k": "binance:TESTUSDT|bybit:TESTUSDT",
        "real": {"r24": 0.2, "r7": 1.4, "r30": 2.0}, "pb": 8.5,
    }
    parsed = src._row_to_opp(row, "funding")
    expect(results, "解析雷达 Real/pb：7d 实收 1.4% → 折年化 73%",
           parsed is not None and abs((parsed.realized_7d_pct or 0) - 1.4) < 1e-9
           and abs((parsed.realized_7d_apr_pct or 0) - 73.0) < 1e-6
           and parsed.payback_h == 8.5,
           f"r7={parsed.realized_7d_pct if parsed else None} "
           f"apr7={parsed.realized_7d_apr_pct if parsed else None}")

    listener = SignalListener(sources=[], min_apr=200, min_vol_usd=1e6, min_gap_8h=0.02,
                              min_realized_7d_apr_pct=10.0, avoid_fast_pay_leg=True)
    bad = make_opp("BAD", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)
    bad.realized_7d_pct = -0.2          # 折年化 -10.4%，历史实际为负 → 一次性飙升
    good = make_opp("GOOD", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)
    good.realized_7d_pct = 1.4         # 折年化 73%
    kept, dropped = listener.filter([bad, good])
    expect(results, "已实现 7d 折年化 < 10% 的候选被丢弃，有历史正收益的保留",
           [o.coin for o in kept] == ["GOOD"] and dropped.get("已实现资费不足") == 1,
           f"kept={[o.coin for o in kept]} dropped={dict(dropped)}")

    # 1h 付费腿 + 8h 收款腿：多腿费率 +0.2%/1h（付钱），空腿 +2%/8h（收钱）
    fast_pay = Opportunity(
        coin="FAST", long=make_leg("FAST", "binance", 1.6, 1.0, interval_h=1.0),
        short=make_leg("FAST", "bybit", 2.0, 1.0, interval_h=8.0),
        source="fake", key="k1", mode="funding", price_gap_pct=0.0, ts=BASE_T,
    )
    # 反向：空腿 8h 付钱，多腿 1h 收钱，不应拦截
    slow_pay = Opportunity(
        coin="SLOW", long=make_leg("SLOW", "binance", -1.6, 1.0, interval_h=1.0),
        short=make_leg("SLOW", "bybit", -1.0, 1.0, interval_h=8.0),
        source="fake", key="k2", mode="funding", price_gap_pct=0.0, ts=BASE_T,
    )
    kept2, dropped2 = listener.filter([fast_pay, slow_pay])
    expect(results, "打开开关时 1h 付费/8h 收款 → 丢弃；8h 付费/1h 收款 → 保留",
           fast_pay.fast_pay_leg is not None and slow_pay.fast_pay_leg is None
           and [o.coin for o in kept2] == ["SLOW"] and dropped2.get("付费腿结算过快") == 1,
           f"fast={fast_pay.fast_pay_leg} kept={[o.coin for o in kept2]} dropped={dict(dropped2)}")

    off_listener = SignalListener(sources=[], min_apr=200, min_vol_usd=1e6, min_gap_8h=0.02,
                                  min_realized_7d_apr_pct=0.0, avoid_fast_pay_leg=False)
    kept_off, dropped_off = off_listener.filter([bad, good, fast_pay, slow_pay])
    expect(results, "默认关闭时已实现资费/付费腿过滤不拦截任何候选",
           {o.coin for o in kept_off} == {"BAD", "GOOD", "FAST", "SLOW"}
           and sum(dropped_off.values()) == 0,
           f"kept={sorted(o.coin for o in kept_off)} dropped={dict(dropped_off)}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, exit_on_interval_change=False)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        expect(results, "开仓记录入场结算周期",
               pos.entry_funding_interval_long_h == 8.0
               and pos.entry_funding_interval_short_h == 8.0 and pos.interval_changed_ts == 0.0)
        src.quotes = {"A": [PairQuote(coin="A", legs={
            "binance": make_leg("A", "binance", -1.0, 1.0, interval_h=1.0),
            "bybit": make_leg("A", "bybit", 0.0, 1.0, interval_h=8.0),
        }, ts=clock.now())]}
        clock.advance(60)
        out = eng.run_once()
        expect(results, "默认关闭时周期 8h→1h 仅记录告警，不强制平仓（继续按实时 APR 规则持有）",
               out["actions"][0].type == "HOLD"
               and len(store.positions) == 1 and not is_flat(clients)
               and len(store.trades) == 0
               and pos.interval_changed_ts > 0
               and "binance 8h → 1h" in (pos.interval_change_note or "")
               and any("结算周期变化" in l and "仅记录" in l for l in logs),
               f"{out['actions'][0].type} note={pos.interval_change_note}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, exit_on_interval_change=True)
        _open_a(eng, src, clock)
        src.quotes = {"A": [PairQuote(coin="A", legs={
            "binance": make_leg("A", "binance", -1.0, 1.0, interval_h=1.0),
            "bybit": make_leg("A", "bybit", 0.0, 1.0, interval_h=8.0),
        }, ts=clock.now())]}
        clock.advance(60)
        out = eng.run_once()
        expect(results, "打开 EXIT_ON_INTERVAL_CHANGE 后周期 8h→1h 立即 CLOSE 退出并平仓",
               out["actions"][0].type == "CLOSE"
               and "结算周期变化" in out["actions"][0].reason
               and len(store.positions) == 0 and is_flat(clients)
               and len(store.trades) == 1
               and "结算周期变化" in store.trades[0]["reason"]
               and any("将按规则退出重估" in l for l in logs),
               f"{out['actions'][0].type} {out['actions'][0].reason}")


def scenario_entry_spread_guard(results: list[bool]) -> None:
    print("\n维护 9：开仓前单腿盘口价差检查（薄盘口拒绝，可关闭）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        def _thin_book(symbol):   # 约 4% 盘口价差；同时写入合法盘口时间戳元数据以通过数据质量门槛
            now_w = time.time()
            clients["binance"]._record_quote_meta(symbol, now_w, now_w, "test")
            return (0.98, 1.02)
        clients["binance"].best_bid_ask = _thin_book
        out = eng.run_once()
        expect(results, "单腿盘口价差超过上限 → 开仓前检查拒绝，不下单、该组合进入短冷却（不冻结币种）",
               len(store.positions) == 0 and total_calls(clients) == 0
               and store.candidate_in_cooldown("A", "binance", "bybit", clock.now())
               and not store.in_cooldown("A", clock.now())
               and any("盘口价差" in l for l in logs),
               f"positions={len(store.positions)} calls={total_calls(clients)} cd={store.cooldowns}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        orig_book = clients["binance"].best_bid_ask
        def _thin_book2(symbol):
            now_w = time.time()
            clients["binance"]._record_quote_meta(symbol, now_w, now_w, "test")
            return (0.98, 1.02)
        clients["binance"].best_bid_ask = _thin_book2
        why_on = eng._preflight(cand, settings.per_leg_notional_usd())
        clients["binance"].best_bid_ask = orig_book
        old = settings.MAX_LEG_SPREAD_PCT
        settings.MAX_LEG_SPREAD_PCT = 0.0
        try:
            why_off = eng._preflight(cand, settings.per_leg_notional_usd())
        finally:
            settings.MAX_LEG_SPREAD_PCT = old
        expect(results, "MAX_LEG_SPREAD_PCT>0 拒绝，设为 0 时跳过单腿盘口价差检查（正常盘口仍通过复验）",
               "盘口价差" in why_on and why_off == "",
               f"on={why_on!r} off={why_off!r}")


def scenario_basis_expansion_warn_blocks_new(results: list[bool]) -> None:
    print("\n维护 10：基差不利扩大速度超限 → WARN 禁新开/轮换；窗口回落后自动恢复")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        pos = store.positions[0]
        out0 = eng.run_guard_once()
        chk0 = out0["results"][0]
        expect(results, "首次巡检建立基差窗口基线：不因样本不足误触发速度告警",
               chk0.level == LEVEL_OK and not chk0.basis_risk_warn
               and chk0.basis_expansion_pct_min is None and pos.basis_warn_until == 0.0,
               f"level={chk0.level} speed={chk0.basis_expansion_pct_min} issues={chk0.issues}")
        clock.advance(60)
        # 浮亏约 -1.5%（未到 -2.5% 告警线），但 60s 内不利扩大约 1.5%/min > 0.5%/min
        clients["binance"].set_price(0.995, symbol=pos.long_symbol)
        clients["bybit"].set_price(1.01, symbol=pos.short_symbol)
        out = eng.run_guard_once()
        chk = out["results"][0]
        expect(results, "60s 内基差不利扩大 ~1.5%/min > 0.5%/min → WARN 且标记禁止新开/轮换",
               chk.level == LEVEL_WARN and chk.basis_risk_warn
               and chk.basis_expansion_pct_min is not None
               and chk.basis_expansion_pct_min > settings.HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN
               and any("基差不利扩大速度" in s for s in chk.issues)
               and "基差不利扩大速度" in chk.summary()
               and pos.basis_warn_until > clock.now(),
               f"level={chk.level} speed={chk.basis_expansion_pct_min} "
               f"pnl={chk.basis_pnl_pct} until={pos.basis_warn_until - clock.now():.0f}s issues={chk.issues}")

        # 告警期间：仓位不轮换，空余名额也不开新仓
        eng.policy.max_positions = 2
        src.opps = [make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05)]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 0.995), ("bybit", 0.0, 1.01)])],
            "B": [make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])],
        }
        calls0 = total_calls(clients)
        out = eng.run_once()
        types = [a.type for a in out["actions"]]
        expect(results, "基差告警期间：现有仓 HOLD（禁止轮换）+ 空余名额 NONE（禁止新开），不下单",
               "HOLD" in types and "NONE" in types
               and any(a.type == "HOLD" and "基差风险告警" in a.reason for a in out["actions"])
               and any(a.type == "NONE" and "基差风险告警" in a.reason for a in out["actions"])
               and total_calls(clients) == calls0 and len(store.positions) == 1
               and store.positions[0].coin == "A" and not store.halted,
               f"actions={[(a.type, a.reason[:28]) for a in out['actions']]} "
               f"calls={total_calls(clients) - calls0} positions={[p.coin for p in store.positions]}")

        # 8 分钟后（超过 300s 窗口）价格保持当前水平不再扩大：速度样本过期，告警自动解除
        clock.advance(480)
        out = eng.run_guard_once()
        chk2 = out["results"][0]
        expect(results, "窗口过期且浮亏未达 -2.5%：速度告警清除，basis_warn_until 归零，巡检恢复 OK",
               chk2.level == LEVEL_OK and not chk2.basis_risk_warn
               and chk2.basis_expansion_pct_min is None
               and store.positions[0].basis_warn_until == 0.0,
               f"level={chk2.level} speed={chk2.basis_expansion_pct_min} "
               f"until={store.positions[0].basis_warn_until} issues={chk2.issues}")

        # 基线重新建立后若再次快速扩大，应能再次触发（验证历史未被错误清空为单点）
        clock.advance(60)
        clients["binance"].set_price(0.985, symbol=pos.long_symbol)
        clients["bybit"].set_price(1.02, symbol=pos.short_symbol)
        out = eng.run_guard_once()
        chk3 = out["results"][0]
        expect(results, "恢复后再次快速不利扩大 → 重新 WARN 并续期禁新开标记",
               chk3.level == LEVEL_WARN and chk3.basis_risk_warn
               and chk3.basis_expansion_pct_min is not None
               and chk3.basis_expansion_pct_min > settings.HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN
               and store.positions[0].basis_warn_until > clock.now(),
               f"level={chk3.level} speed={chk3.basis_expansion_pct_min} pnl={chk3.basis_pnl_pct} "
               f"issues={chk3.issues}")


def scenario_funding_final_hour_guard(results: list[bool]) -> None:
    print("\n维护 11：资费套利入场时点——1h 随时可开，4h/8h 只在结算前最后 1 小时开仓/轮换")
    nxt = BASE_T + 7 * 3600.0
    cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                    long_next_ts=nxt, short_next_ts=nxt)
    deferred, why, until = entry_funding_timing_guard(cand, BASE_T)
    expect(results, "8h 周期、距结算 7h：拦截，可再评估时间=结算前 1h",
           deferred and abs(until - (nxt - 3600.0)) < 1e-6
           and "8h 周期" in why and "最后入场窗口 60 分钟" in why,
           f"deferred={deferred} until={until - BASE_T:.0f}s {why}")
    deferred, why, until = entry_funding_timing_guard(cand, nxt - 3600.0 + 1e-6)
    expect(results, "8h 周期、距结算 3599.999999s：进入最后 1h 窗口放行",
           not deferred, f"deferred={deferred} {why}")
    deferred, why, until = entry_funding_timing_guard(cand, nxt - 3600.0 - 1.0)
    expect(results, "8h 周期、距结算 3601s：仍拦截（窗口边界精确到秒）",
           deferred and abs(until - (nxt - 3600.0)) < 1e-6, f"deferred={deferred} {why}")
    deferred, why, until = entry_funding_timing_guard(cand, nxt - 1800.0)
    expect(results, "8h 周期、距结算 30min：放行", not deferred, f"deferred={deferred} {why}")

    # 账本 next_ts 停在过去时按周期滚动到下一次结算
    stale = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                     long_next_ts=BASE_T - 3600.0, short_next_ts=BASE_T - 3600.0)
    deferred, why, until = entry_funding_timing_guard(stale, BASE_T)
    expect(results, "next_ts 已过期（1h 前）滚动到下一轮 7h 后：拦截，until=下一轮前 1h",
           deferred and abs(until - (BASE_T + 6 * 3600.0)) < 1e-6,
           f"deferred={deferred} until={until - BASE_T:.0f}s {why}")

    # 4h 周期：同样只在最后 1h 放行
    nxt4 = BASE_T + 2 * 3600.0
    cand4 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                     long_interval_h=4.0, short_interval_h=4.0,
                     long_next_ts=nxt4, short_next_ts=nxt4)
    d4_out, w4_out, u4_out = entry_funding_timing_guard(cand4, BASE_T)
    d4_in, w4_in, _ = entry_funding_timing_guard(cand4, nxt4 - 3000.0)
    expect(results, "4h 周期：距结算 2h 拦截、距结算 50min 放行",
           d4_out and abs(u4_out - (nxt4 - 3600.0)) < 1e-6 and "4h 周期" in w4_out
           and not d4_in, f"out={d4_out}/{w4_out} in={d4_in}/{w4_in}")

    # 两腿周期不同：≤1h 短周期腿为收款腿时可提前入场；为付费腿时仍按 >1h 腿窗口拦截
    mix = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                   long_interval_h=1.0, long_next_ts=BASE_T + 3000.0,
                   short_interval_h=8.0, short_next_ts=nxt)
    d_mix, why_mix, until_mix = entry_funding_timing_guard(mix, BASE_T)
    expect(results, "混合周期（1h 多腿负费率收款 + 8h 空腿距结算 7h）：1h 腿收款 → 放行提前进场",
           not d_mix and why_mix == "" and until_mix == 0.0,
           f"deferred={d_mix} until={until_mix - BASE_T:.0f}s {why_mix}")
    mix4 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                    long_interval_h=1.0, long_next_ts=BASE_T + 3000.0,
                    short_interval_h=4.0, short_next_ts=BASE_T + 2 * 3600.0)
    d_mix4, why_mix4, _ = entry_funding_timing_guard(mix4, BASE_T)
    expect(results, "混合周期（1h 多腿收款 + 4h 空腿距结算 2h）：同样放行",
           not d_mix4 and why_mix4 == "", f"deferred={d_mix4} {why_mix4}")
    mix_short = make_opp("A", "binance", 0.0, "bybit", 1.0, price=1.0, price_gap=-0.1,
                         long_interval_h=8.0, long_next_ts=nxt,
                         short_interval_h=1.0, short_next_ts=BASE_T + 3000.0)
    d_ms, why_ms, _ = entry_funding_timing_guard(mix_short, BASE_T)
    expect(results, "混合周期（8h 多腿距结算 7h + 1h 空腿正费率收款）：1h 空腿收款 → 放行",
           not d_ms and why_ms == "", f"deferred={d_ms} {why_ms}")
    mix_pay = make_opp("A", "binance", 1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                       long_interval_h=1.0, long_next_ts=BASE_T + 3000.0,
                       short_interval_h=8.0, short_next_ts=nxt)
    d_mp, why_mp, until_mp = entry_funding_timing_guard(mix_pay, BASE_T)
    expect(results, "混合周期（1h 多腿正费率付费 + 8h 空腿距结算 7h）：短周期腿非收款 → 仍拦截",
           d_mp and "空腿 bybit" in why_mp and abs(until_mp - (nxt - 3600.0)) < 1e-6,
           f"deferred={d_mp} until={until_mp - BASE_T:.0f}s {why_mp}")
    mix_pay_s = make_opp("A", "binance", 0.0, "bybit", -1.0, price=1.0, price_gap=-0.1,
                         long_interval_h=8.0, long_next_ts=nxt,
                         short_interval_h=1.0, short_next_ts=BASE_T + 3000.0)
    d_mps, why_mps, _ = entry_funding_timing_guard(mix_pay_s, BASE_T)
    expect(results, "混合周期（8h 多腿距结算 7h + 1h 空腿负费率付费）：短周期腿非收款 → 仍拦截",
           d_mps and "多腿 binance" in why_mps, f"deferred={d_mps} {why_mps}")
    mix_zero = make_opp("A", "binance", 0.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                        long_interval_h=1.0, long_next_ts=BASE_T + 3000.0,
                        short_interval_h=8.0, short_next_ts=nxt)
    d_mz, why_mz, _ = entry_funding_timing_guard(mix_zero, BASE_T)
    expect(results, "混合周期（1h 腿费率 0 非收款）：仍拦截",
           d_mz and "空腿 bybit" in why_mz, f"deferred={d_mz} {why_mz}")
    both_slow = make_opp("A", "binance", -1.0, "bybit", 1.0, price=1.0, price_gap=-0.1,
                         long_interval_h=4.0, long_next_ts=BASE_T + 2 * 3600.0,
                         short_interval_h=8.0, short_next_ts=nxt)
    d_bs, why_bs, _ = entry_funding_timing_guard(both_slow, BASE_T)
    expect(results, "两腿均 >1h：即使都是收款腿，仍按各自最后窗口拦截",
           d_bs and "多腿 binance" in why_bs and "空腿 bybit" in why_bs, f"{d_bs} {why_bs}")
    only1h = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                      long_interval_h=1.0, long_next_ts=BASE_T + 3000.0,
                      short_interval_h=1.0, short_next_ts=BASE_T + 3000.0)
    d_1h, why_1h, _ = entry_funding_timing_guard(only1h, BASE_T)
    malformed1h = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                           long_interval_h=1.0, long_next_ts=BASE_T + 3 * 3600.0,
                           short_interval_h=1.0, short_next_ts=BASE_T + 3 * 3600.0)
    d_1h_far, why_1h_far, _ = entry_funding_timing_guard(malformed1h, BASE_T)
    expect(results, "两腿均为 1h 周期：随时放行（即使 next_ts 异常偏远也不限制）",
           not d_1h and not d_1h_far and why_1h == "" and why_1h_far == "",
           f"normal={d_1h} far={d_1h_far} {why_1h_far}")

    # 价差模式 / 缺 next_ts / 窗口=0 均放行
    price = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.1,
                     long_next_ts=nxt, short_next_ts=nxt)
    price.mode = "price"
    no_ts = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
    with settings_override(FUNDING_ENTRY_FINAL_WINDOW_S=0.0):
        d_off, _, _ = entry_funding_timing_guard(cand, BASE_T)
    d_price, why_price, _ = entry_funding_timing_guard(price, BASE_T)
    d_nots, why_nots, _ = entry_funding_timing_guard(no_ts, BASE_T)
    expect(results, "price 模式 / 缺 next_ts / 窗口配置=0：均不拦截",
           not d_price and not d_nots and not d_off and why_price == "" and why_nots == "",
           f"price={d_price} no_ts={d_nots} off={d_off}")

    # 集成：8h 候选窗口外被拦截、不冷却不下单；到窗口内自动开仓
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                       long_next_ts=nxt, short_next_ts=nxt)
        src.opps = [opp]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0, 1.0, 8.0, nxt),
                                             ("bybit", 0.0, 1.0, 1.0, 8.0, nxt)])]}
        out = eng.run_once()
        expect(results, "8h 候选距结算 7h：OPEN 被入场时点保护拦截，不下单、不冷却",
               out["actions"][0].type == "OPEN" and len(out["reports"]) == 0
               and len(store.positions) == 0 and total_calls(clients) == 0
               and "A" not in store.cooldowns
               and any("入场保护" in l and "最后入场窗口" in l for l in logs),
               f"actions={[a.type for a in out['actions']]} calls={total_calls(clients)} "
               f"logs={[l for l in logs if '入场' in l]}")
        clock.t = nxt - 600.0                # 结算前 10 分钟：已入最后 1h 窗口且避开 60s 波动保护
        out = eng.run_once()
        expect(results, "进入最后 1h 窗口后：同一候选正常开仓",
               len(store.positions) == 1 and store.positions[0].coin == "A"
               and any("已建仓 A" in l for l in logs),
               f"positions={[p.coin for p in store.positions]}")

    # 集成：1h 候选在窗口外时长（距结算 50min）直接开仓
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        nxt1 = BASE_T + 3000.0
        opp1 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                        long_interval_h=1.0, short_interval_h=1.0,
                        long_next_ts=nxt1, short_next_ts=nxt1)
        src.opps = [opp1]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0, 1.0, 1.0, nxt1),
                                             ("bybit", 0.0, 1.0, 1.0, 1.0, nxt1)])]}
        out = eng.run_once()
        expect(results, "1h 结算候选：不受最后 1h 窗口限制，立即开仓",
               len(store.positions) == 1 and store.positions[0].coin == "A",
               f"positions={[p.coin for p in store.positions]} logs={[l for l in logs if '入场' in l]}")

    # 集成：混合周期（1h 收款多腿 + 8h 空腿距结算 7h）允许提前开仓；1h 付费腿仍拦截
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        nxt1 = BASE_T + 3000.0
        mix_opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1,
                           long_interval_h=1.0, long_next_ts=nxt1,
                           short_interval_h=8.0, short_next_ts=nxt)
        src.opps = [mix_opp]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0, 1.0, 1.0, nxt1),
                                             ("bybit", 0.0, 1.0, 1.0, 8.0, nxt)])]}
        out = eng.run_once()
        expect(results, "混合周期 1h 收款腿：8h 空腿距结算 7h 也允许立即开仓",
               len(store.positions) == 1 and store.positions[0].coin == "A",
               f"positions={[p.coin for p in store.positions]} logs={[l for l in logs if '入场' in l]}")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        nxt1 = BASE_T + 3000.0
        pay_opp = make_opp("A", "binance", 0.5, "bybit", 1.5, price=1.0, price_gap=-0.1,
                           long_interval_h=1.0, long_next_ts=nxt1,
                           short_interval_h=8.0, short_next_ts=nxt)
        src.opps = [pay_opp]
        src.quotes = {"A": [make_quote("A", [("binance", 0.5, 1.0, 1.0, 1.0, nxt1),
                                             ("bybit", 1.5, 1.0, 1.0, 8.0, nxt)])]}
        out = eng.run_once()
        expect(results, "混合周期 1h 付费腿：8h 空腿未入窗 → 仍被保护拦截，不下单",
               len(store.positions) == 0 and total_calls(clients) == 0
               and any("入场保护" in l and "最后入场窗口" in l for l in logs),
               f"positions={[p.coin for p in store.positions]} calls={total_calls(clients)} "
               f"logs={[l for l in logs if '入场' in l]}")

    # 集成：轮换候选在窗口外 → 暂缓轮换、保留原仓、不平旧仓；到窗口内再轮换
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _open_a(eng, src, clock)
        clock.advance(16 * 60)      # 过最短持有期，原仓保持正 carry（非翻转）
        nb = BASE_T + 7 * 3600.0
        b = make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05,
                     long_next_ts=nb, short_next_ts=nb)
        src.opps = [b]
        src.quotes = {
            "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
            "B": [make_quote("B", [("gate", -2.0, 2.0, 1.0, 8.0, nb),
                                   ("bybit", 1.0, 2.0, 1.0, 8.0, nb)])],
        }
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "轮换候选 8h 距结算超过 1h：暂缓轮换、原仓 A 保留、不平仓不下单",
               act.type == "ROTATE" and len(out["reports"]) == 0
               and len(store.positions) == 1 and store.positions[0].coin == "A"
               and len(store.trades) == 0 and total_calls(clients) == calls0
               and "B" not in store.cooldowns
               and any("入场保护" in l and "暂缓轮换" in l for l in logs),
               f"{act.type} reports={len(out['reports'])} positions={[p.coin for p in store.positions]} "
               f"logs={[l for l in logs if '入场' in l or '轮换' in l]}")
        clock.t = nb - 600.0
        out = eng.run_once()
        expect(results, "轮换候选进入最后 1h 窗口：正常平 A 开 B",
               len(store.positions) == 1 and store.positions[0].coin == "B"
               and len(store.trades) == 1 and store.trades[0]["coin"] == "A",
               f"positions={[p.coin for p in store.positions]} trades={len(store.trades)} "
               f"logs={[l for l in logs if '入场' in l or '轮换' in l or '已建仓' in l]}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_guard_normal, scenario_single_leg_missing,
               scenario_basis_stop_and_gap_extreme, scenario_liquidation_distance,
               scenario_ledger_and_data_fail, scenario_stale_reset_only_remaining,
               scenario_settlement_guard,
               scenario_risk_pause_and_cost, scenario_guide_realized_and_interval,
               scenario_entry_spread_guard, scenario_basis_expansion_warn_blocks_new,
               scenario_funding_final_hour_guard):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
