"""强平预防（分级减仓 + 直连白名单划转补保证金 + 恢复）自检。

全部使用纸面 PaperClient / 内存状态 / 假时钟；不联网、不下真单。
场景：
  1. close_partial 执行器：贴盘口 IOC 限价、失败转市价、跨乘数等币数对齐、成交不齐检测
  2. 主链路：30% 消耗触发 → 双腿减仓 30% → 盈利腿直连划转到亏损腿 → 稳定观察 → 恢复原名义
  3. 连续触发 3 次减仓后仍恶化 → 紧急全平
  4. 减仓未成交（限价+市价都失败）→ 保留原仓、重试节流、恢复后重试成功
  5. 划转失败/跳过：提现被拒原路回滚；低于最低提现额 → SKIPPED；均不自动恢复，风控继续
  6. 提现提交异常结果不明 → 不重复提现、不自动恢复；第 2 次减仓不再创建新提现
  7. 恢复门控：风险未稳定不恢复；恢复未成交保留减仓状态并节流重试，成功后更新加权入场价
  8. FundingRouter 直连状态机：提现前落盘 in-flight、pending 查询异常不重复提现、崩溃恢复、SKIPPED
"""
from __future__ import annotations

import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.funding import (FundingRouter, TRANSFER_COMPLETED, TRANSFER_FUTURES_TO_SPOT,
                          TRANSFER_SKIPPED, TRANSFER_WITHDRAW_PENDING)
from core.state import StateStore
from executor.atomic_order import PARTIAL_CLOSED, PARTIAL_NAKED
from executor.clients.base import (OrderResult, RiskInfo, TRANSFER_FAILED, TRANSFER_PENDING,
                                   TRANSFER_SUCCESS, TransferResult)
from executor.clients.paper import PaperClient
from test_engine import (Clock, build_engine, expect, is_flat, make_opp, make_quote,
                         total_calls)


@contextmanager
def patched(**kwargs):
    old = {k: getattr(settings, k) for k in kwargs}
    for k, v in kwargs.items():
        setattr(settings, k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            setattr(settings, k, v)


def install_liq(clients, symbol="AUSDT", long_liq=0.80, short_liq=1.20):
    """给纸面客户端挂固定强平价（多腿 0.80 / 空腿 1.20，入场 1.0 时初始距离 20%/20%）。"""
    for ex, liq in (("binance", long_liq), ("bybit", short_liq)):
        client = clients[ex]
        orig = client.position_risk

        def risk(sym, _orig=orig, _liq=liq, _sym=symbol):
            r = _orig(sym)
            if r is None:
                return None
            return RiskInfo(exchange=r.exchange, symbol=r.symbol, position_qty=r.position_qty,
                            leverage=r.leverage, mark_price=r.mark_price,
                            liq_price=_liq if sym == _sym else None,
                            margin_usd=r.margin_usd, maintenance_usd=r.maintenance_usd,
                            equity_usd=r.equity_usd)

        client.position_risk = risk


def open_a(eng, src, clock, coin="A", price=1.0):
    src.opps = [make_opp(coin, "binance", -1.0, "bybit", 0.0, price=price, price_gap=-0.1)]
    src.quotes = {coin: [make_quote(coin, [("binance", -1.0, price), ("bybit", 0.0, price)])]}
    out = eng.run_once()
    return out, eng.store.positions[0]


def set_marks(clients, pos, px):
    clients[pos.long_exchange.lower()].set_price(px, symbol=pos.long_symbol)
    clients[pos.short_exchange.lower()].set_price(px, symbol=pos.short_symbol)


def expect_eq(results, title, a, b, tol=1e-6, detail=""):
    ok = abs(float(a) - float(b)) <= tol
    extra = f"a={a:.6g} b={b:.6g}" + (f" {detail}" if detail else "")
    expect(results, title, ok, extra)


# ====================================================================== 场景 1
def scenario_partial_close_executor(results: list[bool]) -> None:
    print("\n分级 1：close_partial 双腿同步 reduce-only（贴盘口 IOC 限价 / 失败转市价 / 跨乘数 / 不齐检测）")

    # 1a 限价 IOC 直接成交
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.2)
        _, pos = open_a(eng, src, clock)
        rep = eng.executor.close_partial(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
            close_fraction=0.3, qty_mult_long=1.0, qty_mult_short=1.0,
            fallback_price_long=1.0, fallback_price_short=1.0)
        cl = clients["binance"].position_qty(pos.long_symbol)
        cs = clients["bybit"].position_qty(pos.short_symbol)
        expect(results, "贴盘口限价 IOC 两腿都成交 → PARTIAL_CLOSED，已平约 75 币/腿",
               rep.state == PARTIAL_CLOSED
               and abs(rep.target_base - 75.0) < 1e-6
               and abs(rep.closed_base_long - 75.0) < 1e-6
               and abs(rep.closed_base_short - 75.0) < 1e-6
               and abs(cl - 175.0) < 1e-6 and abs(cs + 175.0) < 1e-6,
               rep.summary())
        expect(results, "限价单全部 reduce_only 且无需市价兜底；均价≈盘口",
               len(rep.limit_results) == 2 and all(r.filled and r.reduce_only for r in rep.limit_results)
               and not rep.fallback_results and not rep.retries
               and abs(rep.avg_price_long - 1.0) < 0.002 and abs(rep.avg_price_short - 1.0) < 0.002,
               f"limit={len(rep.limit_results)} fallback={len(rep.fallback_results)}")

    # 1b 限价失败 → 市价兜底
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.2)
        _, pos = open_a(eng, src, clock)
        clients["binance"].fail_limit = True
        clients["bybit"].fail_limit = True
        rep = eng.executor.close_partial(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
            close_fraction=0.3, qty_mult_long=1.0, qty_mult_short=1.0,
            fallback_price_long=1.0, fallback_price_short=1.0)
        cl = clients["binance"].position_qty(pos.long_symbol)
        cs = clients["bybit"].position_qty(pos.short_symbol)
        expect(results, "限价挂不进 → 剩余立刻转市价 reduce-only 补齐，仍等币数",
               rep.state == PARTIAL_CLOSED
               and len(rep.limit_results) == 2 and all(not r.filled for r in rep.limit_results)
               and len(rep.fallback_results) == 2
               and all(r.filled and r.reduce_only for r in rep.fallback_results)
               and abs(rep.closed_base_long - 75.0) < 1e-6
               and abs(rep.closed_base_short - 75.0) < 1e-6
               and abs(cl - 175.0) < 1e-6 and abs(cs + 175.0) < 1e-6,
               rep.summary())

    # 1c 跨乘数币数对齐（多腿 10 币/张，空腿 1 币/张）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.2)
        _, pos = open_a(eng, src, clock)
        clients["binance"].positions[pos.long_symbol] = 25.0     # 25 张 × 10 = 250 币
        clients["bybit"].positions[pos.short_symbol] = -250.0    # 250 张 × 1 = 250 币
        rep = eng.executor.close_partial(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
            close_fraction=0.3, qty_mult_long=10.0, qty_mult_short=1.0,
            fallback_price_long=1.0, fallback_price_short=1.0)
        cl = clients["binance"].position_qty(pos.long_symbol) * 10.0
        cs = clients["bybit"].position_qty(pos.short_symbol)
        expect(results, "不同合约乘数按基础币本位对齐平仓（多平 75 币 / 空平 75 币）",
               rep.state == PARTIAL_CLOSED
               and abs(rep.closed_base_long - 75.0) < 1e-6
               and abs(rep.closed_base_short - 75.0) < 1e-6
               and abs(cl - 175.0) < 1e-6 and abs(cs + 175.0) < 1e-6,
               rep.summary())

    # 1d 一腿成交、另一腿市价持续失败 → PARTIAL_NAKED 检测
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.05)
        _, pos = open_a(eng, src, clock)
        clients["bybit"].fail_limit = True
        clients["bybit"].place_ioc_market = lambda symbol, side, qty, reduce_only=False: OrderResult(
            ok=False, exchange="bybit", symbol=symbol, side=side, qty=qty,
            error="SIM_MARKET_FAIL", reduce_only=reduce_only)
        rep = eng.executor.close_partial(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
            close_fraction=0.3, qty_mult_long=1.0, qty_mult_short=1.0,
            fallback_price_long=1.0, fallback_price_short=1.0)
        expect(results, "两腿减仓成交不齐 → 明确返回 PARTIAL_NAKED（残余不等币数）",
               rep.state == PARTIAL_NAKED
               and abs(rep.closed_base_long - 75.0) < 1e-6
               and abs(rep.closed_base_short) < 1e-6
               and abs(rep.remaining_base_long - 175.0) < 1e-6
               and abs(rep.remaining_base_short - 250.0) < 1e-6
               and "不齐" in rep.detail,
               rep.summary())


# ====================================================================== 场景 2
def scenario_trigger_transfer_restore(results: list[bool]) -> None:
    print("\n分级 2：缓冲消耗 30% 触发 → 减仓 30% → 盈利腿直连划转 → 稳定观察 → 5x 恢复")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.5)
        _, pos = open_a(eng, src, clock)
        install_liq(clients)
        old_entry_l, old_entry_s = pos.entry_price_long, pos.entry_price_short
        old_notional = pos.orig_notional_usd
        old_fee = pos.entry_fee_usd
        old_funding = pos.funding_est_usd

        g0 = eng.run_guard_once()
        chk0 = g0["results"][0]
        expect(results, "入场基线：强平距离 多 20% / 空 20%，消耗 0，不触发减仓",
               not g0["delevered"] and not store.trades and not store.transfers
               and abs(chk0.liq_dist_long_pct - 20.0) < 1e-6
               and abs(chk0.liq_dist_short_pct - 20.0) < 1e-6
               and abs(pos.init_liq_dist_long_pct - 20.0) < 1e-6
               and abs(pos.init_liq_dist_short_pct - 20.0) < 1e-6,
               f"init={pos.init_liq_dist_long_pct}/{pos.init_liq_dist_short_pct}")

        # 价格下跌到 0.92：多腿强平距离 13.043%，消耗 34.78% ≥ 30% → 首次减仓
        set_marks(clients, pos, 0.92)
        calls0 = total_calls(clients)
        g1 = eng.run_guard_once()
        chk1 = g1["results"][0]
        dele = g1["delevered"]
        tr = store.trades[0] if store.trades else {}
        expect(results, "多腿缓冲消耗 34.8% ≥ 30% → 触发第 1 次双腿减仓 30%",
               len(dele) == 1 and dele[0]["step"] == 1
               and chk1.liq_dist_long_pct is not None
               and abs(chk1.liq_dist_long_pct - (0.12 / 0.92 * 100.0)) < 1e-6
               and pos.delever_active and pos.delever_steps == 1 and pos.status == "OPEN"
               and abs(pos.qty - 175.0) < 1e-6
               and abs(pos.qty_long_base - 175.0) < 1e-6
               and abs(pos.qty_short_base - 175.0) < 1e-6
               and abs(clients["binance"].position_qty(pos.long_symbol) - 175.0) < 1e-6
               and abs(clients["bybit"].position_qty(pos.short_symbol) + 175.0) < 1e-6,
               f"qty={pos.qty} steps={pos.delever_steps} dist={chk1.liq_dist_long_pct}")
        expect(results, "部分平仓落账：kind=partial_delever，已平 75 币/腿，费用/资费按比例拆分",
               tr.get("kind") == "partial_delever" and tr.get("delever_step") == 1
               and abs(tr.get("closed_base", 0) - 75.0) < 1e-6
               and abs(tr.get("remaining_base", 0) - 175.0) < 1e-6
               and abs(tr.get("price_pnl_long_usd", 0) + 6.0) < 0.05
               and abs(tr.get("price_pnl_short_usd", 0) - 6.0) < 0.05
               and tr.get("fee_usd", 0) > 0 and tr.get("net_leg_pnl_short_usd", 0) > 0
               and tr.get("net_leg_pnl_long_usd", 0) < 0
               and abs(pos.entry_fee_usd - old_fee * 0.7) < 1e-6
               and abs(pos.funding_est_usd - old_funding * 0.7) < 1e-6
               and pos.entry_price_long == old_entry_l and pos.entry_price_short == old_entry_s
               and tr.get("reason", "").startswith("分级减仓第1次"),
               f"pnl=({tr.get('price_pnl_long_usd')},{tr.get('price_pnl_short_usd')}) "
               f"fee={tr.get('fee_usd')} net=({tr.get('net_leg_pnl_long_usd')},{tr.get('net_leg_pnl_short_usd')})")
        expect(results, "减仓后强平基线按当前距离重置（多 13.04% / 空 30.43%）",
               abs(pos.init_liq_dist_long_pct - (0.12 / 0.92 * 100.0)) < 1e-6
               and abs(pos.init_liq_dist_short_pct - (0.28 / 0.92 * 100.0)) < 1e-6
               and any("强平基线已按减仓后重置" in l for l in logs),
               f"base={pos.init_liq_dist_long_pct:.3f}/{pos.init_liq_dist_short_pct:.3f}")

        tasks = store.transfers
        task = tasks[0] if tasks else {}
        amt = float(task.get("amount_usd") or 0)
        net = float(task.get("net_amount") or 0)
        expect(results, "盈利空腿(bybit)→亏损多腿(binance)直连划转完成，无中转所",
               len(tasks) == 1 and task.get("state") == TRANSFER_COMPLETED
               and task.get("source_exchange") == "bybit" and task.get("dest_exchange") == "binance"
               and task.get("delever_step") == 1 and task.get("withdraw_id")
               and abs(amt - tr.get("net_leg_pnl_short_usd", 0)) < 0.01
               and abs(float(task.get("fee_est_usd") or 0) - settings.transfer_fee_for("bybit")) < 1e-9
               and abs(float(task.get("fee_usd") or 0) - settings.transfer_fee_for("bybit")) < 1e-9
               and abs(net - (amt - settings.transfer_fee_for("bybit"))) < 1e-6
               and task.get("deposited") is True
               and any("COMPLETED" in e for e in task.get("events", [])),
               f"state={task.get('state')} {task.get('source_exchange')}→{task.get('dest_exchange')} "
               f"amt={amt:.4f} fee={task.get('fee_usd')} net={net:.4f}")
        expect(results, "纸面余额：源所扣款、中心所目标到账净额保留现货（不划期货）；提现仅提交 1 次",
               abs(clients["bybit"].balance - (1000.0 - amt)) < 1e-6
               and abs(clients["bybit"].spot_balance) < 1e-9
               and abs(clients["binance"].balance - 1000.0) < 1e-9
               and abs(clients["binance"].spot_balance - net) < 1e-6
               and sum(1 for x in clients["bybit"].transfer_calls if x["action"] == "withdraw") == 1
               and [x["action"] for x in clients["bybit"].transfer_calls] == ["futures_to_spot", "withdraw"]
               and [x["action"] for x in clients["binance"].transfer_calls] == ["deposit_credit"],
               f"bybit={clients['bybit'].balance:.4f}/{clients['bybit'].spot_balance:.4f} "
               f"binance={clients['binance'].balance:.4f}/{clients['binance'].spot_balance:.4f} "
               f"calls={[x['action'] for x in clients['binance'].transfer_calls]}")

        st_reload = StateStore(Path(tmp) / "state.json")
        expect(results, "减仓/划转状态已持久化（重启可续）",
               len(st_reload.positions) == 1 and st_reload.positions[0].delever_active
               and st_reload.positions[0].delever_steps == 1
               and len(st_reload.transfers) == 1
               and st_reload.transfers[0].get("state") == TRANSFER_COMPLETED
               and len(st_reload.trades) == 1)

        calls1 = total_calls(clients)
        out_block = eng.run_once()
        act = out_block["actions"][0] if out_block["actions"] else None
        expect(results, "等待稳定/恢复期间常规交易决策暂停（NONE），不下单不平仓",
               act is not None and act.type == "NONE" and "分级减仓" in act.reason
               and total_calls(clients) == calls1 and len(store.trades) == 1
               and len(store.transfers) == 1 and not out_block["halted"],
               f"action={act.type if act else None} reason={act.reason if act else ''}")

        clock.advance(60.0)
        g2 = eng.run_guard_once()
        expect(results, "到账后 60s（<120s 观察期）不恢复，保持 175 币/腿",
               not g2["restored"] and pos.delever_active and pos.delever_steps == 1
               and abs(clients["binance"].position_qty(pos.long_symbol) - 175.0) < 1e-6
               and abs(clients["bybit"].position_qty(pos.short_symbol) + 175.0) < 1e-6
               and any("风险稳定观察中" in l for l in logs),
               f"restored={len(g2['restored'])}")

        clock.advance(61.0)
        g3 = eng.run_guard_once()
        restored = g3["restored"]
        cl = clients["binance"].position_qty(pos.long_symbol)
        cs = clients["bybit"].position_qty(pos.short_symbol)
        expect(results, "稳定 120s 后按固定 6x 恢复原目标名义，两腿等币数（约 250U/腿、41.67U 保证金）",
               len(restored) == 1 and restored[0]["report"].ok
               and not pos.delever_active and pos.delever_steps == 0
               and abs(pos.qty_long_base - pos.qty_short_base) < 1e-6
               and abs(cl + cs) < 1e-6 and abs(cl - pos.qty) < 1e-6
               and abs(pos.qty - (old_notional / 0.92)) < 0.5
               and abs(pos.notional_usd - old_notional) < 1.0
               and abs(pos.notional_usd / 6.0 - 41.6667) < 0.5
               and abs(clients["binance"].leverage.get(pos.long_symbol, 0) - 6.0) < 1e-9
               and abs(clients["bybit"].leverage.get(pos.short_symbol, 0) - 6.0) < 1e-9,
               f"restored={len(restored)} base={cl:.4f}/{cs:.4f} notional={pos.notional_usd:.2f} "
               f"margin={pos.notional_usd / 6.0:.2f} lev={clients['binance'].leverage.get(pos.long_symbol)}")
        expect(results, "恢复后更新加权入场价/入场价差/入场费，强平基线重置且状态复位",
               old_entry_l > pos.entry_price_long > 0.92
               and old_entry_s > pos.entry_price_short > 0.92
               and abs(pos.entry_price_gap_pct
                       - (pos.entry_price_short - pos.entry_price_long) / pos.entry_price_long * 100.0) < 1e-6
               and pos.entry_fee_usd > old_fee * 0.7
               and abs(pos.last_delever_restore_ts - clock.now()) < 1e-6
               and abs(pos.init_liq_dist_long_pct - (0.12 / 0.92 * 100.0)) < 1e-6
               and abs(pos.init_liq_dist_short_pct - (0.28 / 0.92 * 100.0)) < 1e-6
               and pos.status == "OPEN"
               and any("分级减仓恢复完成" in l for l in logs),
               f"entry=({pos.entry_price_long:.5f},{pos.entry_price_short:.5f}) "
               f"fee={pos.entry_fee_usd:.4f} base={pos.init_liq_dist_long_pct:.2f}/{pos.init_liq_dist_short_pct:.2f}")

        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=0.92, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 0.92), ("bybit", 0.0, 0.92)])]}
        out_after = eng.run_once()
        blocked = any(a.type == "NONE" and "分级减仓" in a.reason for a in out_after["actions"])
        expect(results, "恢复完成后解除策略暂停，可继续常规决策",
               eng._delever_policy_block() == "" and not out_after["halted"] and not blocked,
               f"actions={[(a.type, a.reason) for a in out_after['actions']]}")


# ====================================================================== 场景 3
def scenario_repeat_and_max_steps(results: list[bool]) -> None:
    print("\n分级 3：连续 3 次减仓；第 4 次风险仍恶化 → 达上限紧急全平")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.5)
        # 放宽强平紧急阈值，让第 3 次减仓和第 4 次触发能在接近强平前完整走到 max_steps 分支
        eng.monitor.liq_close_pct = 1.0
        eng.monitor.liq_warn_pct = 5.0
        _, pos = open_a(eng, src, clock)
        install_liq(clients)
        eng.run_guard_once()
        expect(results, "初始基线 20%/20%",
               abs(pos.init_liq_dist_long_pct - 20.0) < 1e-6
               and abs(pos.init_liq_dist_short_pct - 20.0) < 1e-6)

        steps = []
        for i, (px, exp_left) in enumerate(((0.92, 175.0), (0.875, 122.5), (0.85, 85.75)), start=1):
            if i > 1:
                clock.advance(settings.DELEVER_RETRY_S + 1.0)
            set_marks(clients, pos, px)
            g = eng.run_guard_once()
            steps.append(g)
            expect(results, f"第 {i} 次触发：缓冲消耗≥30% → 减仓 30%，剩余 {exp_left:g} 币/腿",
                   len(g["delevered"]) == 1 and g["delevered"][0]["step"] == i
                   and pos.delever_steps == i and pos.delever_active
                   and abs(pos.qty - exp_left) < 1e-6
                   and abs(pos.qty_long_base - pos.qty_short_base) < 1e-6
                   and abs(clients["binance"].position_qty(pos.long_symbol) - exp_left) < 1e-6
                   and abs(clients["bybit"].position_qty(pos.short_symbol) + exp_left) < 1e-6
                   and len(store.transfers) == i
                   and all(t.get("state") == TRANSFER_COMPLETED for t in store.transfers),
                   f"step={pos.delever_steps} qty={pos.qty} transfers={len(store.transfers)}")

        expect(results, "3 次部分平仓均落账：累计已平 164.25 币/腿，剩余 85.75",
               len(store.trades) == 3
               and sum(t.get("closed_base", 0) for t in store.trades) == 164.25
               and len({t.get("delever_step") for t in store.trades}) == 3
               and all(t.get("kind") == "partial_delever" for t in store.trades)
               and len({t.get("position_id") for t in store.trades}) == 1,
               f"trades={len(store.trades)} closed={sum(t.get('closed_base', 0) for t in store.trades)}")

        clock.advance(settings.DELEVER_RETRY_S + 1.0)
        set_marks(clients, pos, 0.83)
        g_final = eng.run_guard_once()
        last_trade = store.trades[-1] if store.trades else {}
        expect(results, "第 4 次仍触发且已减 3 次 → 紧急全平残余，不再继续部分减仓",
               not g_final["delevered"] and len(g_final["closed"]) == 1
               and len(store.positions) == 0 and is_flat(clients)
               and len(store.trades) == 4
               and last_trade.get("kind") != "partial_delever"
               and "分级减仓已达 3 次上限" in last_trade.get("reason", "")
               and last_trade.get("reason", "").startswith("紧急风控")
               and len(store.transfers) == 3
               and store.risk_pause_until > clock.now()
               and any("分级减仓已达 3 次上限" in l for l in logs),
               f"closed={len(g_final['closed'])} trades={len(store.trades)} reason={last_trade.get('reason')}")


# ====================================================================== 场景 4
def scenario_partial_failure_retry(results: list[bool]) -> None:
    print("\n分级 4：减仓限价+市价都失败 → 保留原仓、节流重试，恢复后减仓成功")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.15)
        _, pos = open_a(eng, src, clock)
        install_liq(clients)
        eng.run_guard_once()
        orig_mkt_l = clients["binance"].place_ioc_market
        orig_mkt_s = clients["bybit"].place_ioc_market

        def fail_mkt(ex):
            def fn(symbol, side, qty, reduce_only=False):
                return OrderResult(ok=False, exchange=ex, symbol=symbol, side=side, qty=qty,
                                   error="SIM_MARKET_FAIL", reduce_only=reduce_only)
            return fn

        set_marks(clients, pos, 0.92)
        clients["binance"].fail_limit = True
        clients["bybit"].fail_limit = True
        clients["binance"].place_ioc_market = fail_mkt("binance")
        clients["bybit"].place_ioc_market = fail_mkt("bybit")
        g_fail = eng.run_guard_once()
        expect(results, "限价与市价兜底都失败 → PARTIAL_FAILED，原仓 250 币/腿不变、不记部分平仓/不建划转",
               not g_fail["delevered"] and not g_fail["closed"]
               and abs(pos.qty - 250.0) < 1e-6 and pos.delever_steps == 0
               and not pos.delever_active and pos.status == "OPEN"
               and abs(clients["binance"].position_qty(pos.long_symbol) - 250.0) < 1e-6
               and abs(clients["bybit"].position_qty(pos.short_symbol) + 250.0) < 1e-6
               and not store.trades and not store.transfers
               and any("分级减仓未成交" in l for l in logs),
               f"qty={pos.qty} trades={len(store.trades)} transfers={len(store.transfers)}")

        calls_fail = total_calls(clients)
        g_throttle = eng.run_guard_once()
        expect(results, "重试间隔内再次巡检不重复下单，只记录等待重试",
               not g_throttle["delevered"] and total_calls(clients) == calls_fail
               and pos.delever_steps == 0 and any("等待重试" in l for l in logs),
               f"calls_delta={total_calls(clients) - calls_fail}")

        clients["binance"].place_ioc_market = orig_mkt_l
        clients["bybit"].place_ioc_market = orig_mkt_s
        clients["binance"].fail_limit = False
        clients["bybit"].fail_limit = False
        clock.advance(settings.DELEVER_RETRY_S + 1.0)
        g_ok = eng.run_guard_once()
        expect(results, "节流到期且通道恢复 → 第 1 次减仓成功并完成划转",
               len(g_ok["delevered"]) == 1 and pos.delever_steps == 1 and pos.delever_active
               and abs(pos.qty - 175.0) < 1e-6 and len(store.trades) == 1
               and len(store.transfers) == 1
               and store.transfers[0].get("state") == TRANSFER_COMPLETED,
               f"step={pos.delever_steps} qty={pos.qty} transfer={store.transfers[0]['state'] if store.transfers else None}")


# ====================================================================== 场景 5
def scenario_transfer_fail_and_skip(results: list[bool]) -> None:
    print("\n分级 5：提现失败回滚 / 盈利低于最低提现额 → 不自动恢复，5s 风控继续有效")
    # 5a 提现被明确拒绝 → 现货→期货回滚，任务 FAILED，保持减仓状态
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.5)
        _, pos = open_a(eng, src, clock)
        install_liq(clients)
        eng.run_guard_once()
        set_marks(clients, pos, 0.92)
        clients["bybit"].fail_withdraw = True
        g = eng.run_guard_once()
        task = store.transfers[0] if store.transfers else {}
        amt = float(task.get("amount_usd") or 0)
        expect(results, "提现明确失败 → 已尝试原路划回期货，任务 FAILED、非状态不明、无提现单号",
               len(g["delevered"]) == 1 and len(store.transfers) == 1
               and task.get("state") == TRANSFER_FAILED and not task.get("ambiguous")
               and not task.get("withdraw_id") and task.get("withdraw_inflight") is False
               and "提现失败" in task.get("last_error", "")
               and "回滚" in task.get("last_error", "") and "成功" in task.get("last_error", "")
               and abs(clients["bybit"].balance - 1000.0) < 1e-6
               and abs(clients["bybit"].spot_balance) < 1e-9
               and sum(1 for x in clients["bybit"].transfer_calls if x["action"] == "withdraw") == 1
               and abs(amt) > 0,
               f"state={task.get('state')} err={task.get('last_error')} "
               f"bal={clients['bybit'].balance:.4f} spot={clients['bybit'].spot_balance:.4f}")
        expect(results, "任务失败不阻断策略管理剩余仓位（允许常规决策）",
               eng._delever_policy_block() == "")

        calls_b = total_calls(clients)
        clock.advance(settings.DELEVER_RESTORE_STABLE_S + 1.0)
        g_wait = eng.run_guard_once()
        expect(results, "划转未完成 → 即使观察期已过也不自动恢复，保持 175 币/腿",
               not g_wait["restored"] and pos.delever_active
               and abs(pos.qty - 175.0) < 1e-6 and total_calls(clients) == calls_b
               and any("存在未完成的划转任务" in l for l in logs),
               f"restored={len(g_wait['restored'])}")

        set_marks(clients, pos, 0.81)
        g_risk = eng.run_guard_once()
        last = store.trades[-1] if store.trades else {}
        expect(results, "划转失败后 5s 风控仍有效：强平距离 1.23% → 紧急全平剩余仓位",
               len(g_risk["closed"]) == 1 and len(store.positions) == 0 and is_flat(clients)
               and last.get("reason", "").startswith("紧急风控")
               and "强平距离" in last.get("reason", "")
               and len(store.transfers) == 1 and store.transfers[0].get("state") == TRANSFER_FAILED
               and not store.halted,
               f"positions={len(store.positions)} reason={last.get('reason')}")

    # 5b 盈利低于最低提现额 → SKIPPED，保持减仓状态，无实际划转
    with tempfile.TemporaryDirectory() as tmp, patched(TRANSFER_MIN_WITHDRAW_USDT=100.0):
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.5)
        _, pos = open_a(eng, src, clock)
        install_liq(clients)
        eng.run_guard_once()
        set_marks(clients, pos, 0.92)
        g = eng.run_guard_once()
        task = store.transfers[0] if store.transfers else {}
        expect(results, "盈利 $5.9 < 最低提现额 $100 → 任务 SKIPPED，纸面余额无变化",
               len(g["delevered"]) == 1 and len(store.transfers) == 1
               and task.get("state") == TRANSFER_SKIPPED
               and "最低提现额" in task.get("last_error", "")
               and abs(clients["bybit"].balance - 1000.0) < 1e-6
               and abs(clients["binance"].balance - 1000.0) < 1e-6
               and not clients["bybit"].transfer_calls and not clients["binance"].transfer_calls
               and pos.delever_active and abs(pos.qty - 175.0) < 1e-6,
               f"state={task.get('state')} err={task.get('last_error')}")

        clock.advance(settings.DELEVER_RESTORE_STABLE_S + 1.0)
        g_wait = eng.run_guard_once()
        expect(results, "SKIPPED 任务同样搁置自动恢复（不强行恢复），策略不被阻断",
               not g_wait["restored"] and pos.delever_active and abs(pos.qty - 175.0) < 1e-6
               and any("SKIPPED" in l for l in logs)
               and eng._delever_policy_block() == "",
               f"restored={len(g_wait['restored'])}")


# ====================================================================== 场景 6
def scenario_ambiguous_withdrawal(results: list[bool]) -> None:
    print("\n分级 6：提现提交异常结果不明 → 禁止重复提现与自动恢复，风控减仓不受阻")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.5)
        _, pos = open_a(eng, src, clock)
        install_liq(clients)
        eng.run_guard_once()
        set_marks(clients, pos, 0.92)
        calls = {"n": 0}

        def boom(*_a, **_k):
            calls["n"] += 1
            raise RuntimeError("withdraw timeout")

        clients["bybit"].withdraw_usdt = boom
        g1 = eng.run_guard_once()
        task = store.transfers[0] if store.transfers else {}
        expect(results, "提现提交抛异常 → 任务 FAILED + ambiguous，资金留在源所现货，不自动回滚/不重试",
               len(g1["delevered"]) == 1 and len(store.transfers) == 1 and calls["n"] == 1
               and task.get("state") == TRANSFER_FAILED and task.get("ambiguous") is True
               and not task.get("withdraw_id") and task.get("withdraw_inflight") is False
               and "结果不明" in task.get("last_error", "")
               and "禁止自动重试" in task.get("last_error", "")
               and abs(clients["bybit"].spot_balance - float(task.get("amount_usd") or 0)) < 1e-6
               and abs(clients["bybit"].balance - (1000.0 - float(task.get("amount_usd") or 0))) < 1e-6
               and abs(clients["binance"].balance - 1000.0) < 1e-6,
               f"state={task.get('state')} amb={task.get('ambiguous')} err={task.get('last_error')}")

        clock.advance(settings.DELEVER_RETRY_S + 1.0)
        set_marks(clients, pos, 0.875)
        g2 = eng.run_guard_once()
        expect(results, "风险继续恶化 → 允许第 2 次减仓，但因存在状态不明任务不再创建新提现",
               len(g2["delevered"]) == 1 and pos.delever_steps == 2
               and abs(pos.qty - 122.5) < 1e-6
               and len(store.transfers) == 1 and calls["n"] == 1
               and any("禁止重复提现" in l for l in logs)
               and any("第 2/3 次" in l for l in logs),
               f"steps={pos.delever_steps} qty={pos.qty} tasks={len(store.transfers)} withdraw_calls={calls['n']}")

        clock.advance(settings.DELEVER_RESTORE_STABLE_S + 1.0)
        g3 = eng.run_guard_once()
        st_reload = StateStore(Path(tmp) / "state.json")
        expect(results, "即使观察期已过也不自动恢复；状态不明标记已持久化",
               not g3["restored"] and pos.delever_active and abs(pos.qty - 122.5) < 1e-6
               and len(store.transfers) == 1 and calls["n"] == 1
               and len(st_reload.transfers) == 1
               and st_reload.transfers[0].get("ambiguous") is True
               and st_reload.transfers[0].get("state") == TRANSFER_FAILED
               and any("存在未完成的划转任务" in l for l in logs),
               f"restored={len(g3['restored'])} calls={calls['n']}")

        block = eng._delever_policy_block()
        expect(results, "状态不明任务存在期间暂停常规调仓策略（风控巡检仍独立运行）",
               "人工核对" in block and "禁止自动恢复与常规调仓" in block,
               f"block={block}")


# ====================================================================== 场景 7
def scenario_restore_gating_and_retry(results: list[bool]) -> None:
    print("\n分级 7：风险未稳定不恢复；恢复挂单失败保留减仓状态并节流重试")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock, hard_limit=0.5)
        _, pos = open_a(eng, src, clock)
        install_liq(clients)
        eng.run_guard_once()
        set_marks(clients, pos, 0.92)
        eng.run_guard_once()
        expect(results, "前置：第 1 次减仓+划转已完成，进入等待恢复",
               pos.delever_active and pos.delever_steps == 1
               and len(store.transfers) == 1
               and store.transfers[0].get("state") == TRANSFER_COMPLETED,
               f"qty={pos.qty} transfer={store.transfers[0].get('state') if store.transfers else None}")

        # 风险未稳定：价格 0.898 相对减仓后基线消耗 16.3% > 15% 恢复阈值（但未到 30% 再减仓）
        clock.advance(settings.DELEVER_RESTORE_STABLE_S + 1.0)
        set_marks(clients, pos, 0.898)
        calls_a = total_calls(clients)
        g_a = eng.run_guard_once()
        expect(results, "缓冲仍消耗 16.3% > 15% → 观察期已过也暂不恢复",
               not g_a["restored"] and pos.delever_active
               and abs(pos.qty - 175.0) < 1e-6 and total_calls(clients) == calls_a
               and any("风险未稳定" in l for l in logs),
               f"restored={len(g_a['restored'])} calls_delta={total_calls(clients) - calls_a}")

        # 风险回到稳定（0.92，消耗 0）；让恢复 IOC 限价全部被拒 → NO_FILL
        set_marks(clients, pos, 0.92)
        clients["binance"].reject("BUY", 3)
        clients["bybit"].reject("SELL", 3)
        calls_b = total_calls(clients)
        g_b = eng.run_guard_once()
        expect(results, "恢复加仓两腿全部未成交 → 保持 175 币/腿与减仓状态，记录重试时间",
               not g_b["restored"] and pos.delever_active and pos.delever_steps == 1
               and abs(pos.qty - 175.0) < 1e-6
               and abs(clients["binance"].position_qty(pos.long_symbol) - 175.0) < 1e-6
               and abs(clients["bybit"].position_qty(pos.short_symbol) + 175.0) < 1e-6
               and pos.last_restore_attempt_ts > 0
               and any("分级减仓恢复未完成" in l for l in logs),
               f"restored={len(g_b['restored'])} qty={pos.qty} attempt_ts={pos.last_restore_attempt_ts}")

        calls_c = total_calls(clients)
        g_c = eng.run_guard_once()
        expect(results, "恢复失败后 30s 节流内不重复发单",
               not g_c["restored"] and total_calls(clients) == calls_c
               and abs(pos.qty - 175.0) < 1e-6,
               f"calls_delta={total_calls(clients) - calls_c}")

        clock.advance(settings.DELEVER_RESTORE_RETRY_S + 1.0)
        g_d = eng.run_guard_once()
        expect(results, "节流到期后再次恢复成功，名义回到原目标且两腿等币数",
               len(g_d["restored"]) == 1 and g_d["restored"][0]["report"].ok
               and not pos.delever_active and pos.delever_steps == 0
               and abs(pos.qty_long_base - pos.qty_short_base) < 1e-6
               and abs(pos.qty - pos.orig_notional_usd / 0.92) < 0.5
               and abs(pos.notional_usd - pos.orig_notional_usd) < 1.0,
               f"restored={len(g_d['restored'])} qty={pos.qty} notional={pos.notional_usd:.2f}")


# ====================================================================== 场景 8
class PendingWithdrawClient(PaperClient):
    """纸面提现先返回 PENDING（可模拟查询异常），用于验证不重复提现。"""

    def __init__(self, name: str, trace: list[str]):
        super().__init__(name, latency_ms=0.1, balance_usd=1000.0)
        self.trace = trace
        self.withdraw_calls = 0
        self.status_calls = 0

    def withdraw_usdt(self, amount: float, network: str, address: str, memo: str = "") -> TransferResult:
        self.withdraw_calls += 1
        self.trace.append("withdraw")
        amount = float(amount)
        fee = settings.transfer_fee_for(self.name)
        self.spot_balance -= amount
        pending = TransferResult(True, self.name, "withdraw", amount, fee_usd=fee,
                                 net_amount=amount - fee, transfer_id="wd-pending-1",
                                 status=TRANSFER_PENDING,
                                 raw={"network": network, "address": address, "memo": memo})
        self._withdraws["wd-pending-1"] = TransferResult(
            True, self.name, "withdraw_status", amount, fee_usd=fee, net_amount=amount - fee,
            transfer_id="wd-pending-1", status=TRANSFER_SUCCESS)
        return pending

    def withdraw_status(self, transfer_id: str) -> TransferResult:
        self.status_calls += 1
        self.trace.append(f"status{self.status_calls}")
        if self.status_calls == 1:
            raise RuntimeError("query timeout")
        if self.status_calls == 2:
            return TransferResult(True, self.name, "withdraw_status", 0.0,
                                  transfer_id=transfer_id, status=TRANSFER_PENDING)
        return self._withdraws.get(transfer_id, TransferResult(
            False, self.name, "withdraw_status", 0.0, error="unknown", status=TRANSFER_FAILED))


def scenario_funding_router(results: list[bool]) -> None:
    print("\n分级 8：FundingRouter 状态机（落盘 in-flight / pending 查询异常 / 崩溃恢复 / SKIPPED）")
    # 8a pend ing：提现前先 persist，查询异常保持 pending，绝不重复提现
    trace: list[str] = []
    src = PendingWithdrawClient("bybit", trace)
    dst = PaperClient("binance", latency_ms=0.1, balance_usd=1000.0)
    orig_credit = dst.credit_spot_deposit
    credit_checks = {"n": 0}

    def delayed_credit(amount, since_ts=None, gross_amount=None):
        credit_checks["n"] += 1
        if credit_checks["n"] <= 2:
            return TransferResult(False, "binance", "deposit_credit", amount,
                                  error="尚未到账", status=TRANSFER_PENDING)
        return orig_credit(amount, since_ts=since_ts, gross_amount=gross_amount)

    dst.credit_spot_deposit = delayed_credit
    router = FundingRouter({"bybit": src, "binance": dst})
    task = router.create_task(position_id="p1", coin="A", source_exchange="bybit",
                              dest_exchange="binance", amount_usd=10.0, now=1_800_000_000.0)
    persist_count = {"n": 0}

    def persist():
        persist_count["n"] += 1
        trace.append("persist")

    did = router.process_task(task, 1_800_000_000.0, persist=persist)
    expect(results, "提现提交前先落盘 in-flight，再调用提现；首次返回 PENDING",
               did and task["state"] == TRANSFER_WITHDRAW_PENDING
               and task["withdraw_inflight"] is False and task["withdraw_id"] == "wd-pending-1"
               and src.withdraw_calls == 1 and persist_count["n"] >= 1
               and trace.index("persist") < trace.index("withdraw")
               and abs(src.balance - 990.0) < 1e-6 and abs(src.spot_balance) < 1e-9,
               f"state={task['state']} trace={trace}")

    router.process_task(task, 1_800_000_001.0, persist=persist)
    expect(results, "提现状态查询异常 → 保持 WITHDRAW_PENDING，不重发提现",
               task["state"] == TRANSFER_WITHDRAW_PENDING
               and "查询异常" in task.get("last_error", "")
               and "保持待确认" in task.get("last_error", "")
               and src.withdraw_calls == 1 and src.status_calls == 1
               and trace.count("withdraw") == 1,
               f"state={task['state']} err={task.get('last_error')} withdraws={src.withdraw_calls}")
    router.process_task(task, 1_800_000_002.0, persist=persist)
    expect(results, "提现状态仍 PENDING → 继续等待，仍只有 1 次提现",
               task["state"] == TRANSFER_WITHDRAW_PENDING
               and src.withdraw_calls == 1 and src.status_calls == 2,
               f"state={task['state']} withdraws={src.withdraw_calls} status={src.status_calls}")

    router.process_task(task, 1_800_000_003.0, persist=persist)
    fee_b = settings.transfer_fee_for("bybit")
    expect(results, "目标所实际到账确认 → 中心所目标现货到账并保留现货统一分配，COMPLETED",
               task["state"] == TRANSFER_COMPLETED and task["deposited"] is True
               and abs(task["fee_usd"] - fee_b) < 1e-9
               and abs(task["net_amount"] - (10.0 - fee_b)) < 1e-9
               and abs(task["completed_ts"] - 1_800_000_003.0) < 1e-6
               and abs(dst.balance - 1000.0) < 1e-9
               and abs(dst.spot_balance - (10.0 - fee_b)) < 1e-6
               and src.withdraw_calls == 1 and trace.count("withdraw") == 1,
               f"state={task['state']} dst={dst.balance:.2f}/{dst.spot_balance:.2f} withdraws={src.withdraw_calls}")

    # 8b 崩溃恢复：状态 FUTURES_TO_SPOT + withdraw_inflight=True → FAILED/ambiguous，禁止重试
    src2 = PaperClient("bybit", latency_ms=0.1, balance_usd=1000.0)
    dst2 = PaperClient("binance", latency_ms=0.1, balance_usd=1000.0)
    router2 = FundingRouter({"bybit": src2, "binance": dst2})
    task2 = router2.create_task(position_id="p2", coin="A", source_exchange="bybit",
                                dest_exchange="binance", amount_usd=10.0, now=1_800_000_010.0)
    task2["state"] = TRANSFER_FUTURES_TO_SPOT
    task2["withdraw_inflight"] = True
    trace2: list[str] = []
    router2.process_task(task2, 1_800_000_011.0, persist=lambda: trace2.append("persist"))
    expect(results, "崩溃恢复发现 in-flight 标记 → 标记 FAILED/ambiguous，不调用任何划转或提现",
               task2["state"] == TRANSFER_FAILED and task2.get("ambiguous") is True
               and task2.get("withdraw_inflight") is False
               and not task2.get("withdraw_id")
               and ("中断" in task2.get("last_error", "") or "不明" in task2.get("last_error", ""))
               and "不自动重试" in task2.get("last_error", "")
               and not src2.transfer_calls and not trace2
               and abs(src2.balance - 1000.0) < 1e-6,
               f"state={task2['state']} err={task2.get('last_error')}")

    # 8c SKIPPED 条件：未启用 / 金额 <=0 / 低于最低提现 / 不足手续费
    s3 = PaperClient("bybit", latency_ms=0.1)
    d3 = PaperClient("binance", latency_ms=0.1)
    r3 = FundingRouter({"bybit": s3, "binance": d3})
    with patched(TRANSFER_ENABLED=False):
        t_off = r3.create_task(position_id="p3", coin="A", source_exchange="bybit",
                               dest_exchange="binance", amount_usd=10.0, now=100.0)
    t_zero = r3.create_task(position_id="p3", coin="A", source_exchange="bybit",
                            dest_exchange="binance", amount_usd=0.0, now=100.0)
    with patched(TRANSFER_MIN_WITHDRAW_USDT=0.0,
                 TRANSFER_FEE_BY_EXCHANGE={**settings.TRANSFER_FEE_BY_EXCHANGE, "bybit": 0.5}):
        t_fee = r3.create_task(position_id="p3", coin="A", source_exchange="bybit",
                               dest_exchange="binance", amount_usd=0.4, now=100.0)
    expect(results, "未启用/金额为 0/不足手续费 → 均返回 SKIPPED 且不产生划转调用",
               t_off["state"] == TRANSFER_SKIPPED and "未启用" in t_off["last_error"]
               and t_zero["state"] == TRANSFER_SKIPPED and "没有可划转" in t_zero["last_error"]
               and t_fee["state"] == TRANSFER_SKIPPED and "手续费" in t_fee["last_error"]
               and not s3.transfer_calls and not d3.transfer_calls,
               f"off={t_off['last_error']} zero={t_zero['last_error']} fee={t_fee['last_error']}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_partial_close_executor, scenario_trigger_transfer_restore,
               scenario_repeat_and_max_steps, scenario_partial_failure_retry,
               scenario_transfer_fail_and_skip, scenario_ambiguous_withdrawal,
               scenario_restore_gating_and_retry, scenario_funding_router):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
