"""24 小时资费套利引擎：信号 → 决策 → 原子执行 → 持仓盯市 → 轮换 / 退出。

每轮（默认 60 秒）：
  1. 拉信号：listener 过滤链 → 候选机会
  2. 持仓盯市：按币查实时双边报价（不受入场阈值影响），更新持仓 gap / APR / 预估资费
  3. policy.decide()：OPEN / HOLD / CLOSE（优势消失）/ ROTATE（更优机会）
  4. executor 执行：OPEN → execute()；CLOSE → close_position()；ROTATE → 先比较确认更优 → 新候选预检 → 平旧释放保证金 → 开新
  5. 状态落盘 data/state.json，日志写 logs/engine_YYYYMMDD.log

安全闸：
  - 默认 DRY_RUN=true 全纸面（PaperClient）
  - 任何操作出现裸仓（NAKED / CLOSE_NAKED）→ 立即停机并落盘 halted，需人工 --clear-halt
  - 单日开仓上限、平仓后冷却、最短持有、退出确认轮数、疑似假机会禁开
"""
from __future__ import annotations

import argparse
import copy
import sys
import time
from datetime import datetime
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.alerts import AlertManager
from core.funding import (FundingRouter, TRANSFER_ACTIVE_STATES, TRANSFER_COMPLETED,
                          TRANSFER_FAILED, TRANSFER_SKIPPED)
from core.maintenance import (HedgeCheck, HedgeMonitor, LEVEL_EMERGENCY, LEVEL_HALT,
                              LEVEL_OK, LEVEL_WARN, entry_settlement_guard,
                              profit_leg_ttf_guard, reconcile_state_on_startup,
                              settlement_guard_until)
from core.policy import (Action, RotationPolicy, basis_pnl_usd, basis_scenarios_usd,
                         funding_carry_gone, funding_forward_net_pct, funding_hourly_usd,
                         next_funding_income_usd, oneway_fee_pct,
                         position_entry_price_gap_pct, price_carry_gone, trade_cost_pct)
from core.state import Position, StateStore
from executor.atomic_order import (CLOSE_NAKED, NAKED, NO_QTY, PARTIAL_CLOSED, PARTIAL_FAILED,
                                   PARTIAL_NAKED, AtomicHedgeExecutor, CloseReport, HedgeReport,
                                   PartialCloseReport)
from executor.clients import build_clients, describe
from executor.clients.base import BUY, SELL
from executor.scale_in import ScaledHedgeExecutor, ScaleInReport, UNCERTAIN, spread_pct
from signals.listener import SignalListener, format_opportunities
from signals.models import Opportunity, match_pair_quote
from signals.spread_history import SpreadHistoryProvider


def depth_vwap_impact_bps(
    book: tuple[list[tuple[float, float]], list[tuple[float, float]]],
    side: str,
    target_native_qty: float,
) -> tuple[bool, float, float, float]:
    """按盘口逐档吃单估算 VWAP 冲击（bps）。返回 (深度是否足够, 冲击bps, 已成交张数, VWAP)。"""
    bids, asks = book
    if side.upper() == BUY:
        levels = sorted(((float(p), float(q)) for p, q in (asks or []) if float(p) > 0 and float(q) > 0),
                        key=lambda x: x[0])
        top = levels[0][0] if levels else 0.0
    else:
        levels = sorted(((float(p), float(q)) for p, q in (bids or []) if float(p) > 0 and float(q) > 0),
                        key=lambda x: -x[0])
        top = levels[0][0] if levels else 0.0
    target = float(target_native_qty)
    if top <= 0 or target <= 0:
        return False, float("inf"), 0.0, 0.0
    remaining = target
    cost = 0.0
    filled = 0.0
    stop_eps = max(target * 1e-9, 1e-12)
    for price, qty in levels:
        take = min(remaining, qty)
        cost += take * price
        filled += take
        remaining -= take
        if remaining <= stop_eps:
            break
    if filled + stop_eps < target:
        return False, float("inf"), filled, (cost / filled if filled > 0 else 0.0)
    vwap = cost / filled
    if side.upper() == BUY:
        impact = (vwap / top - 1.0) * 10000.0
    else:
        impact = (1.0 - vwap / top) * 10000.0
    return True, max(0.0, impact), filled, vwap


class ArbEngine:
    def __init__(
        self,
        listener: SignalListener,
        executor: AtomicHedgeExecutor,
        clients: dict,
        store: StateStore,
        policy: RotationPolicy | None = None,
        *,
        source=None,
        now_fn=time.time,
        log_fn=print,
        log_file: str | Path | None = None,
        pages: int | None = None,
        scaled_executor: ScaledHedgeExecutor | None = None,
        leverage: float | None = None,
        alerts: AlertManager | None = None,
        price_history: SpreadHistoryProvider | None = None,
        price_conv_top_n: int | None = None,
    ) -> None:
        self.listener = listener
        self.executor = executor
        self.clients = {k.lower(): v for k, v in clients.items()}
        self.store = store
        self.policy = policy or RotationPolicy(fee_bps=listener.fee_bps)
        self.price_history = price_history
        if self.price_history is not None:
            # 注入历史收敛提供者才启用价差收敛模型（按价差排名校验前 PRICE_CONV_TOP_N 个候选）
            self.policy.price_convergence_enabled = True
        self.price_conv_top_n = max(
            1, int(settings.PRICE_CONV_TOP_N if price_conv_top_n is None else price_conv_top_n))
        self.source = source if source is not None else (listener.sources[0] if listener.sources else None)
        self._now = now_fn
        self._print = log_fn
        self.log_file = Path(log_file) if log_file else None
        self.pages = settings.PAGES if pages is None else int(pages)
        self.leverage = settings.LEVERAGE if leverage is None else float(leverage)
        self.scaled = scaled_executor or ScaledHedgeExecutor(self.clients, logger=self._print)
        self.fee_bps = dict(listener.fee_bps)
        self._fee_ts = 0.0
        self.monitor = HedgeMonitor(self.clients)
        self.funding = FundingRouter(self.clients, logger=self._log)
        self._guard_log: dict[str, tuple[str, float, str]] = {}
        self._guard_stale_cycles = 0
        self._data_stale_paused = False
        self._restore_log: dict[str, tuple[str, float]] = {}
        self.alerts = alerts if alerts is not None else AlertManager(log_fn=self._log)

    # ------------------------------------------------------------------ 日志
    def _log(self, msg: str = "") -> None:
        line = f"[{datetime.now():%H:%M:%S}] {msg}" if msg else ""
        try:
            self._print(line)
        except Exception:  # noqa: BLE001
            pass
        if self.log_file:
            try:
                self.log_file.parent.mkdir(parents=True, exist_ok=True)
                with self.log_file.open("a", encoding="utf-8") as fh:
                    fh.write(line + "\n")
            except Exception:  # noqa: BLE001
                pass

    def _sync_mark(self, exchange: str, symbol: str, price: float | None) -> None:
        """纸面客户端同步标记价（真实客户端没有 set_price，自动跳过）。"""
        client = self.clients.get(exchange.lower())
        setter = getattr(client, "set_price", None)
        if setter is None or not price:
            return
        try:
            setter(float(price), symbol=symbol)
        except TypeError:
            setter(float(price))

    def _notify(self, text: str, *, key: str = "", level: str = "WARN", force: bool = False) -> bool:
        """单向异步入队告警；未配置/异常时静默返回 False，不影响交易与风控。"""
        try:
            return bool(self.alerts.notify(text, key=key, level=level, force=force))
        except Exception:  # noqa: BLE001
            return False

    # ------------------------------------------------------------------ 单轮
    def run_once(self) -> dict:
        now = self._now()
        if self.store.halted:
            self._process_transfers(now)
            self._log(f"[已停机] {self.store.halt_reason or '需人工处理'}（排查后加 --clear-halt 恢复）")
            return {"ts": now, "halted": True, "actions": [], "reports": [], "kept": 0}

        # ---------- 0. 持仓维护巡检（极端风险优先处理，不等 60s 轮询） ----------
        guard = self.run_guard_once(now)
        if self.store.halted:
            self._log_status(now)
            return {"ts": now, "halted": True, "actions": [], "reports": [], "kept": 0, "guard": guard}
        guard_results = guard.get("results") or []
        guard_incomplete = any(not c.data_ok for c in guard_results)
        if self._data_stale_paused or guard_incomplete:
            why = ("仓位数据连续拉取失败，自动暂停交易决策（不盲目平仓、未停机；数据恢复后自动继续）"
                   if self._data_stale_paused
                   else "本轮仓位数据不完整，暂缓交易决策（等待巡检恢复，不盲目平仓）")
            self._log(f"数据保护：{why}")
            self._log_status(now)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard}

        # 分级减仓恢复 / 直连划转进行中：巡检继续，但本轮不做常规交易决策
        block = self._delever_policy_block()
        if block:
            why = f"分级减仓/划转补保证金进行中：{block}"
            self._log(f"{why}；本轮暂停常规交易决策（5s 巡检继续）")
            self._log_status(now)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard}

        # ---------- 1. 拉信号（资费 + 价差双模式） ----------
        res = self.listener.poll_all(pages=self.pages)
        self._log(f"信号：{res.summary()}")
        for err in res.errors:
            self._log(f"  ! {err}")
        if res.opportunities:
            self._log(format_opportunities(res.opportunities[: min(5, len(res.opportunities))], self.listener.fee_bps))

        # ---------- 1.5 实时费率档（走交易所接口，拿不到就用配置值） ----------
        self._refresh_fees(res.opportunities, now)

        # ---------- 1.6 价差收敛历史估计（对价差排名前 PRICE_CONV_TOP_N 的候选逐个校验） ----------
        self._estimate_price_convergence(res.opportunities, now)

        # ---------- 2. 持仓盯市 ----------
        self._refresh_positions(now)

        # ---------- 3. 决策 ----------
        positions = list(self.store.positions)
        actions = self.policy.decide(positions=positions, opps=res.opportunities, store=self.store, now=now)

        # ---------- 4. 执行 ----------
        reports: list = []
        for act in actions:
            if act.type in ("HOLD", "NONE"):
                prefix = f"{act.coin} " if act.coin else ""
                self._log(f"决策 {act.type}：{prefix}{act.reason}")
                continue
            self._log(f"决策 {act.type}：{act.reason}")
            if act.type in ("CLOSE", "ROTATE"):
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    deferred, why, until = settlement_guard_until(pos, now)
                    if not deferred and settings.PROFIT_LEG_TTF_GUARD_S > 0:
                        deferred, why, until = profit_leg_ttf_guard(pos, now)
                    if deferred:
                        self._log(
                            f"离场保护：{pos.coin} {why}；普通/轮换离场延后至 "
                            f"{datetime.fromtimestamp(until):%H:%M:%S} 再评估（紧急风控/分级减仓不受限）"
                        )
                        continue
            if act.type == "OPEN" and act.candidate is not None:
                if settings.ENTRY_SETTLE_GUARD:
                    deferred, why, until = entry_settlement_guard(act.candidate, now)
                    if deferred:
                        self._log(
                            f"入场保护：{act.candidate.coin} {why}；本轮暂不开仓，"
                            f"待 {datetime.fromtimestamp(until):%H:%M:%S} 后再评估（不冷却）"
                        )
                        continue
                reports.append(self._open(act.candidate, now))
            elif act.type == "CLOSE":
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    reports.append(self._close(pos, now, act.reason))
            elif act.type == "ROTATE" and act.candidate is not None:
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    # 先比较已由 policy 完成；执行前按净时薪顺序逐个确认候选可开
                    # （首选不可执行时自动尝试次优候选），全部不通过则保留原仓，绝不先平旧仓。
                    cands = [act.candidate]
                    seen = {act.candidate.coin.upper()}
                    for c in (act.fallback_candidates or []):
                        key = c.coin.upper()
                        if key not in seen:
                            seen.add(key)
                            cands.append(c)
                    chosen = None
                    failures: list[str] = []
                    guards: list[tuple[str, str, float]] = []
                    for cand in cands:
                        if settings.ENTRY_SETTLE_GUARD:
                            deferred, why, until = entry_settlement_guard(cand, now)
                            if deferred:
                                guards.append((cand.coin, why, until))
                                continue
                        why_rot = self._preflight(
                            cand, settings.per_leg_notional_usd(),
                            released_margin_usd=self._rotation_release_estimate(pos),
                        )
                        if why_rot:
                            self.store.set_cooldown(cand.coin, settings.OPEN_FAIL_COOLDOWN_MIN, now)
                            failures.append(f"{cand.coin} 预检失败（{why_rot}）")
                            continue
                        chosen = cand
                        break
                    if chosen is None:
                        tried_txt = "；".join(
                            failures + [f"{coin} 入场保护（{why}）" for coin, why, _ in guards])
                        if failures:
                            self._log(f"轮换取消：新候选 {tried_txt}；"
                                      f"保留原仓 {pos.coin}，本轮不平仓")
                        else:
                            first_until = guards[0][2]
                            self._log(
                                f"入场保护：新候选 {tried_txt}；暂缓轮换（原仓保留），"
                                f"待 {datetime.fromtimestamp(first_until):%H:%M:%S} 后再评估"
                            )
                        self.store.save()
                        continue
                    if chosen is not act.candidate:
                        hourly = self.policy.expected_hourly_net_usd(chosen, pos.notional_usd)
                        self._log(
                            f"轮换备选：首选 {act.candidate.coin} 不可执行"
                            f"（{'; '.join(failures + [f'{c} 入场保护（{w}）' for c, w, _ in guards])}）；"
                            f"按净时薪改选 {chosen.coin}（约 ${hourly:.4f}/h），先平 {pos.coin} 再开新仓"
                        )
                    close_reason = act.reason
                    if chosen is not act.candidate:
                        close_reason = (f"{act.reason}；首选 {act.candidate.coin} 不可执行，"
                                        f"改换备选 {chosen.coin}")
                    rep_close = self._close(pos, now, close_reason)
                    reports.append(rep_close)
                    if not self.store.halted and rep_close.closed:
                        rep_open = self._open(chosen, now)
                        reports.append(rep_open)
                        if rep_open.ok:
                            self.store.bump("rotations", now)
            self.store.save()
            if self.store.halted:
                break

        self.store.save()
        self._log_status(now)
        return {"ts": now, "halted": self.store.halted, "actions": actions,
                "reports": reports, "kept": res.kept, "guard": guard}

    # ------------------------------------------------------------------ 价差收敛估计
    def _estimate_price_convergence(self, opps: list[Opportunity], now: float) -> None:
        """对接口价差排名前 PRICE_CONV_TOP_N 的可交易价差候选逐个做历史收敛估计。

        按跨腿价差降序取前 N 个（按腿缓存复用）；Top N 之外的价差候选保持
        conv_checked=False，策略在收敛模式下不会按未校验假设开仓。
        """
        if self.price_history is None or not getattr(self.policy, "price_convergence_enabled", False):
            return
        held = {p.coin.upper() for p in self.store.positions if p.status == "OPEN"}
        black_coins = {c.upper() for c in settings.ENTRY_BLACKLIST_COINS}
        black_syms = set(settings.ENTRY_BLACKLIST_SYMBOLS)
        pool: list[Opportunity] = []
        for o in opps:
            if o.mode != "price" or o.price_gap_pct is None or o.price_gap_pct <= 0:
                continue
            if (o.note or "").startswith("疑似"):
                continue
            if o.coin.upper() in held or o.coin.upper() in black_coins:
                continue
            if o.long.symbol.lower() in black_syms or o.short.symbol.lower() in black_syms:
                continue
            if self.store.in_cooldown(o.coin, now):
                continue
            if getattr(self.policy, "price_require_positive_funding", False) and o.gap_8h_pct <= 0:
                continue
            pool.append(o)
        if not pool:
            return
        pool.sort(key=lambda o: float(o.price_gap_pct or 0.0), reverse=True)
        for rank, top in enumerate(pool[:self.price_conv_top_n], start=1):
            est = self.price_history.estimate(top)
            top.conv_checked = True
            top.conv_speed_pct_h = est.speed_pct_h
            top.conv_hours = est.hours
            top.conv_samples = int(est.samples or 0)
            top.conv_narrow_freq_pct = est.narrow_freq_pct
            top.conv_note = est.note
            legs = f"{top.coin} 多{top.long.exchange}/空{top.short.exchange}"
            pos_txt = f"接口价差第 {rank}/{len(pool)}"
            if est.ok:
                net = self.policy.expected_net_pct(top)
                ann = self.policy.annualized_net_pct(top)
                self._log(
                    f"价差收敛[{legs}] {pos_txt}（价差 {top.price_gap_pct:+.3f}%）：{est.note} | "
                    f"两腿资费 {top.gap_8h_pct:+.4f}%/8h 计入后净收益 {net:+.3f}%（年化 {ann:,.0f}%）"
                )
            else:
                self._log(
                    f"价差收敛[{legs}] {pos_txt}（价差 {top.price_gap_pct:+.3f}%）："
                    f"不达标 — {est.note}（fail-closed，放弃该价差候选；其余 Top N 候选继续校验）"
                )

    # ------------------------------------------------------------------ 盯市
    def _refresh_positions(self, now: float) -> None:
        positions = [p for p in self.store.positions if p.status == "OPEN"]
        if not positions:
            return
        fetcher = getattr(self.source, "fetch_pair_quotes", None)
        if fetcher is None:
            self._log("  ! 当前信号源不支持 fetch_pair_quotes，持仓无法盯市（本轮跳过仓位决策）")
            for pos in positions:
                pos.last_quote_ts = 0.0
            return
        coins = sorted({p.coin for p in positions})
        try:
            quotes = fetcher(coins)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 持仓报价拉取失败：{exc}（本轮跳过仓位决策）")
            for pos in positions:
                pos.last_quote_ts = 0.0
            return

        for pos in positions:
            pq = match_pair_quote(quotes.get(pos.coin) or [], pos.long_exchange, pos.short_exchange)
            if pq is None:
                self._log(f"  ! {pos.coin} 未取到 {pos.long_exchange}/{pos.short_exchange} 的实时报价，本轮跳过该仓位")
                pos.last_quote_ts = 0.0
                continue
            ll = pq.legs[pos.long_exchange.lower()]
            sl = pq.legs[pos.short_exchange.lower()]
            if getattr(pos, "cost_model", 1) < 2 or pos.entry_cost_pct <= 0:
                # 旧状态迁移：开仓成本只算交易成本（两腿 taker + 滑点），基差单列不计入成本
                old_cost = pos.entry_cost_pct
                pos.entry_cost_pct = trade_cost_pct(pos.long_exchange, pos.short_exchange,
                                                    self.fee_bps, self.policy.slippage_bps)
                pos.cost_model = 2
                self._log(
                    f"  i {pos.coin} 成本口径迁移：开仓成本 {old_cost:.3f}% → "
                    f"{pos.entry_cost_pct:.3f}%（仅taker+滑点；基差不计入成本，单列浮盈亏）"
                )
            old_iv_l = pos.funding_interval_long_h
            old_iv_s = pos.funding_interval_short_h
            if pos.entry_funding_interval_long_h <= 0:
                pos.entry_funding_interval_long_h = float(old_iv_l or 8.0)
            if pos.entry_funding_interval_short_h <= 0:
                pos.entry_funding_interval_short_h = float(old_iv_s or 8.0)
            new_iv_l = float(ll.funding_interval_h or old_iv_l or 8.0)
            new_iv_s = float(sl.funding_interval_h or old_iv_s or 8.0)
            if ll.next_funding_ts:
                new_ts_l = float(ll.next_funding_ts)
                if pos.next_funding_long_ts > 0:
                    if new_ts_l > pos.next_funding_long_ts + 1.0:
                        pos.last_settlement_long_ts = max(pos.last_settlement_long_ts,
                                                          pos.next_funding_long_ts)
                elif pos.last_settlement_long_ts <= 0:
                    # 旧版状态没有 next_funding_*：按当前周期反推最近一次已发生的结算
                    prev_l = new_ts_l - new_iv_l * 3600.0
                    if pos.entry_ts - 1.0 <= prev_l <= now + 1.0:
                        pos.last_settlement_long_ts = prev_l
                pos.next_funding_long_ts = new_ts_l
            if sl.next_funding_ts:
                new_ts_s = float(sl.next_funding_ts)
                if pos.next_funding_short_ts > 0:
                    if new_ts_s > pos.next_funding_short_ts + 1.0:
                        pos.last_settlement_short_ts = max(pos.last_settlement_short_ts,
                                                           pos.next_funding_short_ts)
                elif pos.last_settlement_short_ts <= 0:
                    prev_s = new_ts_s - new_iv_s * 3600.0
                    if pos.entry_ts - 1.0 <= prev_s <= now + 1.0:
                        pos.last_settlement_short_ts = prev_s
                pos.next_funding_short_ts = new_ts_s
            pos.funding_interval_long_h = new_iv_l
            pos.funding_interval_short_h = new_iv_s
            iv_changes: list[str] = []
            if abs(new_iv_l - old_iv_l) > 1e-6:
                iv_changes.append(f"多腿 {pos.long_exchange} {old_iv_l:g}h → {new_iv_l:g}h")
            if abs(new_iv_s - old_iv_s) > 1e-6:
                iv_changes.append(f"空腿 {pos.short_exchange} {old_iv_s:g}h → {new_iv_s:g}h")
            if iv_changes:
                note = "；".join(iv_changes)
                if pos.interval_changed_ts <= 0:
                    pos.interval_changed_ts = now
                    pos.interval_change_note = note
                exit_on_iv = bool(getattr(self.policy, "exit_on_interval_change", False))
                tail = "将按规则退出重估" if exit_on_iv else "默认仅记录，继续按实时 APR / 风控评估"
                self._log(f"  ! {pos.coin} 结算周期变化：{note}"
                          f"（APR 已按新周期折算；{tail}）")
            gap = sl.rate_8h_pct - ll.rate_8h_pct
            apr = gap * 3.0 * 365.0

            # 用上一轮的费率差累计本段间隔的预估资费（模拟实收）
            prev_ts = pos.funding_accrued_until or pos.entry_ts
            dt_h = min(max(0.0, now - prev_ts) / 3600.0, 24.0)   # 超过 24h 视为休眠，不补记
            if dt_h > 0:
                pos.funding_est_usd += (pos.last_gap_8h_pct / 100.0) * pos.notional_usd * dt_h / 8.0
            pos.funding_accrued_until = now
            pos.last_gap_8h_pct = gap
            pos.last_apr_pct = apr
            pos.last_long_rate_8h_pct = ll.rate_8h_pct
            pos.last_short_rate_8h_pct = sl.rate_8h_pct
            pos.funding_hourly_usd = funding_hourly_usd(ll.rate_8h_pct, sl.rate_8h_pct,
                                                        pos.notional_usd)
            pos.next_funding_income_usd = next_funding_income_usd(
                long_rate_8h_pct=ll.rate_8h_pct,
                short_rate_8h_pct=sl.rate_8h_pct,
                notional_usd=pos.notional_usd,
                long_next_ts=pos.next_funding_long_ts,
                short_next_ts=pos.next_funding_short_ts,
                long_interval_h=pos.funding_interval_long_h,
                short_interval_h=pos.funding_interval_short_h,
                now=now,
            )
            pos.last_quote_ts = now
            if pos.mode == "price":
                pos.low_apr_streak = pos.low_apr_streak + 1 if apr < self.policy.exit_min_apr else 0
                if price_carry_gone(apr, gap, getattr(self.policy, "price_exit_min_apr", 0.0),
                                    entry_gap_8h_pct=pos.entry_gap_8h_pct,
                                    neg_carry_worsen_pct=getattr(
                                        self.policy, "price_neg_carry_worsen_exit_pct", 1.0)):
                    pos.price_low_funding_streak += 1
                else:
                    pos.price_low_funding_streak = 0
            else:
                fwd_net = funding_forward_net_pct(
                    pos, self.policy.horizon_h, self.policy.fee_bps, self.policy.slippage_bps)
                pos.low_apr_streak = (
                    pos.low_apr_streak + 1
                    if funding_carry_gone(apr, gap, self.policy.exit_min_apr, fwd_net) else 0)
            price_gap = None
            basis_pnl = None
            if ll.price and sl.price and ll.price > 0 and sl.price > 0:
                lp = ll.price / (ll.mult or 1.0)
                sp = sl.price / (sl.mult or 1.0)
                price_gap = (sp - lp) / lp * 100.0
                pos.last_price_gap_pct = price_gap
                pos.last_spread_profit_usd = (sp - lp) * pos.qty
                base_l_pos = pos.qty_long_base or pos.qty or abs(pos.qty_long)
                base_s_pos = pos.qty_short_base or pos.qty or abs(pos.qty_short)
                if (pos.entry_price_long > 0 and pos.entry_price_short > 0
                        and base_l_pos > 0 and base_s_pos > 0):
                    basis_pnl = ((lp - pos.entry_price_long) * base_l_pos
                                 + (pos.entry_price_short - sp) * base_s_pos)
                    pos.last_basis_pnl_usd = basis_pnl
            if basis_pnl is None and price_gap is not None:
                entry_gap_pos = position_entry_price_gap_pct(pos)
                if entry_gap_pos is not None:
                    basis_pnl = basis_pnl_usd(entry_gap_pos, price_gap, pos.notional_usd)
                    pos.last_basis_pnl_usd = basis_pnl

            if ll.price:
                self._sync_mark(pos.long_exchange, pos.long_symbol, ll.price)
            if sl.price:
                self._sync_mark(pos.short_exchange, pos.short_symbol, sl.price)
            gap_txt = "" if price_gap is None else f" | 盘口价差 {price_gap:+.3f}%"
            basis_txt = ("" if basis_pnl is None
                         else f" | 基差浮盈亏(相对入场) ${basis_pnl:+.3f}（未实现，不计入成本）")
            mode_txt = "价差" if pos.mode == "price" else "资费"
            spread_profit_txt = (f" | 价差剩余面值 ${pos.last_spread_profit_usd:+.2f}"
                                 if pos.mode == "price" and pos.last_spread_profit_usd is not None else "")
            self._log(
                f"盯市 {pos.coin}[{mode_txt}]：gap {gap:+.4f}%/8h → APR {apr:,.0f}%{gap_txt} | "
                f"多@{pos.long_exchange} {ll.price}（{ll.rate_8h_pct:+.4f}%/8h） "
                f"空@{pos.short_exchange} {sl.price}（{sl.rate_8h_pct:+.4f}%/8h） | "
                f"时薪 ${pos.funding_hourly_usd:+.4f}/h 下一笔资费 ${pos.next_funding_income_usd:+.4f}"
                f"{spread_profit_txt}{basis_txt} | 累计预估资费 ${pos.funding_est_usd:+.4f}"
            )

    # ------------------------------------------------------------------ 实时费率档
    def _refresh_fees(self, opps: list[Opportunity], now: float) -> None:
        """走交易所接口拿真实 taker 费率档（bps），失败/不支持则保留配置值；按 TTL 刷新。"""
        if self._fee_ts and (now - self._fee_ts) < settings.FEE_REFRESH_S:
            return
        wanted: dict[str, str] = {}
        for o in opps:
            wanted.setdefault(o.long.exchange.lower(), o.long.symbol)
            wanted.setdefault(o.short.exchange.lower(), o.short.symbol)
        for p in self.store.positions:
            wanted.setdefault(p.long_exchange.lower(), p.long_symbol)
            wanted.setdefault(p.short_exchange.lower(), p.short_symbol)
        if not wanted:
            return
        self._fee_ts = now
        changed: list[str] = []
        for ex, sym in wanted.items():
            client = self.clients.get(ex)
            fn = getattr(client, "fee_bps", None)
            if client is None or fn is None:
                continue
            try:
                bps = fn(sym)
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! {ex} 费率档查询失败：{exc}")
                continue
            if not bps or float(bps) <= 0:
                continue
            bps = round(float(bps), 4)
            old = self.fee_bps.get(ex)
            if old is None or abs(bps - float(old)) > 1e-6:
                self.fee_bps[ex] = bps
                changed.append(f"{ex} {('?' if old is None else f'{old:g}')}→{bps:g}bps")
        if changed:
            self.listener.fee_bps = self.fee_bps
            self.policy.fee_bps = self.fee_bps
            self._log("实时费率档更新：" + "，".join(changed))

    # ------------------------------------------------------------------ 开仓前检查
    def _preflight(self, cand: Opportunity, notional: float,
                   released_margin_usd: dict[str, float] | None = None) -> str:
        """开仓前实时复验（fail-closed）：黑名单 → 接口连通 → 盘口与实时跨腿价差/净期望 →
        盘口深度/VWAP 冲击 → 余额是否够保证金（不够=需划转）→ 设杠杆。

        released_margin_usd 仅用于轮换前预检：预计平掉旧仓后各交易所会释放的保证金。
        返回空串=通过。
        """
        if cand.coin.lower() in set(settings.ENTRY_BLACKLIST_COINS):
            return f"{cand.coin} 在手动币种黑名单 ENTRY_BLACKLIST_COINS 中"
        legs = [(cand.long.exchange.lower(), cand.long.symbol), (cand.short.exchange.lower(), cand.short.symbol)]
        if any(sym.lower() in settings.ENTRY_BLACKLIST_SYMBOLS for _ex, sym in legs):
            return f"{cand.coin} 合约在手动黑名单 ENTRY_BLACKLIST_SYMBOLS 中"
        for ex, _sym in legs:
            client = self.clients.get(ex)
            if client is None:
                return f"没有 {ex} 的客户端"
            try:
                ok, msg = client.ping()
            except Exception as exc:  # noqa: BLE001
                ok, msg = False, str(exc)
            if not ok:
                return f"{ex} 接口不通：{msg}"

        # ---------- 实时盘口（缺失时按 ENTRY_REQUIRE_BOOK fail-closed） ----------
        books: dict[str, tuple[float, float]] = {}
        for ex, sym in legs:
            try:
                ba = self.clients[ex].best_bid_ask(sym)
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! {ex} {sym} 盘口查询异常：{exc}")
                ba = None
            bid, ask = (float(ba[0]), float(ba[1])) if ba else (0.0, 0.0)
            if bid > 0 and ask > 0:
                books[ex] = (bid, ask)
            elif settings.ENTRY_REQUIRE_BOOK:
                return f"{ex} {sym} 实时盘口不可用（fail-closed，拒绝开仓）"
            else:
                self._log(f"  ! {ex} {sym} 未取到盘口买卖价（ENTRY_REQUIRE_BOOK=false，跳过实时复验）")

        if settings.MAX_LEG_SPREAD_PCT > 0:
            for ex, sym in legs:
                if ex not in books:
                    continue
                bid, ask = books[ex]
                mid = (bid + ask) / 2.0
                sp = max(0.0, (ask - bid) / mid * 100.0) if mid > 0 else 0.0
                if sp > settings.MAX_LEG_SPREAD_PCT + 1e-9:
                    return (f"{ex} {sym} 盘口价差 {sp:.3f}% > 上限 "
                            f"{settings.MAX_LEG_SPREAD_PCT:g}%（盘口偏薄，拒绝开仓）")

        lx, sx = legs[0][0], legs[1][0]
        if lx in books and sx in books:
            pm_l = float(cand.long.mult or 1.0) or 1.0
            pm_s = float(cand.short.mult or 1.0) or 1.0
            ask_l_coin = books[lx][1] / pm_l
            bid_s_coin = books[sx][0] / pm_s
            live_spread = spread_pct(ask_l_coin, bid_s_coin)
            drift_txt = "信号无价差"
            if cand.price_gap_pct is not None:
                drift = live_spread - float(cand.price_gap_pct)
                drift_txt = f"信号 {cand.price_gap_pct:+.4f}% / 漂移 {drift:+.4f}%"
            mode = cand.mode or "funding"
            live_expected = self.policy.expected_net_pct_with_spread(cand, live_spread)
            min_spread = None
            if mode == "price":
                min_spread = self.policy.min_entry_spread_pct(cand)
                self._log(
                    f"  实时复验 {cand.coin}：价差 {live_spread:+.4f}%（{drift_txt}） | "
                    f"保本下限 {min_spread:+.4f}% | 实时净期望 {live_expected:+.4f}%"
                )
            else:
                scen = basis_scenarios_usd(live_spread, notional)
                self._log(
                    f"  实时复验 {cand.coin}：价差 {live_spread:+.4f}%（{drift_txt}） | "
                    f"基差不计入交易成本（不变 $0 / 收敛至0 ${scen['converge']:+.2f} / "
                    f"顺向 ${scen['favorable']:+.2f}，未实现） | "
                    f"实时净期望 {live_expected:+.4f}%（资费−往返交易成本，基差按不变记0）"
                )
            if (cand.price_gap_pct is not None
                    and settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT > 0
                    and abs(live_spread - float(cand.price_gap_pct))
                    > settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT + 1e-9):
                return (f"实时跨腿价差 {live_spread:+.4f}% 与信号价差 {cand.price_gap_pct:+.4f}% "
                        f"漂移 {abs(live_spread - float(cand.price_gap_pct)):.4f}% > 上限 "
                        f"{settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT:g}%（信号过期/盘口变化，拒绝开仓）")
            if mode == "price":
                if live_spread <= 0:
                    return f"价差模式要求实时多头入场价差 > 0（当前 {live_spread:+.4f}%），拒绝开仓"
                if live_spread <= min_spread + 1e-9 or live_expected <= 0:
                    return (f"实时跨腿价差 {live_spread:+.4f}% 未高于保本下限 {min_spread:+.4f}%"
                            f"（实时净期望 {live_expected:+.4f}% ≤ 0，拒绝开仓）")
            elif live_expected <= 0:
                return (f"实时净期望 {live_expected:+.4f}% ≤ 0（{self.policy.horizon_h:g}h 资费收益"
                        f"不足以覆盖往返交易成本；基差按中性不计入，拒绝开仓）")

            # ---------- 盘口深度 / VWAP 冲击（按整笔目标名义额逐档吃单） ----------
            if settings.ENTRY_DEPTH_CHECK:
                limit = max(1, int(settings.ENTRY_DEPTH_LIMIT))
                max_impact = float(settings.ENTRY_MAX_DEPTH_IMPACT_BPS)
                for (ex, sym, leg), side in (((lx, cand.long.symbol, cand.long), BUY),
                                             ((sx, cand.short.symbol, cand.short), SELL)):
                    try:
                        book = self.clients[ex].order_book(sym, limit=limit)
                    except Exception as exc:  # noqa: BLE001
                        return f"{ex} {sym} 盘口深度查询异常：{str(exc)[:120]}（fail-closed，拒绝开仓）"
                    if not book or not book[0] or not book[1]:
                        return f"{ex} {sym} 盘口深度不可用（fail-closed，拒绝开仓）"
                    top = float(book[1][0][0]) if side == BUY else float(book[0][0][0])
                    if top <= 0:
                        return f"{ex} {sym} 盘口深度最优价无效（拒绝开仓）"
                    # 与分批执行器同一口径换算成该腿「原生下单张数」
                    pm = float(leg.mult or 1.0) or 1.0
                    client = self.clients[ex]
                    if getattr(client, "live", False):
                        try:
                            client.instrument(sym)
                            qm = float(client.contract_mult(sym) or 1.0)
                        except Exception:  # noqa: BLE001
                            qm = 1.0
                    else:
                        qm = pm
                    qm = qm if qm > 0 else 1.0
                    target_native = notional * pm / (top * qm)
                    enough, impact_bps, filled_qty, vwap = depth_vwap_impact_bps(book, side, target_native)
                    if not enough:
                        return (f"{ex} {sym} 盘口深度不足：需 {target_native:g} 张，"
                                f"前 {limit} 档仅 {filled_qty:g} 张（拒绝开仓）")
                    if impact_bps > max_impact + 1e-9:
                        return (f"{ex} {sym} 盘口 VWAP 冲击 {impact_bps:.2f}bps > 上限 "
                                f"{max_impact:g}bps（拒绝开仓）")
                    self._log(f"  深度检查 {ex} {sym}：{side} {target_native:g} 张，"
                              f"VWAP {vwap:.6g}，冲击 {impact_bps:.2f}bps ≤ {max_impact:g}bps")

        margin_need = notional / max(self.leverage, 1e-9)
        need = margin_need * (1.0 + settings.MARGIN_BUFFER_PCT / 100.0)
        extra_map = {str(k).lower(): float(v) for k, v in (released_margin_usd or {}).items()}
        for ex, _sym in legs:
            try:
                avail = float(self.clients[ex].available_usd())
            except Exception as exc:  # noqa: BLE001
                return f"{ex} 余额查询失败：{exc}"
            extra = max(0.0, extra_map.get(ex, 0.0))
            if avail + extra + 1e-9 < need:
                extra_txt = f" + 预计平旧释放 ${extra:.2f}" if extra > 0 else ""
                return (f"{ex} 可用余额 ${avail:.2f}{extra_txt} < 需要 ${need:.2f}"
                        f"（保证金 ${margin_need:.2f}+缓冲 {settings.MARGIN_BUFFER_PCT:g}%）"
                        f" → 余额不足，需划转（请先人工补足；分级减仓后的盈利腿直连划转见强平预防）")
        for ex, sym in legs:
            try:
                ok = self.clients[ex].set_leverage(sym, self.leverage)
            except Exception as exc:  # noqa: BLE001
                ok = False
                self._log(f"  ! {ex} 设置杠杆异常：{exc}")
            if not ok:
                return f"{ex} 设置 {self.leverage:g}x 杠杆失败"
        return ""

    def _rotation_release_estimate(self, pos: Position) -> dict[str, float]:
        """轮换前估算平旧仓在每条腿交易所释放的保证金，仅用于新候选预检。"""
        lev = max(float(pos.leverage or self.leverage or 1.0), 1e-9)
        notional = float(pos.notional_usd or settings.per_leg_notional_usd())
        margin = notional / lev
        out: dict[str, float] = {}
        for ex in (pos.long_exchange.lower(), pos.short_exchange.lower()):
            out[ex] = out.get(ex, 0.0) + margin
        return out

    # ------------------------------------------------------------------ 开仓
    def _open(self, cand: Opportunity, now: float) -> ScaleInReport:
        lx, sx = cand.long.exchange.lower(), cand.short.exchange.lower()
        mode = cand.mode or "funding"
        mode_txt = "价差" if mode == "price" else "资费"
        self._sync_mark(lx, cand.long.symbol, cand.long.price)
        self._sync_mark(sx, cand.short.symbol, cand.short.price)
        notional = settings.per_leg_notional_usd()
        ann_pct = self.policy.annualized_net_pct(cand)
        conv_txt = ""
        if mode == "price" and cand.conv_checked and cand.conv_hours and cand.conv_speed_pct_h:
            conv_txt = (f" | {settings.PRICE_CONV_WINDOW_H:g}h历史收敛：均速 {cand.conv_speed_pct_h:.3f}%/h、"
                        f"缩小频率 {cand.conv_narrow_freq_pct or 0.0:.0f}%、预计 {cand.conv_hours:.1f}h 收敛")
        self._log(
            f"→ 开仓[{mode_txt}] {cand.coin}：多 {lx} {cand.long.symbol} @{cand.long.price}（{cand.long.rate_8h_pct:+.4f}%/8h） / "
            f"空 {sx} {cand.short.symbol} @{cand.short.price}（{cand.short.rate_8h_pct:+.4f}%/8h） | "
            f"费率差 {cand.gap_8h_pct:+.4f}%/8h APR {cand.apr_pct:,.0f}%"
            + (f" 盘口价差 {cand.price_gap_pct:+.3f}%" if cand.price_gap_pct is not None else "")
            + conv_txt
            + f" | 净期望 {self.policy.expected_net_pct(cand):+.3f}% 年化 {ann_pct:,.0f}%"
            + f" | 每腿 ${notional:g}（{self.leverage:g}x，保证金≈${notional / self.leverage:.2f}/边，"
            f"{settings.ENTRY_BATCHES} 批分批）"
        )
        why = self._preflight(cand, notional)
        if why:
            self._log(f"  ✗ 开仓前检查未通过：{why}")
            self.store.set_cooldown(cand.coin, settings.OPEN_FAIL_COOLDOWN_MIN, now)
            return ScaleInReport(state="REJECTED", symbol=cand.coin, long_exchange=lx, short_exchange=sx,
                                 target_notional_usd=notional, detail=why)

        qty_mult: dict[str, float] = {}
        price_mult: dict[str, float] = {}
        for ex, leg in ((lx, cand.long), (sx, cand.short)):
            client = self.clients.get(ex)
            pm = float(leg.mult or 1.0)
            price_mult[ex] = pm if pm > 0 else 1.0
            if client is not None and getattr(client, "live", False):
                try:
                    client.instrument(leg.symbol)
                    qm = float(client.contract_mult(leg.symbol) or 1.0)
                except Exception:  # noqa: BLE001
                    qm = 1.0
            else:
                qm = pm if pm > 0 else 1.0
            qty_mult[ex] = qm if qm > 0 else 1.0
        # 资费仓基差不计入成本，不设绝对价差保本下限（仍保留执行器的相对滑点容忍底线）；
        # 价差仓收敛收益依赖入场价差，继续使用绝对保本下限
        min_spread = self.policy.min_entry_spread_pct(cand) if mode == "price" else None
        report = self.scaled.execute(
            cand.coin, lx, sx, notional,
            symbol_map={lx: cand.long.symbol, sx: cand.short.symbol},
            price_map={lx: cand.long.price, sx: cand.short.price},
            mult_map=qty_mult,
            price_mult_map=price_mult,
            min_spread_pct=min_spread,
        )
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.ok:
            qty_long_n = report.qty_long
            qty_short_n = report.qty_short
            px_l_native = report.avg_price_long or cand.long.price or 0.0
            px_s_native = report.avg_price_short or cand.short.price or 0.0
            pm_l, pm_s = price_mult.get(lx, 1.0), price_mult.get(sx, 1.0)
            px_l = px_l_native / pm_l
            px_s = px_s_native / pm_s
            base_l = report.filled_qty_base_long or report.filled_qty_base
            base_s = report.filled_qty_base_short or report.filled_qty_base
            base_qty = report.filled_qty_base or (base_l + base_s) / 2.0
            filled_notional = report.filled_notional_usd or base_qty * (px_l + px_s) / 2.0
            fee_pct = oneway_fee_pct(lx, sx, self.fee_bps)
            entry_fee = filled_notional * fee_pct / 100.0
            entry_gap = report.avg_spread_pct if report.avg_spread_pct is not None else cand.price_gap_pct
            entry_slip_pct = 2.0 * float(self.policy.slippage_bps) / 100.0
            entry_cost_pct_val = fee_pct + entry_slip_pct
            entry_scen = basis_scenarios_usd(entry_gap, filled_notional)
            next_income = next_funding_income_usd(
                long_rate_8h_pct=cand.long.rate_8h_pct,
                short_rate_8h_pct=cand.short.rate_8h_pct,
                notional_usd=filled_notional,
                long_next_ts=float(cand.long.next_funding_ts or 0.0),
                short_next_ts=float(cand.short.next_funding_ts or 0.0),
                long_interval_h=float(cand.long.funding_interval_h or 8.0),
                short_interval_h=float(cand.short.funding_interval_h or 8.0),
                now=now,
            )
            pos = Position(
                id=f"pos-{cand.coin}-{int(now)}",
                coin=cand.coin.upper(),
                mode=mode,
                long_exchange=lx, long_symbol=cand.long.symbol,
                short_exchange=sx, short_symbol=cand.short.symbol,
                qty=base_qty, qty_long=qty_long_n, qty_short=qty_short_n,
                qty_long_base=base_l, qty_short_base=base_s,
                qty_mult_long=qty_mult.get(lx, 1.0), qty_mult_short=qty_mult.get(sx, 1.0),
                next_funding_long_ts=float(cand.long.next_funding_ts or 0.0),
                next_funding_short_ts=float(cand.short.next_funding_ts or 0.0),
                funding_interval_long_h=float(cand.long.funding_interval_h or 8.0),
                funding_interval_short_h=float(cand.short.funding_interval_h or 8.0),
                entry_funding_interval_long_h=float(cand.long.funding_interval_h or 8.0),
                entry_funding_interval_short_h=float(cand.short.funding_interval_h or 8.0),
                notional_usd=filled_notional, entry_ts=now,
                entry_price_long=px_l, entry_price_short=px_s,
                price_mult_long=pm_l, price_mult_short=pm_s,
                entry_gap_8h_pct=cand.gap_8h_pct, entry_apr_pct=cand.apr_pct,
                entry_price_gap_pct=entry_gap,
                entry_fee_usd=entry_fee,
                entry_cost_pct=entry_cost_pct_val,
                cost_model=2,
                leverage=self.leverage,
                entry_batches=report.filled_batches,
                last_gap_8h_pct=cand.gap_8h_pct, last_apr_pct=cand.apr_pct,
                last_long_rate_8h_pct=cand.long.rate_8h_pct,
                last_short_rate_8h_pct=cand.short.rate_8h_pct,
                funding_hourly_usd=funding_hourly_usd(cand.long.rate_8h_pct,
                                                      cand.short.rate_8h_pct, filled_notional),
                next_funding_income_usd=next_income,
                last_spread_profit_usd=(px_s - px_l) * base_qty,
                last_price_gap_pct=report.avg_spread_pct,
                price_low_funding_streak=0,
                last_quote_ts=now, last_monitor_ts=now, funding_accrued_until=now,
                note=f"分批 {report.filled_batches}/{len(report.batches)}",
                orig_qty_base=base_qty,
                orig_notional_usd=filled_notional,
            )
            self.store.add_position(pos)
            self.store.bump("opens", now)
            usd_l = report.filled_notional_long_usd or filled_notional
            usd_s = report.filled_notional_short_usd or filled_notional
            self._log(f"  ✓ 已建仓 {pos.coin} 多 {base_l:g} 币(${usd_l:.2f}) / 空 {base_s:g} 币(${usd_s:.2f}) "
                      f"每腿名义≈${filled_notional:.2f} 均价价差 {entry_gap if entry_gap is not None else 0:+.4f}% "
                      f"入场费≈${entry_fee:.3f}（预估），开仓交易成本≈${filled_notional * entry_cost_pct_val / 100.0:.3f}"
                      f"（{entry_cost_pct_val:.3f}%，仅两腿taker+滑点；基差不计入成本） | "
                      f"基差情景（未实现）：不变 $0 / 收敛至0 ${entry_scen['converge']:+.2f} / "
                      f"顺向 ${entry_scen['favorable']:+.2f}")
            return report

        if report.state == UNCERTAIN:
            self.store.halt(f"开仓 {cand.coin} 下单结果不明（禁止自动重试，需人工对账）：{report.detail}")
            self._log("  ❗下单结果不明，已停止后续批次且引擎停机，需人工核对交易所实际持仓/挂单后处理")
            self._notify(f"开仓 {cand.coin} 下单结果不明，引擎停机", key=f"open-uncertain-{cand.coin}",
                         level="CRITICAL")
            return report

        if report.state == NAKED:
            self.store.halt(f"开仓 {cand.coin} 出现裸仓：{report.detail}")
            self._log("  ❗出现裸仓，引擎停机，需人工处理")
            self._notify(f"开仓 {cand.coin} 出现裸仓，引擎停机：{report.detail}",
                         key=f"open-naked-{cand.coin}", level="CRITICAL")
            return report

        self.store.set_cooldown(cand.coin, settings.OPEN_FAIL_COOLDOWN_MIN, now)
        self._log(f"  ✗ 未建仓（{report.state}），{cand.coin} 冷却 {settings.OPEN_FAIL_COOLDOWN_MIN:g} 分钟")
        return report

    # ------------------------------------------------------------------ 平仓
    def _close(self, pos: Position, now: float, reason: str) -> CloseReport:
        self._log(
            f"→ 平仓 {pos.coin}：多 {pos.long_exchange} {pos.long_symbol} / "
            f"空 {pos.short_exchange} {pos.short_symbol} | 原因：{reason}"
        )
        report = self.executor.close_position(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol
        )
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.closed:
            self._realize(pos, report, now, reason)
            self.store.remove_position(pos.id)
            self.store.set_cooldown(pos.coin, settings.COOLDOWN_MIN, now)
            self.store.bump("closes", now)
            self._log(f"  ✓ {pos.coin} 已平仓，冷却 {settings.COOLDOWN_MIN:g} 分钟")
        elif report.state == CLOSE_NAKED:
            pos.status = "CLOSE_NAKED"
            pos.note = f"平仓残余 多 {report.residual_long:+g} / 空 {report.residual_short:+g}"
            self.store.halt(f"{pos.coin} 平仓未完成：{report.detail}")
            self._log("  ❗平仓未完成有残余仓位，引擎停机，需人工处理")
            self._notify(f"平仓未完成 {pos.coin} 出现残余仓位，引擎停机：{report.detail}",
                         key=f"close-naked-{pos.coin}", level="CRITICAL")
        else:
            self._log(f"  ✗ 平仓未执行（{report.state}）：{report.detail}")
        return report

    def _realize(self, pos: Position, report: CloseReport, now: float, reason: str) -> None:
        ql = pos.qty_long or abs(pos.qty)
        qs = pos.qty_short or abs(pos.qty)
        pm_l = pos.price_mult_long or 1.0
        pm_s = pos.price_mult_short or 1.0

        def exit_avg(exchange: str, symbol: str, primary, fallback: float) -> float:
            fills: list[tuple[float, float]] = []
            if primary is not None and primary.filled_qty and primary.avg_price:
                fills.append((float(primary.filled_qty), float(primary.avg_price)))
            for r in report.retries:
                if (r.ok and r.filled_qty and r.avg_price
                        and r.exchange.lower() == exchange.lower() and r.symbol == symbol):
                    fills.append((float(r.filled_qty), float(r.avg_price)))
            total = sum(q for q, _ in fills)
            if total <= 0:
                return fallback
            return sum(q * p for q, p in fills) / total

        exit_l_native = exit_avg(pos.long_exchange, pos.long_symbol, report.long_close, pos.entry_price_long * pm_l)
        exit_s_native = exit_avg(pos.short_exchange, pos.short_symbol, report.short_close, pos.entry_price_short * pm_s)
        exit_l = exit_l_native / pm_l
        exit_s = exit_s_native / pm_s
        base_l = pos.qty_long_base or pos.qty or abs(pos.qty_long)
        base_s = pos.qty_short_base or pos.qty or abs(pos.qty_short)
        price_pnl = (exit_l - pos.entry_price_long) * base_l + (pos.entry_price_short - exit_s) * base_s
        exit_notional = (base_l * exit_l + base_s * exit_s) / 2.0
        exit_fee = exit_notional * oneway_fee_pct(pos.long_exchange, pos.short_exchange, self.fee_bps) / 100.0
        fee_total = pos.entry_fee_usd + exit_fee
        total = price_pnl - fee_total + pos.funding_est_usd
        entry_gap = position_entry_price_gap_pct(pos)
        exit_gap = ((exit_s - exit_l) / exit_l * 100.0) if exit_l > 0 else None
        trade = {
            "id": pos.id,
            "coin": pos.coin,
            "mode": pos.mode,
            "long_exchange": pos.long_exchange,
            "short_exchange": pos.short_exchange,
            "opened_at": round(pos.entry_ts, 1),
            "closed_at": round(now, 1),
            "held_min": round((now - pos.entry_ts) / 60.0, 2),
            "entry_gap_8h_pct": round(pos.entry_gap_8h_pct, 5),
            "last_gap_8h_pct": round(pos.last_gap_8h_pct, 5),
            "entry_apr_pct": round(pos.entry_apr_pct, 1),
            "live_apr_pct": round(pos.last_apr_pct, 1),
            "entry_price_gap_pct": (None if entry_gap is None else round(entry_gap, 5)),
            "entry_cost_pct": round(float(pos.entry_cost_pct or 0.0), 5),
            "cost_model": int(getattr(pos, "cost_model", 1)),
            "exit_price_gap_pct": (None if exit_gap is None else round(exit_gap, 5)),
            "entry_price_long": pos.entry_price_long,
            "exit_price_long": exit_l,
            "entry_price_short": pos.entry_price_short,
            "exit_price_short": exit_s,
            "price_pnl_usd": round(price_pnl, 5),
            "fee_usd": round(fee_total, 5),
            "funding_est_usd": round(pos.funding_est_usd, 5),
            "total_est_usd": round(total, 5),
            "reason": reason,
        }
        self.store.record_trade(trade)
        self._log(
            f"  $ 已实现（预估）{pos.coin}：基差/价差 {price_pnl:+.4f} + 资费 {pos.funding_est_usd:+.4f} "
            f"− 手续费 {fee_total:.4f} = {total:+.4f} USD | 持有 {(now - pos.entry_ts) / 60.0:.1f} 分钟"
        )

    # ------------------------------------------------------------------ 强平预防：分级减仓 / 划转 / 恢复
    def _log_periodic(self, key: str, msg: str, now: float) -> None:
        prev = self._restore_log.get(key)
        every = max(1.0, float(settings.MONITOR_LOG_EVERY_S))
        if prev is not None and (now - prev[1]) < every:
            return
        self._restore_log[key] = (msg, now)
        self._log(msg)

    def _process_transfers(self, now: float) -> bool:
        """推进所有进行中的直连划转任务；任何异常都不影响 5s 风控巡检。"""
        changed = False
        for task in list(self.store.transfers):
            state = task.get("state")
            if state not in TRANSFER_ACTIVE_STATES:
                continue
            before = state
            was_ambiguous = bool(task.get("ambiguous"))
            try:
                did = self.funding.process_task(task, now, persist=self.store.save)
            except Exception as exc:  # noqa: BLE001
                task["last_error"] = f"状态机异常：{exc}"
                self._log(f"  ! 划转任务 {task.get('id')} 处理异常（不影响风控，下轮重试）：{exc}")
                did = False
            after = task.get("state")
            is_ambiguous = bool(task.get("ambiguous"))
            if did or after != before:
                changed = True
                amt = float(task.get("amount_usd") or 0.0)
                net = float(task.get("net_amount") or task.get("net_est_usd") or 0.0)
                msg = (f"划转 {task.get('id')} [{before}→{after}] "
                       f"{task.get('source_exchange')}→{task.get('dest_exchange')} "
                       f"${amt:.2f}（净≈${net:.2f}，网络 {task.get('network')}）")
                if task.get("last_error"):
                    msg += f" | {task['last_error']}"
                self._log("  " + msg)
            tid = task.get("id")
            route = f"{task.get('source_exchange')}→{task.get('dest_exchange')} ${float(task.get('amount_usd') or 0.0):.2f}"
            if is_ambiguous and not was_ambiguous:
                self._notify(
                    f"划转结果不明 {tid}（{route}）：{task.get('last_error') or '提现结果无法确认'}；"
                    f"禁止自动重试，需人工核对提现记录/余额",
                    key=f"transfer-ambiguous-{tid}", level="CRITICAL",
                )
            elif after in (TRANSFER_FAILED, TRANSFER_SKIPPED) and after != before:
                lvl = "CRITICAL" if after == TRANSFER_FAILED else "WARN"
                self._notify(
                    f"划转 {after} {tid}（{route}）：{task.get('last_error') or '未执行'}",
                    key=f"transfer-{after}-{tid}", level=lvl,
                )
        if changed:
            try:
                self.store.save()
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! 保存划转状态失败：{exc}")
        return changed

    def _delever_policy_block(self) -> str:
        """减仓/划转/等待恢复期间暂停常规交易决策；划转明确失败或跳过时允许策略管理剩余仓位。"""
        parts: list[str] = []
        for pos in self.store.positions:
            tasks = [t for t in self.store.transfers if t.get("position_id") == pos.id]
            active = [t for t in tasks if t.get("state") in TRANSFER_ACTIVE_STATES]
            if active:
                t = active[-1]
                parts.append(
                    f"{pos.coin} 直连划转 {t.get('state')}（{t.get('source_exchange')}→"
                    f"{t.get('dest_exchange')}）"
                )
            elif pos.delever_active:
                hazard = [t for t in tasks
                          if t.get("ambiguous")
                          or (t.get("state") == TRANSFER_FAILED and t.get("withdraw_id"))]
                if hazard:
                    t = hazard[-1]
                    parts.append(
                        f"{pos.coin} 划转结果不明/提现已提交后失败（{t.get('state')}），"
                        f"需人工核对，禁止自动恢复与常规调仓"
                    )
                elif tasks and all(t.get("state") == TRANSFER_COMPLETED for t in tasks):
                    parts.append(f"{pos.coin} 分级减仓后等待风险稳定/恢复仓位")
                elif not tasks:
                    parts.append(f"{pos.coin} 分级减仓恢复待处理")
        return "；".join(parts)

    @staticmethod
    def _set_liq_baseline(pos: Position, chk: HedgeCheck | None, *, force: bool = False) -> bool:
        changed = False
        if pos.orig_qty_base <= 0:
            pos.orig_qty_base = float(pos.qty or (pos.qty_long_base + pos.qty_short_base) / 2.0 or 0.0)
            changed = True
        if pos.orig_notional_usd <= 0:
            pos.orig_notional_usd = float(pos.notional_usd or 0.0)
            changed = True
        if force:
            new_l = (float(chk.liq_dist_long_pct)
                     if chk is not None and chk.liq_dist_long_pct is not None and chk.liq_dist_long_pct > 0
                     else 0.0)
            new_s = (float(chk.liq_dist_short_pct)
                     if chk is not None and chk.liq_dist_short_pct is not None and chk.liq_dist_short_pct > 0
                     else 0.0)
            if (abs(new_l - pos.init_liq_dist_long_pct) > 1e-9
                    or abs(new_s - pos.init_liq_dist_short_pct) > 1e-9):
                changed = True
            pos.init_liq_dist_long_pct = new_l
            pos.init_liq_dist_short_pct = new_s
        else:
            if (pos.init_liq_dist_long_pct <= 0 and chk is not None
                    and chk.liq_dist_long_pct is not None and chk.liq_dist_long_pct > 0):
                pos.init_liq_dist_long_pct = float(chk.liq_dist_long_pct)
                changed = True
            if (pos.init_liq_dist_short_pct <= 0 and chk is not None
                    and chk.liq_dist_short_pct is not None and chk.liq_dist_short_pct > 0):
                pos.init_liq_dist_short_pct = float(chk.liq_dist_short_pct)
                changed = True
        return changed

    @staticmethod
    def _liq_consumed(pos: Position, chk: HedgeCheck) -> tuple[float | None, float | None, float | None, str]:
        """每腿强平缓冲消耗比例（%）= (1 - 当前强平距离/初始强平距离) × 100。"""
        cl = cs = None
        if pos.init_liq_dist_long_pct > 0 and chk.liq_dist_long_pct is not None:
            cl = (1.0 - float(chk.liq_dist_long_pct) / pos.init_liq_dist_long_pct) * 100.0
        if pos.init_liq_dist_short_pct > 0 and chk.liq_dist_short_pct is not None:
            cs = (1.0 - float(chk.liq_dist_short_pct) / pos.init_liq_dist_short_pct) * 100.0
        max_cons: float | None = None
        leg = ""
        for val, label in ((cl, "多腿"), (cs, "空腿")):
            if val is not None and (max_cons is None or val > max_cons):
                max_cons, leg = val, label
        return cl, cs, max_cons, leg

    def _apply_partial_close(self, pos: Position, rep: PartialCloseReport, now: float,
                             reason: str, step: int, chk: HedgeCheck) -> dict:
        """把一次双腿部分平仓落账：已平部分记入交易，剩余仓位按比例拆分手继费/资费。"""
        pm_l = pos.price_mult_long or 1.0
        pm_s = pos.price_mult_short or 1.0
        lx, sx = pos.long_exchange.lower(), pos.short_exchange.lower()
        closed_l = max(0.0, float(rep.closed_base_long))
        closed_s = max(0.0, float(rep.closed_base_short))
        rem_l = max(0.0, float(rep.remaining_base_long))
        rem_s = max(0.0, float(rep.remaining_base_short))
        before_l, before_s = rem_l + closed_l, rem_s + closed_s
        ref_before = (before_l + before_s) / 2.0
        closed_ref = (closed_l + closed_s) / 2.0
        frac = min(1.0, closed_ref / ref_before) if ref_before > 0 else 0.0

        exit_l = (float(rep.avg_price_long) / pm_l if rep.avg_price_long > 0
                  else (pos.entry_price_long or 0.0))
        exit_s = (float(rep.avg_price_short) / pm_s if rep.avg_price_short > 0
                  else (pos.entry_price_short or 0.0))
        if exit_l <= 0:
            exit_l = pos.entry_price_long or 0.0
        if exit_s <= 0:
            exit_s = pos.entry_price_short or 0.0
        pnl_l = (exit_l - pos.entry_price_long) * closed_l
        pnl_s = (pos.entry_price_short - exit_s) * closed_s

        fee_l_bps = float(self.fee_bps.get(lx, settings.TAKER_FEE_BPS.get(lx, 6.0)))
        fee_s_bps = float(self.fee_bps.get(sx, settings.TAKER_FEE_BPS.get(sx, 6.0)))
        exit_fee_l = closed_l * exit_l * fee_l_bps / 1e4
        exit_fee_s = closed_s * exit_s * fee_s_bps / 1e4
        entry_fee_alloc = max(0.0, pos.entry_fee_usd) * frac
        funding_alloc = pos.funding_est_usd * frac
        usd_l, usd_s = closed_l * exit_l, closed_s * exit_s
        share_l = usd_l / (usd_l + usd_s) if (usd_l + usd_s) > 0 else 0.5
        entry_fee_l = entry_fee_alloc * share_l
        entry_fee_s = entry_fee_alloc * (1.0 - share_l)
        net_l = pnl_l - exit_fee_l - entry_fee_l
        net_s = pnl_s - exit_fee_s - entry_fee_s
        fee_total = entry_fee_alloc + exit_fee_l + exit_fee_s
        price_pnl = pnl_l + pnl_s
        total = price_pnl - fee_total + funding_alloc

        trace = {
            "id": pos.id, "kind": "partial_delever", "delever_step": step,
            "coin": pos.coin, "mode": pos.mode,
            "long_exchange": pos.long_exchange, "short_exchange": pos.short_exchange,
            "opened_at": round(pos.entry_ts, 1), "closed_at": round(now, 1),
            "held_min": round((now - pos.entry_ts) / 60.0, 2),
            "closed_base": round(closed_ref, 12),
            "closed_base_long": round(closed_l, 12), "closed_base_short": round(closed_s, 12),
            "remaining_base": round((rem_l + rem_s) / 2.0, 12),
            "entry_price_long": pos.entry_price_long, "exit_price_long": exit_l,
            "entry_price_short": pos.entry_price_short, "exit_price_short": exit_s,
            "price_pnl_long_usd": round(pnl_l, 5), "price_pnl_short_usd": round(pnl_s, 5),
            "price_pnl_usd": round(price_pnl, 5),
            "fee_usd": round(fee_total, 5),
            "funding_est_usd": round(funding_alloc, 5),
            "net_leg_pnl_long_usd": round(net_l, 5),
            "net_leg_pnl_short_usd": round(net_s, 5),
            "total_est_usd": round(total, 5),
            "reason": f"分级减仓第{step}次：{reason}",
        }
        self.store.record_trade(trace)

        # 选择盈利腿 → 亏损腿直连划转
        if net_l > 0 and net_s < 0:
            source_ex, dest_ex, amount = lx, sx, net_l
        elif net_s > 0 and net_l < 0:
            source_ex, dest_ex, amount = sx, lx, net_s
        else:
            source_ex, dest_ex = (lx, sx) if net_l >= net_s else (sx, lx)
            amount = 0.0

        # 更新剩余仓位（入场均价不变；手续费/已计资费按已平比例拆分）
        pos.entry_fee_usd = max(0.0, pos.entry_fee_usd - entry_fee_alloc)
        pos.funding_est_usd = pos.funding_est_usd - funding_alloc
        pos.qty_long = rep.remaining_base_long / (pos.qty_mult_long or pm_l or 1.0)
        pos.qty_short = rep.remaining_base_short / (pos.qty_mult_short or pm_s or 1.0)
        pos.qty_long_base = rem_l
        pos.qty_short_base = rem_s
        pos.qty = (rem_l + rem_s) / 2.0
        mark_l_coin = (float(chk.mark_long) / pm_l) if chk.mark_long else None
        mark_s_coin = (float(chk.mark_short) / pm_s) if chk.mark_short else None
        ref_price = ((mark_l_coin + mark_s_coin) / 2.0
                     if mark_l_coin and mark_s_coin else (exit_l + exit_s) / 2.0)
        if ref_price > 0:
            pos.notional_usd = pos.qty * ref_price
        if mark_l_coin and mark_s_coin:
            pos.last_spread_profit_usd = (mark_s_coin - mark_l_coin) * pos.qty
        pos.delever_active = True
        pos.delever_steps = step
        pos.last_delever_ts = now
        pos.last_restore_attempt_ts = 0.0
        pos.status = "OPEN"
        pos.note = f"分级减仓 {step} 次：已平 {closed_ref:g} 币/腿，剩余 {pos.qty:g} 币/腿"

        return {
            "closed_l": closed_l, "closed_s": closed_s,
            "remaining_l": rem_l, "remaining_s": rem_s,
            "exit_l": exit_l, "exit_s": exit_s,
            "pnl_l": pnl_l, "pnl_s": pnl_s,
            "net_l": net_l, "net_s": net_s,
            "price_pnl": price_pnl, "fee_total": fee_total,
            "funding_alloc": funding_alloc, "total": total,
            "source_exchange": source_ex, "dest_exchange": dest_ex,
            "amount": max(0.0, amount), "frac": frac,
        }

    def _create_delever_transfer(self, pos: Position, now: float, info: dict,
                                 step: int, trigger_consumed_pct: float | None) -> dict | None:
        for t in self.store.transfers:
            if t.get("position_id") == pos.id and t.get("delever_step") == step:
                return t
        for t in self.store.transfers:
            if t.get("position_id") != pos.id:
                continue
            if t.get("ambiguous") or (t.get("withdraw_id") and t.get("state") == TRANSFER_FAILED):
                self._log_periodic(
                    f"{pos.id}:trblock",
                    f"  ! {pos.coin} 存在状态不明/已提交后失败的提现任务，禁止重复提现与自动恢复"
                    f"（需人工核对）；保持当前减仓仓位",
                    now,
                )
                return None
        task = self.funding.create_task(
            position_id=pos.id, coin=pos.coin,
            source_exchange=info["source_exchange"], dest_exchange=info["dest_exchange"],
            amount_usd=info["amount"], now=now,
            reason=(f"分级减仓第{step}次：{info['source_exchange']} 盈利腿净利 "
                    f"${info['amount']:.4f} → {info['dest_exchange']} 补保证金"),
        )
        task["delever_step"] = step
        task["trigger_consumed_pct"] = float(trigger_consumed_pct or 0.0)
        self.store.transfers.append(task)
        self.store.save()
        msg = (f"→ 直连划转[{pos.coin} 第{step}次]：{task.get('source_exchange')}→{task.get('dest_exchange')} "
               f"${float(task.get('amount_usd') or 0):.4f}（预估费 ${float(task.get('fee_est_usd') or 0):.2f}，"
               f"净 ${float(task.get('net_est_usd') or 0):.2f}，网络 {task.get('network')}）状态 {task.get('state')}")
        if task.get("last_error"):
            msg += f" | {task['last_error']}"
        self._log(msg)
        return task

    def _delever_partial(self, pos: Position, chk: HedgeCheck, now: float,
                         consumed_info: tuple[float | None, float | None, float | None, str]):
        max_cons = consumed_info[2] or 0.0
        leg = consumed_info[3]
        step = pos.delever_steps + 1
        lx, sx = pos.long_exchange.lower(), pos.short_exchange.lower()
        pm_l, pm_s = pos.price_mult_long or 1.0, pos.price_mult_short or 1.0
        m_l = pos.qty_mult_long or pm_l
        m_s = pos.qty_mult_short or pm_s
        self._log(
            f"⚠ 强平预防触发 {pos.coin}：{leg}强平缓冲消耗 {max_cons:.1f}% ≥ "
            f"{settings.DELEVER_TRIGGER_CONSUMED_PCT:g}%（初始距离 多 {pos.init_liq_dist_long_pct:.2f}%/"
            f"空 {pos.init_liq_dist_short_pct:.2f}%，当前 多 {chk.liq_dist_long_pct if chk.liq_dist_long_pct is not None else float('nan'):.2f}%/"
            f"空 {chk.liq_dist_short_pct if chk.liq_dist_short_pct is not None else float('nan'):.2f}%）"
            f" → 两腿同步 reduce-only 减仓 {settings.DELEVER_CLOSE_PCT:g}%（第 {step}/{settings.DELEVER_MAX_STEPS} 次）"
        )
        self._notify(
            f"分级减仓触发 {pos.coin}：{leg}强平缓冲消耗 {max_cons:.1f}%（第 {step}/"
            f"{settings.DELEVER_MAX_STEPS} 次，两腿同步减 {settings.DELEVER_CLOSE_PCT:g}%）",
            key=f"delever-{pos.coin}-{step}", level="CRITICAL",
        )
        try:
            rep = self.executor.close_partial(
                pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
                close_fraction=settings.DELEVER_CLOSE_PCT / 100.0,
                qty_mult_long=m_l, qty_mult_short=m_s,
                fallback_price_long=chk.mark_long, fallback_price_short=chk.mark_short,
            )
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 分级减仓执行异常：{exc}（保留原仓，风控继续）")
            pos.last_delever_ts = now
            return "failed", None, None
        self._log("  " + rep.summary().replace("\n", "\n  "))

        if rep.state == PARTIAL_CLOSED:
            info = self._apply_partial_close(pos, rep, now, "强平缓冲消耗", step, chk)
            fresh = self.monitor.check(pos, now)
            self._set_liq_baseline(pos, fresh, force=True)
            self._log(
                f"  减仓后剩余 多 {info['remaining_l']:g}/空 {info['remaining_s']:g} 币，"
                f"每腿名义≈${pos.notional_usd:.2f}；本步预估 价差 ${info['price_pnl']:+.4f} − 费 "
                f"${info['fee_total']:.4f} + 资费 ${info['funding_alloc']:+.4f} = ${info['total']:+.4f} USD | "
                f"两腿净利 多 ${info['net_l']:+.4f} / 空 ${info['net_s']:+.4f}"
            )
            self._log(
                f"  强平基线已按减仓后重置：多 {pos.init_liq_dist_long_pct:.2f}% / "
                f"空 {pos.init_liq_dist_short_pct:.2f}%"
            )
            self._create_delever_transfer(pos, now, info, step, max_cons)
            self._process_transfers(now)
            self.store.save()
            return "delevered", rep, None

        if rep.state == PARTIAL_NAKED:
            self._apply_partial_close(pos, rep, now, "强平缓冲消耗（两腿成交不齐）", step, chk)
            pos.last_delever_ts = now
            pos.status = "PARTIAL_NAKED"
            self._log(
                f"  ❗分级减仓两腿成交不齐（多平 {rep.closed_base_long:g}/空平 {rep.closed_base_short:g} 币，"
                f"剩余 多 {rep.remaining_base_long:g}/空 {rep.remaining_base_short:g} 币），立即全平残余"
            )
            self._notify(
                f"分级减仓两腿成交不齐 {pos.coin}（多平 {rep.closed_base_long:g}/空平 "
                f"{rep.closed_base_short:g} 币，剩余 多 {rep.remaining_base_long:g}/空 "
                f"{rep.remaining_base_short:g} 币），立即全平残余",
                key=f"delever-partial-naked-{pos.coin}-{step}", level="CRITICAL",
            )
            crep = self._emergency_close(
                pos, now,
                f"分级减仓成交不齐（残余 多 {rep.remaining_base_long:g}/空 {rep.remaining_base_short:g} 币）",
                chk,
            )
            return "partial_naked", rep, crep

        pos.last_delever_ts = now
        if rep.state == PARTIAL_FAILED:
            self._log(
                f"  ! 分级减仓未成交：{rep.detail}；原仓保留，"
                f"{settings.DELEVER_RETRY_S:g}s 后重试（风控继续）"
            )
        else:
            self._log(f"  ! 分级减仓未执行（{rep.state}）：{rep.detail}")
        return "failed", rep, None

    def _maybe_restore(self, pos: Position, now: float, chk: HedgeCheck,
                       consumed_pct: float | None):
        if not settings.DELEVER_RESTORE_ENABLED:
            self._log_periodic(f"{pos.id}:restore_off",
                               f"分级减仓恢复已关闭：{pos.coin} 保持当前减仓仓位", now)
            return None
        tasks = [t for t in self.store.transfers if t.get("position_id") == pos.id]
        if not tasks:
            self._log_periodic(f"{pos.id}:restore_notask",
                               f"分级减仓恢复等待：{pos.coin} 尚无对应划转任务记录，暂不恢复", now)
            return None
        if any(t.get("state") in TRANSFER_ACTIVE_STATES for t in tasks):
            return None   # 进行中的任务由 _process_transfers 推进并记录状态变化
        bad = [t for t in tasks if t.get("state") != TRANSFER_COMPLETED]
        if bad:
            last = bad[-1]
            self._log_periodic(
                f"{pos.id}:restore_block",
                f"分级减仓恢复搁置：{pos.coin} 存在未完成的划转任务"
                f"（{last.get('state')}：{last.get('last_error')}）；保持当前减仓仓位，"
                f"不强行恢复（需人工处理）",
                now,
            )
            return None
        if consumed_pct is None:
            self._log_periodic(f"{pos.id}:restore_nobase",
                               f"分级减仓恢复等待：{pos.coin} 缺少强平距离基线，暂不恢复", now)
            return None
        if consumed_pct > settings.DELEVER_RESTORE_MAX_CONSUMED_PCT:
            self._log_periodic(
                f"{pos.id}:restore_risk",
                f"分级减仓恢复等待：{pos.coin} 强平缓冲仍消耗 {consumed_pct:.1f}% > "
                f"{settings.DELEVER_RESTORE_MAX_CONSUMED_PCT:g}%（风险未稳定），暂不恢复",
                now,
            )
            return None
        completed_ts = max(float(t.get("completed_ts") or 0.0) for t in tasks)
        ref_ts = max(float(pos.last_delever_ts or 0.0), completed_ts)
        wait_left = settings.DELEVER_RESTORE_STABLE_S - (now - ref_ts)
        if wait_left > 0:
            self._log_periodic(
                f"{pos.id}:restore_wait",
                f"分级减仓恢复等待：{pos.coin} 资金已到账，风险稳定观察中（约 {wait_left:.0f}s 后恢复）",
                now,
            )
            return None
        if (pos.last_restore_attempt_ts > 0
                and now - pos.last_restore_attempt_ts < settings.DELEVER_RESTORE_RETRY_S):
            return None
        return self._restore_position(pos, chk, now)

    def _restore_position(self, pos: Position, chk: HedgeCheck, now: float):
        """资金到账且风险稳定后，按 5x/可用保证金恢复原目标名义，保持两腿币数一致。"""
        lx, sx = pos.long_exchange.lower(), pos.short_exchange.lower()
        c_l, c_s = self.clients.get(lx), self.clients.get(sx)
        if c_l is None or c_s is None:
            self._log_periodic(f"{pos.id}:restore_noclient",
                               f"分级减仓恢复跳过：{pos.coin} 缺少客户端 {lx}/{sx}", now)
            return None
        pm_l, pm_s = pos.price_mult_long or 1.0, pos.price_mult_short or 1.0
        m_l = pos.qty_mult_long or pm_l
        m_s = pos.qty_mult_short or pm_s
        mark_l_coin = (float(chk.mark_long) / pm_l) if chk.mark_long else (pos.entry_price_long or 0.0)
        mark_s_coin = (float(chk.mark_short) / pm_s) if chk.mark_short else (pos.entry_price_short or 0.0)
        if mark_l_coin <= 0 or mark_s_coin <= 0:
            self._log_periodic(f"{pos.id}:restore_nomark",
                               f"分级减仓恢复跳过：{pos.coin} 缺少有效标记价", now)
            pos.last_restore_attempt_ts = now
            return None
        ref_price = (mark_l_coin + mark_s_coin) / 2.0
        try:
            ql_before = abs(float(c_l.position_qty(pos.long_symbol)))
            qs_before = abs(float(c_s.position_qty(pos.short_symbol)))
        except Exception as exc:  # noqa: BLE001
            self._log_periodic(f"{pos.id}:restore_qtyerr",
                               f"分级减仓恢复跳过：{pos.coin} 持仓查询失败：{exc}", now)
            pos.last_restore_attempt_ts = now
            return None
        cur_base_l, cur_base_s = ql_before * m_l, qs_before * m_s
        cur_base = (cur_base_l + cur_base_s) / 2.0
        if cur_base <= 0:
            self._log_periodic(f"{pos.id}:restore_zero",
                               f"分级减仓恢复跳过：{pos.coin} 当前两腿持仓为 0，需人工对账", now)
            return None
        orig_base = pos.orig_qty_base if pos.orig_qty_base > 0 else cur_base
        orig_notional = pos.orig_notional_usd if pos.orig_notional_usd > 0 else pos.notional_usd
        cur_notional = cur_base * ref_price
        cap_notional = max(0.0, orig_notional - cur_notional)
        lev = max(float(self.leverage or pos.leverage or 1.0), 1e-9)
        buf = 1.0 + max(0.0, float(settings.MARGIN_BUFFER_PCT)) / 100.0

        def _avail(client) -> float:
            try:
                return max(0.0, float(client.available_usd()))
            except Exception:  # noqa: BLE001
                return 0.0

        avail_l, avail_s = _avail(c_l), _avail(c_s)
        cap_avail = min(avail_l, avail_s) * lev / buf
        if cur_notional + 1e-9 >= orig_notional:
            # 价格反向上涨后剩余名义已达到/超过原目标，无需再加仓，直接结束本轮减仓恢复
            pos.delever_active = False
            pos.delever_steps = 0
            pos.last_delever_restore_ts = now
            pos.last_restore_attempt_ts = 0.0
            pos.note = f"分级减仓结束：剩余名义 ${cur_notional:.2f} 已达原目标 ${orig_notional:.2f}，无需加仓"
            try:
                fresh = self.monitor.check(pos, now)
            except Exception:  # noqa: BLE001
                fresh = None
            self._set_liq_baseline(pos, fresh, force=True)
            pos.last_monitor_ts = now
            self.store.save()
            self._log(
                f"  ✓ 分级减仓恢复完成（无需加仓）：{pos.coin} 剩余 多 {cur_base_l:g}/空 {cur_base_s:g} 币，"
                f"每腿名义≈${cur_notional:.2f} 已达原目标 ${orig_notional:.2f}；强平基线已重置"
            )
            self._notify(f"分级减仓恢复完成 {pos.coin}：剩余名义 ${cur_notional:.2f} 已达原目标，"
                         f"无需加仓，持仓恢复正常", key=f"restore-done-{pos.coin}", level="INFO")
            return None
        budget = min(cap_notional, cap_avail)
        if budget < settings.DELEVER_RESTORE_MIN_USD or budget <= 0:
            self._log_periodic(
                f"{pos.id}:restore_small",
                f"分级减仓恢复跳过：{pos.coin} 可恢复名义额 ${budget:.2f} < 最小 "
                f"${settings.DELEVER_RESTORE_MIN_USD:g}（名义剩余 ${cap_notional:.2f}/"
                f"可用保证金上限 ${cap_avail:.2f}）；保持减仓状态",
                now,
            )
            pos.last_restore_attempt_ts = now
            return None
        for ex, sym in ((lx, pos.long_symbol), (sx, pos.short_symbol)):
            try:
                ok = bool(self.clients[ex].set_leverage(sym, self.leverage))
            except Exception as exc:  # noqa: BLE001
                ok = False
                self._log(f"  ! {ex} 设置 {self.leverage:g}x 杠杆异常：{exc}")
            if not ok:
                self._log(f"  ! 分级减仓恢复跳过：{ex} 设置 {self.leverage:g}x 杠杆失败")
                pos.last_restore_attempt_ts = now
                return None

        pos.last_restore_attempt_ts = now
        self._log(
            f"→ 分级减仓恢复：{pos.coin} 划转已到账且风险稳定，按 {self.leverage:g}x 恢复原目标"
            f"（每腿可恢复名义 ${budget:.2f}；当前 ${cur_notional:.2f} → 目标~${orig_notional:.2f}，"
            f"币数 {cur_base:g} → 原 {orig_base:g}，可用保证金 多 ${avail_l:.2f}/空 ${avail_s:.2f}）"
        )
        try:
            report = self.scaled.execute(
                pos.coin, lx, sx, budget,
                symbol_map={lx: pos.long_symbol, sx: pos.short_symbol},
                price_map={lx: float(chk.mark_long or mark_l_coin * pm_l),
                           sx: float(chk.mark_short or mark_s_coin * pm_s)},
                mult_map={lx: m_l, sx: m_s},
                price_mult_map={lx: pm_l, sx: pm_s},
                batches=settings.DELEVER_RESTORE_BATCHES,
                slip_tol_pct=100.0,
            )
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 分级减仓恢复执行异常：{exc}（保持减仓仓位，稍后重试）")
            return None
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.state == UNCERTAIN:
            self.store.halt(f"分级减仓恢复 {pos.coin} 下单结果不明（禁止自动重试，需人工对账）：{report.detail}")
            self._log("  ❗恢复加仓下单结果不明，已停止后续批次且引擎停机，需人工核对实际持仓/挂单")
            self._notify(f"分级减仓恢复 {pos.coin} 下单结果不明，引擎停机：{report.detail}",
                         key=f"restore-uncertain-{pos.coin}", level="CRITICAL")
            return report
        if report.state == NAKED:
            self.store.halt(f"分级减仓恢复 {pos.coin} 出现裸仓：{report.detail}")
            self._log("  ❗恢复加仓出现裸仓，引擎停机，需人工处理")
            self._notify(f"分级减仓恢复 {pos.coin} 出现裸仓，引擎停机：{report.detail}",
                         key=f"restore-naked-{pos.coin}", level="CRITICAL")
            return report
        if not report.ok:
            self._log(
                f"  ✗ 分级减仓恢复未完成（{report.state}），保持当前减仓仓位，"
                f"{settings.DELEVER_RESTORE_RETRY_S:g}s 后重试"
            )
            return report

        try:
            ql_after = abs(float(c_l.position_qty(pos.long_symbol)))
            qs_after = abs(float(c_s.position_qty(pos.short_symbol)))
        except Exception:  # noqa: BLE001
            add_l = float(report.filled_qty_base_long or report.filled_qty_base)
            add_s = float(report.filled_qty_base_short or report.filled_qty_base)
            ql_after, qs_after = ql_before + add_l / m_l, qs_before + add_s / m_s
        new_base_l, new_base_s = ql_after * m_l, qs_after * m_s
        add_l = max(0.0, new_base_l - cur_base_l)
        add_s = max(0.0, new_base_s - cur_base_s)
        avg_add_l_coin = (float(report.avg_price_long) / pm_l
                          if report.avg_price_long > 0 else mark_l_coin)
        avg_add_s_coin = (float(report.avg_price_short) / pm_s
                          if report.avg_price_short > 0 else mark_s_coin)
        old_entry_l = pos.entry_price_long or mark_l_coin
        old_entry_s = pos.entry_price_short or mark_s_coin
        if new_base_l > 0:
            pos.entry_price_long = (cur_base_l * old_entry_l + add_l * avg_add_l_coin) / new_base_l
        if new_base_s > 0:
            pos.entry_price_short = (cur_base_s * old_entry_s + add_s * avg_add_s_coin) / new_base_s
        pos.qty_long = ql_after
        pos.qty_short = qs_after
        pos.qty_long_base = new_base_l
        pos.qty_short_base = new_base_s
        pos.qty = (new_base_l + new_base_s) / 2.0
        add_notional = (float(report.filled_notional_usd)
                        or ((add_l * avg_add_l_coin + add_s * avg_add_s_coin) / 2.0))
        add_fee = add_notional * oneway_fee_pct(lx, sx, self.fee_bps) / 100.0
        pos.entry_fee_usd += add_fee
        pos.notional_usd = pos.qty * ref_price
        if pos.entry_price_long > 0 and pos.entry_price_short > 0:
            pos.entry_price_gap_pct = (
                (pos.entry_price_short - pos.entry_price_long) / pos.entry_price_long * 100.0
            )
            # 恢复加仓后按加权入场重算开仓成本：只含两腿 taker + 滑点，基差单列
            pos.entry_cost_pct = trade_cost_pct(lx, sx, self.fee_bps, self.policy.slippage_bps)
            pos.cost_model = 2
        pos.delever_active = False
        pos.delever_steps = 0
        pos.last_delever_restore_ts = now
        pos.last_restore_attempt_ts = 0.0
        pos.status = "OPEN"
        pos.note = f"分级减仓恢复完成：{pos.qty:g} 币/腿，每腿名义≈${pos.notional_usd:.2f}"
        try:
            fresh = self.monitor.check(pos, now)
        except Exception:  # noqa: BLE001
            fresh = None
        self._set_liq_baseline(pos, fresh, force=True)
        pos.last_monitor_ts = now
        self.store.save()
        for k in [k for k in self._restore_log if k.startswith(f"{pos.id}:")]:
            self._restore_log.pop(k, None)
        self._log(
            f"  ✓ 分级减仓恢复完成：{pos.coin} 多 {new_base_l:g}/空 {new_base_s:g} 币，"
            f"每腿名义≈${pos.notional_usd:.2f}（{self.leverage:g}x 保证金≈${pos.notional_usd / lev:.2f}/边），"
            f"加权入场 多 {pos.entry_price_long:.6g}/空 {pos.entry_price_short:.6g}，"
            f"新增入场费≈${add_fee:.4f}；强平基线已重置 多 {pos.init_liq_dist_long_pct:.2f}%/"
            f"空 {pos.init_liq_dist_short_pct:.2f}%"
        )
        self._notify(
            f"分级减仓恢复完成 {pos.coin}：多 {new_base_l:g}/空 {new_base_s:g} 币，"
            f"每腿名义≈${pos.notional_usd:.2f}，持仓恢复正常",
            key=f"restore-done-{pos.coin}", level="INFO",
        )
        return report

    # ------------------------------------------------------------------ 仓位维护 / 紧急风控
    def run_guard_once(self, now: float | None = None) -> dict:
        """拉取真实持仓/标记价做对冲巡检；极端风险立即双腿市价平仓，数据失败不盲目平仓。

        额外执行强平预防：缓冲消耗≥阈值 → 双腿同步减仓 30% → 盈利腿直连划转补保证金 →
        资金到账且风险稳定后按原目标恢复；划转状态机异步推进，任何失败都不阻断风险巡检。
        """
        now = self._now() if now is None else float(now)
        self._process_transfers(now)
        if self.store.halted:
            return {"ts": now, "halted": True, "checked": 0, "results": [], "closed": []}
        positions = [p for p in self.store.positions if p.status == "OPEN"]
        if not positions:
            self._guard_stale_cycles = 0
            if self._data_stale_paused:
                self._data_stale_paused = False
                self._log("  ✓ 当前无持仓，解除数据暂停")
                self._notify("仓位数据暂停已解除：当前无持仓，恢复交易决策", key="data-stale-recovered",
                             level="INFO")
            return {"ts": now, "halted": False, "checked": 0, "results": [], "closed": [],
                    "stale_paused": False}

        results: list[HedgeCheck] = []
        closed: list[dict] = []
        delevered: list[dict] = []
        restored: list[dict] = []
        any_state_changed = False
        for pos in positions:
            chk = self.monitor.check(pos, now)
            results.append(chk)
            pos.last_monitor_ts = now
            if chk.current_gap_pct is not None:
                pos.last_price_gap_pct = chk.current_gap_pct
            if chk.price_pnl_usd is not None:
                pos.last_basis_pnl_usd = chk.price_pnl_usd
            if chk.basis_risk_warn:
                until = now + max(30.0, 2.0 * float(settings.MONITOR_INTERVAL_S))
                if pos.basis_warn_until < until:
                    pos.basis_warn_until = until
                    any_state_changed = True
            elif chk.data_ok and pos.basis_warn_until > 0:
                pos.basis_warn_until = 0.0
                any_state_changed = True

            if chk.level == LEVEL_EMERGENCY:
                reason = "；".join(chk.issues)
                rep = self._emergency_close(pos, now, reason, chk)
                closed.append({"coin": pos.coin, "report": rep})
                self._guard_log.pop(pos.id, None)
                any_state_changed = True
                if self.store.halted:
                    break
                continue

            if chk.level == LEVEL_HALT:
                reason = "；".join(chk.issues)
                self._log(f"❗仓位巡检异常 {pos.coin}：{reason}")
                self.store.halt(f"仓位巡检异常（{pos.coin}）：{reason}")
                self._guard_log[pos.id] = (LEVEL_HALT, now, reason)
                self.store.save()
                self._notify(f"仓位巡检异常 {pos.coin}，引擎停机：{reason}",
                             key=f"guard-halt-{pos.coin}", level="CRITICAL")
                any_state_changed = True
                break

            if self._set_liq_baseline(pos, chk):
                any_state_changed = True
            consumed_l, consumed_s, max_cons, cons_leg = self._liq_consumed(pos, chk)
            self._log_guard_check(pos, chk, now)

            triggered = (settings.DELEVER_ENABLED and max_cons is not None
                         and max_cons >= settings.DELEVER_TRIGGER_CONSUMED_PCT)
            if triggered:
                if pos.delever_steps >= settings.DELEVER_MAX_STEPS:
                    reason = (f"分级减仓已达 {pos.delever_steps} 次上限，强平缓冲仍消耗 "
                              f"{max_cons:.1f}% ≥ {settings.DELEVER_TRIGGER_CONSUMED_PCT:g}%"
                              f"（{cons_leg}；初始 多 {pos.init_liq_dist_long_pct:.2f}%/"
                              f"空 {pos.init_liq_dist_short_pct:.2f}%）")
                    rep = self._emergency_close(pos, now, reason, chk)
                    closed.append({"coin": pos.coin, "report": rep})
                    self._guard_log.pop(pos.id, None)
                    any_state_changed = True
                    if self.store.halted:
                        break
                    continue
                if pos.last_delever_ts > 0 and now - pos.last_delever_ts < settings.DELEVER_RETRY_S:
                    self._log_periodic(
                        f"{pos.id}:delever_retry",
                        f"分级减仓等待重试 {pos.coin}：缓冲消耗 {max_cons:.1f}%（上次减仓/尝试 "
                        f"{now - pos.last_delever_ts:.0f}s 前，间隔 {settings.DELEVER_RETRY_S:g}s）",
                        now,
                    )
                    continue
                outcome, rep_d, crep = self._delever_partial(
                    pos, chk, now, (consumed_l, consumed_s, max_cons, cons_leg)
                )
                any_state_changed = True
                if outcome == "delevered":
                    delevered.append({"coin": pos.coin, "step": pos.delever_steps, "report": rep_d})
                elif outcome == "partial_naked":
                    if crep is not None:
                        closed.append({"coin": pos.coin, "report": crep})
                    self._guard_log.pop(pos.id, None)
                if self.store.halted:
                    break
                continue

            if pos.delever_active:
                rep_r = self._maybe_restore(pos, now, chk, max_cons)
                if rep_r is not None:
                    any_state_changed = True
                    if rep_r.ok:
                        restored.append({"coin": pos.coin, "report": rep_r})
                    if self.store.halted:
                        break

        if not self.store.halted:
            all_data_ok = bool(results) and all(c.data_ok for c in results)
            if all_data_ok or closed:
                self._guard_stale_cycles = 0
                if self._data_stale_paused:
                    self._data_stale_paused = False
                    self._log("  ✓ 仓位数据恢复完整，解除数据暂停（未停机），下一轮自动继续交易决策")
                    self._notify("仓位数据暂停已解除：持仓/标记价恢复完整，下一轮自动继续交易决策",
                                 key="data-stale-recovered", level="INFO")
            else:
                self._guard_stale_cycles += 1
                n = self._guard_stale_cycles
                warn_at = max(1, int(settings.MONITOR_STALE_WARN_CYCLES))
                pause_at = max(1, int(settings.MONITOR_STALE_PAUSE_CYCLES))
                if n == warn_at:
                    self._log(f"  ! 仓位巡检连续 {n} 轮未取到完整持仓/标记价"
                              f"（约 {n * settings.MONITOR_INTERVAL_S:g}s），暂不盲目平仓")
                if n >= pause_at and not self._data_stale_paused:
                    self._data_stale_paused = True
                    self._log(
                        f"  ! 仓位巡检连续 {n} 轮无法确认持仓/标记价（API/网络异常），"
                        f"自动暂停交易决策（不盲目平仓、不永久停机；数据恢复后自动继续）"
                    )
                    self._notify(
                        f"仓位数据连续 {n} 轮拉取失败（API/网络异常），已自动暂停交易决策"
                        f"（不盲目平仓、不永久停机；数据恢复后自动继续）",
                        key="data-stale-pause", level="CRITICAL",
                    )

        if any_state_changed and not self.store.halted:
            self.store.save()
        return {"ts": now, "halted": self.store.halted, "checked": len(positions),
                "results": results, "closed": closed, "stale_paused": self._data_stale_paused,
                "delevered": delevered, "restored": restored}

    def _log_guard_check(self, pos: Position, chk: HedgeCheck, now: float) -> None:
        prev = self._guard_log.get(pos.id)
        last_level, last_ts, last_sig = prev if prev is not None else ("", 0.0, "")
        issues_sig = "；".join(chk.issues)
        if (prev is not None and chk.level == last_level and issues_sig == last_sig
                and (now - last_ts) < settings.MONITOR_LOG_EVERY_S):
            return
        icon = "✓" if chk.level == LEVEL_OK else ("⚠" if chk.level == LEVEL_WARN else "❗")
        issues = f" | 异常：{issues_sig}" if issues_sig else ""
        self._log(f"巡检 {pos.coin} {icon} {chk.level}：{chk.summary()}{issues}")
        self._guard_log[pos.id] = (chk.level, now, issues_sig)

    def _emergency_close(self, pos: Position, now: float, reason: str,
                         check: HedgeCheck | None = None) -> CloseReport:
        self._log(f"❗紧急风控触发 {pos.coin}：{reason}")
        self._notify(f"紧急风控触发 {pos.coin}，立即双腿市价平仓：{reason}",
                     key=f"emergency-{pos.coin}", level="CRITICAL")
        if check is not None and check.summary():
            self._log(f"  巡检快照：{check.summary()}")
        rep = self._close(pos, now, f"紧急风控：{reason}")
        if rep.closed:
            self.store.set_cooldown(pos.coin, settings.EMERGENCY_COOLDOWN_MIN, now)
            pause_until = now + settings.EMERGENCY_PAUSE_MIN * 60.0
            self.store.risk_pause_until = max(self.store.risk_pause_until, pause_until)
            self._log(
                f"  ⚠ 紧急平仓完成：{pos.coin} 冷却 {settings.EMERGENCY_COOLDOWN_MIN:g} 分钟；"
                f"全局暂停开新仓至 {datetime.fromtimestamp(pause_until):%H:%M:%S}"
                f"（{settings.EMERGENCY_PAUSE_MIN:g} 分钟）"
            )
            self.store.save()
        return rep

    # ------------------------------------------------------------------ 状态
    def _log_status(self, now: float) -> None:
        extra = f" | 停机：{self.store.halt_reason}" if self.store.halted else ""
        if self._data_stale_paused:
            extra += " | 数据暂停（等待数据恢复，不盲目平仓）"
        self._log(
            f"状态：持仓 {len(self.store.positions)} | 今日开仓 {self.store.opens_today(now)}/{self.policy.max_opens_per_day}"
            f" | 已平仓 {len(self.store.trades)} 笔 | 累计预估 {self.store.realized_usd:+.4f} USD"
            f"（资费 {self.store.funding_usd:+.4f}）{extra}"
        )

    # ------------------------------------------------------------------ 常驻
    def run_forever(self, iterations: int | None = None, interval: float | None = None) -> None:
        interval = settings.POLL_INTERVAL if interval is None else float(interval)
        guard_interval = max(0.1, float(settings.MONITOR_INTERVAL_S))
        n = 0
        next_cycle = time.monotonic()
        while iterations is None or n < iterations:
            now_m = time.monotonic()
            if n == 0 or now_m >= next_cycle:
                n += 1
                self._log(f"===== 第 {n} 轮 =====")
                out = self.run_once()
                if out.get("halted"):
                    self._log("引擎已停机：人工排查后加 --clear-halt 再启动")
                    break
                if iterations is not None and n >= iterations:
                    break
                next_cycle = time.monotonic() + interval
                continue

            if self.store.positions:
                guard = self.run_guard_once()
                if guard.get("halted"):
                    self._log("引擎已停机：人工排查后加 --clear-halt 再启动")
                    break
            remaining = max(0.0, next_cycle - time.monotonic())
            time.sleep(min(guard_interval, remaining) if remaining > 0 else 0.05)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="CEX 跨所资费套利 24/7 引擎（默认 DRY_RUN 纸面）")
    ap.add_argument("--iterations", type=int, default=0, help="运行轮数，0=常驻")
    ap.add_argument("--interval", type=float, default=settings.POLL_INTERVAL, help="轮询间隔秒")
    ap.add_argument("--pages", type=int, default=settings.PAGES, help="每轮信号拉取页数")
    ap.add_argument("--min-apr", type=float, default=None, help="覆盖 MIN_APR")
    ap.add_argument("--max-positions", type=int, default=None, help="覆盖 MAX_POSITIONS")
    ap.add_argument("--exit-min-apr", type=float, default=None, help="覆盖 EXIT_MIN_APR")
    ap.add_argument("--state", default="", help="状态文件路径（默认 data/state.json）")
    ap.add_argument("--reset-state", action="store_true", help="启动前清空状态文件（仅纸面用）")
    ap.add_argument("--clear-halt", action="store_true", help="清除停机标志后启动")
    ap.add_argument("--reconcile", action="store_true",
                    help="仅执行启动对账并退出：核对账本与交易所实际持仓（不自动改账本/仓位）")
    ap.add_argument("--no-log-file", action="store_true", help="不写 logs/engine_*.log")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    ensure_utf8_stdout()
    args = _parse_args(argv)
    state_path = Path(args.state) if args.state else settings.DATA_DIR / "state.json"
    if args.reset_state and state_path.exists():
        state_path.unlink()

    store = StateStore(state_path)
    if args.clear_halt:
        store.clear_halt()
        store.save()

    listener = SignalListener(min_apr=args.min_apr)
    clients = build_clients()
    executor = AtomicHedgeExecutor(clients)
    policy = RotationPolicy(fee_bps=listener.fee_bps, max_positions=args.max_positions,
                            exit_min_apr=args.exit_min_apr)
    price_history = SpreadHistoryProvider() if settings.PRICE_CONV_ENABLED else None
    log_file = None if args.no_log_file else settings.LOG_DIR / f"engine_{datetime.now():%Y%m%d}.log"
    engine = ArbEngine(listener, executor, clients, store, policy,
                       log_fn=print, log_file=log_file, pages=args.pages,
                       price_history=price_history)

    # 启动强制对账：纸面跳过；实盘/模拟盘不一致、孤立持仓或查询失败 → fail-closed 停机
    rec = reconcile_state_on_startup(store, clients, log_fn=engine._log)
    if args.reconcile:
        for issue in rec.issues:
            engine._log(f"  - {issue}")
        if not rec.ok:
            engine._log("对账未通过：未自动修改账本或交易所仓位；请人工核对后修正 state 文件/手动处理"
                        "孤立持仓，再运行 --reconcile 复检")
        engine.alerts.close(timeout=2.0)
        return 0 if rec.ok else 2
    if not rec.ok:
        msg = "启动对账失败（fail-closed，未自动改账本/仓位）：" + "；".join(rec.issues)
        if not store.halted:
            store.halt(msg)
            store.save()
        engine._notify(msg + "；请人工核对后处理，再运行 --clear-halt", key="startup-reconcile-failed",
                       level="CRITICAL", force=True)

    live = any(c.live for c in clients.values())
    if live and settings.SANDBOX:
        mode = "模拟盘 DEMO（SANDBOX=true，不碰真钱）"
    elif live:
        mode = "真实下单 LIVE"
    else:
        mode = "纸面 DRY_RUN（不碰真钱）"
    print("=" * 100)
    print(f"CEX 跨所资费套利引擎  {datetime.now():%Y-%m-%d %H:%M:%S}  |  {mode}")
    print(f"客户端：{describe(clients)} | 交易所：{','.join(settings.TRADING_EXCHANGES)}")
    entry_extras: list[str] = []
    if listener.min_realized_7d_apr_pct > 0:
        entry_extras.append(f"已实现7d APR≥{listener.min_realized_7d_apr_pct:g}%")
    if listener.avoid_fast_pay_leg:
        entry_extras.append("拒1h付/8h收")
    if listener.price_require_positive_funding:
        entry_extras.append("价差仓仅正资费")
    else:
        entry_extras.append("价差仓负资费计入成本按年化比较")
    entry_extras.append("资费仓基差不计入成本")
    entry_extras.append(f"价差收敛按{listener.price_spread_haircut:g}折算")
    if price_history is not None:
        entry_extras.append(
            f"价差前{engine.price_conv_top_n}名做{settings.PRICE_CONV_WINDOW_H:g}h/5m收敛校验"
            f"(样本≥{settings.PRICE_CONV_MIN_SAMPLES} 缩小频率≥{settings.PRICE_CONV_MIN_FREQ_PCT:g}% "
            f"均速>{settings.PRICE_CONV_MIN_SPEED_PCT_H:g}%/h，失败放弃)")
    entry_extras.append(f"价差疑似>{listener.price_suspect_gap_pct:g}%")
    entry_suffix = (" " + " ".join(entry_extras)) if entry_extras else ""
    print(f"入场：APR≥{listener.min_apr:.0f}% 成交额≥${listener.min_vol_usd:,.0f} "
          f"费率差≥{listener.min_gap_8h:g}%/8h{entry_suffix}")
    print(f"退出：资费仓 gap≤0 或 APR<{policy.exit_min_apr:g}% 或未来{policy.horizon_h:g}h"
          f"扣平仓成本净收益≤0 ×{policy.exit_confirm_cycles}轮确认；"
          f"价差仓资费转负×{policy.price_exit_confirm_cycles}轮确认"
          f"（负资费入场需再恶化>{policy.price_neg_carry_worsen_exit_pct:g}%/8h） | "
          f"轮换：按年化净收益比较（资费仓两腿结算后比{policy.horizon_h:g}h共同窗口增量净收益，"
          f"需≥max(${policy.rotate_min_advantage_usd:g}, {policy.rotate_min_advantage_pct:g}%名义)；"
          f"价差仓剩余价差+下一笔资费比套利） | "
          f"最短持有 {policy.min_hold_min:g}min | 最多持仓 {policy.max_positions} | "
          f"单日开仓上限 {policy.max_opens_per_day}")
    spread_guard = (f" | 单腿盘口价差≤{settings.MAX_LEG_SPREAD_PCT:g}%"
                    if settings.MAX_LEG_SPREAD_PCT > 0 else "")
    print(f"下单：每腿 ${settings.per_leg_notional_usd():g}（本金 ${settings.CAPITAL_USD:g} × "
          f"{settings.LEVERAGE:g}x 杠杆，保证金≈${settings.per_leg_notional_usd() / max(settings.LEVERAGE, 1e-9):.2f}/边） | "
          f"分批 {settings.ENTRY_BATCHES} 批，单批让价≤{settings.ENTRY_BATCH_TOL_BPS:g}bps，"
          f"合并价差最多让 {settings.ENTRY_SLIP_TOL_PCT:g}%{spread_guard}")
    settle_scope = "开仓+普通离场" if settings.ENTRY_SETTLE_GUARD else "普通离场"
    basis_risk_txt = (
        f"；基差告警(浮亏≤-{settings.HEDGE_BASIS_WARN_PCT:g}% 或 "
        f"{settings.HEDGE_BASIS_EXPANSION_WINDOW_S:g}s 内不利扩大速度>"
        f"{settings.HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN:g}%/min)期间禁止新开/轮换"
        if settings.HEDGE_BASIS_RISK_ENABLED else "")
    print(f"维护：每 {settings.MONITOR_INTERVAL_S:g}s 巡检真实持仓 | "
          f"单腿缺失/净敞口≥{settings.HEDGE_DELTA_CLOSE_PCT:g}%/价差浮亏≤-{settings.HEDGE_BASIS_STOP_LOSS_PCT:g}%/"
          f"价差极端变动≥{settings.HEDGE_GAP_EXTREME_PCT:g}%/强平距离≤{settings.HEDGE_LIQ_DIST_CLOSE_PCT:g}% → 立即市价平仓"
          f"{basis_risk_txt} | "
          f"结算前 {settings.EXIT_SETTLE_PRE_S:g}s / 后 {settings.EXIT_SETTLE_POST_S:g}s 保护{settle_scope} | "
          f"数据连续失败≥{settings.MONITOR_STALE_PAUSE_CYCLES}轮自动暂停决策（恢复后自动继续）")
    if settings.DELEVER_ENABLED:
        xfer = (f"盈利腿直连划转（{settings.TRANSFER_NETWORK}，最低提现 ${settings.TRANSFER_MIN_WITHDRAW_USDT:g}）"
                if settings.TRANSFER_ENABLED else "直连划转已关闭")
        restore_txt = (f"到账且消耗≤{settings.DELEVER_RESTORE_MAX_CONSUMED_PCT:g}% 连续稳定 "
                       f"{settings.DELEVER_RESTORE_STABLE_S:g}s 后按 {settings.LEVERAGE:g}x/原目标恢复"
                       if settings.DELEVER_RESTORE_ENABLED else "自动恢复已关闭")
        print(f"强平预防：单腿强平缓冲消耗≥{settings.DELEVER_TRIGGER_CONSUMED_PCT:g}% → 两腿同步减当前仓位 "
              f"{settings.DELEVER_CLOSE_PCT:g}%（最多 {settings.DELEVER_MAX_STEPS} 次，仍恶化则紧急全平）| "
              f"{xfer} | {restore_txt}")
    else:
        print("强平预防：分级减仓已关闭（保留原有强平距离告警/紧急全平）")
    print(f"复验：成交前实时盘口{f'（缺失即拒绝）' if settings.ENTRY_REQUIRE_BOOK else ''}、"
          f"价差漂移≤{settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT:g}%、实时净期望>0（"
          f"资费仓无价差保本下限、基差不计入成本；价差仓需高于保本下限） | "
          f"深度VWAP冲击≤{settings.ENTRY_MAX_DEPTH_IMPACT_BPS:g}bps（{'开' if settings.ENTRY_DEPTH_CHECK else '关'}） | "
          f"收益腿TTF保护 {settings.PROFIT_LEG_TTF_GUARD_S:g}s | {engine.alerts.describe()}")
    print(f"状态文件 {store.path} | 间隔 {args.interval:g}s")
    print("=" * 100)
    if store.halted:
        engine._log(f"[已停机] {store.halt_reason} —— 排查后加 --clear-halt 恢复")

    try:
        engine.run_forever(iterations=args.iterations or None, interval=args.interval)
    except KeyboardInterrupt:
        engine._log("收到 Ctrl+C，保存状态退出")
    finally:
        store.save()
        engine.alerts.close(timeout=2.0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
