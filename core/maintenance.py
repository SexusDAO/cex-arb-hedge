"""持仓维护巡检 + 资费结算窗口判断（每 5 秒调用一次）。

巡检只读取真实持仓/标记价/强平价，输出：
  - OK：两腿币数对齐、价差与强平距离安全
  - WARN：轻微净敞口、价差浮亏、基差不利扩大速度超限、强平距离偏近、账本偏差、或偶发数据拉取失败
  - EMERGENCY：单腿缺失/方向异常、净敞口失衡、极端价差扩张止损、强平距离过近
               → 引擎立即双腿 reduce-only 市价平仓认亏，不走普通结算窗口保护
  - HALT：两腿实际都为 0 但账本仍是 OPEN（需人工对账），或数据连续拉取失败
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from config import settings
from core.state import Position

if TYPE_CHECKING:
    from signals.models import Opportunity

LEVEL_OK = "OK"
LEVEL_WARN = "WARN"
LEVEL_EMERGENCY = "EMERGENCY"
LEVEL_HALT = "HALT"


# ---------------------------------------------------------------------- 结算窗口
def _settlement_window_guard(
    legs: list[tuple[str, float | None, float | None]],
    now: float,
    *,
    pre_s: float | None = None,
    post_s: float | None = None,
    ignore_post: bool = False,
) -> tuple[bool, str, float]:
    """任一腿处于资费结算波动窗口时返回 (True, 原因, 可再评估时间)。

    ignore_post=True 时只忽略“刚完成结算后的稳定窗口”，结算前 pre_s 保护仍然生效。
    """
    pre = settings.EXIT_SETTLE_PRE_S if pre_s is None else float(pre_s)
    post = settings.EXIT_SETTLE_POST_S if post_s is None else float(post_s)
    if pre < 0:
        pre = 0.0
    if post < 0:
        post = 0.0

    active: list[tuple[str, float]] = []
    for label, raw_ts, raw_iv in legs:
        if not raw_ts or raw_ts <= 0:
            continue
        iv = float(raw_iv or 8.0) * 3600.0
        if iv <= 0:
            continue
        ts = float(raw_ts)
        if now < ts:
            upcoming = ts
            recent = ts - iv
        else:
            k = math.floor((now - ts) / iv)
            recent = ts + k * iv
            upcoming = recent + iv
        if now < upcoming and (upcoming - now) <= pre:
            until = upcoming + post
            active.append((f"临近{label}结算（{upcoming - now:.0f}s 后），结算后需等待 {post / 60.0:g} 分钟", until))
        elif recent <= now < recent + post:
            if ignore_post:
                continue
            until = recent + post
            active.append((f"{label} 刚完成结算（{now - recent:.0f}s 前），结算后稳定窗口内", until))

    if not active:
        return False, "", 0.0
    until = max(u for _, u in active)
    reason = "；".join(r for r, _ in active)
    return True, reason, until


def settlement_guard_until(
    pos: Position,
    now: float,
    *,
    pre_s: float | None = None,
    post_s: float | None = None,
    ignore_post: bool = False,
) -> tuple[bool, str, float]:
    """普通平仓是否处于资费结算波动窗口；返回 (是否延后, 原因, 可再评估时间)。

    - 结算前 pre_s 秒内：不新开/不平仓，等结算后 post_s 秒再评估
    - 结算后 post_s 秒内：等波动稳定后再平仓（到账可能延迟最多约 1 分钟）
    两腿结算周期可不同，按各自 next_funding_ts / funding_interval_h 独立判断。
    紧急风控平仓由引擎直接调用，不受本函数限制。
    """
    return _settlement_window_guard([
        (f"多腿 {pos.long_exchange}", pos.next_funding_long_ts, pos.funding_interval_long_h),
        (f"空腿 {pos.short_exchange}", pos.next_funding_short_ts, pos.funding_interval_short_h),
    ], now, pre_s=pre_s, post_s=post_s, ignore_post=ignore_post)


def entry_settlement_guard(
    cand: "Opportunity",
    now: float,
    *,
    pre_s: float | None = None,
    post_s: float | None = None,
) -> tuple[bool, str, float]:
    """新开仓 / 轮换开新仓是否落在任一腿的资费结算波动窗口。"""
    return _settlement_window_guard([
        (f"多腿 {cand.long.exchange}", cand.long.next_funding_ts, cand.long.funding_interval_h),
        (f"空腿 {cand.short.exchange}", cand.short.next_funding_ts, cand.short.funding_interval_h),
    ], now, pre_s=pre_s, post_s=post_s)


def _leg_receives_funding(leg, side: str) -> bool:
    """该腿在本次结算中是否为资金费收款方（多头负费率收钱，空头正费率收钱）。"""
    rate = getattr(leg, "rate_8h_pct", None)
    if rate is None:
        raw = float(getattr(leg, "funding_rate", 0.0) or 0.0)
        iv = float(getattr(leg, "funding_interval_h", 8.0) or 8.0)
        rate = raw * 100.0 * (8.0 / iv)
    rate = float(rate or 0.0)
    return rate < 0.0 if side == "long" else rate > 0.0


def entry_funding_timing_guard(
    cand: "Opportunity",
    now: float,
    *,
    window_s: float | None = None,
    max_interval_h: float = 1.0,
) -> tuple[bool, str, float]:
    """资费套利入场时点：>1h 结算腿只在最后 window 秒窗口内允许新开/轮换开仓。

    仅针对 funding 模式；1h 及以下周期腿随时可开；混合周期时若 ≤1h 短周期腿为收款腿
    （多头负费率 / 空头正费率），允许在 >1h 腿尚未进入最后窗口时提前入场，吃短周期
    收款结算；短周期腿为付费腿或两腿均 >1h 时仍按最后窗口拦截。price 模式与缺少
    next_funding_ts 的数据直接放行。返回 (是否延后, 原因, 可再评估时间)。
    """
    window = (settings.FUNDING_ENTRY_FINAL_WINDOW_S
              if window_s is None else float(window_s))
    if window <= 0:
        return False, "", 0.0
    if getattr(cand, "mode", "funding") != "funding":
        return False, "", 0.0

    legs = (("多腿", "long", cand.long), ("空腿", "short", cand.short))
    fast_receiver = any(
        float(leg.funding_interval_h or 8.0) <= max_interval_h + 1e-9
        and _leg_receives_funding(leg, side)
        for _, side, leg in legs
    )

    blocked: list[tuple[str, float, float, float]] = []
    for label, side, leg in legs:
        iv = float(leg.funding_interval_h or 8.0)
        if iv <= max_interval_h + 1e-9:
            continue
        if fast_receiver:
            continue
        up = _upcoming_ts(float(leg.next_funding_ts or 0.0), iv, now)
        if up is None:
            continue
        ttf = up - now
        if ttf > window + 1e-9:
            blocked.append((f"{label} {leg.exchange}", iv, ttf, up - window))
    if not blocked:
        return False, "", 0.0
    parts = [
        f"{label}（{iv:g}h 周期，距下次结算 {ttf / 3600.0:.2f}h）超过最后入场窗口 {window / 60.0:g} 分钟"
        for label, iv, ttf, _ in blocked
    ]
    return True, "；".join(parts), max(until for *_, until in blocked)


def _upcoming_ts(ts: float, interval_h: float, now: float) -> float | None:
    if not ts or ts <= 0:
        return None
    iv = float(interval_h or 8.0) * 3600.0
    if iv <= 0:
        return float(ts)
    t = float(ts)
    if t > now:
        return t
    k = math.floor((now - t) / iv) + 1
    return t + k * iv


def profit_leg_ttf_guard(
    pos: Position,
    now: float,
    *,
    ttf_s: float | None = None,
    post_s: float | None = None,
) -> tuple[bool, str, float]:
    """[可选] 收益腿临近资费结算保护：返回 (是否延后, 原因, 可再评估时间)。

    仅用于普通平仓/轮换；紧急风控、分级减仓与强制平仓直接调用底层方法，不经过本函数。
    条件：下一笔资费预估净收入 > 0，且收款腿距其结算时间 <= PROFIT_LEG_TTF_GUARD_S。
    """
    window = settings.PROFIT_LEG_TTF_GUARD_S if ttf_s is None else float(ttf_s)
    if window <= 0:
        return False, "", 0.0
    from core.policy import next_funding_income_usd, position_leg_rates

    lr, sr = position_leg_rates(pos)
    notional = float(pos.notional_usd or 0.0)
    if notional <= 0:
        return False, "", 0.0
    iv_l = float(pos.funding_interval_long_h or 8.0)
    iv_s = float(pos.funding_interval_short_h or 8.0)
    net_next = next_funding_income_usd(
        long_rate_8h_pct=lr, short_rate_8h_pct=sr, notional_usd=notional,
        long_next_ts=pos.next_funding_long_ts, short_next_ts=pos.next_funding_short_ts,
        long_interval_h=iv_l, short_interval_h=iv_s, now=now,
    )
    if net_next <= 0:
        return False, "", 0.0

    active: list[tuple[str, float]] = []
    if lr < 0:
        up = _upcoming_ts(pos.next_funding_long_ts, iv_l, now)
        if up is not None and 0.0 < up - now <= window + 1e-9:
            amt = (-lr) * iv_l / 8.0 / 100.0 * notional
            active.append((f"多腿 {pos.long_exchange}（预计收 ${amt:.4f}）", up))
    if sr > 0:
        up = _upcoming_ts(pos.next_funding_short_ts, iv_s, now)
        if up is not None and 0.0 < up - now <= window + 1e-9:
            amt = sr * iv_s / 8.0 / 100.0 * notional
            active.append((f"空腿 {pos.short_exchange}（预计收 ${amt:.4f}）", up))
    if not active:
        return False, "", 0.0
    post = settings.EXIT_SETTLE_POST_S if post_s is None else float(post_s)
    post = max(0.0, post)
    until = max(ts for _, ts in active) + post
    parts = []
    for desc, ts in active:
        parts.append(f"收益腿 {desc} 距结算 {ts - now:.0f}s ≤ 保护窗口 {window:g}s")
    reason = "；".join(parts) + f"（下一笔资费净收入预估 ${net_next:+.4f}）"
    return True, reason, until


# ---------------------------------------------------------------------- 快照 / 结果
@dataclass
class LegSnapshot:
    exchange: str = ""
    symbol: str = ""
    qty_native: float | None = None
    qty_base: float | None = None
    mark_price: float | None = None
    liq_price: float | None = None
    margin_usd: float | None = None
    maintenance_usd: float | None = None
    errors: list[str] = field(default_factory=list)


@dataclass
class HedgeCheck:
    position_id: str = ""
    coin: str = ""
    ts: float = 0.0
    level: str = LEVEL_OK
    issues: list[str] = field(default_factory=list)
    data_ok: bool = True
    actual_long_base: float | None = None
    actual_short_base: float | None = None
    expected_long_base: float = 0.0
    expected_short_base: float = 0.0
    net_delta_base: float | None = None
    delta_ratio_pct: float | None = None
    mark_long: float | None = None
    mark_short: float | None = None
    current_gap_pct: float | None = None
    entry_gap_pct: float | None = None
    gap_change_pct: float | None = None
    price_pnl_usd: float | None = None
    basis_pnl_pct: float | None = None
    basis_expansion_pct_min: float | None = None  # 窗口内基差不利扩大速度（%/min，正=逆向扩大）
    basis_risk_warn: bool = False                 # 基差分级告警：期间禁止新开/轮换
    liq_dist_long_pct: float | None = None
    liq_dist_short_pct: float | None = None

    @property
    def should_close(self) -> bool:
        return self.level == LEVEL_EMERGENCY

    @property
    def should_halt(self) -> bool:
        return self.level == LEVEL_HALT

    def summary(self) -> str:
        parts: list[str] = []
        if self.actual_long_base is not None and self.actual_short_base is not None:
            parts.append(f"仓位 多 {self.actual_long_base:+g} / 空 {self.actual_short_base:+g} 币")
        if self.net_delta_base is not None and self.delta_ratio_pct is not None:
            parts.append(f"净敞口 {self.net_delta_base:+g} 币({self.delta_ratio_pct:.2f}%)")
        if self.current_gap_pct is not None:
            eg = f"入场 {self.entry_gap_pct:+.3f}%" if self.entry_gap_pct is not None else "入场 ?"
            ch = f"变动 {self.gap_change_pct:+.3f}%" if self.gap_change_pct is not None else ""
            parts.append(f"价差 {self.current_gap_pct:+.3f}%（{eg}，{ch}）")
        if self.price_pnl_usd is not None:
            pct = f"{self.basis_pnl_pct:+.2f}%" if self.basis_pnl_pct is not None else "?"
            parts.append(f"价差浮盈亏 ${self.price_pnl_usd:+.2f}({pct})")
        if self.basis_expansion_pct_min is not None:
            parts.append(f"基差不利扩大速度 {self.basis_expansion_pct_min:+.3f}%/min")
        if self.liq_dist_long_pct is not None or self.liq_dist_short_pct is not None:
            dl = f"{self.liq_dist_long_pct:.1f}%" if self.liq_dist_long_pct is not None else "--"
            ds = f"{self.liq_dist_short_pct:.1f}%" if self.liq_dist_short_pct is not None else "--"
            parts.append(f"强平距离 多 {dl} / 空 {ds}")
        return " | ".join(parts)


# ---------------------------------------------------------------------- 巡检器
class HedgeMonitor:
    def __init__(
        self,
        clients: dict[str, Any],
        *,
        delta_warn_pct: float | None = None,
        delta_close_pct: float | None = None,
        recon_tol_pct: float | None = None,
        basis_warn_pct: float | None = None,
        basis_stop_pct: float | None = None,
        gap_extreme_pct: float | None = None,
        liq_warn_pct: float | None = None,
        liq_close_pct: float | None = None,
        basis_risk_enabled: bool | None = None,
        basis_expansion_window_s: float | None = None,
        basis_expansion_velocity_pct_min: float | None = None,
    ) -> None:
        self.clients = {str(k).lower(): v for k, v in clients.items()}
        self.delta_warn_pct = (settings.HEDGE_DELTA_WARN_PCT if delta_warn_pct is None
                               else float(delta_warn_pct))
        self.delta_close_pct = (settings.HEDGE_DELTA_CLOSE_PCT if delta_close_pct is None
                                else float(delta_close_pct))
        self.recon_tol_pct = (settings.HEDGE_RECON_TOL_PCT if recon_tol_pct is None
                              else float(recon_tol_pct))
        self.basis_warn_pct = (settings.HEDGE_BASIS_WARN_PCT if basis_warn_pct is None
                               else float(basis_warn_pct))
        self.basis_stop_pct = (settings.HEDGE_BASIS_STOP_LOSS_PCT if basis_stop_pct is None
                               else float(basis_stop_pct))
        self.gap_extreme_pct = (settings.HEDGE_GAP_EXTREME_PCT if gap_extreme_pct is None
                                else float(gap_extreme_pct))
        self.liq_warn_pct = (settings.HEDGE_LIQ_DIST_WARN_PCT if liq_warn_pct is None
                             else float(liq_warn_pct))
        self.liq_close_pct = (settings.HEDGE_LIQ_DIST_CLOSE_PCT if liq_close_pct is None
                              else float(liq_close_pct))
        self.basis_risk_enabled = (
            settings.HEDGE_BASIS_RISK_ENABLED if basis_risk_enabled is None
            else bool(basis_risk_enabled))
        self.basis_expansion_window_s = (
            settings.HEDGE_BASIS_EXPANSION_WINDOW_S if basis_expansion_window_s is None
            else float(basis_expansion_window_s))
        self.basis_expansion_velocity_pct_min = (
            settings.HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN
            if basis_expansion_velocity_pct_min is None
            else float(basis_expansion_velocity_pct_min))
        self._basis_hist: dict[str, list[tuple[float, float]]] = {}

    # ---------------- 真实持仓 / 标记价 ----------------
    def _snapshot(self, exchange: str, symbol: str, qty_mult: float) -> LegSnapshot:
        ex = exchange.lower()
        snap = LegSnapshot(exchange=ex, symbol=symbol)
        client = self.clients.get(ex)
        if client is None:
            snap.errors.append(f"缺少 {ex} 客户端")
            return snap

        risk = None
        try:
            risk = client.position_risk(symbol)
        except Exception as exc:  # noqa: BLE001
            snap.errors.append(f"{ex} 持仓查询失败：{str(exc)[:100]}")
        if risk is not None:
            snap.qty_native = float(risk.position_qty)
            snap.mark_price = float(risk.mark_price) if risk.mark_price else None
            snap.liq_price = float(risk.liq_price) if risk.liq_price else None
            snap.margin_usd = risk.margin_usd
            snap.maintenance_usd = risk.maintenance_usd

        if snap.qty_native is None:
            try:
                snap.qty_native = float(client.position_qty(symbol))
            except Exception as exc:  # noqa: BLE001
                snap.errors.append(f"{ex} 持仓数量查询失败：{str(exc)[:100]}")

        if not snap.mark_price or snap.mark_price <= 0:
            try:
                ba = client.best_bid_ask(symbol)
                if ba and ba[0] and ba[1] and float(ba[0]) > 0 and float(ba[1]) > 0:
                    snap.mark_price = (float(ba[0]) + float(ba[1])) / 2.0
            except Exception as exc:  # noqa: BLE001
                snap.errors.append(f"{ex} 盘口查询失败：{str(exc)[:100]}")
        if not snap.mark_price or snap.mark_price <= 0:
            snap.mark_price = None
            snap.errors.append(f"{ex} 标记价获取失败")

        if snap.qty_native is not None:
            snap.qty_base = snap.qty_native * (qty_mult if qty_mult > 0 else 1.0)
        return snap

    # ---------------- 主检查 ----------------
    def check(self, pos: Position, now: float) -> HedgeCheck:
        m_l = pos.qty_mult_long or pos.price_mult_long or 1.0
        m_s = pos.qty_mult_short or pos.price_mult_short or 1.0
        pm_l = pos.price_mult_long or 1.0
        pm_s = pos.price_mult_short or 1.0

        snap_l = self._snapshot(pos.long_exchange, pos.long_symbol, m_l)
        snap_s = self._snapshot(pos.short_exchange, pos.short_symbol, m_s)

        chk = HedgeCheck(position_id=pos.id, coin=pos.coin, ts=now,
                         mark_long=snap_l.mark_price, mark_short=snap_s.mark_price)
        emergencies: list[str] = []
        halts: list[str] = []
        warnings: list[str] = []
        data_errors: list[str] = list(snap_l.errors) + list(snap_s.errors)
        data_errors = list(dict.fromkeys(data_errors))

        qty_l = snap_l.qty_base
        qty_s = snap_s.qty_base
        exp_l = abs(pos.qty_long_base or pos.qty or abs(pos.qty_long * m_l) or 0.0)
        exp_s = abs(pos.qty_short_base or pos.qty or abs(pos.qty_short * m_s) or 0.0)
        chk.expected_long_base = exp_l
        chk.expected_short_base = -exp_s
        chk.actual_long_base = qty_l
        chk.actual_short_base = qty_s

        eps = max(max(abs(pos.qty_long * m_l), abs(pos.qty_short * m_s), exp_l, exp_s,
                      abs(pos.qty) if pos.qty else 0.0) * 1e-9, 1e-12)
        signs_ok = False
        if qty_l is not None and qty_s is not None:
            chk.net_delta_base = qty_l + qty_s
            if abs(qty_l) <= eps and abs(qty_s) <= eps:
                halts.append("两腿实际持仓均为 0（可能已被强平/交易所平仓/人工操作），账本仍为 OPEN，需人工对账")
            elif qty_l <= eps or qty_s >= -eps:
                emergencies.append(
                    f"单腿缺失或方向异常（账本：多 {exp_l:g} / 空 {exp_s:g} 币；"
                    f"实际：多 {qty_l:+g} / 空 {qty_s:+g} 币）"
                )
            else:
                signs_ok = True
                gross = (abs(qty_l) + abs(qty_s)) / 2.0
                delta_pct = abs(qty_l + qty_s) / gross * 100.0 if gross > 0 else 0.0
                chk.delta_ratio_pct = delta_pct
                if delta_pct >= self.delta_close_pct:
                    emergencies.append(
                        f"两腿净敞口失衡 {delta_pct:.2f}% ≥ {self.delta_close_pct:g}%"
                        f"（多 {qty_l:g} / 空 {qty_s:g} 币，净 {qty_l + qty_s:+g} 币）"
                    )
                elif delta_pct >= self.delta_warn_pct:
                    warnings.append(
                        f"净敞口 {delta_pct:.2f}% ≥ 告警 {self.delta_warn_pct:g}%"
                        f"（多 {qty_l:g} / 空 {qty_s:g} 币）"
                    )
                err_l = abs(abs(qty_l) - exp_l) / exp_l * 100.0 if exp_l > eps else 0.0
                err_s = abs(abs(qty_s) - exp_s) / exp_s * 100.0 if exp_s > eps else 0.0
                if max(err_l, err_s) >= self.recon_tol_pct:
                    warnings.append(
                        f"实际持仓与账本不一致（多 实际 {qty_l:g}/账本 {exp_l:g} 偏差 {err_l:.2f}%；"
                        f"空 实际 {qty_s:g}/账本 {exp_s:g} 偏差 {err_s:.2f}%）"
                    )

        # ---------------- 价差 / 基差止损 ----------------
        if snap_l.mark_price and snap_s.mark_price and snap_l.mark_price > 0:
            mark_l_coin = snap_l.mark_price / pm_l
            mark_s_coin = snap_s.mark_price / pm_s
            if mark_l_coin > 0:
                cur_gap = (mark_s_coin - mark_l_coin) / mark_l_coin * 100.0
                chk.current_gap_pct = cur_gap
                entry_gap = pos.entry_price_gap_pct
                if (entry_gap is None and pos.entry_price_long > 0 and pos.entry_price_short > 0
                        and pos.entry_price_long > 0):
                    entry_gap = ((pos.entry_price_short - pos.entry_price_long)
                                 / pos.entry_price_long * 100.0)
                chk.entry_gap_pct = entry_gap
                if entry_gap is not None:
                    gap_change = cur_gap - entry_gap
                    chk.gap_change_pct = gap_change
                    if abs(gap_change) >= self.gap_extreme_pct:
                        emergencies.append(
                            f"价差极端变动 {gap_change:+.3f}%（当前 {cur_gap:+.3f}% vs 入场 "
                            f"{entry_gap:+.3f}%，阈值 ±{self.gap_extreme_pct:g}%）"
                        )

                if pos.entry_price_long > 0 and pos.entry_price_short > 0:
                    if signs_ok:
                        base_l_abs, base_s_abs = qty_l, -qty_s
                    else:
                        base_l_abs, base_s_abs = exp_l, exp_s
                    price_pnl = ((mark_l_coin - pos.entry_price_long) * base_l_abs
                                 + (pos.entry_price_short - mark_s_coin) * base_s_abs)
                    entry_notional = (base_l_abs * pos.entry_price_long
                                      + base_s_abs * pos.entry_price_short) / 2.0
                    if entry_notional <= 0:
                        entry_notional = pos.notional_usd
                    if entry_notional > 0:
                        pnl_pct = price_pnl / entry_notional * 100.0
                        chk.price_pnl_usd = price_pnl
                        chk.basis_pnl_pct = pnl_pct
                        if pnl_pct <= -self.basis_stop_pct:
                            emergencies.append(
                                f"价差逆向浮亏 {pnl_pct:.2f}% ≤ -{self.basis_stop_pct:g}%"
                                f"（${price_pnl:+.2f}，极端价差扩张止损）"
                            )
                        elif pnl_pct <= -self.basis_warn_pct:
                            warnings.append(
                                f"价差逆向浮亏 {pnl_pct:.2f}% ≤ -{self.basis_warn_pct:g}%"
                                f"（${price_pnl:+.2f}）"
                            )
                            if self.basis_risk_enabled:
                                chk.basis_risk_warn = True
                        if self.basis_risk_enabled:
                            window = max(float(self.basis_expansion_window_s), 0.0)
                            hist = self._basis_hist.setdefault(pos.id, [])
                            ts_now = float(now)
                            if hist and abs(hist[-1][0] - ts_now) <= 1e-9:
                                hist[-1] = (ts_now, float(pnl_pct))
                            else:
                                hist.append((ts_now, float(pnl_pct)))
                            hist[:] = [(ts, p) for ts, p in hist
                                       if ts_now - ts <= window + 1e-9]
                            min_span = max(30.0, min(window * 0.2, 60.0))
                            if len(hist) >= 2:
                                old_ts, old_pnl = hist[0]
                                elapsed_s = ts_now - old_ts
                                if elapsed_s >= min_span:
                                    velocity = (old_pnl - pnl_pct) / (elapsed_s / 60.0)
                                    chk.basis_expansion_pct_min = velocity
                                    if velocity > self.basis_expansion_velocity_pct_min + 1e-9:
                                        chk.basis_risk_warn = True
                                        warnings.append(
                                            f"基差不利扩大速度 {velocity:+.3f}%/min > 阈值 "
                                            f"{self.basis_expansion_velocity_pct_min:g}%/min"
                                            f"（窗口 {elapsed_s:.0f}s，当前价差浮亏 {pnl_pct:+.2f}%）")

        # ---------------- 强平距离 ----------------
        for is_long, label, snap in ((True, "多腿", snap_l), (False, "空腿", snap_s)):
            if not snap.liq_price or not snap.mark_price or snap.mark_price <= 0:
                continue
            if is_long:
                dist = (snap.mark_price - snap.liq_price) / snap.mark_price * 100.0
            else:
                dist = (snap.liq_price - snap.mark_price) / snap.mark_price * 100.0
            if is_long:
                chk.liq_dist_long_pct = dist
            else:
                chk.liq_dist_short_pct = dist
            if dist <= 0:
                emergencies.append(f"{label} 标记价已触及/越过强平价（{snap.exchange}）")
            elif dist <= self.liq_close_pct:
                emergencies.append(
                    f"{label} 强平距离仅 {dist:.2f}% ≤ {self.liq_close_pct:g}%（{snap.exchange}，"
                    f"标记价 {snap.mark_price:g} / 强平价 {snap.liq_price:g}）"
                )
            elif dist <= self.liq_warn_pct:
                warnings.append(
                    f"{label} 强平距离 {dist:.2f}% ≤ 告警 {self.liq_warn_pct:g}%（{snap.exchange}）"
                )

        chk.data_ok = (qty_l is not None and qty_s is not None
                       and snap_l.mark_price is not None and snap_s.mark_price is not None)
        if emergencies:
            chk.level = LEVEL_EMERGENCY
            chk.issues = list(dict.fromkeys(emergencies + halts + warnings + data_errors))
        elif halts:
            chk.level = LEVEL_HALT
            chk.issues = list(dict.fromkeys(halts + warnings + data_errors))
        elif warnings or data_errors:
            chk.level = LEVEL_WARN
            chk.issues = list(dict.fromkeys(warnings + data_errors))
        else:
            chk.level = LEVEL_OK
            chk.issues = []
        return chk


# ---------------------------------------------------------------------- 启动强对账
@dataclass
class ReconcileResult:
    ok: bool
    skipped: bool = False
    checked_exchanges: list[str] = field(default_factory=list)
    checked_legs: int = 0
    issues: list[str] = field(default_factory=list)
    mode: str = "startup"
    mismatches: list[dict] = field(default_factory=list)
    residuals: list[dict] = field(default_factory=list)
    query_errors: list[str] = field(default_factory=list)

    @property
    def tampered(self) -> bool:
        return bool(self.mismatches)

    def summary(self) -> str:
        if self.mode == "runtime":
            if self.skipped:
                return "运行期对账跳过：纸面模式（无真实客户端）"
            if self.ok:
                return (f"运行期对账通过：核对 {self.checked_legs} 条腿 / "
                        f"{len(self.checked_exchanges)} 个交易所，账本与实际持仓一致")
            return "运行期对账异常：" + "；".join(self.issues)
        if self.skipped:
            return "纸面模式（无真实客户端），跳过启动对账"
        if self.ok:
            return (f"启动对账通过：核对 {self.checked_legs} 条腿 / "
                    f"{len(self.checked_exchanges)} 个交易所（{','.join(self.checked_exchanges) or '无'}），"
                    f"账本与实际持仓一致，无孤立持仓")
        return "启动对账失败：" + "；".join(self.issues)


def _expected_legs_from_positions(positions) -> dict[str, dict[str, float]]:
    """按账本持仓计算各交易所应持有的带符号原生张数 {ex: {symbol: signed_qty}}。"""
    expected: dict[str, dict[str, float]] = {}
    for pos in positions or []:
        lx = str(getattr(pos, "long_exchange", "") or "").lower()
        sx = str(getattr(pos, "short_exchange", "") or "").lower()
        q_l = abs(float(getattr(pos, "qty_long", 0.0) or 0.0))
        q_s = abs(float(getattr(pos, "qty_short", 0.0) or 0.0))
        if q_l <= 0:
            base_l = abs(float(getattr(pos, "qty_long_base", 0.0) or 0.0))
            mult_l = float(getattr(pos, "qty_mult_long", 1.0) or 1.0)
            q_l = base_l / mult_l if base_l > 0 and mult_l > 0 else 0.0
        if q_s <= 0:
            base_s = abs(float(getattr(pos, "qty_short_base", 0.0) or 0.0))
            mult_s = float(getattr(pos, "qty_mult_short", 1.0) or 1.0)
            q_s = base_s / mult_s if base_s > 0 and mult_s > 0 else 0.0
        if lx and q_l > 0:
            expected.setdefault(lx, {})[str(pos.long_symbol)] = (
                expected.setdefault(lx, {}).get(str(pos.long_symbol), 0.0) + q_l)
        if sx and q_s > 0:
            expected.setdefault(sx, {})[str(pos.short_symbol)] = (
                expected.setdefault(sx, {}).get(str(pos.short_symbol), 0.0) - q_s)
    return expected


def _expected_legs(store) -> dict[str, dict[str, float]]:
    return _expected_legs_from_positions(getattr(store, "positions", []) or [])


def reconcile_state_on_startup(
    store,
    clients: dict[str, Any],
    *,
    tol_pct: float | None = None,
    log_fn=None,
) -> ReconcileResult:
    """启动时用交易所实际持仓与本地 state.json 强制对账（只核对，不自动改仓/改账本）。

    - 纸面模式（没有任何 live 客户端）直接跳过，不影响模拟/测试。
    - 实盘/模拟盘：逐交易所拉取全部持仓，与账本逐腿比对；数量不一致、孤立持仓、
      查询失败或客户端不支持全量持仓查询，全部 fail-closed 由调用方停机。
    """
    def log(msg: str) -> None:
        if log_fn is not None:
            try:
                log_fn(msg)
            except Exception:  # noqa: BLE001
                pass

    live_clients = {str(k).lower(): c for k, c in (clients or {}).items() if getattr(c, "live", False)}
    if not live_clients:
        res = ReconcileResult(ok=True, skipped=True)
        log("✓ " + res.summary())
        return res

    tol = settings.RECONCILE_TOL_PCT if tol_pct is None else float(tol_pct)
    tol = max(0.0, tol)
    expected = _expected_legs(store)
    res = ReconcileResult(ok=True)
    res.checked_exchanges = sorted(live_clients)

    # 账本里出现但当前没有真实客户端的交易所 → 无法核对，fail-closed
    for ex in sorted(expected):
        if ex not in live_clients:
            res.issues.append(f"{ex} 账本有持仓但缺少真实客户端，无法核对该腿")

    def log(msg: str) -> None:
        if log_fn is not None:
            try:
                log_fn(msg)
            except Exception:  # noqa: BLE001
                pass

    total_legs = 0
    for ex in sorted(live_clients):
        client = live_clients[ex]
        exp_map = expected.get(ex, {})
        total_legs += len(exp_map)
        try:
            actual = client.open_positions()
        except Exception as exc:  # noqa: BLE001
            res.issues.append(f"{ex} 实际持仓查询异常：{str(exc)[:120]}")
            continue
        if actual is None:
            res.issues.append(f"{ex} 不支持/无法获取全量持仓（fail-closed，无法确认是否存在孤立持仓）")
            continue
        actual_map = {str(sym): float(qty) for sym, qty in actual.items() if abs(float(qty)) > 1e-12}
        for sym in sorted(set(exp_map) | set(actual_map)):
            exp_q = float(exp_map.get(sym, 0.0))
            act_q = float(actual_map.get(sym, 0.0))
            diff = abs(act_q - exp_q)
            tol_q = max(1e-9, abs(exp_q) * tol / 100.0)
            if diff <= tol_q:
                continue
            if abs(exp_q) <= 1e-9:
                res.issues.append(
                    f"{ex} {sym} 发现孤立持仓：实际 {act_q:+g} 张，账本无此腿（需人工核对/处理）")
            elif abs(act_q) <= 1e-9:
                res.issues.append(
                    f"{ex} {sym} 实际无持仓，账本应为 {exp_q:+g} 张（可能已被强平/人工平仓）")
            else:
                res.issues.append(
                    f"{ex} {sym} 持仓不一致：实际 {act_q:+g} 张 / 账本 {exp_q:+g} 张"
                    f"（差 {act_q - exp_q:+g} 张，容差 {tol:g}%）")
    res.checked_legs = total_legs
    res.ok = not res.issues
    log(("✓ " if res.ok else "❗ ") + res.summary())
    return res


def _leg_owner(positions, ex: str, symbol: str) -> dict:
    """按交易所/symbol 找到账本中对应腿的仓位与方向（仅用于告警/审计展示）。"""
    for pos in positions or []:
        if (str(getattr(pos, "long_exchange", "") or "").lower() == ex
                and str(getattr(pos, "long_symbol", "") or "") == symbol):
            return {"position_id": str(getattr(pos, "id", "")),
                    "coin": str(getattr(pos, "coin", "")), "side": "long"}
        if (str(getattr(pos, "short_exchange", "") or "").lower() == ex
                and str(getattr(pos, "short_symbol", "") or "") == symbol):
            return {"position_id": str(getattr(pos, "id", "")),
                    "coin": str(getattr(pos, "coin", "")), "side": "short"}
    return {"position_id": "", "coin": "", "side": "orphan"}


def reconcile_positions_runtime(
    store,
    clients: dict[str, Any],
    *,
    tol_pct: float | None = None,
    min_lot_qty: float | None = None,
    min_lot_fn=None,
    log_fn=None,
) -> ReconcileResult:
    """运行期轻量对账：按账本当前腿的 symbol 只查指定 symbol 的实际持仓并比对。

    - 纸面模式（无 live 客户端）或无账本持仓：直接 skipped。
    - 调 client.get_positions(symbols=[...]) 轻量查询（没有该方法时回退 open_positions 过滤）。
    - 任一腿 |实际 - 账本| ≥ max(Min_Lot_Size, 1e-9) 判为非预期变动，写入 mismatches；
      min_lot 优先取调用方传入的 min_lot_fn(client, symbol)（交易所最小下单量），
      取不到时回退 RECONCILE_TOL_PCT 相对容差。
    - 只读：不自动改仓/改账本，由调用方决定 HALT/告警/残余风险处置。
    """
    def log(msg: str) -> None:
        if log_fn is not None:
            try:
                log_fn(msg)
            except Exception:  # noqa: BLE001
                pass

    live_clients = {str(k).lower(): c for k, c in (clients or {}).items()
                    if getattr(c, "live", False)}
    positions = list(getattr(store, "positions", []) or [])
    if not live_clients:
        res = ReconcileResult(ok=True, skipped=True, mode="runtime")
        return res
    if not positions:
        return ReconcileResult(ok=True, mode="runtime")

    tol = settings.RECONCILE_TOL_PCT if tol_pct is None else float(tol_pct)
    tol = max(0.0, tol)
    expected = _expected_legs_from_positions(positions)
    res = ReconcileResult(ok=True, mode="runtime")
    res.checked_exchanges = sorted(set(live_clients) | set(expected))

    for ex in sorted(expected):
        if ex not in live_clients:
            issue = f"{ex} 账本有持仓但缺少真实客户端，无法核对该腿"
            res.issues.append(issue)
            res.query_errors.append(issue)

    total_legs = 0
    observed: dict[str, dict[str, float]] = {}
    for ex in sorted(live_clients):
        client = live_clients[ex]
        exp_map = expected.get(ex, {})
        if not exp_map:
            continue
        total_legs += len(exp_map)
        symbols = sorted(exp_map)
        actual_map: dict[str, float] | None
        try:
            fn = getattr(client, "get_positions", None)
            if callable(fn):
                actual = fn(symbols)
                if actual is not None:
                    actual = {str(sym): float(qty) for sym, qty in actual.items()}
                    wanted = set(symbols)
                    actual = {sym: qty for sym, qty in actual.items() if sym in wanted}
            else:
                rows = client.open_positions()
                if rows is None:
                    actual = None
                else:
                    wanted = set(symbols)
                    actual = {str(sym): float(qty) for sym, qty in rows.items()
                              if str(sym) in wanted}
            actual_map = actual
        except Exception as exc:  # noqa: BLE001
            actual_map = None
            err = f"{ex} 实际持仓查询异常：{str(exc)[:120]}"
        else:
            err = ""
        if actual_map is None:
            issue = err or f"{ex} 不支持/无法获取指定 symbol 持仓（fail-closed，无法确认外部变动）"
            res.issues.append(issue)
            res.query_errors.append(issue)
            continue
        actual_map = {sym: float(q) for sym, q in actual_map.items() if abs(float(q)) > 1e-12}
        observed[ex] = actual_map
        for sym in sorted(set(exp_map) | set(actual_map)):
            exp_q = float(exp_map.get(sym, 0.0))
            act_q = float(actual_map.get(sym, 0.0))
            diff = abs(act_q - exp_q)
            if diff <= 1e-9:
                continue
            tol_q = max(1e-9, abs(exp_q) * tol / 100.0)
            min_lot = float(min_lot_qty or 0.0)
            if min_lot <= 0 and min_lot_fn is not None:
                try:
                    min_lot = float(min_lot_fn(client, sym) or 0.0)
                except Exception:  # noqa: BLE001
                    min_lot = 0.0
            if min_lot > 0:
                threshold = max(1e-9, min_lot)
                triggered = diff + 1e-9 >= threshold
            else:
                threshold = tol_q
                triggered = diff > threshold
            if not triggered:
                continue
            owner = _leg_owner(positions, ex, sym)
            side = owner.get("side") or ("long" if exp_q > 0 else "short" if exp_q < 0 else "orphan")
            if abs(exp_q) <= 1e-9:
                issue = (f"{ex} {sym} 发现孤立持仓：实际 {act_q:+g} 张，账本无此腿"
                         f"（外部新增/残留，需人工核对处理）")
            elif abs(act_q) <= 1e-9:
                issue = (f"{ex} {sym} 实际无持仓，账本应为 {exp_q:+g} 张"
                         f"（Δ {diff:g} ≥ 阈值 {threshold:g}，疑似强平/ADL/人工平仓）")
            else:
                issue = (f"{ex} {sym} 持仓不一致：实际 {act_q:+g} 张 / 账本 {exp_q:+g} 张"
                         f"（Δ {diff:g} ≥ 阈值 {threshold:g}，外部篡改/非预期变动）")
            res.issues.append(issue)
            rec = {
                "kind": "orphan" if abs(exp_q) <= 1e-9 else
                        ("missing" if abs(act_q) <= 1e-9 else "mismatch"),
                "exchange": ex, "symbol": sym,
                "expected_qty": exp_q, "actual_qty": act_q, "diff_qty": diff,
                "threshold": threshold, "min_lot": (min_lot if min_lot > 0 else None),
                "position_id": owner.get("position_id", ""),
                "coin": owner.get("coin", ""), "side": side,
                "detail": issue,
            }
            res.mismatches.append(rec)
            if abs(act_q) > 1e-9:
                res.residuals.append({
                    "exchange": ex, "symbol": sym, "actual_qty": act_q,
                    "expected_qty": exp_q, "side": side,
                    "position_id": owner.get("position_id", ""),
                    "coin": owner.get("coin", ""), "kind": rec["kind"],
                })
    # 任一腿被外部篡改后，同一账本持仓的其余实际持仓腿也属于“残余孤立持仓”
    if res.mismatches:
        have = {(r.get("exchange"), r.get("symbol")) for r in res.residuals}
        affected_ids = {str(m.get("position_id") or "") for m in res.mismatches}
        for pos in positions:
            pid = str(getattr(pos, "id", "") or "")
            if affected_ids and pid not in affected_ids:
                continue
            for side, ex, sym in (
                ("long", str(getattr(pos, "long_exchange", "") or "").lower(),
                 str(getattr(pos, "long_symbol", "") or "")),
                ("short", str(getattr(pos, "short_exchange", "") or "").lower(),
                 str(getattr(pos, "short_symbol", "") or "")),
            ):
                if not ex or not sym or (ex, sym) in have:
                    continue
                act_q = float(observed.get(ex, {}).get(sym, 0.0) or 0.0)
                if abs(act_q) <= 1e-9:
                    continue
                res.residuals.append({
                    "exchange": ex, "symbol": sym, "actual_qty": act_q,
                    "expected_qty": float(expected.get(ex, {}).get(sym, 0.0) or 0.0),
                    "side": side, "position_id": pid,
                    "coin": getattr(pos, "coin", "") or "", "kind": "residual_leg",
                })
                have.add((ex, sym))
    res.checked_legs = total_legs
    res.ok = not res.issues
    log(("✓ " if res.ok else "❗ ") + res.summary())
    return res
