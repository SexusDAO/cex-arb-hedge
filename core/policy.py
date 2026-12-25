"""仓位轮换决策（纯逻辑，阈值可注入，便于测试）。

每一轮拿到：
  - positions：当前持仓（last_gap_8h_pct / last_apr_pct / low_apr_streak 等已由引擎刷新）
  - opps：通过 listener 过滤链的候选机会
  - store：状态（冷却、单日计数）
  - now：当前时间戳

决策规则（优先级从高到低）：
  0. [可选，默认关闭] 结算周期中途变化（交易所自动切 1h/4h 等）：
     仅当 EXIT_ON_INTERVAL_CHANGE=true 时 CLOSE 退出重估；默认只记录，
     继续按实时 APR 优势消失、结算窗口和风控规则处理。
  1. 优势消失：持仓实时 APR < exit_min_apr 连续 exit_confirm_cycles 轮 →
     有合格候选则 ROTATE，没有则 CLOSE（费率翻转 / 价差收敛都属于这一类）。
  2. 更优机会：
     - 资费仓：两腿都完成结算后，按结算周期平均到每小时的净收益与市场最优
       资费候选比较；候选净时薪 > 当前时薪才 ROTATE。
     - 价差仓：价差缩小后，比较「剩余价差收敛收益 × 折算系数 + 下一笔资费触发」
       与市场最优资费套利的净期望 USD；前者严格小于后者才平仓换套利。
  3. 空仓位：仍有仓位名额、未在风险暂停期且单日开仓未超限 → OPEN 净期望最优候选。
  4. 其余 HOLD。
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from config import settings
from core.state import Position, StateStore
from signals.models import Opportunity


# 候选资格：持有 horizon_h 后的净收益（扣开仓成本）> 0 才值得开
def horizon_yield_pct(gap_8h_pct: float, horizon_h: float) -> float:
    return gap_8h_pct * horizon_h / 8.0


def oneway_fee_pct(ex1: str, ex2: str, fee_bps: dict[str, float]) -> float:
    """单边（两条腿各一笔 taker）合计费率，% of notional。"""
    return (fee_bps.get(ex1.lower(), 6.0) + fee_bps.get(ex2.lower(), 6.0)) / 100.0


def entry_cost_pct(opp: Opportunity, fee_bps: dict[str, float], slippage_bps: float) -> float:
    """开仓成本 %：两腿 taker + 两腿滑点 + 不利的入场盘口价差（有利价差不抵扣，保守）。"""
    return (oneway_fee_pct(opp.long.exchange, opp.short.exchange, fee_bps)
            + 2.0 * slippage_bps / 100.0
            + max(0.0, -(opp.price_gap_pct or 0.0)))


def _side_exit_cost_pct(long_ex: str, short_ex: str, fee_bps: dict[str, float],
                        slippage_bps: float) -> float:
    """平仓成本 %：两腿 taker + 两腿滑点（与建仓对称，开+平共 4 笔 taker）。"""
    return (oneway_fee_pct(long_ex, short_ex, fee_bps)
            + 2.0 * slippage_bps / 100.0)


def exit_cost_pct(pos: Position, fee_bps: dict[str, float], slippage_bps: float) -> float:
    return _side_exit_cost_pct(pos.long_exchange, pos.short_exchange, fee_bps, slippage_bps)


def roundtrip_cost_pct(opp: Opportunity, fee_bps: dict[str, float], slippage_bps: float) -> float:
    """完整开+平往返成本 %：两边各开各平共 4 笔 taker + 进出滑点 + 不利入场价差。"""
    return (entry_cost_pct(opp, fee_bps, slippage_bps)
            + _side_exit_cost_pct(opp.long.exchange, opp.short.exchange, fee_bps, slippage_bps))


# ---------------------------------------------------------------- 时薪 / 下一笔资费 / 价差估值
def funding_hourly_usd(long_rate_8h_pct: float, short_rate_8h_pct: float,
                       notional_usd: float) -> float:
    """两腿资费按各自结算周期平均到每小时的净美元收益（正=收钱）。"""
    return (float(short_rate_8h_pct) - float(long_rate_8h_pct)) / 100.0 * float(notional_usd) / 8.0


def _upcoming_funding_ts(ts, interval_h: float, now: float) -> float | None:
    try:
        t = float(ts or 0.0)
    except (TypeError, ValueError):
        return None
    if t <= 0:
        return None
    iv = float(interval_h or 8.0) * 3600.0
    if iv <= 0:
        return t if t > now else None
    if t > now:
        return t
    k = math.floor((now - t) / iv) + 1
    return t + k * iv


def next_funding_income_usd(
    *,
    long_rate_8h_pct: float,
    short_rate_8h_pct: float,
    notional_usd: float,
    long_next_ts: float = 0.0,
    short_next_ts: float = 0.0,
    long_interval_h: float = 8.0,
    short_interval_h: float = 8.0,
    now: float = 0.0,
) -> float:
    """最近一次资费触发的预估净现金流（USD，正=账户收钱）。

    两腿分别按当前结算周期折算单次费率；只统计最早触发时刻的腿（容差 1s）。
    若两腿都没有结算时间戳，则退化为两腿各自一个周期的合计（相等周期时=gap×名义）。
    """
    iv_l = float(long_interval_h or 8.0)
    iv_s = float(short_interval_h or 8.0)
    up_l = _upcoming_funding_ts(long_next_ts, iv_l, now)
    up_s = _upcoming_funding_ts(short_next_ts, iv_s, now)
    payments: list[tuple[float, float]] = []
    if up_l is not None:
        rate_pct = float(long_rate_8h_pct) * iv_l / 8.0
        payments.append((up_l, -rate_pct / 100.0 * float(notional_usd)))
    if up_s is not None:
        rate_pct = float(short_rate_8h_pct) * iv_s / 8.0
        payments.append((up_s, rate_pct / 100.0 * float(notional_usd)))
    if not payments:
        return ((float(short_rate_8h_pct) * iv_s - float(long_rate_8h_pct) * iv_l)
                / 8.0 / 100.0 * float(notional_usd))
    earliest = min(ts for ts, _ in payments)
    return sum(amt for ts, amt in payments if ts - earliest <= 1.0)


def price_carry_gone(apr_pct: float, gap_8h_pct: float, min_apr: float) -> bool:
    if min_apr > 0:
        return gap_8h_pct <= 0 or apr_pct < min_apr
    return gap_8h_pct <= 0


def position_leg_rates(pos: Position) -> tuple[float, float]:
    lr, sr = pos.last_long_rate_8h_pct, pos.last_short_rate_8h_pct
    gap = float(pos.last_gap_8h_pct or 0.0)
    if lr is None and sr is None:
        return 0.0, gap
    if lr is None:
        lr = float(sr) - gap
    if sr is None:
        sr = float(lr) + gap
    return float(lr), float(sr)


def position_next_funding_income_usd(pos: Position, now: float) -> float:
    lr, sr = position_leg_rates(pos)
    return next_funding_income_usd(
        long_rate_8h_pct=lr,
        short_rate_8h_pct=sr,
        notional_usd=pos.notional_usd,
        long_next_ts=pos.next_funding_long_ts,
        short_next_ts=pos.next_funding_short_ts,
        long_interval_h=pos.funding_interval_long_h,
        short_interval_h=pos.funding_interval_short_h,
        now=now,
    )


def position_spread_profit_usd(pos: Position) -> float:
    """剩余价差收敛潜在收益（按面值，USD）：优先用引擎刷新值，否则 gap×名义。"""
    if pos.last_spread_profit_usd is not None:
        return float(pos.last_spread_profit_usd)
    if pos.last_price_gap_pct is None:
        return 0.0
    return float(pos.notional_usd) * float(pos.last_price_gap_pct) / 100.0


def position_entry_price_gap_pct(pos: Position) -> float | None:
    if pos.entry_price_gap_pct is not None:
        return float(pos.entry_price_gap_pct)
    if pos.entry_price_long > 0 and pos.entry_price_short > 0:
        return (pos.entry_price_short - pos.entry_price_long) / pos.entry_price_long * 100.0
    return None


def funding_both_legs_settled(pos: Position) -> bool:
    """开仓后多/空两腿是否都已至少完成一次资费结算；无时间戳时退回旧规则。"""
    has_l = (pos.next_funding_long_ts or 0.0) > 0 or (pos.last_settlement_long_ts or 0.0) > 0
    has_s = (pos.next_funding_short_ts or 0.0) > 0 or (pos.last_settlement_short_ts or 0.0) > 0
    if not (has_l and has_s):
        return True
    return (pos.last_settlement_long_ts >= pos.entry_ts - 1.0
            and pos.last_settlement_short_ts >= pos.entry_ts - 1.0)


@dataclass
class Action:
    type: str                        # OPEN / HOLD / CLOSE / ROTATE / NONE
    reason: str = ""
    coin: str = ""
    position_id: str = ""
    candidate: Opportunity | None = None
    live_apr_pct: float | None = None
    gain_pct: float | None = None    # 轮换：持有期内多赚的 %
    cost_pct: float | None = None    # 轮换：切换成本 %
    remaining_spread_usd: float | None = None   # 价差仓：剩余价差收敛面值 USD
    next_funding_usd: float | None = None       # 价差仓：下一笔资费触发 USD
    hold_value_usd: float | None = None          # 价差仓：继续持有价值（折算后价差+下一笔资费）
    arb_value_usd: float | None = None           # 价差仓：市场最优资费套利净期望 USD
    current_hourly_usd: float | None = None      # 资费仓：当前平均每小时净收益 USD
    best_hourly_usd: float | None = None         # 资费仓：市场最优候选净时薪 USD


class RotationPolicy:
    def __init__(
        self,
        *,
        exit_min_apr: float | None = None,
        exit_confirm_cycles: int | None = None,
        horizon_h: float | None = None,
        cost_mult: float | None = None,
        min_hold_min: float | None = None,
        max_positions: int | None = None,
        max_opens_per_day: int | None = None,
        fee_bps: dict[str, float] | None = None,
        slippage_bps: float | None = None,
        exit_on_interval_change: bool | None = None,
        price_require_positive_funding: bool | None = None,
        price_exit_min_apr: float | None = None,
        price_exit_confirm_cycles: int | None = None,
        price_spread_haircut: float | None = None,
    ) -> None:
        self.exit_min_apr = settings.EXIT_MIN_APR if exit_min_apr is None else float(exit_min_apr)
        self.exit_confirm_cycles = (settings.EXIT_CONFIRM_CYCLES if exit_confirm_cycles is None
                                    else int(exit_confirm_cycles))
        self.horizon_h = settings.ROTATE_HORIZON_H if horizon_h is None else float(horizon_h)
        self.cost_mult = settings.ROTATE_COST_MULT if cost_mult is None else float(cost_mult)
        self.min_hold_min = settings.MIN_HOLD_MIN if min_hold_min is None else float(min_hold_min)
        self.max_positions = settings.MAX_POSITIONS if max_positions is None else int(max_positions)
        self.max_opens_per_day = (settings.MAX_OPENS_PER_DAY if max_opens_per_day is None
                                  else int(max_opens_per_day))
        self.fee_bps = fee_bps or settings.TAKER_FEE_BPS
        self.slippage_bps = settings.SLIPPAGE_BPS if slippage_bps is None else float(slippage_bps)
        self.exit_on_interval_change = (
            settings.EXIT_ON_INTERVAL_CHANGE if exit_on_interval_change is None
            else bool(exit_on_interval_change))
        self.price_require_positive_funding = (
            settings.PRICE_REQUIRE_POSITIVE_FUNDING if price_require_positive_funding is None
            else bool(price_require_positive_funding))
        self.price_exit_min_apr = (settings.PRICE_EXIT_MIN_APR if price_exit_min_apr is None
                                   else float(price_exit_min_apr))
        self.price_exit_confirm_cycles = (
            settings.PRICE_EXIT_CONFIRM_CYCLES if price_exit_confirm_cycles is None
            else int(price_exit_confirm_cycles))
        self.price_spread_haircut = (settings.PRICE_SPREAD_HAIRCUT if price_spread_haircut is None
                                     else float(price_spread_haircut))
        self.price_spread_haircut = max(0.0, min(1.0, self.price_spread_haircut))

    # ---------------- 成本 / 收益估算 ----------------
    def entry_cost_pct(self, opp: Opportunity) -> float:
        return entry_cost_pct(opp, self.fee_bps, self.slippage_bps)

    def exit_cost_pct(self, pos: Position) -> float:
        return exit_cost_pct(pos, self.fee_bps, self.slippage_bps)

    def roundtrip_cost_pct(self, opp: Opportunity) -> float:
        return roundtrip_cost_pct(opp, self.fee_bps, self.slippage_bps)

    def switch_cost_pct(self, pos: Position, cand: Opportunity) -> float:
        # 持有旧仓到 horizon 也要付旧仓平仓费；切换的增量成本 = 新候选的完整开+平成本
        return self.roundtrip_cost_pct(cand)

    def net_horizon_pct(self, opp: Opportunity) -> float:
        """持有 horizon_h 的期望净收益（%）：费率差收益 − 完整开平往返成本（4 笔 taker）。"""
        return horizon_yield_pct(opp.gap_8h_pct, self.horizon_h) - self.roundtrip_cost_pct(opp)

    def price_expected_net_pct(self, opp: Opportunity) -> float:
        """价差候选的 horizon 净期望：价差收敛按折算系数计入 + 正资费 − 往返成本。"""
        spread = (opp.price_gap_pct or 0.0) * self.price_spread_haircut
        return spread + horizon_yield_pct(opp.gap_8h_pct, self.horizon_h) - self.roundtrip_cost_pct(opp)

    def expected_net_pct(self, opp: Opportunity) -> float:
        if opp.mode == "price":
            return self.price_expected_net_pct(opp)
        return self.net_horizon_pct(opp)

    def expected_net_usd(self, opp: Opportunity, notional_usd: float) -> float:
        return self.expected_net_pct(opp) / 100.0 * float(notional_usd)

    def expected_hourly_net_usd(self, opp: Opportunity, notional_usd: float) -> float:
        hours = max(self.horizon_h, 1e-9)
        return self.expected_net_usd(opp, notional_usd) / hours

    def gain_pct(self, pos: Position, cand: Opportunity) -> float:
        """换到 cand 相比继续持有 pos，在 horizon_h 内多赚的资费差（%）。"""
        return horizon_yield_pct(cand.gap_8h_pct - pos.last_gap_8h_pct, self.horizon_h)

    def current_funding_hourly_usd(self, pos: Position) -> float:
        if (pos.last_long_rate_8h_pct is None and pos.last_short_rate_8h_pct is None
                and pos.funding_hourly_usd):
            return float(pos.funding_hourly_usd)
        lr, sr = position_leg_rates(pos)
        return funding_hourly_usd(lr, sr, pos.notional_usd)

    def remaining_spread_usd(self, pos: Position) -> float:
        return position_spread_profit_usd(pos)

    def next_funding_usd(self, pos: Position, now: float) -> float:
        if pos.next_funding_income_usd is not None:
            return float(pos.next_funding_income_usd)
        return position_next_funding_income_usd(pos, now)

    # ---------------- 候选筛选 ----------------
    def eligible_candidates(
        self,
        opps: list[Opportunity],
        positions: list[Position],
        store: StateStore,
        now: float,
    ) -> list[Opportunity]:
        held_coins = {p.coin.upper() for p in positions}
        out: list[Opportunity] = []
        for o in opps:
            if o.mode not in ("funding", "price"):
                continue
            if (o.note or "").startswith("疑似"):
                continue                            # 同名不同标的（假机会），禁止开新仓
            if o.coin.upper() in held_coins:
                continue
            if store.in_cooldown(o.coin, now):
                continue
            if o.mode == "price":
                if o.price_gap_pct is None or o.price_gap_pct <= 0:
                    continue
                if self.price_require_positive_funding:
                    if o.gap_8h_pct <= 0:
                        continue
                    next_pay = next_funding_income_usd(
                        long_rate_8h_pct=o.long.rate_8h_pct,
                        short_rate_8h_pct=o.short.rate_8h_pct,
                        notional_usd=1.0,
                        long_next_ts=o.long.next_funding_ts or 0.0,
                        short_next_ts=o.short.next_funding_ts or 0.0,
                        long_interval_h=o.long.funding_interval_h or 8.0,
                        short_interval_h=o.short.funding_interval_h or 8.0,
                        now=now,
                    )
                    if next_pay <= 0:
                        continue                    # 下一笔资费触发净扣钱，不强开价差
            if self.expected_net_pct(o) <= 0:
                continue                            # 持有期内赚不回开仓成本
            out.append(o)
        out.sort(key=self.expected_net_pct, reverse=True)
        return out

    def _daily_ok(self, store: StateStore, now: float) -> bool:
        return store.opens_today(now) < self.max_opens_per_day

    # ---------------- 决策 ----------------
    def decide(
        self,
        positions: list[Position],
        opps: list[Opportunity],
        store: StateStore,
        now: float,
    ) -> list[Action]:
        actions: list[Action] = []
        cands = self.eligible_candidates(opps, positions, store, now)
        funding_cands = [c for c in cands if c.mode == "funding"]
        paused_until = float(getattr(store, "risk_pause_until", 0.0) or 0.0)
        risk_paused = paused_until > now
        closing: set[str] = set()
        used_coins: set[str] = set()
        pending_opens = 0   # ROTATE 会占掉一个仓位名额

        def take_candidate(pool: list[Opportunity]) -> Opportunity | None:
            for c in pool:
                if c.coin.upper() not in used_coins:
                    return c
            return None

        for pos in positions:
            mode = getattr(pos, "mode", "funding") or "funding"
            if pos.status != "OPEN":
                actions.append(Action("HOLD", position_id=pos.id, coin=pos.coin,
                                      reason="仓位状态异常（CLOSE_NAKED），等待人工处理"))
                continue
            if pos.last_quote_ts <= 0:
                actions.append(Action("HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                                      reason="本轮未取到实时报价，跳过该仓位决策"))
                continue

            # 0) [可选，默认关闭] 结算周期中途变化：默认只记录，继续走实时规则
            if pos.interval_changed_ts > 0 and self.exit_on_interval_change:
                note = pos.interval_change_note or "结算周期变化"
                closing.add(pos.id)
                actions.append(Action(
                    "CLOSE", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    reason=f"结算周期变化（{note}），收益结构已改变 → 平仓退出",
                ))
                continue

            # ---------------- 价差仓位规则 ----------------
            if mode == "price":
                # 价差仓的正向资费要求消失 → 确认后退出/换资费套利
                if price_carry_gone(pos.last_apr_pct, pos.last_gap_8h_pct, self.price_exit_min_apr):
                    if pos.price_low_funding_streak >= self.price_exit_confirm_cycles:
                        cand = (take_candidate(funding_cands)
                                if (self._daily_ok(store, now) and not risk_paused) else None)
                        closing.add(pos.id)
                        if cand is not None:
                            used_coins.add(cand.coin.upper())
                            pending_opens += 1
                            actions.append(Action(
                                "ROTATE", position_id=pos.id, coin=pos.coin, candidate=cand,
                                live_apr_pct=pos.last_apr_pct,
                                gain_pct=round(self.gain_pct(pos, cand), 4),
                                cost_pct=round(self.switch_cost_pct(pos, cand), 4),
                                reason=(f"价差仓资费转负/低于要求（gap {pos.last_gap_8h_pct:+.4f}%/8h，"
                                        f"APR {pos.last_apr_pct:,.0f}%，连续 {pos.price_low_funding_streak} 轮）"
                                        f" → 平掉换资费套利 {cand.coin} (APR {cand.apr_pct:,.0f}%)"),
                            ))
                        else:
                            tail = ("风险暂停期间不开新仓 → 平仓" if risk_paused
                                    else "无合格资费替代 → 平仓")
                            actions.append(Action(
                                "CLOSE", position_id=pos.id, coin=pos.coin,
                                live_apr_pct=pos.last_apr_pct,
                                reason=(f"价差仓资费转负/低于要求（gap {pos.last_gap_8h_pct:+.4f}%/8h，"
                                        f"APR {pos.last_apr_pct:,.0f}%，连续 {pos.price_low_funding_streak} 轮），{tail}"),
                            ))
                    else:
                        actions.append(Action(
                            "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                            reason=(f"价差仓资费转负/低于要求（gap {pos.last_gap_8h_pct:+.4f}%/8h），"
                                    f"待确认 {pos.price_low_funding_streak}/{self.price_exit_confirm_cycles}"),
                        ))
                    continue

                entry_gap = position_entry_price_gap_pct(pos)
                cur_gap = pos.last_price_gap_pct
                if entry_gap is None or cur_gap is None:
                    actions.append(Action("HOLD", position_id=pos.id, coin=pos.coin,
                                          live_apr_pct=pos.last_apr_pct,
                                          reason="缺少入场/实时价差，暂不比较，继续持有"))
                    continue

                if cur_gap < entry_gap - 1e-9:
                    raw_spread = self.remaining_spread_usd(pos)
                    adj_spread = raw_spread * self.price_spread_haircut
                    next_f = self.next_funding_usd(pos, now)
                    hold_val = adj_spread + next_f
                    best = funding_cands[0] if funding_cands else None
                    arb_val = (self.net_horizon_pct(best) / 100.0 * pos.notional_usd
                               if best is not None else None)
                    cmp_fields = dict(
                        remaining_spread_usd=round(raw_spread, 6),
                        next_funding_usd=round(next_f, 6),
                        hold_value_usd=round(hold_val, 6),
                        arb_value_usd=(round(arb_val, 6) if arb_val is not None else None),
                    )
                    base_txt = (f"价差已缩小（{entry_gap:+.3f}% → {cur_gap:+.3f}%）：剩余价差面值 "
                                f"${raw_spread:.2f}×折算 {self.price_spread_haircut:g}=${adj_spread:.2f} + "
                                f"下一笔资费 ${next_f:+.2f} = ${hold_val:.2f}")
                    if best is None:
                        actions.append(Action(
                            "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                            **cmp_fields,
                            reason=f"{base_txt}；市场无合格资费套利候选，继续持有",
                        ))
                    elif hold_val + 1e-9 < arb_val:
                        if not self._daily_ok(store, now):
                            actions.append(Action(
                                "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                                **cmp_fields,
                                reason=(f"{base_txt} < 最优资费套利 {best.coin} 净期望 ${arb_val:.2f}，"
                                        f"但单日开仓已达上限 {self.max_opens_per_day}"),
                            ))
                        elif risk_paused:
                            remain_min = max(0.0, paused_until - now) / 60.0
                            actions.append(Action(
                                "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                                **cmp_fields,
                                reason=(f"{base_txt} < 最优资费套利 {best.coin} 净期望 ${arb_val:.2f}，"
                                        f"但风险暂停中（剩余 {remain_min:.1f} 分钟）暂不轮换"),
                            ))
                        else:
                            used_coins.add(best.coin.upper())
                            closing.add(pos.id)
                            pending_opens += 1
                            actions.append(Action(
                                "ROTATE", position_id=pos.id, coin=pos.coin, candidate=best,
                                live_apr_pct=pos.last_apr_pct,
                                gain_pct=round(self.gain_pct(pos, best), 4),
                                cost_pct=round(self.switch_cost_pct(pos, best), 4),
                                **cmp_fields,
                                reason=(f"{base_txt} < 市场最优资费套利 {best.coin} 净期望 "
                                        f"${arb_val:.2f}（{self.horizon_h:g}h，APR {best.apr_pct:,.0f}%）"
                                        f" → 平仓价差仓位，转而做套利"),
                            ))
                    else:
                        actions.append(Action(
                            "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                            **cmp_fields,
                            reason=(f"{base_txt} ≥ 市场最优资费套利 {best.coin} 净期望 "
                                    f"${arb_val:.2f}，继续持有"),
                        ))
                else:
                    actions.append(Action(
                        "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                        reason=(f"价差未缩小（当前 {cur_gap:+.3f}% ≥ 入场 {entry_gap:+.3f}%），"
                                f"继续持有赚价差+正资费"),
                    ))
                continue

            # ---------------- 资费仓位规则 ----------------
            # 1) 优势消失
            if pos.last_apr_pct < self.exit_min_apr:
                if pos.low_apr_streak >= self.exit_confirm_cycles:
                    cand = (take_candidate(funding_cands)
                            if (self._daily_ok(store, now) and not risk_paused) else None)
                    closing.add(pos.id)
                    if cand is not None:
                        used_coins.add(cand.coin.upper())
                        pending_opens += 1
                        actions.append(Action(
                            "ROTATE", position_id=pos.id, coin=pos.coin, candidate=cand,
                            live_apr_pct=pos.last_apr_pct,
                            gain_pct=round(self.gain_pct(pos, cand), 4),
                            cost_pct=round(self.switch_cost_pct(pos, cand), 4),
                            reason=(f"优势消失(APR {pos.last_apr_pct:,.0f}% < {self.exit_min_apr:g}%，"
                                    f"连续 {pos.low_apr_streak} 轮) → 平掉换更优 {cand.coin} "
                                    f"(APR {cand.apr_pct:,.0f}%)"),
                        ))
                    else:
                        tail = ("风险暂停期间不开新仓 → 平仓" if risk_paused
                                else "无合格替代 → 平仓")
                        actions.append(Action(
                            "CLOSE", position_id=pos.id, coin=pos.coin,
                            live_apr_pct=pos.last_apr_pct,
                            reason=(f"优势消失(APR {pos.last_apr_pct:,.0f}% < {self.exit_min_apr:g}%，"
                                    f"连续 {pos.low_apr_streak} 轮)，{tail}"),
                        ))
                else:
                    actions.append(Action(
                        "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                        reason=(f"APR {pos.last_apr_pct:,.0f}% 低于阈值 {self.exit_min_apr:g}%，"
                                f"待确认 {pos.low_apr_streak}/{self.exit_confirm_cycles}"),
                    ))
                continue

            # 2) 更优机会：两腿都结算后，按平均时薪与市场资费候选比较
            if not funding_both_legs_settled(pos):
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    reason=(f"等待两腿都完成资费结算后再与市场比较时薪"
                            f"（多腿 {pos.last_settlement_long_ts:g} / 空腿 {pos.last_settlement_short_ts:g}）"),
                ))
                continue
            held_s = now - pos.entry_ts
            if held_s < self.min_hold_min * 60.0:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    reason=f"最短持有期内（{held_s / 60.0:.1f}/{self.min_hold_min:g} 分钟）",
                ))
                continue

            best = take_candidate(funding_cands)
            cur_hourly = self.current_funding_hourly_usd(pos)
            if best is None:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    current_hourly_usd=round(cur_hourly, 6),
                    reason=f"无更优资费候选，继续持有吃资费（当前约 ${cur_hourly:+.4f}/h）",
                ))
                continue
            gain = self.gain_pct(pos, best)
            cost = self.switch_cost_pct(pos, best)
            best_hourly = self.expected_hourly_net_usd(best, pos.notional_usd)
            if not self._daily_ok(store, now):
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    current_hourly_usd=round(cur_hourly, 6), best_hourly_usd=round(best_hourly, 6),
                    reason=f"候选 {best.coin} 时薪更优，但单日开仓已达上限 {self.max_opens_per_day}",
                ))
            elif risk_paused:
                remain_min = max(0.0, paused_until - now) / 60.0
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    current_hourly_usd=round(cur_hourly, 6), best_hourly_usd=round(best_hourly, 6),
                    reason=(f"候选 {best.coin} 时薪更优，但风险暂停中（剩余 {remain_min:.1f} 分钟）"
                            f"暂不轮换"),
                ))
            elif best_hourly > cur_hourly + 1e-9:
                used_coins.add(best.coin.upper())
                closing.add(pos.id)
                pending_opens += 1
                actions.append(Action(
                    "ROTATE", position_id=pos.id, coin=pos.coin, candidate=best,
                    live_apr_pct=pos.last_apr_pct, gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    current_hourly_usd=round(cur_hourly, 6), best_hourly_usd=round(best_hourly, 6),
                    reason=(f"更优时薪 {best.coin}：市场净时薪 ${best_hourly:.4f}/h > 当前 "
                            f"${cur_hourly:.4f}/h（{self.horizon_h:g}h 多赚 {gain:.3f}% > "
                            f"切换成本 {cost:.3f}%）"),
                ))
            else:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    current_hourly_usd=round(cur_hourly, 6), best_hourly_usd=round(best_hourly, 6),
                    reason=(f"市场最优时薪 {best.coin} ${best_hourly:.4f}/h ≤ 当前 "
                            f"${cur_hourly:.4f}/h，不足以覆盖切换成本，继续持有吃资费"),
                ))

        # 3) 空仓位开新仓
        slots = self.max_positions - (len(positions) - len(closing) + pending_opens)
        if slots > 0 and risk_paused:
            remain_min = max(0.0, paused_until - now) / 60.0
            actions.append(Action("NONE", reason=f"风险暂停中（剩余 {remain_min:.1f} 分钟），暂不开新仓"))
        else:
            for cand in cands:
                if slots <= 0:
                    break
                if cand.coin.upper() in used_coins:
                    continue
                if not self._daily_ok(store, now):
                    actions.append(Action("NONE", reason=f"有候选 {cand.coin}，但单日开仓已达上限 {self.max_opens_per_day}"))
                    break
                used_coins.add(cand.coin.upper())
                slots -= 1
                mode_txt = "价差" if cand.mode == "price" else "资费"
                spread_txt = (f"，盘口价差 {cand.price_gap_pct:+.3f}%×折算 {self.price_spread_haircut:g}"
                              if cand.mode == "price" else "")
                actions.append(Action(
                    "OPEN", coin=cand.coin, candidate=cand,
                    reason=(f"仓位空余，开最优候选[{mode_txt}]（费率差 {cand.gap_8h_pct:+.4f}%/8h，"
                            f"APR {cand.apr_pct:,.0f}%{spread_txt}，"
                            f"{self.horizon_h:g}h 净期望 {self.expected_net_pct(cand):+.3f}%）"),
                ))

        if not actions:
            actions.append(Action("NONE", reason="空仓且无合格候选"))
        return actions
