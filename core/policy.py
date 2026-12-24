"""仓位轮换决策（纯逻辑，阈值可注入，便于测试）。

每一轮拿到：
  - positions：当前持仓（last_gap_8h_pct / last_apr_pct / low_apr_streak 已由引擎在本轮刷新）
  - opps：通过 listener 过滤链的候选机会
  - store：状态（冷却、单日计数）
  - now：当前时间戳

决策规则（优先级从高到低）：
  1. 优势消失：持仓实时 APR < exit_min_apr 连续 exit_confirm_cycles 轮 →
     有合格候选则 ROTATE，没有则 CLOSE（费率翻转 / 价差收敛都属于这一类）。
  2. 更优机会：持仓满 min_hold_min 后，若最优候选在 horizon_h 内多赚的费率差
     > 切换成本（平旧 exit_cost + 开新 entry_cost）× cost_mult → ROTATE。
  3. 空仓位：仍有仓位名额且单日开仓未超限 → OPEN 最优候选。
  4. 其余 HOLD。
"""
from __future__ import annotations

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


def exit_cost_pct(pos: Position, fee_bps: dict[str, float], slippage_bps: float) -> float:
    return oneway_fee_pct(pos.long_exchange, pos.short_exchange, fee_bps) + 2.0 * slippage_bps / 100.0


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

    # ---------------- 成本 / 收益估算 ----------------
    def entry_cost_pct(self, opp: Opportunity) -> float:
        return entry_cost_pct(opp, self.fee_bps, self.slippage_bps)

    def exit_cost_pct(self, pos: Position) -> float:
        return exit_cost_pct(pos, self.fee_bps, self.slippage_bps)

    def switch_cost_pct(self, pos: Position, cand: Opportunity) -> float:
        return self.exit_cost_pct(pos) + self.entry_cost_pct(cand)

    def net_horizon_pct(self, opp: Opportunity) -> float:
        """持有 horizon_h 的期望净收益（%）：费率差收益 − 开仓成本。"""
        return horizon_yield_pct(opp.gap_8h_pct, self.horizon_h) - self.entry_cost_pct(opp)

    def gain_pct(self, pos: Position, cand: Opportunity) -> float:
        """换到 cand 相比继续持有 pos，在 horizon_h 内多赚的费率差（%）。"""
        return horizon_yield_pct(cand.gap_8h_pct - pos.last_gap_8h_pct, self.horizon_h)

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
            if o.mode != "funding":
                continue
            if (o.note or "").startswith("疑似"):
                continue                            # 同名不同标的（假机会），禁止开新仓
            if o.coin.upper() in held_coins:
                continue
            if store.in_cooldown(o.coin, now):
                continue
            if self.net_horizon_pct(o) <= 0:
                continue                            # 持有期内赚不回开仓成本
            out.append(o)
        out.sort(key=self.net_horizon_pct, reverse=True)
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
        closing: set[str] = set()
        used_coins: set[str] = set()
        pending_opens = 0   # ROTATE 会占掉一个仓位名额

        def take_candidate() -> Opportunity | None:
            for c in cands:
                if c.coin.upper() not in used_coins:
                    return c
            return None

        for pos in positions:
            if pos.status != "OPEN":
                actions.append(Action("HOLD", position_id=pos.id, coin=pos.coin,
                                      reason="仓位状态异常（CLOSE_NAKED），等待人工处理"))
                continue
            if pos.last_quote_ts <= 0:
                actions.append(Action("HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                                      reason="本轮未取到实时报价，跳过该仓位决策"))
                continue

            # 1) 优势消失
            if pos.last_apr_pct < self.exit_min_apr:
                if pos.low_apr_streak >= self.exit_confirm_cycles:
                    cand = take_candidate() if self._daily_ok(store, now) else None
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
                        actions.append(Action(
                            "CLOSE", position_id=pos.id, coin=pos.coin,
                            live_apr_pct=pos.last_apr_pct,
                            reason=(f"优势消失(APR {pos.last_apr_pct:,.0f}% < {self.exit_min_apr:g}%，"
                                    f"连续 {pos.low_apr_streak} 轮)，无合格替代 → 平仓"),
                        ))
                else:
                    actions.append(Action(
                        "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                        reason=(f"APR {pos.last_apr_pct:,.0f}% 低于阈值 {self.exit_min_apr:g}%，"
                                f"待确认 {pos.low_apr_streak}/{self.exit_confirm_cycles}"),
                    ))
                continue

            # 2) 更优机会轮换
            held_s = now - pos.entry_ts
            if held_s < self.min_hold_min * 60.0:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    reason=f"最短持有期内（{held_s / 60.0:.1f}/{self.min_hold_min:g} 分钟）",
                ))
                continue

            best = take_candidate()
            if best is None:
                actions.append(Action("HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                                      reason="无更优候选，继续持有吃资费"))
                continue
            gain = self.gain_pct(pos, best)
            cost = self.switch_cost_pct(pos, best)
            if not self._daily_ok(store, now):
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    reason=f"候选 {best.coin} 更优，但单日开仓已达上限 {self.max_opens_per_day}",
                ))
            elif gain > cost * self.cost_mult:
                used_coins.add(best.coin.upper())
                closing.add(pos.id)
                pending_opens += 1
                actions.append(Action(
                    "ROTATE", position_id=pos.id, coin=pos.coin, candidate=best,
                    live_apr_pct=pos.last_apr_pct, gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    reason=(f"更优机会 {best.coin}（{best.gap_8h_pct:.3f}%/8h vs 当前 "
                            f"{pos.last_gap_8h_pct:.3f}%/8h）：{self.horizon_h:g}h 多赚 {gain:.3f}% > "
                            f"切换成本 {cost:.3f}% × {self.cost_mult:g}"),
                ))
            else:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    reason=(f"候选 {best.coin} 优势不足以覆盖切换成本（{self.horizon_h:g}h 多赚 {gain:.3f}% "
                            f"≤ 成本 {cost:.3f}% × {self.cost_mult:g}）"),
                ))

        # 3) 空仓位开新仓
        slots = self.max_positions - (len(positions) - len(closing) + pending_opens)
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
            actions.append(Action(
                "OPEN", coin=cand.coin, candidate=cand,
                reason=(f"仓位空余，开最优候选（费率差 {cand.gap_8h_pct:+.4f}%/8h，APR {cand.apr_pct:,.0f}%，"
                        f"{self.horizon_h:g}h 净期望 {self.net_horizon_pct(cand):+.3f}%）"),
            ))

        if not actions:
            actions.append(Action("NONE", reason="空仓且无合格候选"))
        return actions
