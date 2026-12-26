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
  1. 资费翻转亏损（gap ≤ 0，资费已倒挂）：直接找机会平仓/换仓（默认 1 轮确认，
     FUNDING_FLIP_EXIT_CONFIRM_CYCLES）；有合格候选则 ROTATE（全部候选不可执行时直接平旧仓，
     不再保留负 carry），没有/风险暂停/基差告警/单日上限则 CLOSE。执行仍受结算前保护约束，
     但两腿均已结算后忽略结算后 EXIT_SETTLE_POST_S 稳定窗（FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD），
     结算后资费断崖不再被 180s 延迟。
  1a. 资费衰减但仍为正收益（gap > 0，但 APR < exit_min_apr 或未来 horizon_h 扣平仓
     成本净收益 ≤ 0）：暂不退出，先持有到两腿都完成开仓后首次资费结算（吃完一次资费），
     之后再按第 2 条共同窗口增量比较决定继续持有/轮换；关闭
     FUNDING_DECAY_WAIT_SETTLEMENT 时回退旧规则（× exit_confirm_cycles 轮退出）。
     价差仓由价差仓资费失效规则处理（不变）。
  1b. 资费仓基差超额止盈（默认开启，BASIS_TAKE_PROFIT_*）：当前基差浮盈扣除旧仓平仓成本
     后的净额 ≥ max(BASIS_TAKE_PROFIT_MIN_USD, 预期 horizon_h 资费收益 × BASIS_TAKE_PROFIT_MULT)
     且满最短持有期 → CLOSE 并跳过结算/TTF 保护，直接锁定一次性基差收益。
  2. 更优机会（已有持仓按同一未来窗口的共同窗口增量 USD 排序，年化只用于展示）：
     - 资费仓：两腿都完成结算后，按同一未来窗口（默认 ROTATE_HORIZON_H=24h）比较
       「继续持有净收益」与「平旧换新净收益」的增量 USD；两分支资金费均按两腿真实结算
       时间表统计（缺 next_ts 退化线性），且两边都扣旧仓退出成本（比较中抵消），新仓扣
       完整开+平往返成本；增量须同时超过 ROTATE_MIN_ADVANTAGE_USD 与名义×
       ROTATE_MIN_ADVANTAGE_PCT% 才 ROTATE。基差按「不变」情景记 0，不计入交易成本，
       也不预扣负价差；实际顺向/收敛盈亏在持仓与平仓时分项核算。
     - 单仓模式（MAX_POSITIONS=1）下同等达标候选优先旧仓两腿交易所配对（可复用平旧释放
       的保证金），跨所候选保留为备选。
     - 价差仓：价差缩小后，比较「剩余价差收敛收益 × 折算系数 + 下一笔资费触发」
       与市场最优资费套利的净期望 USD；前者必须低于后者且增量达到最小优势才平仓换套利。
     - 候选按组合身份（币种+多腿交易所/合约+空腿交易所/合约）竞争：当前持仓的同组合
       已排除；同币不同组合可作替换候选（平旧后才开新），但同轮/空仓最多开一个该币
       仓位，且若已有其他未平仓位持有同币则跳过，避免同币持仓冲突。
  2b. 基差风险告警期（HEDGE_BASIS_WARN_PCT 或扩大速度触发）：禁止新开/轮换新开仓，
       正常 CLOSE 不受限；空仓也不开新仓。
  3. 空仓位：仍有仓位名额、未在风险暂停期且单日开仓未超限 → OPEN 净期望最优候选。
  4. 其余 HOLD。
"""
from __future__ import annotations

import copy
import math
from dataclasses import dataclass, field
from typing import Any

from config import settings
from core import basis as B
from core.state import Position, StateStore
from signals.models import Opportunity, opportunity_identity, position_identity


# 候选资格：持有 horizon_h 后的净期望（扣往返交易成本，基差按中性记 0）> 0 才值得开
def horizon_yield_pct(gap_8h_pct: float, horizon_h: float) -> float:
    return gap_8h_pct * horizon_h / 8.0


def oneway_fee_pct(ex1: str, ex2: str, fee_bps: dict[str, float]) -> float:
    """单边（两条腿各一笔 taker）合计费率，% of notional。"""
    return (fee_bps.get(ex1.lower(), 6.0) + fee_bps.get(ex2.lower(), 6.0)) / 100.0


def trade_cost_pct(long_ex: str, short_ex: str, fee_bps: dict[str, float],
                   slippage_bps: float) -> float:
    """单边（开仓或平仓）已确定交易成本 %：两腿各一笔 taker + 两腿滑点，不含基差。"""
    return oneway_fee_pct(long_ex, short_ex, fee_bps) + 2.0 * slippage_bps / 100.0


def entry_cost_pct(opp: Opportunity, fee_bps: dict[str, float], slippage_bps: float) -> float:
    """开仓交易成本 %：两腿 taker + 两腿滑点。跨腿基差是未实现浮盈亏，不计入成本。"""
    return trade_cost_pct(opp.long.exchange, opp.short.exchange, fee_bps, slippage_bps)


def exit_cost_pct(pos: Position, fee_bps: dict[str, float], slippage_bps: float) -> float:
    """平仓交易成本 %：两腿 taker + 两腿滑点，与开仓对称。"""
    return trade_cost_pct(pos.long_exchange, pos.short_exchange, fee_bps, slippage_bps)


def roundtrip_cost_pct(opp: Opportunity, fee_bps: dict[str, float], slippage_bps: float) -> float:
    """完整开+平往返交易成本 %：4 笔 taker + 进出滑点，不含基差。"""
    return (entry_cost_pct(opp, fee_bps, slippage_bps)
            + trade_cost_pct(opp.long.exchange, opp.short.exchange, fee_bps, slippage_bps))


def leg_spread_pct(bid: float, ask: float) -> float:
    """单腿盘口买一卖一价差（% of mid）；数据无效返回 0。"""
    bid = float(bid or 0.0)
    ask = float(ask or 0.0)
    mid = (bid + ask) / 2.0
    if bid <= 0 or ask <= 0 or ask < bid or mid <= 0:
        return 0.0
    return (ask - bid) / mid * 100.0


def roundtrip_friction_pct(long_ex: str, short_ex: str, fee_bps: dict[str, float],
                           long_spread_pct: float = 0.0, short_spread_pct: float = 0.0) -> float:
    """往返硬摩擦 %：双边开平 4 笔 taker 费 + 两腿盘口宽度（两腿各一笔 taker 已按宽度成交）。"""
    fees = 2.0 * oneway_fee_pct(long_ex, short_ex, fee_bps)
    return fees + max(0.0, float(long_spread_pct or 0.0)) + max(0.0, float(short_spread_pct or 0.0))


def basis_pnl_pct(entry_gap_pct: float, current_gap_pct: float) -> float:
    """未实现/已实现基差盈亏 %（相对单腿名义）：入场价差 − 当前价差，正=朝有利方向。"""
    return float(entry_gap_pct) - float(current_gap_pct)


def basis_pnl_usd(entry_gap_pct: float, current_gap_pct: float, notional_usd: float) -> float:
    """基差盈亏 USD 近似（与 (入场价差−当前价差)/100×名义 同口径）。"""
    return basis_pnl_pct(entry_gap_pct, current_gap_pct) / 100.0 * float(notional_usd)


def basis_scenarios_usd(entry_gap_pct: float | None, notional_usd: float) -> dict[str, float]:
    """基差三情景（未实现，不计入交易成本/净期望基准）：

    unchanged   价差不变 → 0
    converge    价差收敛至 0 → entry_gap/100×名义（负入场价差对应收敛亏损）
    favorable   价差再朝有利方向变动 |entry_gap| → +|entry_gap|/100×名义（额外收益）
    """
    gap = float(entry_gap_pct or 0.0)
    notional = float(notional_usd or 0.0)
    return {
        "unchanged": 0.0,
        "converge": gap / 100.0 * notional,
        "favorable": abs(gap) / 100.0 * notional,
    }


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


def scheduled_funding_income_usd(
    *,
    long_rate_8h_pct: float,
    short_rate_8h_pct: float,
    notional_usd: float,
    long_next_ts: float = 0.0,
    short_next_ts: float = 0.0,
    long_interval_h: float = 8.0,
    short_interval_h: float = 8.0,
    horizon_h: float = 24.0,
    now: float = 0.0,
    long_spike: bool = False,
    short_spike: bool = False,
    spike_carry_factor: float = 0.0,
) -> float | None:
    """按两腿真实结算时间表统计未来 horizon_h 内的资费现金流（USD，正=收钱）。

    与 horizon_yield_pct 的「按平均时薪线性外推」不同，这里把每个实际结算点计入窗口
    (now, now+horizon_h]：最后 1 小时入场时，先吃最近的完整结算，再按后续结算点累计，
    因此能正确体现 4h/8h 最后窗口入场的现金流时点。任一腿缺少 next_ts 时返回 None，
    由调用方退化旧口径。
    long_spike/short_spike：该腿被资金费尖峰检测标为 watch/spike 时，其正向资费收入
    只计最近一次结算，后续结算按 spike_carry_factor 折算（默认 0=不外推瞬时尖峰）；
    负向成本不折算，保持全额。
    """
    if float(long_next_ts or 0.0) <= 0 or float(short_next_ts or 0.0) <= 0:
        return None
    h_s = max(float(horizon_h or 0.0), 0.0) * 3600.0
    end = float(now) + h_s + 1e-6
    total = 0.0
    for sign, rate_8h, next_ts, iv_h, spiked in (
        (-1.0, long_rate_8h_pct, long_next_ts, long_interval_h, bool(long_spike)),
        (1.0, short_rate_8h_pct, short_next_ts, short_interval_h, bool(short_spike)),
    ):
        iv = float(iv_h or 8.0)
        up = _upcoming_funding_ts(next_ts, iv, float(now))
        if up is None or iv <= 0:
            return None
        if up > end:
            continue
        iv_s = iv * 3600.0
        count = float(1 + int(math.floor((end - up + 1e-6) / iv_s)))
        rate_pct = float(rate_8h) * iv / 8.0
        if spiked and count > 1 and sign * rate_pct > 0:
            count = 1.0 + max(0.0, min(1.0, float(spike_carry_factor))) * (count - 1.0)
        total += sign * rate_pct / 100.0 * float(notional_usd) * count
    return total


def price_carry_gone(apr_pct: float, gap_8h_pct: float, min_apr: float,
                     entry_gap_8h_pct: float | None = None,
                     neg_carry_worsen_pct: float = 1.0) -> bool:
    """价差仓资费逻辑是否失效。

    入场时已接受负资费作为成本（entry_gap_8h_pct <= 0）的仓位，不再以「gap <= 0」直接判失效，
    只有资费比入场时显著恶化超过 neg_carry_worsen_pct（%/8h）才确认逻辑破坏。
    """
    if entry_gap_8h_pct is not None and float(entry_gap_8h_pct) <= 0:
        floor_gap = min(float(entry_gap_8h_pct), 0.0) - max(float(neg_carry_worsen_pct), 0.0)
        return float(gap_8h_pct) < floor_gap - 1e-9
    if min_apr > 0:
        return gap_8h_pct <= 0 or apr_pct < min_apr
    return gap_8h_pct <= 0


def funding_forward_net_pct(pos: Position, horizon_h: float, fee_bps: dict[str, float],
                            slippage_bps: float) -> float:
    """当前持仓继续持有 horizon_h 的资费净收益 %：资费差收益 − 未来平仓交易成本。"""
    return (horizon_yield_pct(pos.last_gap_8h_pct, horizon_h)
            - exit_cost_pct(pos, fee_bps, slippage_bps))


def funding_carry_gone(apr_pct: float, gap_8h_pct: float, min_apr: float,
                       forward_net_pct: float) -> bool:
    """资费仓硬退出条件：资费反转/消失、APR 低于阈值、或未来持有净收益 ≤ 0。"""
    return (gap_8h_pct <= 0.0
            or apr_pct < min_apr
            or forward_net_pct <= 0.0)


def funding_flip_loss(gap_8h_pct: float) -> bool:
    """资费是否已直接翻转为亏损：空腿收款抵不过多腿付费（gap ≤ 0）。"""
    return float(gap_8h_pct) <= 0.0


def funding_decay_only(gap_8h_pct: float, apr_pct: float, min_apr: float,
                       forward_net_pct: float) -> bool:
    """资费衰减但仍为正收益：gap > 0 且（APR 低于阈值 或 未来扣平仓成本净收益 ≤ 0）。"""
    return (float(gap_8h_pct) > 0.0
            and (float(apr_pct) < float(min_apr) or float(forward_net_pct) <= 0.0))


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
    hold_window_h: float | None = None           # 轮换比较的共同未来窗口（小时）
    hold_window_usd: float | None = None         # 继续持有到窗口末的净收益 USD
    switch_window_usd: float | None = None       # 切换候选到窗口末的净收益 USD
    advantage_usd: float | None = None           # 切换相对继续持有的增量净收益 USD
    advantage_pct: float | None = None           # 同上，按仓位名义 %
    min_advantage_usd: float | None = None       # 本轮生效的最小优势门槛 USD
    hold_basis_usd: float | None = None          # 继续持有旧仓的未来基差预期收益 USD（保守）
    switch_basis_usd: float | None = None        # 切换候选的未来基差预期收益 USD（保守）
    hold_funding_usd: float | None = None        # 继续持有旧仓的未来资金费收益 USD
    hold_exit_cost_usd: float | None = None      # 继续持有旧仓到窗口末的退出成本 USD
    bypass_exit_guard: bool = False              # 基差超额止盈：无视结算/TTF 保护直接平仓锁利
    settle_post_bypass: bool = False             # 资费翻转为亏损：结算后保护窗不再延迟离场（结算前仍保护）
    close_if_rotate_fails: bool = False          # 资费翻转为亏损：新候选不可执行时也直接平旧仓
    fallback_candidates: list[Opportunity] = field(default_factory=list)  # 轮换备选（按净时薪降序）
    basis_meta: dict = field(default_factory=dict)  # 本次决策的周期/预测有效期/插值元数据
    score_1h_usd: float | None = None            # 最后窗口候选：Score_1h (USD)
    effective_hourly_usd: float | None = None    # 最后窗口候选：有效现金流时薪 (USD/h，未含 boost)
    cashflow_ttf_s: float | None = None          # 距下一次结算秒数
    cashflow_boost_applied: bool | None = None   # 是否命中 <=45min Cashflow Boost
    effective_horizon_h: float | None = None     # 最后窗口候选：实际有效持有期（小时）


class RotationPolicy:
    def __init__(
        self,
        *,
        exit_min_apr: float | None = None,
        exit_confirm_cycles: int | None = None,
        funding_flip_confirm_cycles: int | None = None,
        funding_decay_wait_settlement: bool | None = None,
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
        price_convergence_enabled: bool = False,
        price_neg_carry_worsen_exit_pct: float | None = None,
        rotate_min_advantage_usd: float | None = None,
        rotate_min_advantage_pct: float | None = None,
        basis_decision_enabled: bool | None = None,
        basis_min_samples: int | None = None,
        basis_min_credibility: str | None = None,
        basis_cred_floor: float | None = None,
        basis_cred_power: float | None = None,
        basis_min_fav_prob: float | None = None,
        basis_tail_penalty_mult: float | None = None,
        basis_vol_penalty_coef: float | None = None,
        basis_horizon_weights: Any = None,
        basis_price_mode: bool | None = None,
        cashflow_rank_enabled: bool | None = None,
        cashflow_score_window_s: float | None = None,
        cashflow_boost_window_s: float | None = None,
        cashflow_boost_mult: float | None = None,
        cashflow_min_horizon_s: float | None = None,
        price_conv_min_cover_ratio: float | None = None,
        price_conv_min_net_pct: float | None = None,
        price_conv_spike_carry_factor: float | None = None,
        rotate_spike_carry_factor: float | None = None,
    ) -> None:
        self.exit_min_apr = settings.EXIT_MIN_APR if exit_min_apr is None else float(exit_min_apr)
        self.exit_confirm_cycles = (settings.EXIT_CONFIRM_CYCLES if exit_confirm_cycles is None
                                    else int(exit_confirm_cycles))
        self.funding_flip_confirm_cycles = (
            settings.FUNDING_FLIP_EXIT_CONFIRM_CYCLES if funding_flip_confirm_cycles is None
            else int(funding_flip_confirm_cycles))
        self.funding_decay_wait_settlement = (
            settings.FUNDING_DECAY_WAIT_SETTLEMENT if funding_decay_wait_settlement is None
            else bool(funding_decay_wait_settlement))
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
        # 只有引擎注入了历史收敛提供者才启用；未注入时保持旧价差估值路径（兼容旧测试/离线纸面）
        self.price_convergence_enabled = bool(price_convergence_enabled)
        self.price_neg_carry_worsen_exit_pct = (
            settings.PRICE_NEG_CARRY_WORSEN_EXIT_PCT
            if price_neg_carry_worsen_exit_pct is None else float(price_neg_carry_worsen_exit_pct))
        self.rotate_min_advantage_usd = (
            settings.ROTATE_MIN_ADVANTAGE_USD
            if rotate_min_advantage_usd is None else float(rotate_min_advantage_usd))
        self.rotate_min_advantage_pct = (
            settings.ROTATE_MIN_ADVANTAGE_PCT
            if rotate_min_advantage_pct is None else float(rotate_min_advantage_pct))
        # 保守基差预测收益（可信度折扣 + 有利概率门槛 + 尾部/波动惩罚），默认开启；无预测时自动退化为 0
        self.basis_decision_enabled = (
            settings.BASIS_DECISION_ENABLED if basis_decision_enabled is None
            else bool(basis_decision_enabled))
        self.basis_min_samples = (
            settings.BASIS_DECISION_MIN_SAMPLES if basis_min_samples is None
            else int(basis_min_samples))
        self.basis_min_credibility = (
            settings.BASIS_DECISION_MIN_CREDIBILITY if basis_min_credibility is None
            else str(basis_min_credibility))
        self.basis_cred_floor = (
            settings.BASIS_DECISION_CRED_FLOOR if basis_cred_floor is None
            else float(basis_cred_floor))
        self.basis_cred_power = (
            settings.BASIS_DECISION_CRED_POWER if basis_cred_power is None
            else float(basis_cred_power))
        self.basis_min_fav_prob = (
            settings.BASIS_DECISION_MIN_FAV_PROB if basis_min_fav_prob is None
            else float(basis_min_fav_prob))
        self.basis_tail_penalty_mult = (
            settings.BASIS_DECISION_TAIL_PENALTY_MULT if basis_tail_penalty_mult is None
            else float(basis_tail_penalty_mult))
        self.basis_vol_penalty_coef = (
            settings.BASIS_DECISION_VOL_PENALTY_COEF if basis_vol_penalty_coef is None
            else float(basis_vol_penalty_coef))
        self.basis_horizon_weights = B.parse_horizon_weights(
            settings.BASIS_DECISION_HORIZON_WEIGHTS if basis_horizon_weights is None
            else basis_horizon_weights)
        self.basis_price_mode = (
            settings.BASIS_DECISION_PRICE_MODE if basis_price_mode is None
            else bool(basis_price_mode))
        self.cashflow_rank_enabled = (
            settings.FUNDING_CASHFLOW_RANK_ENABLED if cashflow_rank_enabled is None
            else bool(cashflow_rank_enabled))
        self.cashflow_score_window_s = (
            settings.FUNDING_CASHFLOW_SCORE_WINDOW_S if cashflow_score_window_s is None
            else float(cashflow_score_window_s))
        self.cashflow_boost_window_s = (
            settings.FUNDING_CASHFLOW_BOOST_WINDOW_S if cashflow_boost_window_s is None
            else float(cashflow_boost_window_s))
        self.cashflow_boost_mult = (
            settings.FUNDING_CASHFLOW_BOOST_MULT if cashflow_boost_mult is None
            else float(cashflow_boost_mult))
        self.cashflow_min_horizon_s = (
            settings.FUNDING_CASHFLOW_MIN_HORIZON_S if cashflow_min_horizon_s is None
            else float(cashflow_min_horizon_s))
        self.price_conv_min_cover_ratio = (
            settings.PRICE_CONV_MIN_COVER_RATIO if price_conv_min_cover_ratio is None
            else float(price_conv_min_cover_ratio))
        self.price_conv_min_net_pct = (
            settings.PRICE_CONV_MIN_NET_PCT if price_conv_min_net_pct is None
            else float(price_conv_min_net_pct))
        self.price_conv_spike_carry_factor = (
            settings.PRICE_CONV_SPIKE_CARRY_FACTOR if price_conv_spike_carry_factor is None
            else float(price_conv_spike_carry_factor))
        self.price_conv_spike_carry_factor = max(0.0, min(1.0, self.price_conv_spike_carry_factor))
        self.rotate_spike_carry_factor = (
            settings.ROTATE_SPIKE_CARRY_FACTOR if rotate_spike_carry_factor is None
            else float(rotate_spike_carry_factor))
        self.rotate_spike_carry_factor = max(0.0, min(1.0, self.rotate_spike_carry_factor))
        # 动态每腿名义仓位提示：引擎每轮按中心所现货池/实际计划更新；None=回退 settings 默认
        self.live_notional_usd: float | None = None

    def _default_notional(self, notional_usd: float | None = None) -> float:
        """隐式名义仓位口径：显式传参优先 → 引擎动态提示 → settings fallback。"""
        if notional_usd is not None:
            return float(notional_usd or 0.0)
        live = getattr(self, "live_notional_usd", None)
        if live is not None and float(live) > 0:
            return float(live)
        return float(settings.per_leg_notional_usd())

    # ---------------- 成本 / 收益估算 ----------------
    def entry_cost_pct(self, opp: Opportunity) -> float:
        return entry_cost_pct(opp, self.fee_bps, self.slippage_bps)

    def exit_cost_pct(self, pos: Position) -> float:
        return exit_cost_pct(pos, self.fee_bps, self.slippage_bps)

    def roundtrip_cost_pct(self, opp: Opportunity) -> float:
        return roundtrip_cost_pct(opp, self.fee_bps, self.slippage_bps)

    # ---------------- 最后 1 小时现金流排序（Score_1h / 有效时薪 / Cashflow Boost） ----------------
    @staticmethod
    def _candidate_funding_ttf(opp: Opportunity, now: float) -> tuple[float | None, float | None]:
        """候选两腿都带 next_funding_ts 时返回 (距最早结算秒数, 最早结算时间戳)；否则 (None, None)。

        任一腿缺少明确结算时间都退化旧年化排序，避免用不完整的下一笔现金流误排序。
        """
        ups: list[float] = []
        for leg in (opp.long, opp.short):
            ts = float(getattr(leg, "next_funding_ts", 0.0) or 0.0)
            if ts <= 0:
                return None, None
            up = _upcoming_funding_ts(ts, float(leg.funding_interval_h or 8.0), float(now))
            if up is None:
                return None, None
            ups.append(up)
        if not ups:
            return None, None
        nxt = min(ups)
        return max(0.0, nxt - float(now)), nxt

    def funding_cashflow_metrics(
        self,
        opp: Opportunity,
        *,
        now: float | None = None,
        notional_usd: float | None = None,
    ) -> dict[str, Any]:
        """候选的 Score_1h / 有效持有期 / 有效时薪 / 年化重构口径。

        Score_1h = Next_Funding_USD × I(TTF ≤ 1h) − Roundtrip_Friction_USD。
        仅当 funding 候选两腿都有明确结算时间、TTF ≤ score_window 且 Score_1h > 0（覆盖往返
        摩擦）时进入 cashflow_1h 排序：持有期按实际等待结算的时间 TTF 计（下限 min_horizon_s），
        有效时薪 = Score_1h / 有效持有期；TTF ≤ boost_window（默认 45min）时给 boost_mult 权重。
        其余情况（缺 next_ts / 窗口外 / 未覆盖摩擦）一律退化旧 annualized_net_pct 排序，
        旧字段 expected_net_pct / annualized_net_pct / net_horizon_pct 的数值保持不变。
        """
        n = self._default_notional(notional_usd)
        out: dict[str, Any] = {
            "enabled": bool(self.cashflow_rank_enabled),
            "ranking_source": "annualized_fallback",
            "next_funding_ts": None,
            "ttf_s": None,
            "next_funding_usd": None,
            "roundtrip_friction_usd": None,
            "score_1h_usd": None,
            "in_final_window": False,
            "covers_friction": False,
            "boost_applied": False,
            "boost_mult": 1.0,
            "effective_holding_hours": float(self.horizon_h),
            "effective_hourly_cashflow_usd": None,
            "boosted_hourly_cashflow_usd": None,
            "effective_annualized_pct": None,
            "boosted_annualized_pct": None,
            "scheduled_funding_usd": None,
            "scheduled_window_net_usd": None,
        }
        if ((opp.mode or "funding") != "funding" or not self.cashflow_rank_enabled
                or now is None or n <= 0):
            return out
        ttf_s, next_ts = self._candidate_funding_ttf(opp, float(now))
        if ttf_s is None or next_ts is None:
            return out
        next_usd = next_funding_income_usd(
            long_rate_8h_pct=opp.long.rate_8h_pct,
            short_rate_8h_pct=opp.short.rate_8h_pct,
            notional_usd=n,
            long_next_ts=float(opp.long.next_funding_ts or 0.0),
            short_next_ts=float(opp.short.next_funding_ts or 0.0),
            long_interval_h=float(opp.long.funding_interval_h or 8.0),
            short_interval_h=float(opp.short.funding_interval_h or 8.0),
            now=float(now),
        )
        friction = self.roundtrip_cost_pct(opp) / 100.0 * n
        in_window = ttf_s <= max(self.cashflow_score_window_s, 0.0) + 1e-9
        score_1h = (next_usd if in_window else 0.0) - friction
        out.update({
            "next_funding_ts": next_ts,
            "ttf_s": ttf_s,
            "next_funding_usd": next_usd,
            "roundtrip_friction_usd": friction,
            "score_1h_usd": score_1h,
            "in_final_window": in_window,
            "covers_friction": bool(in_window and score_1h > 1e-9),
        })
        if not in_window or score_1h <= 1e-9:
            return out
        eff_s = max(ttf_s, max(self.cashflow_min_horizon_s, 1.0))
        eff_h = eff_s / 3600.0
        hourly = score_1h / eff_h
        boost = bool(
            self.cashflow_boost_mult > 1.0
            and self.cashflow_boost_window_s >= 0.0
            and ttf_s <= self.cashflow_boost_window_s + 1e-9
        )
        mult = float(self.cashflow_boost_mult) if boost else 1.0
        annualized = hourly / n * 100.0 * 24.0 * 365.0
        scheduled = scheduled_funding_income_usd(
            long_rate_8h_pct=opp.long.rate_8h_pct,
            short_rate_8h_pct=opp.short.rate_8h_pct,
            notional_usd=n,
            long_next_ts=float(opp.long.next_funding_ts or 0.0),
            short_next_ts=float(opp.short.next_funding_ts or 0.0),
            long_interval_h=float(opp.long.funding_interval_h or 8.0),
            short_interval_h=float(opp.short.funding_interval_h or 8.0),
            horizon_h=float(self.horizon_h),
            now=float(now),
        )
        out.update({
            "ranking_source": "cashflow_1h",
            "boost_applied": boost,
            "boost_mult": mult,
            "effective_holding_hours": eff_h,
            "effective_hourly_cashflow_usd": hourly,
            "boosted_hourly_cashflow_usd": hourly * mult,
            "effective_annualized_pct": annualized,
            "boosted_annualized_pct": annualized * mult,
            "scheduled_funding_usd": scheduled,
            "scheduled_window_net_usd": (None if scheduled is None else scheduled - friction),
        })
        return out

    def effective_horizon_h(self, opp: Opportunity, now: float | None = None) -> float:
        """候选估值实际使用的持有期（小时）：最后窗口资费候选按 TTF，价差收敛按 T，其余 horizon_h。"""
        if (opp.mode or "funding") == "funding":
            m = self.funding_cashflow_metrics(opp, now=now)
            if m.get("ranking_source") == "cashflow_1h":
                return float(m["effective_holding_hours"])
        if opp.mode == "price" and self.price_convergence_enabled:
            conv = self.price_conv_hours(opp)
            if conv is not None and conv > 0:
                return float(conv)
        return float(self.horizon_h)

    def cashflow_action_fields(self, opp: Opportunity, notional_usd: float,
                               now: float) -> dict[str, Any]:
        m = self.funding_cashflow_metrics(opp, now=now, notional_usd=notional_usd)
        if m.get("ranking_source") != "cashflow_1h":
            return {}
        return {
            "score_1h_usd": round(float(m["score_1h_usd"]), 6),
            "effective_hourly_usd": round(float(m["effective_hourly_cashflow_usd"]), 6),
            "cashflow_ttf_s": round(float(m["ttf_s"]), 3),
            "cashflow_boost_applied": bool(m["boost_applied"]),
            "effective_horizon_h": round(float(m["effective_holding_hours"]), 6),
        }

    # ---------------- 保守基差预测收益（统一持有窗口） ----------------
    def basis_config(self) -> dict:
        return {
            "min_samples": self.basis_min_samples,
            "min_credibility": self.basis_min_credibility,
            "cred_floor": self.basis_cred_floor,
            "cred_power": self.basis_cred_power,
            "min_fav_prob": self.basis_min_fav_prob,
            "tail_penalty_mult": self.basis_tail_penalty_mult,
            "vol_penalty_coef": self.basis_vol_penalty_coef,
            "horizon_weights": self.basis_horizon_weights,
        }

    def basis_validity_config(self) -> dict:
        return {
            "min_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MIN_S", 300.0)),
            "max_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MAX_S", 7200.0)),
            "valid_bar_mult": float(getattr(settings, "BASIS_PRED_VALID_BAR_MULT", 2.0)),
            "valid_poll_cycles": float(getattr(settings, "BASIS_PRED_VALID_POLL_CYCLES", 5.0)),
            "valid_horizon_frac": float(getattr(settings, "BASIS_PRED_VALID_HORIZON_FRAC", 0.5)),
            "decay_factor_floor": float(getattr(settings, "BASIS_PRED_DECAY_FACTOR_FLOOR", 0.25)),
        }

    def basis_decision_plan(self, horizon_h: float | None = None,
                            validation: dict[str, Any] | None = None) -> dict:
        h = self.horizon_h if horizon_h is None else float(horizon_h)
        return B.decision_horizon_plan(
            h, validation=validation,
            allow_interpolation=bool(getattr(settings, "BASIS_HORIZON_INTERP_ENABLED", True)),
        )

    def basis_decision_horizon(self, horizon_h: float | None = None,
                               validation: dict[str, Any] | None = None) -> tuple[str, float]:
        """策略实际持有周期对应的预测窗口（精确 / 历史验证插值 / 较短回退）。"""
        h = self.horizon_h if horizon_h is None else float(horizon_h)
        plan = self.basis_decision_plan(h, validation=validation)
        if plan.get("available"):
            return str(plan.get("horizon_key")), float(plan.get("adopted_horizon_h"))
        return (f"{h:g}h", h)

    def basis_horizon_weight(self, plan: dict[str, Any]) -> float:
        weights = self.basis_horizon_weights
        if not isinstance(plan, dict) or not plan.get("available"):
            return 0.0
        used = list(plan.get("horizons_used") or [])
        if plan.get("method") == "exact" and used:
            return float(weights.get(float(used[0]), B.HORIZON_WEIGHTS_DEFAULT.get(float(used[0]), 0.5)))
        if plan.get("method") == "validated_linear_interpolation" and len(used) == 2:
            w = plan.get("weights") or {}
            k1, k2 = B._horizon_key(used[0]), B._horizon_key(used[1])
            w1, w2 = float(w.get(k1, 0.5)), float(w.get(k2, 0.5))
            return (w1 * float(weights.get(float(used[0]), B.HORIZON_WEIGHTS_DEFAULT.get(float(used[0]), 0.5)))
                    + w2 * float(weights.get(float(used[1]), B.HORIZON_WEIGHTS_DEFAULT.get(float(used[1]), 0.5))))
        if used:
            return float(weights.get(float(used[0]), B.HORIZON_WEIGHTS_DEFAULT.get(float(used[0]), 0.5)))
        return 0.0

    def _basis_applies(self, mode: str) -> bool:
        if not self.basis_decision_enabled:
            return False
        return mode != "price" or self.basis_price_mode

    @staticmethod
    def _decision_usd(decision: Any, notional_usd: float | None = None) -> float:
        if not isinstance(decision, dict) or not decision.get("applied"):
            return 0.0
        adj = decision.get("adjusted_expected_pnl_usd")
        if adj is None:
            return 0.0
        try:
            usd = float(adj)
            base_n = float(decision.get("notional_usd") or 0.0)
            n = float(notional_usd or 0.0)
        except (TypeError, ValueError):
            return 0.0
        if base_n > 0 and n > 0 and abs(n - base_n) > 1e-9:
            return usd * n / base_n
        return usd

    @staticmethod
    def _basis_decision_meta(d: Any) -> dict:
        if not isinstance(d, dict):
            return {}
        plan = d.get("prediction_plan") if isinstance(d.get("prediction_plan"), dict) else {}
        return {
            "target_horizon_h": d.get("target_horizon_h", d.get("horizon_h")),
            "prediction_horizon_key": d.get("prediction_horizon_key", d.get("horizon_key")),
            "prediction_horizon_h": d.get("prediction_horizon_h", d.get("horizon_h")),
            "prediction_horizons_used": list(d.get("prediction_horizons_used") or
                                             plan.get("horizons_used") or []),
            "prediction_weights": dict(d.get("prediction_weights") or plan.get("weights") or {}),
            "interpolation": d.get("interpolation") or plan.get("interpolation") or "",
            "prediction_as_of": d.get("prediction_as_of"),
            "prediction_expires_at": d.get("prediction_expires_at"),
            "prediction_age_s": d.get("prediction_age_s"),
            "source_quote_ts": d.get("source_quote_ts"),
            "prediction_stale_reason": str(d.get("prediction_stale_reason") or ""),
        }

    def candidate_basis_decision(self, opp: Opportunity, now: float | None = None) -> dict | None:
        """候选在决策前由引擎挂载的保守基差决策；周期不一致/未挂载/已过期返回 None（安全退化）。"""
        if not self._basis_applies(getattr(opp, "mode", "funding") or "funding"):
            return None
        d = getattr(opp, "_basis_decision", None)
        if not isinstance(d, dict):
            return None
        target_h = float(self.horizon_h)
        d_target = B._finite(d.get("target_horizon_h"))
        if d_target is not None:
            if abs(d_target - target_h) > 1e-6:
                return None
        else:
            hk, _h = self.basis_decision_horizon(target_h)
            if d.get("horizon_key") != hk:
                return None
        # 候选若携带有效期元数据则按有效期校验；内存中刚挂载的旧测试/无元数据候选按新鲜处理
        if now is not None and (d.get("prediction_as_of") is not None or d.get("prediction_expires_at") is not None):
            v = B.validate_prediction_validity(
                d, now=float(now), horizon_h=target_h,
                bar_s=float(getattr(settings, "BASIS_BAR_MIN", 60.0)) * 60.0,
                poll_interval_s=float(getattr(settings, "POLL_INTERVAL", 60.0)),
                config=self.basis_validity_config(),
            )
            if not v.get("valid"):
                return None
        return d

    def candidate_basis_pct(self, opp: Opportunity, now: float | None = None) -> float:
        """候选保守基差预期收益（% of 单腿名义）；无可用预测/未启用 → 0（退化原模型）。"""
        d = self.candidate_basis_decision(opp, now=now)
        if d is None:
            return 0.0
        base_n = float(d.get("notional_usd") or self._default_notional() or 0.0)
        if base_n <= 0:
            return 0.0
        return self._decision_usd(d, base_n) / base_n * 100.0

    def candidate_basis_usd(self, opp: Opportunity, notional_usd: float | None = None,
                            now: float | None = None) -> float:
        d = self.candidate_basis_decision(opp, now=now)
        if d is None:
            return 0.0
        n = float(notional_usd if notional_usd is not None else d.get("notional_usd") or 0.0)
        return self._decision_usd(d, n)

    def _position_basis_status(self, pos: Position, horizon_h: float | None = None,
                               notional_usd: float | None = None,
                               now: float | None = None) -> dict:
        target_h = self.horizon_h if horizon_h is None else float(horizon_h)
        base = {
            "enabled": bool(self.basis_decision_enabled), "valid": False, "reason": "",
            "usd": 0.0, "meta": {},
        }
        if not self.basis_decision_enabled:
            base["reason"] = "basis_decision_disabled"
            return base
        d = getattr(pos, "last_basis_decision", None)
        if not isinstance(d, dict) or not d:
            base["reason"] = "no_position_basis_decision"
            return base
        meta = self._basis_decision_meta(d)
        base["meta"] = meta
        d_target = B._finite(d.get("target_horizon_h"))
        if d_target is not None:
            if abs(d_target - target_h) > 1e-6:
                base["reason"] = f"horizon_mismatch(target {target_h:g}h != decision {d_target:g}h)"
                return base
        else:
            hk, _h = self.basis_decision_horizon(target_h)
            if d.get("horizon_key") != hk:
                base["reason"] = f"horizon_mismatch(target {target_h:g}h != decision {d.get('horizon_key')})"
                return base
        fallback_as_of = None
        upd = B._finite(getattr(pos, "last_basis_update_ts", 0.0))
        quote = B._finite(getattr(pos, "last_quote_ts", 0.0))
        if upd is not None and upd > 0:
            fallback_as_of = upd
        elif quote is not None and quote > 0:
            fallback_as_of = quote
        ref_now = B._finite(now)
        if ref_now is None:
            ref_now = quote if (quote is not None and quote > 0) else (fallback_as_of or 0.0)
        v = B.validate_prediction_validity(
            d, now=float(ref_now), fallback_as_of=fallback_as_of, horizon_h=target_h,
            bar_s=float(getattr(settings, "BASIS_BAR_MIN", 60.0)) * 60.0,
            poll_interval_s=float(getattr(settings, "POLL_INTERVAL", 60.0)),
            config=self.basis_validity_config(),
        )
        meta.update({
            "prediction_as_of": v.get("prediction_as_of"),
            "prediction_expires_at": v.get("prediction_expires_at"),
            "prediction_age_s": v.get("prediction_age_s"),
            "source_quote_ts": v.get("source_quote_ts"),
            "prediction_stale_reason": str(v.get("prediction_stale_reason") or ""),
        })
        base["meta"] = meta
        if not v.get("valid"):
            base["reason"] = str(v.get("prediction_stale_reason") or "prediction_invalid")
            return base
        if not d.get("applied") or d.get("adjusted_expected_pnl_usd") is None:
            base["reason"] = str(d.get("reason") or "prediction_not_applied")
            return base
        n = float(pos.notional_usd or 0.0) if notional_usd is None else float(notional_usd)
        usd = self._decision_usd(d, n)
        base.update({"valid": True, "usd": usd, "reason": ""})
        return base

    def position_basis_usd(self, pos: Position, horizon_h: float | None = None,
                           notional_usd: float | None = None,
                           now: float | None = None) -> float:
        """持仓未来窗口的保守基差预期收益 USD；过期/刷新失败/未应用 → 0（不自动平仓）。"""
        st = self._position_basis_status(pos, horizon_h=horizon_h,
                                         notional_usd=notional_usd, now=now)
        return float(st.get("usd") or 0.0) if st.get("valid") else 0.0

    def basis_action_meta(self, pos: Position | None, *, now: float | None = None,
                          opp: Opportunity | None = None) -> dict:
        meta: dict[str, Any] = {}
        if pos is not None:
            st = self._position_basis_status(pos, now=now)
            meta.update(st.get("meta") or {})
            meta["hold_basis_valid"] = bool(st.get("valid"))
            meta["hold_basis_usd"] = round(float(st.get("usd") or 0.0), 6)
            meta["hold_basis_status_reason"] = str(st.get("reason") or "")
        if opp is not None:
            d = getattr(opp, "_basis_decision", None)
            cm = self._basis_decision_meta(d)
            meta["switch_basis"] = cm
            if "target_horizon_h" not in meta and cm.get("target_horizon_h") is not None:
                meta.update({k: cm.get(k) for k in ("target_horizon_h", "prediction_horizon_key",
                                                    "prediction_horizon_h", "prediction_horizons_used",
                                                    "prediction_weights", "interpolation",
                                                    "prediction_as_of", "prediction_expires_at",
                                                    "prediction_age_s", "source_quote_ts",
                                                    "prediction_stale_reason")})
        return meta

    def switch_cost_pct(self, pos: Position, cand: Opportunity) -> float:
        # 持有旧仓到 horizon 也要付旧仓平仓费；切换的增量成本 = 新候选的完整开+平成本
        return self.roundtrip_cost_pct(cand)

    def funding_forward_net_pct(self, pos: Position) -> float:
        return funding_forward_net_pct(pos, self.horizon_h, self.fee_bps, self.slippage_bps)

    def funding_carry_gone(self, pos: Position) -> bool:
        return funding_carry_gone(
            float(pos.last_apr_pct or 0.0), float(pos.last_gap_8h_pct or 0.0),
            self.exit_min_apr, self.funding_forward_net_pct(pos))

    def funding_exit_reason(self, pos: Position) -> str | None:
        if not self.funding_carry_gone(pos):
            return None
        gap = float(pos.last_gap_8h_pct or 0.0)
        apr = float(pos.last_apr_pct or 0.0)
        fwd = self.funding_forward_net_pct(pos)
        parts: list[str] = []
        if gap <= 0.0:
            parts.append("资费反转/≤0")
        if apr < self.exit_min_apr:
            parts.append(f"APR {apr:,.0f}% < {self.exit_min_apr:g}%")
        if fwd <= 0.0:
            parts.append(f"未来{self.horizon_h:g}h扣平仓成本净收益 {fwd:+.3f}% ≤ 0")
        return f"优势消失(gap {gap:+.4f}%/8h，{'，'.join(parts)})"

    def funding_flip_reason(self, pos: Position) -> str | None:
        """资费直接翻转为亏损（gap ≤ 0）的说明；未翻转返回 None。"""
        gap = float(pos.last_gap_8h_pct or 0.0)
        if not funding_flip_loss(gap):
            return None
        apr = float(pos.last_apr_pct or 0.0)
        return (f"资费翻转为亏损(gap {gap:+.4f}%/8h ≤ 0，APR {apr:,.0f}%；"
                f"多腿 {pos.long_exchange} 付费/空腿 {pos.short_exchange} 收款已倒挂)")

    def funding_decay_reason(self, pos: Position) -> str | None:
        """资费衰减但仍为正收益（gap > 0 且 APR 低/未来净收益 ≤ 0）的说明；否则 None。"""
        gap = float(pos.last_gap_8h_pct or 0.0)
        apr = float(pos.last_apr_pct or 0.0)
        fwd = self.funding_forward_net_pct(pos)
        if not funding_decay_only(gap, apr, self.exit_min_apr, fwd):
            return None
        parts: list[str] = []
        if apr < self.exit_min_apr:
            parts.append(f"APR {apr:,.0f}% < {self.exit_min_apr:g}%")
        if fwd <= 0.0:
            parts.append(f"未来{self.horizon_h:g}h扣平仓成本净收益 {fwd:+.3f}% ≤ 0")
        return f"资费衰减但仍为正收益(gap {gap:+.4f}%/8h，{'，'.join(parts)})"

    @staticmethod
    def basis_warn_active(pos: Position, now: float) -> bool:
        return float(getattr(pos, "basis_warn_until", 0.0) or 0.0) > now

    def basis_take_profit_usd(self, pos: Position, now: float | None = None) -> float | None:
        """基差浮盈扣平仓成本后 ≥ 预期 24h 资费收益 × 倍数（且不低于最小金额）时返回净浮盈。

        仅对资费仓生效；与“无更优机会继续持有”不冲突：触发时基差一次性收益已显著超过
        未来 24h 资费，锁定利润优于继续承担基差回撤。价差仓仍走原收敛规则。
        """
        if not bool(getattr(settings, "BASIS_TAKE_PROFIT_ENABLED", True)):
            return None
        mode = getattr(pos, "mode", "funding") or "funding"
        if mode != "funding":
            return None
        gross = getattr(pos, "last_basis_pnl_usd", None)
        if gross is None:
            return None
        net = float(gross) - self.old_exit_cost_usd(pos)
        expected_funding = max(0.0, self.position_funding_window_usd(
            pos, self.horizon_h, now=now))
        mult = max(1.0, float(getattr(settings, "BASIS_TAKE_PROFIT_MULT", 1.5)))
        floor = max(0.0, float(getattr(settings, "BASIS_TAKE_PROFIT_MIN_USD", 0.30)))
        threshold = max(floor, expected_funding * mult)
        if net > 0.0 and net + 1e-9 >= threshold:
            return net
        return None

    def position_funding_window_usd(self, pos: Position, horizon_h: float | None = None,
                                    now: float | None = None) -> float:
        """旧仓未来窗口内的资费现金流 USD：有完整结算时间表时按实际结算点统计，否则线性外推。"""
        h = self.horizon_h if horizon_h is None else float(horizon_h)
        notional = float(pos.notional_usd or 0.0)
        if now is not None and notional > 0:
            lr, sr = position_leg_rates(pos)
            sched = scheduled_funding_income_usd(
                long_rate_8h_pct=lr,
                short_rate_8h_pct=sr,
                notional_usd=notional,
                long_next_ts=float(pos.next_funding_long_ts or 0.0),
                short_next_ts=float(pos.next_funding_short_ts or 0.0),
                long_interval_h=float(pos.funding_interval_long_h or 8.0),
                short_interval_h=float(pos.funding_interval_short_h or 8.0),
                horizon_h=h,
                now=float(now),
            )
            if sched is not None:
                return sched
        return self.current_funding_hourly_usd(pos) * h

    def old_exit_cost_usd(self, pos: Position) -> float:
        notional = float(pos.notional_usd or 0.0)
        return notional * self.exit_cost_pct(pos) / 100.0

    def hold_window_usd(self, pos: Position, horizon_h: float | None = None,
                        now: float | None = None) -> float:
        """继续持有旧仓到共同未来窗口末的预期净收益 USD：
        未来资金费收益（按实际结算时间表） + 未来基差变化收益（保守，仅有效预测） − 未来退出成本。
        已发生的历史浮盈/浮亏与已支付的开仓手续费属于沉没项，不重复计入。"""
        h = self.horizon_h if horizon_h is None else float(horizon_h)
        notional = float(pos.notional_usd or 0.0)
        funding = self.position_funding_window_usd(pos, h, now=now)
        basis = self.position_basis_usd(pos, h, notional, now=now)
        return funding + basis - self.old_exit_cost_usd(pos)

    def switch_window_usd(self, pos: Position, cand: Opportunity,
                          horizon_h: float | None = None, now: float | None = None) -> float:
        """轮换候选到共同未来窗口末的预期净收益 USD；无效候选返回 -inf。

        资费候选：新仓未来资金费（按真实结算时间表，缺失时退化线性） + 新仓保守基差预测收益
        − 新仓完整开+平成本 − 旧仓退出成本（与继续持有分支同口径，旧仓平仓成本在比较中抵消）。
        """
        h = self.horizon_h if horizon_h is None else float(horizon_h)
        notional = float(pos.notional_usd or 0.0)
        pos_mode = getattr(pos, "mode", "funding") or "funding"
        # 资费仓继续持有分支已扣旧仓未来退出成本；切换分支也扣同一笔，
        # 否则会凭空多出 old_exit 的优势。价差仓旧分支未扣退出成本，保持原口径。
        old_exit = self.old_exit_cost_usd(pos) if pos_mode != "price" else 0.0
        if cand.mode == "price" and self.price_convergence_enabled:
            t = self.price_conv_hours(cand)
            net_t = self.price_conv_net_pct(cand)
            if t is None or t <= 0 or not math.isfinite(net_t):
                return float("-inf")
            if t <= h:
                val = net_t / 100.0 * notional + self.current_funding_hourly_usd(pos) * (h - t)
            else:
                spread = float(cand.price_gap_pct or 0.0) * self.price_spread_haircut * (h / t)
                carry = float(cand.gap_8h_pct) * h / 8.0
                net = spread + carry - self.roundtrip_cost_pct(cand)
                val = net / 100.0 * notional
            val -= old_exit
            return val if math.isfinite(val) else float("-inf")
        same_window = abs(h - self.horizon_h) <= 1e-9
        basis_pct = self.candidate_basis_pct(cand, now=now) if same_window else 0.0
        if cand.mode == "price":
            net_pct = (float(cand.price_gap_pct or 0.0) * self.price_spread_haircut
                       + horizon_yield_pct(cand.gap_8h_pct, h)
                       - self.roundtrip_cost_pct(cand)
                       + (basis_pct if self.basis_price_mode else 0.0))
            val = net_pct / 100.0 * notional - old_exit
            return val if math.isfinite(val) else float("-inf")
        # 资费候选统一按两腿真实结算时间表统计共同窗口内资费现金流，缺失 next_ts 时退化线性。
        scheduled = self.candidate_funding_window_usd(cand, notional, h, now)
        if scheduled is not None:
            val = (scheduled
                   + basis_pct / 100.0 * notional
                   - self.roundtrip_cost_pct(cand) / 100.0 * notional
                   - old_exit)
            return val if math.isfinite(val) else float("-inf")
        net_pct = horizon_yield_pct(cand.gap_8h_pct, h) + basis_pct - self.roundtrip_cost_pct(cand)
        return net_pct / 100.0 * notional - old_exit

    def rotate_advantage_usd(self, pos: Position, cand: Opportunity,
                             hold_usd: float | None = None, now: float | None = None) -> float:
        hold = self.hold_window_usd(pos, now=now) if hold_usd is None else float(hold_usd)
        sw = self.switch_window_usd(pos, cand, now=now)
        if not math.isfinite(sw):
            return float("-inf")
        return sw - hold

    def min_rotate_advantage_usd(self, pos: Position) -> float:
        notional = max(float(pos.notional_usd or 0.0), 0.0)
        return max(0.0, self.rotate_min_advantage_usd,
                   self.rotate_min_advantage_pct / 100.0 * notional)

    @staticmethod
    def _meaningful_advantage(adv: float, min_adv: float) -> bool:
        return math.isfinite(adv) and adv > 1e-9 and adv + 1e-9 >= min_adv

    @staticmethod
    def _adv_fields(adv: float, notional_usd: float,
                    min_adv: float) -> dict[str, float | None]:
        finite = math.isfinite(adv)
        pct = (adv / float(notional_usd) * 100.0
               if finite and float(notional_usd or 0.0) > 0 else None)
        return {
            "advantage_usd": round(adv, 6) if finite else None,
            "advantage_pct": round(pct, 4) if pct is not None else None,
            "min_advantage_usd": round(min_adv, 6),
        }

    def net_horizon_pct(self, opp: Opportunity, now: float | None = None) -> float:
        """持有 horizon_h 的风险调整后预期净收益（%）：
        资费收益 − 往返交易成本（开+平手续费与滑点）+ 保守基差预测收益。
        基差预测不可用/未启用时该项为 0，安全退化为原资金费收益模型。"""
        return (horizon_yield_pct(opp.gap_8h_pct, self.horizon_h)
                - self.roundtrip_cost_pct(opp)
                + self.candidate_basis_pct(opp, now=now))

    # ---------------- 价差收敛模型（4h 历史 K 线估计） ----------------
    def price_conv_hours(self, opp: Opportunity) -> float | None:
        """预计收敛时间 T = 当前价差 / 历史同档收敛速度（小时）。"""
        speed = opp.conv_speed_pct_h
        gap = opp.price_gap_pct
        if speed is None or float(speed) <= 0 or gap is None or float(gap) <= 0:
            return None
        return float(gap) / float(speed)

    def _carry_spike_flagged(self, opp: Opportunity) -> bool:
        """任一腿被资金费尖峰检测标为 watch/spike 则其正 carry 不可靠。"""
        if getattr(opp, "funding_spike_level", "") in ("watch", "spike"):
            return True
        legs = getattr(opp, "funding_spike_legs", None)
        if isinstance(legs, dict):
            for v in legs.values():
                if isinstance(v, dict) and str(v.get("level") or "") in ("watch", "spike"):
                    return True
        return False

    def _spike_leg_flags(self, opp: Opportunity) -> tuple[bool, bool]:
        """(多腿, 空腿) 是否被资金费尖峰检测标为 watch/spike；仅有整体等级时两腿同判。"""
        flagged = str(getattr(opp, "funding_spike_level", "") or "") in ("watch", "spike")
        legs = getattr(opp, "funding_spike_legs", None)
        if not isinstance(legs, dict) or not legs:
            return flagged, flagged
        res = []
        for side in ("long", "short"):
            v = legs.get(side)
            if isinstance(v, dict) and str(v.get("level") or ""):
                res.append(str(v.get("level")) in ("watch", "spike"))
            else:
                res.append(flagged)
        return res[0], res[1]

    def candidate_funding_window_usd(self, cand: Opportunity, notional_usd: float,
                                     horizon_h: float | None = None,
                                     now: float | None = None) -> float | None:
        """候选资费仓未来窗口资费现金流 USD（真实结算表）；尖峰腿正向收入仅计最近一次结算。"""
        h = self.horizon_h if horizon_h is None else float(horizon_h)
        if now is None or float(notional_usd or 0.0) <= 0:
            return None
        long_spike, short_spike = self._spike_leg_flags(cand)
        return scheduled_funding_income_usd(
            long_rate_8h_pct=cand.long.rate_8h_pct,
            short_rate_8h_pct=cand.short.rate_8h_pct,
            notional_usd=notional_usd,
            long_next_ts=float(cand.long.next_funding_ts or 0.0),
            short_next_ts=float(cand.short.next_funding_ts or 0.0),
            long_interval_h=float(cand.long.funding_interval_h or 8.0),
            short_interval_h=float(cand.short.funding_interval_h or 8.0),
            horizon_h=h,
            now=float(now),
            long_spike=long_spike,
            short_spike=short_spike,
            spike_carry_factor=self.rotate_spike_carry_factor,
        )

    def price_conv_net_pct(self, opp: Opportunity) -> float:
        """收敛价差的净收益（%）：价差×折算 + 两腿资费(正加负减) − 完整往返成本。"""
        hours = self.price_conv_hours(opp)
        if hours is None or hours <= 0:
            return float("-inf")
        spread = float(opp.price_gap_pct or 0.0) * self.price_spread_haircut
        carry = opp.gap_8h_pct * hours / 8.0          # 负资费自动成为成本项
        if carry > 0 and self._carry_spike_flagged(opp):
            carry *= self.price_conv_spike_carry_factor  # 尖峰腿正 carry 保守折算（默认不计）
        return spread + carry - self.roundtrip_cost_pct(opp)

    def price_conv_annualized_pct(self, opp: Opportunity) -> float:
        hours = self.price_conv_hours(opp)
        net = self.price_conv_net_pct(opp)
        if hours is None or hours <= 0 or not math.isfinite(net):
            return float("-inf")
        return net / hours * 24.0 * 365.0

    def price_expected_net_pct(self, opp: Opportunity) -> float:
        """价差候选净期望（%）：收敛校验模式按预计收敛期计，旧模式按 horizon 计。"""
        if self.price_convergence_enabled:
            return self.price_conv_net_pct(opp)
        spread = (opp.price_gap_pct or 0.0) * self.price_spread_haircut
        return spread + horizon_yield_pct(opp.gap_8h_pct, self.horizon_h) - self.roundtrip_cost_pct(opp)

    def expected_net_pct(self, opp: Opportunity) -> float:
        if opp.mode == "price":
            return self.price_expected_net_pct(opp)
        return self.net_horizon_pct(opp)

    def annualized_net_pct(self, opp: Opportunity) -> float:
        """策略口径的年化净收益（%）：资费仓按 horizon 年化；收敛价差仓按预计收敛期 T 年化。"""
        if opp.mode == "price" and self.price_convergence_enabled:
            return self.price_conv_annualized_pct(opp)
        hours = max(self.horizon_h, 1e-9)
        net = self.expected_net_pct(opp)
        if not math.isfinite(net):
            return float("-inf")
        return net / hours * 24.0 * 365.0

    def expected_net_pct_with_spread(self, opp: Opportunity, live_spread_pct: float) -> float:
        """用实时跨腿价差替换信号价差后，重算净期望（%）。

        价差收敛模式会同步重算 T；资费仓的保守基差预测收益来自决策前按可执行基差挂载的
        决策（不随中间价信号价差改变），预测不可用时该项为 0（退化原模型）。
        """
        probe = copy.copy(opp)
        probe.price_gap_pct = float(live_spread_pct)
        return self.expected_net_pct(probe)

    def min_entry_spread_pct(self, opp: Opportunity) -> float:
        """实时跨腿价差的最低保本门槛（%），低于/等于该值则开仓净期望 <= 0。

        资费仓：基差不计入成本，期望收益与入场价差无关 → 不设保本价差下限（返回 -inf）。
        价差仓（收敛模式）：net(s) = s*(haircut + gap_8h/(8v)) - C，要求 s > C/系数；
        系数 <= 0（负资费拖累超过价差收益）则无解 → inf。
        价差仓（旧模式）：e(s)=e0+s*haircut，要求 s > max(0, -e0/haircut)。
        """
        probe = copy.copy(opp)
        probe.price_gap_pct = 0.0
        if opp.mode == "price":
            if self.price_convergence_enabled:
                speed = opp.conv_speed_pct_h
                if speed is None or float(speed) <= 0:
                    return float("inf")
                coeff = self.price_spread_haircut + opp.gap_8h_pct / (8.0 * float(speed))
                if coeff <= 1e-12:
                    return float("inf")
                return max(0.0, self.roundtrip_cost_pct(probe) / coeff)
            e0 = self.expected_net_pct(probe)
            haircut = max(self.price_spread_haircut, 1e-9)
            return max(0.0, -e0 / haircut)
        return float("-inf")

    def expected_net_usd(self, opp: Opportunity, notional_usd: float) -> float:
        return self.expected_net_pct(opp) / 100.0 * float(notional_usd)

    def expected_hourly_net_usd(self, opp: Opportunity, notional_usd: float,
                                now: float | None = None) -> float:
        """净收益按各自持有期平均到每小时的美元收益（与年化排序等价）。

        最后窗口资费候选改用 Score_1h / 有效持有期（未含 Cashflow Boost 权重，展示实际时薪）。
        """
        if (opp.mode or "funding") == "funding":
            cf = self.funding_cashflow_metrics(opp, now=now, notional_usd=notional_usd)
            if cf.get("ranking_source") == "cashflow_1h":
                return float(cf["effective_hourly_cashflow_usd"])
        if opp.mode == "price" and self.price_convergence_enabled:
            hours = self.price_conv_hours(opp)
            if hours is None or hours <= 0:
                return float("-inf")
            return self.expected_net_usd(opp, notional_usd) / hours
        hours = max(self.horizon_h, 1e-9)
        return self.expected_net_usd(opp, notional_usd) / hours

    def gain_pct(self, pos: Position, cand: Opportunity, now: float | None = None) -> float:
        """换到 cand 相比继续持有 pos 多赚的收益（%）；资费→资费保持按 horizon 费率差口径。

        尖峰/watch 候选的费率差不能线性外推整个 horizon（瞬时尖峰会被放大 horizon 倍），
        改按同口径窗口资费现金流差占名义仓位的百分比计算。
        """
        pos_mode = getattr(pos, "mode", "funding") or "funding"
        if cand.mode == "funding" and pos_mode != "price":
            notional = float(pos.notional_usd or 0.0)
            if (self._carry_spike_flagged(cand) and now is not None and notional > 0):
                sw_f = self.candidate_funding_window_usd(cand, notional, self.horizon_h, now)
                if sw_f is not None:
                    hold_f = self.position_funding_window_usd(pos, self.horizon_h, now=now)
                    return (sw_f - hold_f) / notional * 100.0
            return horizon_yield_pct(cand.gap_8h_pct - pos.last_gap_8h_pct, self.horizon_h)
        return self.expected_net_pct(cand)

    def candidate_label(self, cand: Opportunity) -> str:
        if cand.mode == "price" and self.price_convergence_enabled:
            ann = self.annualized_net_pct(cand)
            return f"价差年化 {ann:,.0f}%" if math.isfinite(ann) else "价差年化 —"
        return f"APR {cand.apr_pct:,.0f}%"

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
        # 仅排除与现有持仓完全相同的组合（币种+多空腿交易所+合约）；
        # 同币不同交易所/方向/合约组合保留，用于评估替换原组合（单仓约束在 decide 中保证）
        held_ids = {position_identity(p) for p in positions}
        out: list[Opportunity] = []
        for o in opps:
            if o.mode not in ("funding", "price"):
                continue
            if (o.note or "").startswith("疑似"):
                continue                            # 同名不同标的（假机会），禁止开新仓
            if opportunity_identity(o) in held_ids:
                continue
            if o.coin.upper() in {c.upper() for c in settings.ENTRY_BLACKLIST_COINS}:
                continue
            if (o.long.symbol.lower() in settings.ENTRY_BLACKLIST_SYMBOLS
                    or o.short.symbol.lower() in settings.ENTRY_BLACKLIST_SYMBOLS):
                continue
            if store.in_cooldown(o.coin, now):
                continue
            if store.candidate_in_cooldown(o.coin, o.long.exchange, o.short.exchange, now):
                continue
            if o.mode == "price":
                if o.price_gap_pct is None or o.price_gap_pct <= 0:
                    continue
                if self.price_convergence_enabled:
                    # 只有做过 4h 历史收敛校验且确实收敛的价差候选才允许开仓/轮换；
                    # 引擎按价差排名校验前 PRICE_CONV_TOP_N 个，Top N 之外未校验
                    # （conv_checked=False）或校验失败 → 一律放弃
                    if not o.conv_checked or not o.conv_ok:
                        continue
                    if o.conv_speed_pct_h is None or o.conv_speed_pct_h <= 0:
                        continue
                    if self.price_conv_hours(o) is None:
                        continue
                    gap_adj = float(o.price_gap_pct or 0.0) * self.price_spread_haircut
                    if gap_adj < self.roundtrip_cost_pct(o) * self.price_conv_min_cover_ratio:
                        continue                # 折后价差收益覆盖不了往返成本+安全垫，不做
                    conv_net = self.price_conv_net_pct(o)
                    if not math.isfinite(conv_net) or conv_net < self.price_conv_min_net_pct:
                        continue                # 收敛净期望低于最低门槛，不做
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
                continue                            # 持有期内赚不回往返交易成本（基差按中性不计）
            out.append(o)
        # 统一按「持有窗口风险调整后预期净收益」排序：资费仓 = 资金费 + 保守基差预测 − 往返成本（USD 口径同名义可比）；
        # 价差仓保持按收敛期年化净收益（其净期望已含负资费成本）。不再只看资金费 APR。
        out.sort(key=lambda o: self.ranking_score(o, now=now), reverse=True)
        return out

    def ranking_score(self, opp: Opportunity, now: float | None = None,
                      notional_usd: float | None = None) -> float:
        """候选排序分：最后 1 小时确定性现金流优先，其余沿用旧年化净收益排序。

        对可立即吃到的 fundings（两腿 next_ts 明确、TTF ≤ 1h 且 Score_1h > 0）：
        排序分 = (Score_1h / 有效持有期) 年化，并按 TTF ≤ 45min 应用 Cashflow Boost 权重；
        其余候选（缺 next_ts / 窗口外 / 未覆盖摩擦 / price 模式）严格退化旧 annualized_net_pct，
        保证旧期望/年化数值与历史测试断言不变。
        """
        if now is not None:
            cf = self.funding_cashflow_metrics(opp, now=now, notional_usd=notional_usd)
            if cf.get("ranking_source") == "cashflow_1h":
                return float(cf["boosted_annualized_pct"])
        return self.annualized_net_pct(opp)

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
        used_coins: set[str] = set()   # 本轮已被候选/轮换占用的币种，防同轮同币并开
        pending_opens = 0   # ROTATE 会占掉一个仓位名额
        any_basis_warn = any(
            p.status == "OPEN" and self.basis_warn_active(p, now) for p in positions)

        def coin_blocked(pos: Position, coin: str) -> bool:
            """同币冲突检查：除当前正在评估的仓位外，同币已被占用或仍由其他仓持有则不可选。"""
            cu = coin.upper()
            if cu in used_coins:
                return True
            if cu == pos.coin.upper():
                return False          # 允许同币不同组合替换当前仓位（平旧后才开新）
            return any(p.coin.upper() == cu and p.id != pos.id and p.id not in closing
                       for p in positions)

        def ranked_by_advantage(pos: Position, pool: list[Opportunity]
                                ) -> list[tuple[float, Opportunity]]:
            """轮换候选按共同窗口增量净收益 USD 降序；无效候选(-inf)剔除。

            命中 <=45min Cashflow Boost 且本身达到最小优势门槛的候选优先（权重加成只影响
            排序优先级，不改变 Action 中展示/入账的真实增量 USD）。
            """
            scored: list[tuple[float, Opportunity]] = []
            for c in pool:
                if coin_blocked(pos, c.coin):
                    continue
                adv = self.rotate_advantage_usd(pos, c, now=now)
                if math.isfinite(adv):
                    scored.append((adv, c))
            min_adv = self.min_rotate_advantage_usd(pos)
            notional = float(pos.notional_usd or 0.0)
            old_ex = {str(pos.long_exchange).lower(), str(pos.short_exchange).lower()}
            single_position = int(self.max_positions) == 1

            def _prio(item: tuple[float, Opportunity]) -> tuple[int, int, float, float]:
                adv, c = item
                mult = 1.0
                cf = self.funding_cashflow_metrics(c, now=now, notional_usd=notional)
                if cf.get("boost_applied"):
                    mult = float(cf.get("boost_mult") or 1.0)
                qualifies = 1 if self._meaningful_advantage(adv, min_adv) else 0
                # 单仓资金通常已占用在旧仓两腿交易所：同等达标时优先旧仓交易所配对，
                # 可直接复用平旧释放的保证金；跨所仍保留为备选，不硬性丢弃有闲置余额的机会。
                same_pair = 0
                if single_position:
                    try:
                        legs_ex = {str(c.long.exchange).lower(), str(c.short.exchange).lower()}
                        same_pair = 1 if legs_ex <= old_ex else 0
                    except Exception:  # noqa: BLE001
                        same_pair = 0
                return (qualifies, same_pair, adv * mult, adv)

            scored.sort(key=_prio, reverse=True)
            return scored

        def exit_choice(pos: Position, pool: list[Opportunity]
                        ) -> tuple[Opportunity | None, list[Opportunity]]:
            """硬退出/转负退出：按共同窗口净收益最优选首选，其余可执行候选按同口径作备选。"""
            ranked = ranked_by_advantage(pos, pool)
            if not ranked:
                return None, []
            best = ranked[0][1]
            best_id = opportunity_identity(best)
            fallbacks = [c for _, c in ranked[1:] if opportunity_identity(c) != best_id]
            return best, fallbacks

        for pos in positions:
            mode = getattr(pos, "mode", "funding") or "funding"
            basis_warn = self.basis_warn_active(pos, now)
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
                # 价差仓资费逻辑失效：入场即负资费者需比入场再恶化超过阈值才确认退出
                if price_carry_gone(pos.last_apr_pct, pos.last_gap_8h_pct, self.price_exit_min_apr,
                                    entry_gap_8h_pct=pos.entry_gap_8h_pct,
                                    neg_carry_worsen_pct=self.price_neg_carry_worsen_exit_pct):
                    if pos.price_low_funding_streak >= self.price_exit_confirm_cycles:
                        cand, cand_fallbacks = (
                            exit_choice(pos, funding_cands)
                            if (self._daily_ok(store, now) and not risk_paused
                                and not basis_warn) else (None, []))
                        closing.add(pos.id)
                        if cand is not None:
                            used_coins.add(cand.coin.upper())
                            pending_opens += 1
                            actions.append(Action(
                                "ROTATE", position_id=pos.id, coin=pos.coin, candidate=cand,
                                fallback_candidates=cand_fallbacks,
                                live_apr_pct=pos.last_apr_pct,
                                gain_pct=round(self.gain_pct(pos, cand), 4),
                                cost_pct=round(self.switch_cost_pct(pos, cand), 4),
                                reason=(f"价差仓资费转负/低于要求（gap {pos.last_gap_8h_pct:+.4f}%/8h，"
                                        f"APR {pos.last_apr_pct:,.0f}%，连续 {pos.price_low_funding_streak} 轮）"
                                        f" → 平掉换资费套利 {cand.coin} (APR {cand.apr_pct:,.0f}%)"),
                            ))
                        else:
                            tail = ("基差风险告警期间不开新仓 → 平仓" if basis_warn
                                    else ("风险暂停期间不开新仓 → 平仓" if risk_paused
                                          else "无合格资费替代 → 平仓"))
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
                    # 候选按共同窗口净收益（同口径 = horizon 净期望 USD）择优，年化仅展示
                    conv_ranked = ranked_by_advantage(pos, funding_cands)
                    best = conv_ranked[0][1] if conv_ranked else None
                    arb_val = (self.switch_window_usd(pos, best, now=now)
                               if best is not None else None)
                    if arb_val is not None and not math.isfinite(arb_val):
                        arb_val = None
                    min_adv = self.min_rotate_advantage_usd(pos)
                    adv = (arb_val - hold_val) if arb_val is not None else None
                    cmp_fields = dict(
                        remaining_spread_usd=round(raw_spread, 6),
                        next_funding_usd=round(next_f, 6),
                        hold_value_usd=round(hold_val, 6),
                        arb_value_usd=(round(arb_val, 6) if arb_val is not None else None),
                        **(self._adv_fields(adv, pos.notional_usd, min_adv)
                           if adv is not None else
                           {"advantage_usd": None, "advantage_pct": None,
                            "min_advantage_usd": round(min_adv, 6)}),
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
                        elif basis_warn:
                            actions.append(Action(
                                "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                                **cmp_fields,
                                reason=(f"{base_txt} < 最优资费套利 {best.coin} 净期望 ${arb_val:.2f}，"
                                        f"但基差风险告警期间不开新仓，继续持有"),
                            ))
                        elif adv + 1e-9 < min_adv:
                            actions.append(Action(
                                "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                                **cmp_fields,
                                reason=(f"{base_txt} < 最优资费套利 {best.coin} 净期望 ${arb_val:.2f}，"
                                        f"但增量 ${adv:.2f} 低于最小优势 ${min_adv:.2f}，继续持有"),
                            ))
                        else:
                            used_coins.add(best.coin.upper())
                            closing.add(pos.id)
                            pending_opens += 1
                            # 备选同样要严格优于继续持有且达到最小优势，才可替代首选执行
                            best_id = opportunity_identity(best)
                            fallbacks = [c for _, c in conv_ranked[1:]
                                         if opportunity_identity(c) != best_id
                                         and self._meaningful_advantage(
                                             self.switch_window_usd(pos, c, now=now) - hold_val, min_adv)]
                            actions.append(Action(
                                "ROTATE", position_id=pos.id, coin=pos.coin, candidate=best,
                                fallback_candidates=fallbacks,
                                live_apr_pct=pos.last_apr_pct,
                                gain_pct=round(self.gain_pct(pos, best), 4),
                                cost_pct=round(self.switch_cost_pct(pos, best), 4),
                                **cmp_fields,
                                reason=(f"{base_txt} < 市场最优资费套利 {best.coin} 净期望 "
                                        f"${arb_val:.2f}（{self.horizon_h:g}h，APR {best.apr_pct:,.0f}%，"
                                        f"增量 ${adv:+.2f} ≥ 最小优势 ${min_adv:.2f}）"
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
            # 1) 资费直接翻转为亏损（gap ≤ 0）：找机会直接平仓/换仓，不再等旧衰减确认轮数
            gap_now = float(pos.last_gap_8h_pct or 0.0)
            decay_ready_why: str | None = None
            if funding_flip_loss(gap_now):
                flip_why = self.funding_flip_reason(pos) or f"资费翻转为亏损(gap {gap_now:+.4f}%/8h ≤ 0)"
                confirm = max(1, int(self.funding_flip_confirm_cycles))
                seen = max(int(getattr(pos, "funding_flip_streak", 0) or 0), 1)
                if seen >= confirm:
                    cand, cand_fallbacks = (
                        exit_choice(pos, cands)
                        if (self._daily_ok(store, now) and not risk_paused and not basis_warn)
                        else (None, []))
                    closing.add(pos.id)
                    if cand is not None:
                        used_coins.add(cand.coin.upper())
                        pending_opens += 1
                        actions.append(Action(
                            "ROTATE", position_id=pos.id, coin=pos.coin, candidate=cand,
                            fallback_candidates=cand_fallbacks,
                            live_apr_pct=pos.last_apr_pct,
                            gain_pct=round(self.gain_pct(pos, cand), 4),
                            cost_pct=round(self.switch_cost_pct(pos, cand), 4),
                            settle_post_bypass=True, close_if_rotate_fails=True,
                            reason=(f"{flip_why}，连续 {seen} 轮 → 直接平掉换盈利机会 "
                                    f"{cand.coin} ({self.candidate_label(cand)})"),
                        ))
                    else:
                        tail = ("基差风险告警期间不开新仓 → 平仓" if basis_warn
                                else ("风险暂停期间不开新仓 → 平仓" if risk_paused
                                      else ("单日开仓已达上限 → 平仓" if not self._daily_ok(store, now)
                                            else "无合格替代 → 平仓")))
                        actions.append(Action(
                            "CLOSE", position_id=pos.id, coin=pos.coin,
                            live_apr_pct=pos.last_apr_pct, settle_post_bypass=True,
                            reason=f"{flip_why}，连续 {seen} 轮 → 直接平仓，寻找下一个盈利机会（{tail}）",
                        ))
                else:
                    actions.append(Action(
                        "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                        reason=f"{flip_why}，待确认 {seen}/{confirm}",
                    ))
                continue

            # 1b) 基差超额止盈：浮盈扣平仓成本后 ≥ 预期 24h 资费收益 × 倍数 → 无视结算直接锁利
            held_s = now - pos.entry_ts
            tp_net = self.basis_take_profit_usd(pos, now=now)
            if tp_net is not None and held_s >= self.min_hold_min * 60.0:
                expected_f = max(0.0, self.position_funding_window_usd(
                    pos, self.horizon_h, now=now))
                closing.add(pos.id)
                actions.append(Action(
                    "CLOSE", position_id=pos.id, coin=pos.coin,
                    live_apr_pct=pos.last_apr_pct, bypass_exit_guard=True,
                    reason=(f"基差超额止盈：当前基差浮盈净额 ${tp_net:+.2f}（已扣平仓成本 "
                            f"${self.old_exit_cost_usd(pos):.2f}）≥ 预期{self.horizon_h:g}h资费 "
                            f"${expected_f:.2f}×{float(getattr(settings, 'BASIS_TAKE_PROFIT_MULT', 1.5)):g} "
                            f"→ 无视结算窗口直接平仓锁定利润"),
                ))
                continue

            # 1a) 资费衰减但仍为正收益（gap > 0）：先吃完一次资费再与市场比较，不提前退出
            decay_why = self.funding_decay_reason(pos)
            if decay_why is not None and self.funding_decay_wait_settlement:
                if not funding_both_legs_settled(pos):
                    actions.append(Action(
                        "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                        reason=(f"{decay_why}；仍为正收益暂不退出，先吃完一次资费"
                                f"（两腿均完成开仓后首次结算）再与市场比较"
                                f"（多腿 {pos.last_settlement_long_ts:g} / "
                                f"空腿 {pos.last_settlement_short_ts:g}）"),
                    ))
                    continue
                decay_ready_why = decay_why   # 已吃完一次资费：进入下方共同窗口比较

            # 1c) 旧行为回退（FUNDING_DECAY_WAIT_SETTLEMENT=false）：衰减按 exit_confirm_cycles 退出
            elif decay_why is not None:
                exit_why = self.funding_exit_reason(pos)
                if exit_why is not None:
                    if pos.low_apr_streak >= self.exit_confirm_cycles:
                        cand, cand_fallbacks = (
                            exit_choice(pos, cands)
                            if (self._daily_ok(store, now) and not risk_paused and not basis_warn)
                            else (None, []))
                        closing.add(pos.id)
                        if cand is not None:
                            used_coins.add(cand.coin.upper())
                            pending_opens += 1
                            actions.append(Action(
                                "ROTATE", position_id=pos.id, coin=pos.coin, candidate=cand,
                                fallback_candidates=cand_fallbacks,
                                live_apr_pct=pos.last_apr_pct,
                                gain_pct=round(self.gain_pct(pos, cand), 4),
                                cost_pct=round(self.switch_cost_pct(pos, cand), 4),
                                reason=(f"{exit_why}，连续 {pos.low_apr_streak} 轮 → 平掉换更优 "
                                        f"{cand.coin} ({self.candidate_label(cand)})"),
                            ))
                        else:
                            tail = ("基差风险告警期间不开新仓 → 平仓" if basis_warn
                                    else ("风险暂停期间不开新仓 → 平仓" if risk_paused
                                          else "无合格替代 → 平仓"))
                            actions.append(Action(
                                "CLOSE", position_id=pos.id, coin=pos.coin,
                                live_apr_pct=pos.last_apr_pct,
                                reason=f"{exit_why}，连续 {pos.low_apr_streak} 轮，{tail}",
                            ))
                    else:
                        actions.append(Action(
                            "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                            reason=(f"{exit_why}，待确认 {pos.low_apr_streak}/{self.exit_confirm_cycles}"),
                        ))
                    continue

            cmp_prefix = f"{decay_ready_why}，已吃完一次资费；" if decay_ready_why else ""

            # 1d) 基差风险告警期：禁止轮换/新开仓，继续持有原仓等待恢复（正常 CLOSE 仍可走上面的失效/紧急通道）
            if basis_warn:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    reason="基差风险告警期间禁止轮换/新开仓，继续持有原仓等待风险恢复",
                ))
                continue

            # 2) 更优机会：两腿都结算后，按共同未来窗口增量净收益与市场候选比较
            if not funding_both_legs_settled(pos):
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    reason=(f"等待两腿都完成资费结算后再与市场比较时薪"
                            f"（多腿 {pos.last_settlement_long_ts:g} / 空腿 {pos.last_settlement_short_ts:g}）"),
                ))
                continue
            if held_s < self.min_hold_min * 60.0:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    reason=f"{cmp_prefix}最短持有期内（{held_s / 60.0:.1f}/{self.min_hold_min:g} 分钟）",
                ))
                continue

            cur_hourly = self.current_funding_hourly_usd(pos)
            hold_usd = self.hold_window_usd(pos, now=now)
            # 资费仓轮换按共同窗口增量净收益 USD 统一择优（年化仅展示）
            rotate_ranked = ranked_by_advantage(pos, cands)
            best = rotate_ranked[0][1] if rotate_ranked else None
            if best is None:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    current_hourly_usd=round(cur_hourly, 6),
                    reason=f"{cmp_prefix}无更优候选，继续持有吃资费（当前约 ${cur_hourly:+.4f}/h）",
                ))
                continue
            gain = self.gain_pct(pos, best, now=now)
            cost = self.switch_cost_pct(pos, best)
            best_hourly = self.expected_hourly_net_usd(best, pos.notional_usd, now=now)
            switch_usd = self.switch_window_usd(pos, best, now=now)
            adv = switch_usd - hold_usd if math.isfinite(switch_usd) else float("-inf")
            min_adv = self.min_rotate_advantage_usd(pos)
            cf_fields = self.cashflow_action_fields(best, pos.notional_usd, now)
            win_fields = dict(
                current_hourly_usd=round(cur_hourly, 6), best_hourly_usd=round(best_hourly, 6),
                hold_window_h=self.horizon_h, hold_window_usd=round(hold_usd, 6),
                switch_window_usd=(round(switch_usd, 6) if math.isfinite(switch_usd) else None),
                hold_basis_usd=round(self.position_basis_usd(pos, now=now), 6),
                switch_basis_usd=round(self.candidate_basis_usd(best, pos.notional_usd, now=now), 6),
                hold_funding_usd=round(self.position_funding_window_usd(
                    pos, self.horizon_h, now=now), 6),
                hold_exit_cost_usd=round(self.old_exit_cost_usd(pos), 6),
                basis_meta=self.basis_action_meta(pos, now=now, opp=best),
                **cf_fields,
                **self._adv_fields(adv, pos.notional_usd, min_adv),
            )
            cf_best = self.funding_cashflow_metrics(best, now=now, notional_usd=pos.notional_usd)
            cf_txt = ""
            if cf_best.get("ranking_source") == "cashflow_1h":
                cf_txt = (f"（Score_1h ${cf_best['score_1h_usd']:+.3f}，TTF "
                          f"{cf_best['ttf_s'] / 60.0:.1f} 分钟，有效时薪 "
                          f"${cf_best['effective_hourly_cashflow_usd']:.4f}/h"
                          + (f"，Cashflow Boost ×{cf_best['boost_mult']:g}"
                             if cf_best.get("boost_applied") else "") + "）")
            best_desc = (f"更优年化 {best.coin}[价差]：市场净时薪 ${best_hourly:.4f}/h"
                         f"（年化 {self.annualized_net_pct(best):,.0f}%，预计 "
                         f"{self.price_conv_hours(best) or 0.0:.1f}h 收敛，净 {self.expected_net_pct(best):+.3f}%）"
                         if best.mode == "price" and self.price_convergence_enabled
                         else f"更优时薪 {best.coin}：市场净时薪 ${best_hourly:.4f}/h{cf_txt}")
            if not self._daily_ok(store, now):
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    **win_fields,
                    reason=f"{cmp_prefix}候选 {best.coin} 时薪更优，但单日开仓已达上限 {self.max_opens_per_day}",
                ))
            elif risk_paused:
                remain_min = max(0.0, paused_until - now) / 60.0
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    **win_fields,
                    reason=(f"{cmp_prefix}候选 {best.coin} 时薪更优，但风险暂停中（剩余 {remain_min:.1f} 分钟）"
                            f"暂不轮换"),
                ))
            elif self._meaningful_advantage(adv, min_adv):
                used_coins.add(best.coin.upper())
                closing.add(pos.id)
                pending_opens += 1
                # 首选可能因某交易所模拟盘/实盘不支持下单而不可执行：
                # 其余候选（按同一共同窗口增量 USD 降序）也须达到最小优势才可作为备选
                best_id = opportunity_identity(best)
                fallbacks = [c for a, c in rotate_ranked[1:]
                             if opportunity_identity(c) != best_id
                             and self._meaningful_advantage(a, min_adv)]
                switch_txt = (f"{best_desc} > 当前 ${cur_hourly:.4f}/h"
                              f"（{self.horizon_h:g}h 增量 ${adv:+.2f} ≥ 最小优势 ${min_adv:.2f}）"
                              f" → 平掉换价差"
                              if best.mode == "price" and self.price_convergence_enabled
                              else (f"{best_desc} > 当前 ${cur_hourly:.4f}/h（{self.horizon_h:g}h 多赚 "
                                    f"{gain:.3f}% > 切换成本 {cost:.3f}%；共同窗口增量 "
                                    f"${adv:+.2f} ≥ 最小优势 ${min_adv:.2f}"
                                    f"{'；尖峰腿未来结算不复用当前费率' if self._carry_spike_flagged(best) else ''}）"))
                actions.append(Action(
                    "ROTATE", position_id=pos.id, coin=pos.coin, candidate=best,
                    fallback_candidates=fallbacks,
                    live_apr_pct=pos.last_apr_pct, gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    **win_fields,
                    reason=f"{cmp_prefix}{switch_txt}",
                ))
            elif math.isfinite(adv) and adv > 1e-9:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    **win_fields,
                    reason=(f"{cmp_prefix}市场最优时薪 {best.coin} ${best_hourly:.4f}/h > 当前 "
                            f"${cur_hourly:.4f}/h，但 {self.horizon_h:g}h 增量净收益 ${adv:+.2f} "
                            f"低于最小优势 ${min_adv:.2f}，继续持有吃资费"),
                ))
            else:
                actions.append(Action(
                    "HOLD", position_id=pos.id, coin=pos.coin, live_apr_pct=pos.last_apr_pct,
                    gain_pct=round(gain, 4), cost_pct=round(cost, 4),
                    **win_fields,
                    reason=(f"{cmp_prefix}市场最优时薪 {best.coin} ${best_hourly:.4f}/h ≤ 当前 "
                            f"${cur_hourly:.4f}/h，不足以覆盖切换成本，继续持有吃资费"),
                ))

        # 3) 空仓位开新仓
        slots = self.max_positions - (len(positions) - len(closing) + pending_opens)
        if slots > 0 and risk_paused:
            remain_min = max(0.0, paused_until - now) / 60.0
            actions.append(Action("NONE", reason=f"风险暂停中（剩余 {remain_min:.1f} 分钟），暂不开新仓"))
        elif slots > 0 and any_basis_warn:
            actions.append(Action("NONE", reason="基差风险告警期间禁止新开仓，等待风险恢复"))
        else:
            open_coins = {p.coin.upper() for p in positions if p.id not in closing}
            selected: list[Opportunity] = []
            for cand in cands:
                if slots <= 0:
                    break
                if cand.coin.upper() in used_coins or cand.coin.upper() in open_coins:
                    continue
                if not self._daily_ok(store, now):
                    actions.append(Action("NONE", reason=f"有候选 {cand.coin}，但单日开仓已达上限 {self.max_opens_per_day}"))
                    break
                used_coins.add(cand.coin.upper())
                slots -= 1
                selected.append(cand)
            fallback_pools: dict[str, list[Opportunity]] = {}
            for sel in selected:
                # 备选池允许同币的其他交易所组合（预检失败只冷却当前组合时，同币另一组合仍可尝试）；
                # 仅排除已持仓币与其他已选中币
                excluded = set(open_coins) | (set(used_coins) - {sel.coin.upper()})
                seen_ids = {opportunity_identity(c) for c in selected}
                pool: list[Opportunity] = []
                for cand in cands:
                    if cand.coin.upper() in excluded:
                        continue
                    cid = opportunity_identity(cand)
                    if cid in seen_ids:
                        continue
                    seen_ids.add(cid)
                    pool.append(cand)
                fallback_pools[sel.coin.upper()] = pool
            for cand in selected:
                mode_txt = "价差" if cand.mode == "price" else "资费"
                open_notional = float(self._default_notional())
                cf_fields = self.cashflow_action_fields(cand, open_notional, now)
                cf_open = self.funding_cashflow_metrics(cand, now=now, notional_usd=open_notional)
                cf_open_txt = ""
                if cf_open.get("ranking_source") == "cashflow_1h":
                    cf_open_txt = (f"，Score_1h ${cf_open['score_1h_usd']:+.3f}"
                                   f"（TTF {cf_open['ttf_s'] / 60.0:.1f} 分钟，有效时薪 "
                                   f"${cf_open['effective_hourly_cashflow_usd']:.4f}/h"
                                   + (f"，Cashflow Boost ×{cf_open['boost_mult']:g}"
                                      if cf_open.get("boost_applied") else "") + "）")
                if cand.mode == "price" and self.price_convergence_enabled:
                    spread_txt = (f"，盘口价差 {cand.price_gap_pct:+.3f}%×折算 {self.price_spread_haircut:g}，"
                                  f"历史收敛均速 {cand.conv_speed_pct_h or 0.0:.3f}%/h、预计 "
                                  f"{self.price_conv_hours(cand) or 0.0:.1f}h 收敛")
                    period_txt = f"净收益 {self.expected_net_pct(cand):+.3f}% 年化 {self.annualized_net_pct(cand):,.0f}%"
                else:
                    if cand.mode == "funding":
                        bd = self.candidate_basis_decision(cand, now=now) or {}
                        if bd.get("available") and bd.get("applied"):
                            basis_txt = (f"，基差预测 {bd.get('adjusted_expected_pnl_usd'):+.4f} USD"
                                         f"（原始 {bd.get('raw_expected_pnl_usd')}，可信度 "
                                         f"{bd.get('credibility')}，权重 {bd.get('credibility_weight')}）")
                        else:
                            basis_txt = "（基差预测不可用，按 0 退化原资金费模型）"
                        spread_txt = (f"，盘口价差 {cand.price_gap_pct:+.3f}%{basis_txt}"
                                      if cand.price_gap_pct is not None else basis_txt)
                    else:
                        spread_txt = (f"，盘口价差 {cand.price_gap_pct:+.3f}%×折算 "
                                      f"{self.price_spread_haircut:g}")
                    period_txt = f"{self.horizon_h:g}h 净期望 {self.expected_net_pct(cand):+.3f}%"
                actions.append(Action(
                    "OPEN", coin=cand.coin, candidate=cand,
                    fallback_candidates=list(fallback_pools.get(cand.coin.upper(), [])),
                    basis_meta=self.basis_action_meta(None, now=now, opp=cand),
                    **cf_fields,
                    reason=(f"仓位空余，开最优候选[{mode_txt}]（费率差 {cand.gap_8h_pct:+.4f}%/8h，"
                            f"APR {cand.apr_pct:,.0f}%{spread_txt}，{period_txt}{cf_open_txt}）"),
                ))

        if not actions:
            actions.append(Action("NONE", reason="空仓且无合格候选"))
        return actions
