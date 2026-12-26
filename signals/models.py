"""统一的信号数据模型。

约定：
- Leg.funding_rate 一律存「原始小数」（0.0008 = 0.08%），与 ArtemonTools 的 fr 字段一致；
- 所有对外展示/比较一律走 rate_8h_pct（已按 1h/2h/4h/8h 结算周期归一化到 8 小时基准）；
- 年化 = 8h 费率差 × 3 × 365。
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field

# ArtemonTools 用 gates 表示 Gate 现货；跨所永续对冲不要这类腿
SPOT_VENUES = {"gates", "gate_spot", "okxdex", "dex"}


@dataclass(slots=True)
class Leg:
    exchange: str
    symbol: str
    price: float | None = None
    funding_rate: float | None = None          # 小数，原始结算周期
    funding_interval_h: float | None = None    # 结算周期（小时）
    next_funding_ts: float | None = None       # epoch 秒
    volume_usd: float | None = None
    mult: float = 1.0                          # 合约乘数（bybit 1000TOSHIUSDT=1000 个 TOSHI）
    rate_ts: float | None = None               # 资金费率更新时间（epoch 秒；缺失时由信号 ts 兜底检查）

    @property
    def rate_pct(self) -> float | None:
        return None if self.funding_rate is None else self.funding_rate * 100.0

    @property
    def rate_8h_pct(self) -> float:
        """折算到 8 小时基准的费率（%）。缺失按 0 处理（现货腿/无数据）。"""
        if self.funding_rate is None or not self.funding_interval_h:
            return 0.0
        return self.rate_pct * (8.0 / self.funding_interval_h)

    @property
    def is_spot(self) -> bool:
        return self.exchange in SPOT_VENUES


@dataclass
class Opportunity:
    coin: str
    long: Leg
    short: Leg
    source: str
    key: str
    mode: str = "funding"                      # funding / price
    price_gap_pct: float | None = None         # 盘口价差（买低卖高的入场点差，%）
    realized_24h_pct: float | None = None      # 雷达「已实现资费」24h 累计（% of 单腿名义，方向已按配对）
    realized_7d_pct: float | None = None       # 7 天实际结算资费累计（%），用于识别一次性飙升
    realized_30d_pct: float | None = None      # 30 天实际结算资费累计（%）
    payback_h: float | None = None             # 雷达估算入场回本时间（小时）
    transfer: str = "unknown"                  # ok / unknown / locked
    ts: float = field(default_factory=lambda: time.time())
    note: str = ""
    raw: dict = field(default_factory=dict)
    # 价差收敛历史估计（引擎按当期接口价差降序校验前 PRICE_CONV_TOP_N 个候选；其余保持未校验）
    conv_checked: bool = False                 # 是否已做过历史收敛校验
    conv_ok: bool = False                      # 历史收敛校验是否通过（fail-closed：未通过即使均速为正也不可开仓）
    conv_speed_pct_h: float | None = None      # 同档价差历史平均每小时收敛速度（%/h）
    conv_hours: float | None = None            # 预计收敛时间 = 当前价差 / 速度（小时）
    conv_samples: int = 0                      # 用于估计的历史同档样本数
    conv_narrow_freq_pct: float | None = None  # 样本中价差缩小的占比（%）
    conv_note: str = ""                        # 估计说明 / 不达标原因
    # 4h 窗口内部统计（仅展示/审计，不改变 4h 主模型与开仓条件）
    conv_median_speed_pct_h: float | None = None
    conv_speed_std_pct_h: float | None = None
    conv_max_adverse_pct: float | None = None
    conv_t_low_h: float | None = None
    conv_t_high_h: float | None = None
    conv_reliability: str = ""
    conv_reliability_note: str = ""
    # 72h 资金费率异常尖峰风险标记（第一阶段只记录/告警，不改变排序/开仓）
    funding_spike_checked: bool = False
    funding_spike_level: str = ""
    funding_spike_flags: list[str] = field(default_factory=list)
    funding_spike_z: float | None = None
    funding_spike_note: str = ""
    funding_spike_legs: dict = field(default_factory=dict)

    # ---- 派生指标 ----
    @property
    def gap_8h_pct(self) -> float:
        """空头腿费率 − 多头腿费率（%/8h），正数才真的能收钱。"""
        return self.short.rate_8h_pct - self.long.rate_8h_pct

    @property
    def apr_pct(self) -> float:
        return self.gap_8h_pct * 3.0 * 365.0

    @property
    def realized_7d_apr_pct(self) -> float | None:
        """7 日实际结算资费折年化 APR（%）；无历史返回 None。"""
        if self.realized_7d_pct is None:
            return None
        return self.realized_7d_pct / 7.0 * 365.0

    @property
    def paying_legs(self) -> list[tuple[str, Leg]]:
        """当前方向下实际需要付出资费的腿：多腿 rate>0，空腿 rate<0。"""
        out: list[tuple[str, Leg]] = []
        if (self.long.funding_rate or 0.0) > 0:
            out.append(("long", self.long))
        if (self.short.funding_rate or 0.0) < 0:
            out.append(("short", self.short))
        return out

    @property
    def fast_pay_leg(self) -> str | None:
        """付费腿结算比收款腿更频繁时返回描述（如 1h 付钱、8h 收钱）。"""
        for side, leg in self.paying_legs:
            other = self.short if side == "long" else self.long
            iv, oiv = leg.funding_interval_h, other.funding_interval_h
            if iv and oiv and iv < oiv - 1e-9:
                this_label = "多" if side == "long" else "空"
                other_label = "空" if side == "long" else "多"
                return (f"{this_label}腿 {leg.exchange} {iv:g}h 付费，"
                        f"{other_label}腿 {other.exchange} {oiv:g}h 收款")
        return None

    @property
    def pairs(self) -> frozenset[str]:
        return frozenset((self.long.exchange, self.short.exchange))

    def fee_cost_pct(self, fee_bps: dict[str, float], legs: int = 4) -> float:
        """一次完整开平仓的 Taker 成本（% of notional）：两边各开各平 = 4 笔。"""
        per_leg = (fee_bps.get(self.long.exchange, 6.0) + fee_bps.get(self.short.exchange, 6.0)) / 2.0
        return per_leg * legs / 100.0

    def net_apr_pct(self, fee_bps: dict[str, float], holding_days: float = 1.0) -> float:
        """扣掉一次开平手续费后、按 holding_days 持有摊销的年化（%）。"""
        if holding_days <= 0:
            return self.apr_pct
        return self.apr_pct - self.fee_cost_pct(fee_bps) * 365.0 / holding_days

    @property
    def age_s(self) -> float:
        return max(0.0, time.time() - self.ts)


@dataclass
class PairQuote:
    """某币种在某一交易所对上的实时双边永续报价（持仓盯市用，不受入场阈值过滤）。"""
    coin: str
    legs: dict[str, Leg]   # exchange -> Leg（只含白名单内的永续腿）
    ts: float = 0.0

    @property
    def pairs(self) -> frozenset[str]:
        return frozenset(self.legs)

    def gap_8h_pct(self, long_exchange: str, short_exchange: str) -> float:
        """按持仓方向算实时 8h 费率差：空头腿费率 − 多头腿费率。"""
        return self.legs[short_exchange].rate_8h_pct - self.legs[long_exchange].rate_8h_pct


def match_pair_quote(quotes: list[PairQuote], long_exchange: str, short_exchange: str) -> PairQuote | None:
    long_ex, short_ex = long_exchange.lower(), short_exchange.lower()
    for q in quotes:
        if long_ex in q.legs and short_ex in q.legs:
            return q
    return None


def combination_identity(coin: str, long_exchange: str, long_symbol: str,
                         short_exchange: str, short_symbol: str) -> tuple[str, str, str, str, str]:
    """套利组合身份：币种 + 多腿交易所/合约 + 空腿交易所/合约（大小写归一）。"""
    return (str(coin or "").upper(), str(long_exchange or "").lower(),
            str(long_symbol or "").lower(), str(short_exchange or "").lower(),
            str(short_symbol or "").lower())


def opportunity_identity(opp: Opportunity) -> tuple[str, str, str, str, str]:
    return combination_identity(opp.coin, opp.long.exchange, opp.long.symbol,
                                opp.short.exchange, opp.short.symbol)


def position_identity(pos) -> tuple[str, str, str, str, str]:
    return combination_identity(pos.coin, pos.long_exchange, pos.long_symbol,
                                pos.short_exchange, pos.short_symbol)
