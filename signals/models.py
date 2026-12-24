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
    transfer: str = "unknown"                  # ok / unknown / locked
    ts: float = field(default_factory=time.time)
    note: str = ""
    raw: dict = field(default_factory=dict)

    # ---- 派生指标 ----
    @property
    def gap_8h_pct(self) -> float:
        """空头腿费率 − 多头腿费率（%/8h），正数才真的能收钱。"""
        return self.short.rate_8h_pct - self.long.rate_8h_pct

    @property
    def apr_pct(self) -> float:
        return self.gap_8h_pct * 3.0 * 365.0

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
