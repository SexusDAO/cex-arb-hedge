"""基差收益模型（纯逻辑，不依赖交易所/状态/策略）。

统一口径（所有输入价格均为「每币价格」，已除以各自合约乘数/价格乘数）：
  - 观察基差：Spread = Price_long - Price_short，BasisPct = Spread / Price_long * 100
  - 可执行基差：按真实买卖方向和盘口深度逐档吃单得到的 VWAP 价差
  - 实际成交基差：按两腿真实成交均价的价差
  - 实际基差收益：BasisPnL = Q_long*(P_long_exit-P_long_entry) + Q_short*(P_short_entry-P_short_exit)

本模块约定 long=多头腿、short=空头腿。因此对「A 多 / B 空」，Spread = A - B；
对反向组合「B 多 / A 空」，long=B、short=A，Spread = B - A，正向变化对持仓有利，
收益方向自动反转。区间 [0,+∞) 为有利方向，(-∞,0) 为不利方向。

注意：BasisPnL 与两腿价格盈亏合计是同一笔钱的两种归因表达；总收益只能用两腿价格
盈亏计算一次，BasisPnL 仅供独立归因/分析，绝不能再加一次。

预测/统计与保守预期收益模型（conservative_basis_expected_pnl）供引擎在 policy 决策前按需
调用，作为资费套利候选排序、开仓、持仓与轮换的收益因子；原始预测值本身仍只做记录/展示/审计。
所有决策只用保守调整后的 adjusted_expected_pnl_usd，且预测不可用时安全退化为原资金费模型。
"""
from __future__ import annotations

import math
from statistics import mean, median, pstdev
from typing import Any, Iterable, Sequence

HORIZONS_H = (1.0, 4.0, 8.0, 12.0, 24.0)
BASIS_STATES = ("FAVORABLE", "NEUTRAL", "ADVERSE", "EXTREME_ADVERSE")
PREDICTION_METHOD = "causal_forward_distribution_with_similar_state_blend"
_STATE_DIRECTION = "long_leg_minus_short_leg"


# ------------------------------------------------------------------ 基础工具
def _finite(x: Any) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _pos(x: Any) -> float | None:
    v = _finite(x)
    return v if (v is not None and v > 0) else None


def _round(x: float | None, digits: int = 8) -> float | None:
    return None if x is None else round(float(x), digits)


def _horizon_key(hours: float) -> str:
    h = float(hours)
    return f"{int(h)}h" if abs(h - int(h)) < 1e-9 else f"{h:g}h"


def normalize_leg_price(price: Any, mult: Any = 1.0) -> float | None:
    """把交易所原始报价按价格乘数折算为每币价格。"""
    p = _finite(price)
    m = _pos(mult)
    if p is None or m is None or p <= 0:
        return None
    return p / m


def basis_identity(
    coin: str,
    long_exchange: str,
    long_symbol: str,
    short_exchange: str,
    short_symbol: str,
    long_mult: float = 1.0,
    short_mult: float = 1.0,
    long_contract_mult: float | None = None,
    short_contract_mult: float | None = None,
) -> dict[str, Any]:
    """基差序列身份：币种 + 有方向的两条腿（交易所/合约）+ 价格乘数 + 合约乘数。"""
    lm, sm = _pos(long_mult), _pos(short_mult)
    lm = lm if lm is not None else 1.0
    sm = sm if sm is not None else 1.0
    lc = _pos(long_contract_mult)
    sc = _pos(short_contract_mult)
    return {
        "coin": str(coin or "").upper(),
        "long_exchange": str(long_exchange or "").lower(),
        "long_symbol": str(long_symbol or ""),
        "short_exchange": str(short_exchange or "").lower(),
        "short_symbol": str(short_symbol or ""),
        "long_mult": lm,
        "short_mult": sm,
        "long_contract_mult": lc if lc is not None else lm,
        "short_contract_mult": sc if sc is not None else sm,
    }


def basis_key(identity: dict[str, Any]) -> str:
    """稳定、带方向与乘数的隔离键；任一字段不同则历史互不混用。"""
    ident = basis_identity(
        identity.get("coin", ""),
        identity.get("long_exchange", ""), identity.get("long_symbol", ""),
        identity.get("short_exchange", ""), identity.get("short_symbol", ""),
        identity.get("long_mult", 1.0), identity.get("short_mult", 1.0),
        identity.get("long_contract_mult"), identity.get("short_contract_mult"),
    )
    return (
        f"{ident['coin']}|{ident['long_exchange']}:{ident['long_symbol']}"
        f"|{ident['short_exchange']}:{ident['short_symbol']}"
        f"|m{ident['long_mult']:.10g}:{ident['short_mult']:.10g}"
        f"|q{ident['long_contract_mult']:.10g}:{ident['short_contract_mult']:.10g}"
    )


# ------------------------------------------------------------------ 三种价格口径
def observation_basis(
    long_price: Any,
    short_price: Any,
    *,
    ts: float | None = None,
    source: str = "mid",
    price_mult_long: Any = 1.0,
    price_mult_short: Any = 1.0,
) -> dict[str, Any]:
    """观察基差（统一价格口径）：long_price/short_price 为交易所原始报价，按乘数折算。"""
    lp = normalize_leg_price(long_price, price_mult_long)
    sp = normalize_leg_price(short_price, price_mult_short)
    if lp is None or sp is None:
        return {
            "available": False, "price_long": None, "price_short": None,
            "spread": None, "raw_spread": None, "basis_pct": None, "basis_bps": None,
            "source": str(source or ""), "ts": _round(ts, 3) if ts is not None else None,
            "price_basis": "per_coin_normalized", "reason": "invalid_price",
        }
    spread = lp - sp
    pct = spread / lp * 100.0
    return {
        "available": True,
        "price_long": lp, "price_short": sp,
        "spread": spread, "raw_spread": spread,
        "basis_pct": pct, "basis_bps": pct * 100.0,
        "source": str(source or ""),
        "ts": _round(ts, 3) if ts is not None else None,
        "price_basis": "per_coin_normalized",
        "reason": "",
    }


def _book_vwap(book: Any, side: str, target_native_qty: float) -> dict[str, Any]:
    """盘口逐档吃单：返回是否深度足够、VWAP（原始每张价）、冲击 bps、最优价。"""
    side = str(side or "").upper()
    bids, asks = (book[0], book[1]) if isinstance(book, (tuple, list)) and len(book) >= 2 else ([], [])
    if side == "BUY":
        levels = sorted(((float(p), float(q)) for p, q in (asks or [])
                         if _pos(p) is not None and _pos(q) is not None), key=lambda x: x[0])
    else:
        levels = sorted(((float(p), float(q)) for p, q in (bids or [])
                         if _pos(p) is not None and _pos(q) is not None), key=lambda x: -x[0])
    top = levels[0][0] if levels else 0.0
    target = _pos(target_native_qty)
    if top <= 0 or target is None:
        return {"enough": False, "vwap": None, "impact_bps": None, "top": top,
                "filled": 0.0, "reason": "empty_book_or_invalid_qty"}
    remaining = target
    cost = 0.0
    filled = 0.0
    eps = max(target * 1e-9, 1e-12)
    for price, qty in levels:
        take = min(remaining, qty)
        cost += take * price
        filled += take
        remaining -= take
        if remaining <= eps:
            break
    if filled + eps < target or filled <= 0:
        return {"enough": False, "vwap": None, "impact_bps": None, "top": top,
                "filled": filled, "reason": "insufficient_depth"}
    vwap = cost / filled
    impact = ((vwap / top - 1.0) if side == "BUY" else (1.0 - vwap / top)) * 10000.0
    return {"enough": True, "vwap": vwap, "impact_bps": max(0.0, impact), "top": top,
            "filled": filled, "reason": ""}


def _leg_executable(
    book: Any,
    side: str,
    qty_base: Any,
    price_mult: Any,
    qty_mult: Any,
) -> dict[str, Any]:
    qb = _pos(qty_base)
    pm = _pos(price_mult)
    qm = _pos(qty_mult) or 1.0
    if qb is None or pm is None:
        return {"available": False, "reason": "invalid_qty_or_mult"}
    target_native = qb / qm
    res = _book_vwap(book, side, target_native)
    if not res["enough"]:
        return {"available": False, "reason": res["reason"], "target_native": target_native,
                "filled_native": res["filled"], "top_native": res["top"]}
    vwap_coin = res["vwap"] / pm
    top_coin = res["top"] / pm
    return {
        "available": True, "side": str(side).upper(),
        "qty_base": qb, "target_native": target_native,
        "vwap_native": res["vwap"], "vwap_coin": vwap_coin,
        "top_native": res["top"], "top_coin": top_coin,
        "impact_bps": res["impact_bps"], "filled_native": res["filled"],
        "price_basis": "order_book_vwap_per_coin", "reason": "",
    }


def executable_basis(
    *,
    long_book: Any,
    short_book: Any,
    long_side: str,
    short_side: str,
    qty_long_base: Any,
    qty_short_base: Any,
    long_price_mult: Any = 1.0,
    short_price_mult: Any = 1.0,
    long_qty_mult: Any = 1.0,
    short_qty_mult: Any = 1.0,
    phase: str = "open",
    ts: float | None = None,
) -> dict[str, Any]:
    """可执行基差：两腿按真实交易方向 + 各自盘口深度 + 目标币数逐档吃单 VWAP 计算。

    开仓：long_side=BUY, short_side=SELL；平仓：long_side=SELL, short_side=BUY。
    任一腿盘口深度不足或输入无效时返回 available=False，不用中间价伪造可执行价。
    """
    leg_l = _leg_executable(long_book, long_side, qty_long_base, long_price_mult, long_qty_mult)
    leg_s = _leg_executable(short_book, short_side, qty_short_base, short_price_mult, short_qty_mult)
    base = {
        "available": False, "phase": str(phase), "price_basis": "order_book_vwap_per_coin",
        "long_side": str(long_side).upper(), "short_side": str(short_side).upper(),
        "spread": None, "raw_spread": None, "basis_pct": None, "basis_bps": None,
        "long": leg_l, "short": leg_s, "ts": _round(ts, 3) if ts is not None else None,
    }
    if not leg_l.get("available") or not leg_s.get("available"):
        reasons = []
        if not leg_l.get("available"):
            reasons.append(f"long:{leg_l.get('reason')}")
        if not leg_s.get("available"):
            reasons.append(f"short:{leg_s.get('reason')}")
        base["reason"] = "; ".join(reasons)
        return base
    lp, sp = leg_l["vwap_coin"], leg_s["vwap_coin"]
    if lp <= 0 or sp <= 0:
        base["reason"] = "invalid_vwap"
        return base
    spread = lp - sp
    pct = spread / lp * 100.0
    base.update({
        "available": True,
        "price_long": lp, "price_short": sp,
        "spread": spread, "raw_spread": spread,
        "basis_pct": pct, "basis_bps": pct * 100.0,
        "qty_long_base": leg_l["qty_base"], "qty_short_base": leg_s["qty_base"],
        "reason": "",
    })
    return base


def fill_basis(
    *,
    avg_price_long: Any,
    avg_price_short: Any,
    long_price_mult: Any = 1.0,
    short_price_mult: Any = 1.0,
    ts: float | None = None,
    phase: str = "entry",
) -> dict[str, Any]:
    """实际成交基差：输入两腿真实成交均价（原始每张价）与价格乘数。"""
    obs = observation_basis(
        avg_price_long, avg_price_short, ts=ts, source="actual_fill",
        price_mult_long=long_price_mult, price_mult_short=short_price_mult,
    )
    obs["phase"] = str(phase)
    obs["price_basis"] = "actual_fill_vwap_per_coin"
    obs["long_price_native"] = _finite(avg_price_long)
    obs["short_price_native"] = _finite(avg_price_short)
    return obs


# ------------------------------------------------------------------ 实际收益归因
def basis_pnl_attribution(
    *,
    entry_price_long: Any,
    entry_price_short: Any,
    exit_price_long: Any,
    exit_price_short: Any,
    qty_long_base: Any,
    qty_short_base: Any,
) -> dict[str, Any]:
    """两腿实际价格盈亏 + 基差归因（全部用每币价格与真实基础币数量）。

    BasisPnL_long_short = Q_long*(P_long_exit-P_long_entry)
                        + Q_short*(P_short_entry-P_short_exit)
    该值就是多头腿价格盈亏 + 空头腿价格盈亏；总收益不得再次加回。
    数量相等时自动等价于 Q*(Spread_exit - Spread_entry)；数量不等时按各自真实数量。
    """
    el, es = _pos(entry_price_long), _pos(entry_price_short)
    xl, xs = _pos(exit_price_long), _pos(exit_price_short)
    ql, qs = _finite(qty_long_base), _finite(qty_short_base)
    if any(v is None for v in (el, es, xl, xs, ql, qs)) or ql < 0 or qs < 0:
        return {"available": False, "reason": "invalid_inputs"}
    pnl_l = (xl - el) * ql
    pnl_s = (es - xs) * qs
    price_pnl = pnl_l + pnl_s
    entry_spread = el - es
    exit_spread = xl - xs
    spread_change = exit_spread - entry_spread
    entry_pct = entry_spread / el * 100.0
    exit_pct = exit_spread / xl * 100.0
    matched_qty = min(ql, qs)
    matched_basis_pnl = matched_qty * spread_change
    residual_qty = abs(ql - qs)
    residual_leg = "long" if ql > qs else ("short" if qs > ql else "")
    residual_pnl = price_pnl - matched_basis_pnl
    equal_qty = abs(ql - qs) <= max(ql, qs, 1.0) * 1e-9
    return {
        "available": True,
        "price_pnl_long_usd": pnl_l,
        "price_pnl_short_usd": pnl_s,
        "price_pnl_usd": price_pnl,
        # 基差收益与两腿价格盈亏同源：仅作独立归因，禁止再计入总收益
        "basis_pnl_usd": price_pnl,
        "basis_pnl_attribution_only": True,
        "basis_pnl_included_in_price_pnl": True,
        "matched_basis_qty_base": matched_qty,
        "matched_basis_pnl_usd": matched_basis_pnl,
        "residual_base_qty": residual_qty,
        "residual_leg": residual_leg,
        "residual_price_pnl_usd": residual_pnl,
        "equal_qty": equal_qty,
        "entry_spread": entry_spread,
        "exit_spread": exit_spread,
        "spread_change": spread_change,
        "entry_basis_pct": entry_pct,
        "exit_basis_pct": exit_pct,
        "basis_pct_change": exit_pct - entry_pct,
        "formula": ("BasisPnL = Q_long*(P_long_exit-P_long_entry) + "
                    "Q_short*(P_short_entry-P_short_exit); total = "
                    "price_pnl - fees + funding (basis_pnl is attribution only)"),
        "reason": "",
    }


def directional_basis_pnl(
    *,
    qty_base: Any,
    spread_entry: Any,
    spread_exit: Any,
    direction: str = "long_spread",
) -> float | None:
    """等量两腿的纯价差盈亏：long_spread(A多B空)=+1；short_spread(B多A空)=-1。"""
    q = _finite(qty_base)
    se, sx = _finite(spread_entry), _finite(spread_exit)
    if q is None or se is None or sx is None:
        return None
    sign = 1.0 if str(direction).lower() in ("long_spread", "a_long_b_short", "long") else -1.0
    return sign * q * (sx - se)


# ------------------------------------------------------------------ 历史序列
def _point_basis_pct(p: dict[str, Any]) -> float | None:
    b = _finite(p.get("basis_pct"))
    if b is not None:
        return b
    sp = _finite(p.get("spread"))
    lp = _pos(p.get("price_long"))
    if sp is not None and lp is not None:
        return sp / lp * 100.0
    return None


def resample_basis_points(points: Iterable[dict[str, Any]], bar_s: float, as_of: float) -> list[dict[str, Any]]:
    """严格因果地把观测重采样到等间隔桶：每个桶只取桶内、且 ts <= as_of 的最后一条。

    不插值、不补缺失桶；没有观测的桶直接缺失，后续由覆盖率显式体现。
    """
    bar = _pos(bar_s)
    cutoff = _finite(as_of)
    if bar is None or cutoff is None:
        return []
    buckets: dict[int, dict[str, Any]] = {}
    for p in points or []:
        if not isinstance(p, dict):
            continue
        ts = _finite(p.get("ts"))
        b = _point_basis_pct(p)
        if ts is None or b is None or ts > cutoff + 1e-6:
            continue
        key = int(math.floor(ts / bar) * bar)
        prev = buckets.get(key)
        if prev is not None and ts < prev["ts"] - 1e-9:
            continue
        buckets[key] = {
            "bucket_ts": float(key), "ts": ts, "basis_pct": b,
            "spread": _finite(p.get("spread")),
            "price_long": _finite(p.get("price_long")),
            "price_short": _finite(p.get("price_short")),
            "source": p.get("source", ""),
        }
    return [buckets[k] for k in sorted(buckets)]


def _window_values(rows: Sequence[dict[str, Any]], start_ts: float, end_ts: float) -> list[float]:
    return [r["basis_pct"] for r in rows if start_ts - 1e-6 <= r["bucket_ts"] <= end_ts + 1e-6]


def compute_basis_stats(
    points: Iterable[dict[str, Any]],
    *,
    now: float,
    current: dict[str, Any] | None = None,
    bar_s: float = 3600.0,
    lookback_days: float = 30.0,
    min_samples_24h: int = 12,
    min_samples_7d: int = 48,
    min_samples_30d: int = 120,
    velocity_window_h: float = 1.0,
) -> dict[str, Any]:
    """历史基差分布统计（只用 now 及之前的数据，不伪造缺失）。

    输入 points 至少含 ts 与 basis_pct（或 spread+price_long）；current 为当前观察基差。
    """
    bar = float(bar_s)
    cutoff = float(now)
    rows_all = resample_basis_points(points, bar, cutoff)
    lookback_s = max(bar, float(lookback_days) * 86400.0)
    rows = [r for r in rows_all if r["bucket_ts"] >= cutoff - lookback_s - 1e-6]
    cur = current if isinstance(current, dict) else {}
    latest = rows[-1] if rows else None
    cur_pct = _finite(cur.get("basis_pct"))
    if cur_pct is None:
        cur_pct = _finite(cur.get("basis_pct_pct"))
    if cur_pct is None and latest is not None:
        cur_pct = latest["basis_pct"]
    cur_spread = _finite(cur.get("spread"))
    if cur_spread is None and latest is not None:
        cur_spread = latest.get("spread")
    cur_prices = bool(cur.get("available", True)) and cur_pct is not None

    windows = (
        ("24h", 24.0 * 3600.0, int(min_samples_24h)),
        ("7d", 7.0 * 86400.0, int(min_samples_7d)),
        ("30d", 30.0 * 86400.0, int(min_samples_30d)),
    )
    # 30d 窗口严格用 30d（若调用方 lookback 更短则按 lookback 算覆盖率）
    window_stats: dict[str, Any] = {}
    for key, win_s, min_n in windows:
        eff_win = min(win_s, lookback_s)
        vals = _window_values(rows, cutoff - win_s, cutoff)
        expected = max(1.0, eff_win / bar)
        coverage = min(1.0, len(vals) / expected)
        ok = len(vals) >= min_n and len(vals) > 0
        med = float(median(vals)) if ok else None
        std = float(pstdev(vals)) if ok and len(vals) >= 2 else None
        mad = float(median([abs(v - med) for v in vals])) if (ok and med is not None) else None
        window_stats[key] = {
            "window_hours": round(eff_win / 3600.0, 4),
            "sample_count": len(vals),
            "min_samples": min_n,
            "sufficient": ok,
            "coverage": round(coverage, 6),
            "median_pct": _round(med),
            "std_pct": _round(std),
            "mad_pct": _round(mad),
        }
    vals30 = _window_values(rows, cutoff - min(30.0 * 86400.0, lookback_s), cutoff)
    ok30 = bool(window_stats["30d"]["sufficient"])
    med30 = window_stats["30d"]["median_pct"]
    std30 = window_stats["30d"]["std_pct"]
    mad30 = window_stats["30d"]["mad_pct"]

    percentile = None
    zscore = None
    if ok30 and cur_pct is not None:
        below = sum(1 for v in vals30 if v < cur_pct - 1e-12)
        equal = sum(1 for v in vals30 if abs(v - cur_pct) <= 1e-12)
        percentile = (below + 0.5 * equal) / len(vals30) * 100.0 if vals30 else None
        if std30 is not None and std30 > 0 and med30 is not None:
            zscore = (cur_pct - med30) / std30

    velocity = None
    vel_win_s = max(bar, float(velocity_window_h) * 3600.0)
    ref_rows = [r for r in rows if r["bucket_ts"] <= cutoff - vel_win_s + 1e-6]
    if rows and ref_rows and cur_pct is not None:
        ref = ref_rows[-1]
        elapsed_h = (cutoff - ref["bucket_ts"]) / 3600.0
        if elapsed_h > 1e-9:
            velocity = (cur_pct - ref["basis_pct"]) / elapsed_h

    max_fav = max_adv = None
    if ok30 and len(vals30) >= 2:
        deltas = [vals30[i] - vals30[i - 1] for i in range(1, len(vals30))]
        max_fav = max(0.0, max(deltas))
        max_adv = min(0.0, min(deltas))

    win_ok = [window_stats[k]["sufficient"] for k in ("24h", "7d", "30d")]
    if all(win_ok):
        data_status = "ok"
    elif any(win_ok):
        data_status = "partial"
    else:
        data_status = "insufficient"

    return {
        "as_of": round(cutoff, 3),
        "bar_seconds": bar,
        "lookback_days": float(lookback_days),
        "current_basis_pct": _round(cur_pct),
        "current_spread": _round(cur_spread),
        "current_basis_bps": _round(cur_pct * 100.0) if cur_pct is not None else None,
        "current_source": cur.get("source", "") if cur else "",
        "median_24h_pct": window_stats["24h"]["median_pct"],
        "median_7d_pct": window_stats["7d"]["median_pct"],
        "median_30d_pct": med30,
        "historical_percentile": _round(percentile, 4),
        "std_pct": std30,
        "mad_pct": mad30,
        "basis_velocity_pct_per_h": _round(velocity),
        "velocity_window_h": float(velocity_window_h),
        "max_favorable_change_pct": _round(max_fav),
        "max_adverse_change_pct": _round(max_adv),
        "sample_count": int(window_stats["30d"]["sample_count"]),
        "sample_count_total": len(rows_all),
        "sample_counts": {k: int(window_stats[k]["sample_count"]) for k in window_stats},
        "data_coverage": window_stats["30d"]["coverage"],
        "data_coverage_by_window": {k: window_stats[k]["coverage"] for k in window_stats},
        "window_stats": window_stats,
        "current_vs_median_30d_pct": _round(cur_pct - med30) if (cur_pct is not None and med30 is not None) else None,
        "level_zscore_30d": _round(zscore),
        "insufficient": data_status != "ok",
        "data_status": data_status,
        "price_basis": "observation_per_coin_normalized",
        "has_current": cur_prices,
        "reason": "" if rows else "no_history_samples",
    }


# ------------------------------------------------------------------ 收益预测
def _weighted_mean(values: Sequence[float], weights: Sequence[float]) -> float | None:
    tw = sum(weights)
    if not values or tw <= 0:
        return None
    return sum(v * w for v, w in zip(values, weights)) / tw


def _weighted_quantile(values: Sequence[float], weights: Sequence[float], q: float) -> float | None:
    pairs = sorted((float(v), float(w)) for v, w in zip(values, weights) if w > 0)
    tw = sum(w for _, w in pairs)
    if not pairs or tw <= 0:
        return None
    q = min(max(float(q), 0.0), 1.0)
    target = q * tw
    cum = 0.0
    for i, (v, w) in enumerate(pairs):
        cum += w
        if cum >= target - 1e-12:
            if i == 0:
                return v
            prev_cum = cum - w
            if w <= 0:
                return v
            frac = (target - prev_cum) / w
            return pairs[i - 1][0] + (v - pairs[i - 1][0]) * min(max(frac, 0.0), 1.0)
    return pairs[-1][0]


def _weighted_prob(values: Sequence[float], weights: Sequence[float], positive: bool = True) -> float | None:
    tw = sum(weights)
    if not values or tw <= 0:
        return None
    if positive:
        s = sum(w for v, w in zip(values, weights) if v > 1e-12)
    else:
        s = sum(w for v, w in zip(values, weights) if v < -1e-12)
    return s / tw


def _forward_outcomes(
    rows: Sequence[dict[str, Any]],
    horizon_s: float,
    bar_s: float,
    now: float,
) -> list[dict[str, Any]]:
    """因果前瞻变化：锚点与目标都必须 <= now，目标必须真实存在于对齐后的历史中。"""
    steps = int(round(float(horizon_s) / float(bar_s)))
    if steps < 1:
        return []
    by_bucket = {int(round(r["bucket_ts"])): r for r in rows}
    out: list[dict[str, Any]] = []
    for r in rows:
        b = int(round(r["bucket_ts"]))
        target_ts = b + int(round(steps * bar_s))
        if target_ts > now + 1e-6:
            continue
        tgt = by_bucket.get(target_ts)
        if tgt is None:
            continue
        out.append({
            "anchor_ts": float(b), "target_ts": float(target_ts),
            "anchor_level_pct": r["basis_pct"],
            "change_pct": tgt["basis_pct"] - r["basis_pct"],
        })
    return out


def _scenario(change_pct: float | None, *, qty: float | None, ref_price: float | None,
              current_spread: float | None, entry_spread: float | None, note: str) -> dict[str, Any]:
    spread_change = None if (change_pct is None or ref_price is None) else change_pct / 100.0 * ref_price
    pnl = None if (spread_change is None or qty is None) else qty * spread_change
    pnl_vs_entry = None
    exit_spread = None
    if spread_change is not None and current_spread is not None:
        exit_spread = current_spread + spread_change
        if entry_spread is not None and qty is not None:
            pnl_vs_entry = qty * (exit_spread - entry_spread)
    return {
        "change_pct": _round(change_pct), "spread_change": _round(spread_change),
        "pnl_usd": _round(pnl), "expected_exit_spread": _round(exit_spread),
        "pnl_vs_entry_usd": _round(pnl_vs_entry), "note": note,
    }


def _empty_prediction(
    *, horizon_h: float, status: str, reason: str, n_all: int, n_cond: int,
    band_pct: float | None = None, now: float | None = None,
) -> dict[str, Any]:
    zero = _scenario(None, qty=None, ref_price=None, current_spread=None,
                     entry_spread=None, note="样本不足，不输出预测值")
    return {
        "available": False, "status": status, "reason": reason,
        "horizon_h": float(horizon_h), "horizon_key": _horizon_key(horizon_h),
        "expected_change_pct": None, "expected_spread_change": None,
        "expected_pnl_usd": None,
        "median_change_pct": None, "median_pnl_usd": None,
        "favorable_probability": None, "adverse_probability": None,
        "neutral_probability": None,
        "interval_low_change_pct": None, "interval_high_change_pct": None,
        "interval_level": None,
        "adverse_scenario_loss_usd": None,
        "sample_count": int(n_all), "historical_samples": int(n_all),
        "conditional_sample_count": int(n_cond),
        "similar_state_band_pct": _round(band_pct),
        "similar_state_used": False, "similar_state_weight": 0.0,
        "similar_state_insufficient": True,
        "model_credibility": "insufficient", "model_credibility_score": 0.0,
        "model_credibility_note": "历史前瞻样本不足，拒绝输出预测",
        "scenarios": {"conservative": dict(zero), "normal": dict(zero), "stress": dict(zero)},
        "model": {"method": PREDICTION_METHOD, "as_of": _round(now, 3),
                  "lookahead_free": True, "status": status},
    }


def predict_basis(
    points: Iterable[dict[str, Any]],
    *,
    current_basis_pct: Any,
    now: float,
    horizon_h: float,
    qty_base: Any = None,
    reference_price_long: Any = None,
    current_spread: Any = None,
    entry_spread: Any = None,
    bar_s: float = 3600.0,
    lookback_days: float = 30.0,
    min_samples: int = 24,
    min_cond_samples: int = 8,
    level_band_pct: float | None = None,
    stress_quantile: float = 0.05,
) -> dict[str, Any]:
    """预测未来 horizon_h 的基差变化分布与三情景。

    严格因果：所有数据点 <= now；用于计算前瞻变化的目标时点也必须 <= now，因此对历史
    任意时点回溯调用都不会看到未来。样本数不足直接返回 available=False（不输出数值）。
    """
    cur_pct = _finite(current_basis_pct)
    ref = _pos(reference_price_long)
    qty = _pos(qty_base)
    h = _pos(horizon_h)
    cutoff = _finite(now)
    bar = _pos(bar_s)
    if h is None or cutoff is None or bar is None:
        return _empty_prediction(horizon_h=float(h or 0.0), status="invalid_input",
                                 reason="invalid_horizon_or_time", n_all=0, n_cond=0, now=cutoff)
    if cur_pct is None:
        return _empty_prediction(horizon_h=h, status="insufficient",
                                 reason="missing_current_basis", n_all=0, n_cond=0, now=cutoff)
    lookback_s = max(bar, float(lookback_days) * 86400.0)
    all_rows = resample_basis_points(points, bar, cutoff)
    rows = [r for r in all_rows if r["bucket_ts"] >= cutoff - lookback_s - 1e-6]
    outcomes = _forward_outcomes(rows, h * 3600.0, bar, cutoff)
    n_all = len(outcomes)
    if n_all < max(1, int(min_samples)):
        return _empty_prediction(
            horizon_h=h, status="insufficient",
            reason=f"forward_samples {n_all} < min_samples {int(min_samples)}",
            n_all=n_all, n_cond=0, now=cutoff,
        )

    anchor_levels = [o["anchor_level_pct"] for o in outcomes]
    level_std = float(pstdev(anchor_levels)) if len(anchor_levels) >= 2 else 0.0
    if level_band_pct is not None:
        band = max(1e-9, float(level_band_pct))
    else:
        band = max(0.05, 0.75 * level_std)
    cond = [o for o in outcomes if abs(o["anchor_level_pct"] - cur_pct) <= band + 1e-12]
    n_cond = len(cond)
    cond_ok = n_cond >= max(1, int(min_cond_samples))
    all_changes = [o["change_pct"] for o in outcomes]
    cond_changes = [o["change_pct"] for o in cond]

    if cond_ok:
        w_cond = min(0.85, n_cond / (n_cond + max(1, int(min_cond_samples))))
    else:
        w_cond = 0.0
    values: list[float] = []
    weights: list[float] = []
    if w_cond > 0:
        values.extend(cond_changes)
        weights.extend([w_cond / n_cond] * n_cond)
    if w_cond < 1.0:
        values.extend(all_changes)
        weights.extend([(1.0 - w_cond) / n_all] * n_all)

    exp_change = _weighted_mean(values, weights)
    med_change = _weighted_quantile(values, weights, 0.5)
    fav_prob = _weighted_prob(values, weights, positive=True)
    adv_prob = _weighted_prob(values, weights, positive=False)
    neutral_prob = None
    if fav_prob is not None and adv_prob is not None:
        neutral_prob = max(0.0, 1.0 - fav_prob - adv_prob)
    stress_q = _weighted_quantile(values, weights, stress_quantile)
    stress_change = min(0.0, stress_q) if stress_q is not None else None
    interval_low = _weighted_quantile(values, weights, 0.10)
    interval_high = _weighted_quantile(values, weights, 0.90)
    conservative_change = min(0.0, exp_change) if exp_change is not None else None
    worst_observed = min(all_changes) if all_changes else None

    # 实际 PnL 按当前观察价差折算：ΔSpread = ΔBasisPct/100 * P_long_ref
    cur_spread = _finite(current_spread)
    if cur_spread is None and ref is not None:
        cur_spread = cur_pct / 100.0 * ref
    entry_s = _finite(entry_spread)
    spread_change_expected = None if (exp_change is None or ref is None) else exp_change / 100.0 * ref
    spread_change_med = None if (med_change is None or ref is None) else med_change / 100.0 * ref
    exp_pnl = None if (spread_change_expected is None or qty is None) else qty * spread_change_expected
    med_pnl = None if (spread_change_med is None or qty is None) else qty * spread_change_med
    exp_exit_spread = None if (spread_change_expected is None or cur_spread is None) else cur_spread + spread_change_expected
    exp_pnl_vs_entry = None
    med_pnl_vs_entry = None
    if entry_s is not None and qty is not None:
        if exp_exit_spread is not None:
            exp_pnl_vs_entry = qty * (exp_exit_spread - entry_s)
        med_exit = None if (spread_change_med is None or cur_spread is None) else cur_spread + spread_change_med
        if med_exit is not None:
            med_pnl_vs_entry = qty * (med_exit - entry_s)

    normal_sc = _scenario(exp_change, qty=qty, ref_price=ref, current_spread=cur_spread,
                          entry_spread=entry_s, note="基于历史条件分布的均值变化")
    median_sc = _scenario(med_change, qty=qty, ref_price=ref, current_spread=cur_spread,
                          entry_spread=entry_s, note="历史条件分布中位数（仅统计量，不是必然回归目标）")
    conservative_sc = _scenario(conservative_change, qty=qty, ref_price=ref, current_spread=cur_spread,
                                entry_spread=entry_s,
                                note="保守情景：取 0 与正常情景预期变化中的较不利者，不假设基差必然有利回归")
    stress_sc = _scenario(stress_change, qty=qty, ref_price=ref, current_spread=cur_spread,
                          entry_spread=entry_s,
                          note=f"压力情景：历史条件下 {stress_quantile * 100:g}% 分位不利变化（上限 0）")
    adverse_loss = None
    if stress_sc["pnl_usd"] is not None:
        adverse_loss = max(0.0, -float(stress_sc["pnl_usd"]))
    adverse_loss_vs_entry = None
    if stress_sc["pnl_vs_entry_usd"] is not None:
        adverse_loss_vs_entry = max(0.0, -float(stress_sc["pnl_vs_entry_usd"]))

    horizon_s = h * 3600.0
    expected_anchors = max(1.0, (lookback_s - horizon_s) / bar)
    coverage = min(1.0, n_all / expected_anchors)
    sample_score = min(1.0, n_all / max(1.0, 2.0 * float(min_samples)))
    cond_score = min(1.0, n_cond / max(1.0, 2.0 * float(min_cond_samples)))
    cred_score = 0.4 * sample_score + 0.3 * cond_score + 0.3 * coverage
    if cred_score >= 0.75:
        cred = "high"
    elif cred_score >= 0.50:
        cred = "medium"
    elif cred_score >= 0.25:
        cred = "low"
    else:
        cred = "very_low"
    cred_note = (
        f"样本 {n_all}、相似状态 {n_cond}、覆盖率 {coverage:.2f}"
        + ("" if cond_ok else "；相似状态样本不足，已按无条件历史分布回退")
    )

    data_start = min(r["bucket_ts"] for r in rows) if rows else None
    last_outcome_ts = max(o["target_ts"] for o in outcomes) if outcomes else None
    return {
        "available": True, "status": "ok", "reason": "",
        "horizon_h": h, "horizon_key": _horizon_key(h),
        "expected_change_pct": _round(exp_change),
        "expected_spread_change": _round(spread_change_expected),
        "expected_pnl_usd": _round(exp_pnl),
        "median_change_pct": _round(med_change),
        "median_spread_change": _round(spread_change_med),
        "median_pnl_usd": _round(med_pnl),
        "favorable_probability": _round(fav_prob, 6),
        "adverse_probability": _round(adv_prob, 6),
        "neutral_probability": _round(neutral_prob, 6),
        "interval_low_change_pct": _round(interval_low),
        "interval_high_change_pct": _round(interval_high),
        "interval_level": 0.80,
        "adverse_scenario_loss_usd": _round(adverse_loss, 6),
        "sample_count": n_all, "historical_samples": n_all,
        "conditional_sample_count": n_cond,
        "similar_state_band_pct": _round(band),
        "similar_state_used": bool(cond_ok), "similar_state_weight": _round(w_cond, 6),
        "similar_state_insufficient": not cond_ok,
        "worst_observed_change_pct": _round(worst_observed),
        "stress_quantile": float(stress_quantile),
        "model_credibility": cred, "model_credibility_score": _round(cred_score, 6),
        "model_credibility_note": cred_note,
        "scenarios": {
            "conservative": conservative_sc,
            "normal": normal_sc,
            "median": median_sc,
            "stress": stress_sc,
        },
        "current_basis_pct": _round(cur_pct), "current_spread": _round(cur_spread),
        "reference_price_long": ref, "qty_base": qty,
        "entry_spread": entry_s,
        "expected_exit_spread": _round(exp_exit_spread),
        "expected_pnl_vs_entry_usd": _round(exp_pnl_vs_entry),
        "median_pnl_vs_entry_usd": _round(med_pnl_vs_entry),
        "adverse_scenario_loss_vs_entry_usd": _round(adverse_loss_vs_entry, 6),
        "model": {
            "method": PREDICTION_METHOD, "as_of": round(cutoff, 3),
            "lookahead_free": True, "bar_seconds": bar,
            "lookback_days": float(lookback_days),
            "min_samples": int(min_samples), "min_cond_samples": int(min_cond_samples),
            "level_band_pct": _round(band), "similar_state_weight": _round(w_cond, 6),
            "data_start_ts": data_start, "last_outcome_ts": last_outcome_ts,
            "full_forward_outcomes": n_all, "conditional_outcomes": n_cond,
            "coverage": _round(coverage, 6),
            "target_formula": "expected_spread_change = expected_change_pct/100 * reference_price_long; "
                              "expected_pnl_usd = qty_base * expected_spread_change",
            "pnl_vs_entry_formula": "qty_base * (current_spread + expected_spread_change - entry_spread)",
        },
    }


def predict_basis_all_horizons(
    points: Iterable[dict[str, Any]],
    *,
    current_basis_pct: Any,
    now: float,
    qty_base: Any = None,
    reference_price_long: Any = None,
    current_spread: Any = None,
    entry_spread: Any = None,
    horizons: Sequence[float] = HORIZONS_H,
    **kwargs: Any,
) -> dict[str, dict[str, Any]]:
    """同时计算 1h/4h/8h/12h/24h 的基差预测；每个期限独立判断样本是否充足。"""
    pts = list(points or [])
    out: dict[str, dict[str, Any]] = {}
    for h in horizons:
        out[_horizon_key(h)] = predict_basis(
            pts, current_basis_pct=current_basis_pct, now=now, horizon_h=h,
            qty_base=qty_base, reference_price_long=reference_price_long,
            current_spread=current_spread, entry_spread=entry_spread, **kwargs,
        )
    return out


# ------------------------------------------------------------------ 综合预期收益
def expected_net_pnl(
    *,
    expected_funding_pnl_usd: Any,
    expected_basis_pnl_usd: Any,
    expected_fees_usd: Any,
    expected_slippage_usd: Any,
    horizon_h: float | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """ExpectedNetPnL = ExpectedFundingPnL + ExpectedBasisPnL - ExpectedFees - ExpectedSlippage。

    各分量独立保存；基差收益不相加进资金费字段。若基差预测不可用（None），
    综合结果也返回 None（样本不足不伪造 0 收益）。
    """
    f = _finite(expected_funding_pnl_usd)
    b = _finite(expected_basis_pnl_usd)
    fee = _finite(expected_fees_usd)
    slip = _finite(expected_slippage_usd)
    net = None
    status = "ok"
    if b is None:
        status = "basis_prediction_unavailable"
    elif f is None or fee is None or slip is None:
        status = "missing_component"
    else:
        net = f + b - fee - slip
    out = {
        "expected_net_pnl_usd": _round(net, 6),
        "expected_funding_pnl_usd": _round(f, 6),
        "expected_basis_pnl_usd": _round(b, 6),
        "expected_fees_usd": _round(fee, 6),
        "expected_slippage_usd": _round(slip, 6),
        "horizon_h": None if horizon_h is None else float(horizon_h),
        "status": status,
        "formula": "ExpectedNetPnL = ExpectedFundingPnL + ExpectedBasisPnL - ExpectedFees - ExpectedSlippage",
        "fields_independent": True,
        "basis_affects_trading_decision": False,
    }
    if extra:
        out.update(extra)
    return out


# ------------------------------------------------------------------ 决策用保守预测收益模型
CREDIBILITY_SCORES = {"very_low": 0.0, "low": 0.25, "medium": 0.50, "high": 0.75}
HORIZON_WEIGHTS_DEFAULT = {1.0: 0.4, 4.0: 0.7, 8.0: 0.85, 12.0: 0.95, 24.0: 1.0}


def parse_horizon_weights(raw: Any) -> dict[float, float]:
    """解析 "1h:0.4,4h:0.7,..." 形式的周期权重；非法项忽略，缺失周期用默认值。"""
    out = dict(HORIZON_WEIGHTS_DEFAULT)
    if isinstance(raw, dict):
        items = raw.items()
    else:
        items = []
        for part in str(raw or "").split(","):
            if ":" in part:
                k, v = part.split(":", 1)
                items.append((k, v))
    for k, v in items:
        try:
            h = float(str(k).strip().lower().rstrip("h"))
            w = float(v)
        except (TypeError, ValueError):
            continue
        if h > 0 and math.isfinite(w):
            out[h] = max(0.0, min(1.0, w))
    return out


def estimate_decay_half_life_h(
    points: Iterable[dict[str, Any]], *, now: float, bar_s: float = 3600.0,
    lookback_days: float = 30.0, min_samples: int = 20,
) -> float | None:
    """用截至 now 的历史基差序列估计 AR(1) 信号半衰期（小时），用于预测有效期。"""
    rows = resample_basis_points(points, bar_s, now)
    cutoff = float(now) - min(float(lookback_days) * 86400.0, 7.0 * 86400.0)
    xs = [float(r["basis_pct"]) for r in rows
          if cutoff - 1e-6 <= float(r["bucket_ts"]) <= float(now) + 1e-6]
    if len(xs) < max(4, int(min_samples)):
        return None
    x0, x1 = xs[:-1], xs[1:]
    mx = sum(x0) / len(x0)
    my = sum(x1) / len(x1)
    var = sum((v - mx) ** 2 for v in x0)
    if var <= 1e-18:
        return None
    phi = sum((a - mx) * (b - my) for a, b in zip(x0, x1)) / var
    if not (0.0 < phi < 1.0):
        return None
    hl_h = (-math.log(2.0) / math.log(phi)) * (float(bar_s) / 3600.0)
    if not math.isfinite(hl_h) or hl_h <= 0:
        return None
    return round(min(max(hl_h, 0.25), 24.0 * 30.0), 6)


def horizon_scaling_validation(
    points: Iterable[dict[str, Any]], *, now: float,
    horizons: Sequence[float] = HORIZONS_H, bar_s: float = 3600.0,
    lookback_days: float = 30.0, min_samples: int = 24,
    ratio_tol: float = 0.35, min_corr: float = 0.2,
) -> dict[str, Any]:
    """严格因果验证相邻预测周期之间的基差变化是否近似线性（仅用 <= now 的前瞻结果）。"""
    rows = resample_basis_points(points, bar_s, now)
    cutoff = float(now) - float(lookback_days) * 86400.0
    rows = [r for r in rows if float(r["bucket_ts"]) >= cutoff - 1e-6]
    hs = sorted(float(h) for h in horizons if float(h) > 0)
    out: dict[str, Any] = {
        "method": "causal_forward_ratio_linearity", "as_of": round(float(now), 3),
        "bar_seconds": float(bar_s), "lookback_days": float(lookback_days),
        "min_samples": int(min_samples), "ratio_tolerance": float(ratio_tol),
        "min_correlation": float(min_corr), "pairs": {},
    }
    for h1, h2 in zip(hs, hs[1:]):
        o1 = {int(round(o["anchor_ts"])): float(o["change_pct"])
              for o in _forward_outcomes(rows, h1 * 3600.0, bar_s, float(now))}
        o2 = {int(round(o["anchor_ts"])): float(o["change_pct"])
              for o in _forward_outcomes(rows, h2 * 3600.0, bar_s, float(now))}
        common = sorted(set(o1) & set(o2))
        n = len(common)
        key = f"{_horizon_key(h1)}-{_horizon_key(h2)}"
        rec: dict[str, Any] = {
            "h1": h1, "h2": h2, "samples": n, "min_samples": int(min_samples),
            "mean_change_h1_pct": None, "mean_change_h2_pct": None,
            "ratio": None, "target_ratio": round(h2 / h1, 6),
            "ratio_deviation": None, "correlation": None, "r2": None,
            "validated": False, "reason": "insufficient_samples",
        }
        if n >= max(2, int(min_samples)):
            x = [o1[t] for t in common]
            y = [o2[t] for t in common]
            mean1 = sum(x) / n
            mean2 = sum(y) / n
            sx = pstdev(x) if n > 1 else 0.0
            sy = pstdev(y) if n > 1 else 0.0
            corr = None
            if sx <= 1e-12 and sy <= 1e-12:
                # 两个窗口变化均为常数（例如完全线性趋势）：比例验证通过即视为线性，相关系数记 1
                corr = 1.0
            elif sx > 1e-12 and sy > 1e-12:
                cov = sum((a - mean1) * (b - mean2) for a, b in zip(x, y)) / n
                corr = cov / (sx * sy)
            ratio = (mean2 / mean1) if abs(mean1) > 1e-12 else None
            target = h2 / h1
            dev = abs(ratio - target) / target if ratio is not None else None
            same_sign = (mean1 * mean2 > 0) or (abs(mean1) <= 1e-12 and abs(mean2) <= 1e-12)
            validated = bool(
                ratio is not None and dev is not None and dev <= float(ratio_tol) + 1e-12
                and same_sign and corr is not None and corr >= float(min_corr)
            )
            reasons: list[str] = []
            if ratio is None:
                reasons.append("mean_h1_near_zero")
            elif dev is not None and dev > float(ratio_tol) + 1e-12:
                reasons.append(f"ratio_deviation {dev:.3f} > {ratio_tol:g}")
            if not same_sign:
                reasons.append("mean_sign_inconsistent")
            if corr is None or corr < float(min_corr):
                reasons.append(f"correlation {corr if corr is not None else '—'} < {min_corr:g}")
            rec.update({
                "mean_change_h1_pct": _round(mean1, 6), "mean_change_h2_pct": _round(mean2, 6),
                "ratio": _round(ratio, 6), "ratio_deviation": _round(dev, 6),
                "correlation": _round(corr, 6),
                "r2": _round(corr * corr, 6) if corr is not None else None,
                "validated": validated, "reason": "" if validated else "; ".join(reasons),
            })
        out["pairs"][key] = rec
    return out


def decision_horizon_plan(
    horizon_h: Any, available_horizons: Sequence[float] = HORIZONS_H, *,
    validation: dict[str, Any] | None = None, allow_interpolation: bool = True,
) -> dict[str, Any]:
    """目标持有窗口 → 预测窗口计划（精确匹配 / 历史验证通过的时间插值 / 较短窗口回退 / 超范围）。

    规则：
      - 命中固定周期：exact；
      - 落在相邻周期之间：仅当历史线性验证通过才做期望值时间插值；
        未通过/无验证时只回退到较短周期（绝不把较长周期收益直接当较短窗口用）；
      - 超出 [min,max] 有效范围：available=False、positive_allowed=False（不提供正向加成）。
    """
    h = _finite(horizon_h)
    base: dict[str, Any] = {
        "target_horizon_h": h, "available": False, "positive_allowed": False,
        "horizon_key": None, "adopted_horizon_h": None, "adopted_horizon_key": None,
        "horizons_used": [], "weights": {}, "method": "unavailable",
        "interpolation": "unavailable", "validation": None, "reason": "",
    }
    if h is None or h <= 0:
        base["reason"] = "invalid_target_horizon"
        return base
    choices = sorted(float(x) for x in available_horizons if float(x) > 0)
    if not choices:
        base["reason"] = "no_available_horizons"
        return base
    for c in choices:
        if abs(c - h) <= 1e-6:
            k = _horizon_key(c)
            return {**base, "available": True, "positive_allowed": True,
                    "horizon_key": k, "adopted_horizon_h": c, "adopted_horizon_key": k,
                    "horizons_used": [c], "weights": {k: 1.0},
                    "method": "exact", "interpolation": "exact", "reason": ""}
    if h < choices[0] - 1e-9 or h > choices[-1] + 1e-9:
        return {**base, "method": "out_of_range", "interpolation": "out_of_range",
                "reason": (f"target_horizon_out_of_range({h:g}h outside "
                           f"[{choices[0]:g}h, {choices[-1]:g}h])")}
    h1 = max(c for c in choices if c < h - 1e-9)
    h2 = min(c for c in choices if c > h + 1e-9)
    k1, k2 = _horizon_key(h1), _horizon_key(h2)
    pair_key = f"{k1}-{k2}"
    entry = None
    if isinstance(validation, dict):
        entry = (validation.get("pairs") or {}).get(pair_key)
    if allow_interpolation and isinstance(entry, dict) and entry.get("validated"):
        w2 = (h - h1) / (h2 - h1)
        w1 = 1.0 - w2
        return {**base, "available": True, "positive_allowed": True,
                "horizon_key": f"{k1}+{k2}", "adopted_horizon_h": h,
                "adopted_horizon_key": f"{k1}+{k2}",
                "horizons_used": [h1, h2],
                "weights": {k1: _round(w1, 6), k2: _round(w2, 6)},
                "method": "validated_linear_interpolation",
                "interpolation": "validated_linear_interpolation",
                "validation": entry, "reason": ""}
    reason = ("interpolation_disabled" if not allow_interpolation
              else ("interpolation_not_validated" if not (isinstance(entry, dict) and entry.get("validated"))
                    else "interpolation_not_validated"))
    return {**base, "available": True, "positive_allowed": True,
            "horizon_key": k1, "adopted_horizon_h": h1, "adopted_horizon_key": k1,
            "horizons_used": [h1], "weights": {k1: 1.0},
            "method": "shorter_horizon_fallback",
            "interpolation": "shorter_horizon_fallback",
            "validation": entry, "reason": reason}


def decision_horizon(horizon_h: Any, available_horizons: Sequence[float] = HORIZONS_H,
                     validation: dict[str, Any] | None = None) -> tuple[str, float] | None:
    """兼容旧接口：返回 (采用的预测窗口 key, 采用窗口小时)。"""
    plan = decision_horizon_plan(horizon_h, available_horizons, validation=validation)
    if not plan.get("available"):
        return None
    return str(plan["horizon_key"]), float(plan["adopted_horizon_h"])


def _interp(a: Any, b: Any, w1: float, w2: float) -> float | None:
    x, y = _finite(a), _finite(b)
    if x is None or y is None:
        return None
    return x * w1 + y * w2


def interpolated_prediction(preds: dict[str, Any], plan: dict[str, Any], *,
                            horizon_weight: float | None = None) -> dict[str, Any]:
    """按 decision_horizon_plan 取精确预测 / 验证插值 / 较短窗口回退，并附带决策元数据。"""
    target = _finite(plan.get("target_horizon_h")) or 0.0
    meta = {
        "target_horizon_h": target,
        "prediction_horizon_key": plan.get("horizon_key"),
        "prediction_horizon_h": plan.get("adopted_horizon_h"),
        "prediction_horizons_used": list(plan.get("horizons_used") or []),
        "prediction_weights": dict(plan.get("weights") or {}),
        "interpolation": plan.get("interpolation") or plan.get("method"),
        "prediction_plan": {k: plan.get(k) for k in (
            "method", "interpolation", "horizon_key", "adopted_horizon_h",
            "horizons_used", "weights", "positive_allowed", "reason")},
        "positive_allowed": bool(plan.get("positive_allowed", False)),
    }
    if horizon_weight is not None:
        meta["horizon_weight"] = _round(horizon_weight, 6)
    if not plan.get("available"):
        empty = _empty_prediction(
            horizon_h=target, status="out_of_range" if plan.get("method") == "out_of_range" else "unavailable",
            reason=str(plan.get("reason") or "horizon_plan_unavailable"),
            n_all=0, n_cond=0, now=plan.get("as_of"),
        )
        empty.update(meta)
        return empty
    method = plan.get("method")
    if method == "exact" or method == "shorter_horizon_fallback":
        key = str(plan.get("adopted_horizon_key") or plan.get("horizon_key"))
        p = preds.get(key) if isinstance(preds, dict) else None
        out = dict(p) if isinstance(p, dict) else _empty_prediction(
            horizon_h=float(plan.get("adopted_horizon_h") or target),
            status="insufficient", reason="prediction_missing", n_all=0, n_cond=0)
        out.update(meta)
        out["horizon_key"] = key
        if horizon_weight is not None:
            out["horizon_weight"] = _round(horizon_weight, 6)
        return out
    # validated linear interpolation between h1/h2
    used = list(plan.get("horizons_used") or [])
    if len(used) != 2 or not isinstance(preds, dict):
        empty = _empty_prediction(horizon_h=target, status="insufficient",
                                  reason="interpolation_component_missing", n_all=0, n_cond=0)
        empty.update(meta)
        return empty
    k1, k2 = _horizon_key(used[0]), _horizon_key(used[1])
    p1, p2 = preds.get(k1), preds.get(k2)
    if not (isinstance(p1, dict) and isinstance(p2, dict)
            and p1.get("available") and p2.get("available")):
        empty = _empty_prediction(
            horizon_h=target, status="insufficient", reason="interpolation_component_unavailable",
            n_all=min(int((p1 or {}).get("sample_count") or 0), int((p2 or {}).get("sample_count") or 0)),
            n_cond=min(int((p1 or {}).get("conditional_sample_count") or 0),
                       int((p2 or {}).get("conditional_sample_count") or 0)),
        )
        empty.update(meta)
        return empty
    w = plan.get("weights") or {}
    w1 = float(w.get(k1, 0.5))
    w2 = float(w.get(k2, 0.5))
    out = dict(p1)
    num_keys = (
        "expected_change_pct", "expected_spread_change", "expected_pnl_usd",
        "median_change_pct", "median_spread_change", "median_pnl_usd",
        "favorable_probability", "adverse_probability", "neutral_probability",
        "adverse_scenario_loss_usd", "adverse_scenario_loss_vs_entry_usd",
        "expected_exit_spread", "expected_pnl_vs_entry_usd", "median_pnl_vs_entry_usd",
        "interval_low_change_pct", "interval_high_change_pct", "interval_level",
        "current_basis_pct", "current_spread", "entry_spread",
        "reference_price_long", "qty_base",
    )
    for key in num_keys:
        v = _interp(p1.get(key), p2.get(key), w1, w2)
        if v is not None:
            out[key] = _round(v, 6) if key not in ("reference_price_long", "qty_base") else v
    out["sample_count"] = min(int(p1.get("sample_count") or 0), int(p2.get("sample_count") or 0))
    out["historical_samples"] = out["sample_count"]
    out["conditional_sample_count"] = min(int(p1.get("conditional_sample_count") or 0),
                                          int(p2.get("conditional_sample_count") or 0))
    cs = _interp(p1.get("model_credibility_score"), p2.get("model_credibility_score"), w1, w2)
    if cs is not None:
        out["model_credibility_score"] = _round(cs, 6)
        out["model_credibility"] = ("high" if cs >= 0.75 else "medium" if cs >= 0.50
                                    else "low" if cs >= 0.25 else "very_low")
    out["model_credibility_note"] = (
        f"时间插值 {k1}({w1:.2f})+{k2}({w2:.2f})；"
        f"原始可信度 {p1.get('model_credibility')}/{p2.get('model_credibility')}")
    out["horizon_h"] = target
    out["horizon_key"] = str(plan.get("horizon_key"))
    out["available"] = True
    out["status"] = "ok"
    out["reason"] = ""
    scenarios: dict[str, Any] = {}
    for name in ("conservative", "normal", "median", "stress"):
        s1 = ((p1.get("scenarios") or {}).get(name) or {})
        s2 = ((p2.get("scenarios") or {}).get(name) or {})
        sc = dict(s1)
        for key in ("change_pct", "spread_change", "pnl_usd", "expected_exit_spread",
                    "pnl_vs_entry_usd"):
            v = _interp(s1.get(key), s2.get(key), w1, w2)
            if v is not None:
                sc[key] = _round(v, 6)
        sc["note"] = f"时间插值({k1}×{w1:.2f}+{k2}×{w2:.2f})：" + str(s1.get("note") or "")
        scenarios[name] = sc
    out["scenarios"] = scenarios
    model = dict(p1.get("model") or {})
    model.update({
        "method": "validated_linear_interpolation",
        "interpolation": f"{k1}*{w1:.4f}+{k2}*{w2:.4f}",
        "lookahead_free": True,
        "components": [p1.get("model"), p2.get("model")],
    })
    out["model"] = model
    out.update(meta)
    out["horizon_h"] = target
    out["horizon_key"] = str(plan.get("horizon_key"))
    if horizon_weight is not None:
        out["horizon_weight"] = _round(horizon_weight, 6)
    return out


def prediction_validity_seconds(
    horizon_h: Any, *, bar_s: float = 3600.0, poll_interval_s: float = 60.0,
    decay_half_life_h: float | None = None, config: dict[str, Any] | None = None,
) -> tuple[float, dict[str, Any]]:
    """按预测周期、K线/轮询更新频率和历史衰减半衰期计算预测有效期（秒）。"""
    cfg = dict(config or {})
    min_s = max(30.0, float(cfg.get("min_valid_s", 300.0)))
    max_s = max(min_s, float(cfg.get("max_valid_s", 7200.0)))
    bar_mult = max(0.5, float(cfg.get("valid_bar_mult", 2.0)))
    poll_cycles = max(1.0, float(cfg.get("valid_poll_cycles", 5.0)))
    horizon_frac = max(0.05, min(1.0, float(cfg.get("valid_horizon_frac", 0.5))))
    decay_floor = max(0.05, min(1.0, float(cfg.get("decay_factor_floor", 0.25))))
    h = _finite(horizon_h)
    horizon_s = max(0.0, (h or 0.0) * 3600.0)
    poll_s = max(1.0, float(poll_interval_s or 60.0))
    bar = max(60.0, float(bar_s or 3600.0))
    if horizon_s <= 0:
        return min_s, {"formula": "invalid_horizon_fallback_min", "min_s": min_s}
    update_cap = max(bar * bar_mult, poll_s * poll_cycles)
    horizon_cap = horizon_s * horizon_frac
    base = min(horizon_cap, update_cap)
    decay_factor = 1.0
    if decay_half_life_h is not None:
        try:
            hl = float(decay_half_life_h)
            if math.isfinite(hl) and hl > 0:
                decay_factor = max(decay_floor, min(1.0, hl / max(h or 0.0, 1e-9)))
        except (TypeError, ValueError):
            pass
    ttl = base * decay_factor
    upper = min(max_s, horizon_s) if max_s > 0 else horizon_s
    ttl = max(min_s, min(upper, ttl))
    return round(ttl, 3), {
        "formula": "clamp(min(horizon*horizon_frac, max(bar*bar_mult, poll*poll_cycles)) * decay_factor, min_valid_s, min(max_valid_s, horizon))",
        "horizon_s": round(horizon_s, 3), "bar_s": round(bar, 3),
        "poll_interval_s": round(poll_s, 3), "update_cap_s": round(update_cap, 3),
        "horizon_cap_s": round(horizon_cap, 3), "base_s": round(base, 3),
        "decay_half_life_h": _round(decay_half_life_h, 6),
        "decay_factor": round(decay_factor, 6), "min_valid_s": min_s,
        "max_valid_s": max_s, "ttl_s": ttl,
    }


def apply_prediction_validity(
    decision: dict[str, Any], *, as_of: float, source_quote_ts: float | None,
    horizon_h: float, now: float | None = None, ttl_s: float | None = None,
    decay_half_life_h: float | None = None, bar_s: float = 3600.0,
    poll_interval_s: float = 60.0, config: dict[str, Any] | None = None,
    stale_reason: str = "",
) -> dict[str, Any]:
    """把 prediction_as_of / prediction_expires_at / prediction_age_s / source_quote_ts /
    prediction_stale_reason 写入决策字典（返回新字典，不修改入参）。"""
    out = dict(decision or {})
    as_of_v = _finite(as_of)
    quote_v = _finite(source_quote_ts)
    if as_of_v is None:
        as_of_v = quote_v
    if as_of_v is None:
        as_of_v = _finite(now) or 0.0
    if quote_v is None:
        quote_v = as_of_v
    detail: dict[str, Any] = {}
    if ttl_s is None:
        ttl_s, detail = prediction_validity_seconds(
            horizon_h, bar_s=bar_s, poll_interval_s=poll_interval_s,
            decay_half_life_h=decay_half_life_h, config=config)
    else:
        ttl_s = max(0.0, float(ttl_s))
        detail = {"ttl_s": ttl_s, "formula": "explicit"}
    expires = float(as_of_v) + float(ttl_s)
    ref_now = float(now) if _finite(now) is not None else float(as_of_v)
    out.update({
        "prediction_as_of": round(float(as_of_v), 3),
        "prediction_expires_at": round(expires, 3),
        "prediction_age_s": round(max(0.0, ref_now - float(as_of_v)), 3),
        "source_quote_ts": round(float(quote_v), 3),
        "prediction_stale_reason": str(stale_reason or ""),
        "prediction_ttl_s": round(float(ttl_s), 3),
        "prediction_validity_detail": detail,
    })
    return out


def validate_prediction_validity(
    decision: dict[str, Any] | None, *, now: float, fallback_as_of: float | None = None,
    horizon_h: float | None = None, bar_s: float = 3600.0, poll_interval_s: float = 60.0,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """校验持久化/内存预测是否仍有效；过期、刷新失败、缺失元数据均返回 valid=False。"""
    dec = decision if isinstance(decision, dict) else {}
    now_v = _finite(now)
    if now_v is None:
        now_v = 0.0
    as_of = _finite(dec.get("prediction_as_of"))
    expires = _finite(dec.get("prediction_expires_at"))
    quote_ts = _finite(dec.get("source_quote_ts"))
    fallback = _finite(fallback_as_of)
    h = _finite(horizon_h)
    if h is None:
        h = _finite(dec.get("target_horizon_h")) or _finite(dec.get("horizon_h"))
    ttl_detail: dict[str, Any] = {}
    if as_of is None and fallback is not None and fallback > 0:
        as_of = fallback
        if expires is None:
            ttl, ttl_detail = prediction_validity_seconds(
                h, bar_s=bar_s, poll_interval_s=poll_interval_s, config=config)
            expires = as_of + ttl
    if as_of is None:
        return {"valid": False, "prediction_as_of": None,
                "prediction_expires_at": round(expires, 3) if expires is not None else None,
                "prediction_age_s": None,
                "source_quote_ts": round(quote_ts, 3) if quote_ts is not None else None,
                "prediction_stale_reason": str(dec.get("prediction_stale_reason") or "missing_validity_metadata"),
                "prediction_ttl_s": None, "prediction_validity_detail": ttl_detail}
    age = max(0.0, now_v - as_of)
    if expires is None:
        ttl, ttl_detail = prediction_validity_seconds(
            h, bar_s=bar_s, poll_interval_s=poll_interval_s, config=config)
        expires = as_of + ttl
    stale = str(dec.get("prediction_stale_reason") or "")
    if not stale and now_v > expires + 1e-6:
        stale = f"prediction_expired(age {age:.1f}s > ttl {max(0.0, expires - as_of):.1f}s)"
    return {
        "valid": bool(not stale and now_v <= expires + 1e-6),
        "prediction_as_of": round(as_of, 3),
        "prediction_expires_at": round(expires, 3),
        "prediction_age_s": round(age, 3),
        "source_quote_ts": round(quote_ts, 3) if quote_ts is not None else None,
        "prediction_stale_reason": stale,
        "prediction_ttl_s": round(max(0.0, expires - as_of), 3),
        "prediction_validity_detail": ttl_detail,
    }


def conservative_basis_expected_pnl(
    prediction: dict[str, Any] | None,
    *,
    raw_pnl_usd: Any = None,
    qty_base: Any = None,
    reference_price_long: Any = None,
    std_pct: Any = None,
    horizon_h: Any = None,
    horizon_weight: Any = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """把历史基差预测转成「保守、可用于交易决策」的预期基差收益 USD。

    口径说明：
      - raw_pnl_usd 默认取 prediction["expected_pnl_usd"]，即「相对当前基差的前瞻变化」
        收益（qty * 预期变化）；调用方若要评估「新开仓相对可执行入场基差」的收益，
        应显式传入 prediction["expected_pnl_vs_entry_usd"]（其 entry_spread 必须是
        可执行/成交基差）。绝不可把「相对入场的历史浮盈」当成未来收益重复计入。
      - 正向收益：需样本数、模型可信度、有利概率全部达标，再乘以可信度折扣与周期权重；
        数据不足/低可信度/有利概率不足时正向加成记 0（不伪造收益）。
      - 负向收益：全额计入（不打折），确保不利预测真实降低预期收益与排名。
      - 尾部风险惩罚：对压力情景损失追加 TAIL_PENALTY_MULT 倍惩罚。
      - 波动率惩罚：按 30d 基差 1σ 对应的 USD 乘以 VOL_PENALTY_COEF 扣减。
    预测不可用/无有效 raw → available=False, adjusted_pnl_usd=None（调用方按 0 退化处理）。
    """
    cfg = dict(config or {})
    min_samples = int(cfg.get("min_samples", 24))
    min_cred_label = str(cfg.get("min_credibility", "medium") or "medium").lower()
    min_cred_score = float(cfg.get("min_credibility_score",
                                   CREDIBILITY_SCORES.get(min_cred_label, 0.50)))
    cred_floor = max(0.0, min(1.0, float(cfg.get("cred_floor", 0.35))))
    cred_power = max(0.0, float(cfg.get("cred_power", 1.0)))
    min_fav_prob = max(0.0, min(1.0, float(cfg.get("min_fav_prob", 0.55))))
    tail_mult = max(0.0, float(cfg.get("tail_penalty_mult", 0.5)))
    vol_coef = max(0.0, float(cfg.get("vol_penalty_coef", 0.10)))
    weights = parse_horizon_weights(cfg.get("horizon_weights"))

    base: dict[str, Any] = {
        "available": False, "applied": False, "reason": "", "fallback": True,
        "horizon_h": _finite(horizon_h), "horizon_key": (
            _horizon_key(horizon_h) if _pos(horizon_h) is not None else None),
        "raw_expected_pnl_usd": None, "adjusted_expected_pnl_usd": None,
        "positive_part_usd": 0.0, "negative_part_usd": 0.0,
        "credibility": None, "credibility_score": None, "credibility_weight": 0.0,
        "favorable_probability": None, "min_fav_prob": min_fav_prob,
        "horizon_weight": None, "positive_allowed": True,
        "tail_penalty_usd": 0.0, "vol_penalty_usd": 0.0,
        "sample_count": 0, "min_samples": min_samples,
        "formula": ("adjusted = positive_or_negative - tail_penalty - vol_penalty; "
                    "positive = raw * clip(cred_score^power, floor, 1) * horizon_weight "
                    "(only if samples>=min, cred>=min_cred, fav_prob>=min_fav_prob); "
                    "negative = raw (full)"),
    }
    pred = prediction if isinstance(prediction, dict) else {}
    if not pred.get("available"):
        base["reason"] = str(pred.get("reason") or pred.get("status") or "prediction_unavailable")
        return base
    raw = _finite(raw_pnl_usd if raw_pnl_usd is not None else pred.get("expected_pnl_usd"))
    if raw is None:
        base["reason"] = "missing_expected_pnl"
        return base
    samples = int(pred.get("sample_count") or 0)
    cred_label = str(pred.get("model_credibility") or "very_low").lower()
    cred_score = _finite(pred.get("model_credibility_score"))
    if cred_score is None:
        cred_score = CREDIBILITY_SCORES.get(cred_label, 0.0)
    fav_prob = _finite(pred.get("favorable_probability"))
    h = _finite(horizon_h)
    if h is None:
        h = _finite(pred.get("horizon_h"))
    explicit_hw = _finite(horizon_weight if horizon_weight is not None
                          else cfg.get("horizon_weight"))
    if explicit_hw is None:
        explicit_hw = _finite(pred.get("horizon_weight"))
    if explicit_hw is not None:
        h_weight = max(0.0, min(1.0, explicit_hw))
    else:
        h_weight = weights.get(float(h), HORIZON_WEIGHTS_DEFAULT.get(float(h), 0.5)) if h else 0.5
    positive_allowed = bool(pred.get("positive_allowed", True))
    base["positive_allowed"] = positive_allowed
    tail_loss = max(0.0, _finite(pred.get("adverse_scenario_loss_usd")) or 0.0)
    tail_penalty = tail_mult * tail_loss
    sigma_usd = 0.0
    sig = _finite(std_pct)
    q = _pos(qty_base)
    px = _pos(reference_price_long)
    if sig is not None and sig > 0 and q is not None and px is not None:
        sigma_usd = q * (sig / 100.0) * px
    vol_penalty = vol_coef * sigma_usd

    base.update({
        "available": True, "reason": "", "fallback": False,
        "raw_expected_pnl_usd": _round(raw, 6),
        "credibility": cred_label, "credibility_score": _round(cred_score, 6),
        "favorable_probability": _round(fav_prob, 6),
        "horizon_h": h, "horizon_key": _horizon_key(h) if h else None,
        "horizon_weight": _round(h_weight, 6),
        "sample_count": samples, "min_samples": min_samples,
        "positive_allowed": positive_allowed,
        "min_credibility": min_cred_label, "min_credibility_score": _round(min_cred_score, 6),
        "tail_penalty_usd": _round(tail_penalty, 6),
        "vol_penalty_usd": _round(vol_penalty, 6),
        "basis_sigma_usd": _round(sigma_usd, 6),
    })
    if raw < 0:
        negative = raw
        positive = 0.0
        base.update({
            "applied": True, "negative_part_usd": _round(negative, 6),
            "positive_part_usd": 0.0,
            "adjusted_expected_pnl_usd": _round(negative - tail_penalty - vol_penalty, 6),
            "gate_reason": "negative_full",
        })
        return base
    # 正向收益：逐项门槛检查，任一不满足则正向加成 = 0（仍扣尾部/波动惩罚）
    gates: list[str] = []
    if not positive_allowed:
        gates.append("positive_bonus_blocked_by_horizon_plan")
    if samples < max(1, min_samples):
        gates.append(f"samples {samples} < {max(1, min_samples)}")
    if cred_score + 1e-12 < min_cred_score:
        gates.append(f"credibility {cred_label}({cred_score:.2f}) < {min_cred_label}({min_cred_score:.2f})")
    if fav_prob is None or fav_prob + 1e-12 < min_fav_prob:
        gates.append(f"fav_prob {fav_prob if fav_prob is not None else '—'} < {min_fav_prob:g}")
    if gates:
        base.update({
            "applied": True, "positive_part_usd": 0.0, "negative_part_usd": 0.0,
            "credibility_weight": 0.0,
            "adjusted_expected_pnl_usd": _round(0.0 - tail_penalty - vol_penalty, 6),
            "gate_reason": "; ".join(gates), "positive_bonus_blocked": True,
        })
        return base
    weight = min(1.0, max(cred_floor, (max(0.0, cred_score) ** cred_power) * h_weight))
    positive = raw * weight
    base.update({
        "applied": True, "positive_part_usd": _round(positive, 6), "negative_part_usd": 0.0,
        "credibility_weight": _round(weight, 6),
        "adjusted_expected_pnl_usd": _round(positive - tail_penalty - vol_penalty, 6),
        "gate_reason": "positive_discounted",
    })
    return base


# ------------------------------------------------------------------ 持仓基差状态
def classify_basis_state(
    *,
    current_basis_pct: Any,
    entry_basis_pct: Any = None,
    stats: dict[str, Any] | None = None,
    extreme_sigma: float = 2.0,
    adverse_sigma: float = 0.75,
) -> dict[str, Any]:
    """持仓基差状态 FAVORABLE / NEUTRAL / ADVERSE / EXTREME_ADVERSE（仅记录/展示）。

    方向已在序列口径中体现（long 腿 - short 腿，正变化对持仓有利）。综合三个维度：
      - 相对入场变化（交易方向与持仓成本）：change_sigma = (current-entry)/std
      - 历史分布位置：level_z = (current-median_30d)/std、历史百分位
      - 波动程度：std（作为 sigma 的量纲）
    历史样本不足时不做伪造判断，返回 NEUTRAL 并标记 insufficient=True。
    """
    cur = _finite(current_basis_pct)
    st = stats if isinstance(stats, dict) else {}
    std = _finite(st.get("std_pct"))
    med30 = _finite(st.get("median_30d_pct"))
    pctile = _finite(st.get("historical_percentile"))
    entry = _finite(entry_basis_pct)
    base = {
        "state": "NEUTRAL", "available": False, "insufficient": True,
        "direction": _STATE_DIRECTION, "current_basis_pct": _round(cur),
        "entry_basis_pct": _round(entry), "std_pct": _round(std),
        "median_30d_pct": _round(med30), "historical_percentile": _round(pctile),
        "change_vs_entry_pct": None, "move_sigma": None, "level_zscore": None,
        "score": None, "state_affects_trading_decision": False,
        "note": "历史样本不足，仅记录当前基差方向，状态保守记为 NEUTRAL",
    }
    if cur is None or st.get("insufficient", True) or std is None or std <= 0:
        if cur is not None and entry is not None:
            base["change_vs_entry_pct"] = _round(cur - entry)
        return base
    change = (cur - entry) if entry is not None else 0.0
    move_sigma = change / std
    level_z = ((cur - med30) / std) if med30 is not None else None
    if level_z is None:
        score = move_sigma
    elif entry is None:
        score = level_z
    else:
        score = 0.6 * move_sigma + 0.4 * level_z
    extreme = (
        move_sigma <= -float(extreme_sigma)
        or (level_z is not None and level_z <= -float(extreme_sigma))
        or (pctile is not None and pctile <= 2.0 and level_z is not None and level_z <= -1.5)
    )
    if extreme:
        state = "EXTREME_ADVERSE"
    elif score <= -float(adverse_sigma) or (pctile is not None and pctile <= 20.0 and score < 0):
        state = "ADVERSE"
    elif score >= float(adverse_sigma):
        state = "FAVORABLE"
    else:
        state = "NEUTRAL"
    note = (f"按多腿-空腿方向：相对入场 {move_sigma:+.2f}σ，历史位置 {level_z if level_z is not None else float('nan'):+.2f}σ"
            if level_z is not None else f"按多腿-空腿方向：相对入场 {move_sigma:+.2f}σ")
    base.update({
        "state": state, "available": True, "insufficient": False,
        "change_vs_entry_pct": _round(change),
        "move_sigma": _round(move_sigma, 6),
        "level_zscore": _round(level_z, 6),
        "score": _round(score, 6),
        "note": note,
    })
    return base


def position_basis_snapshot(
    *,
    points: Iterable[dict[str, Any]],
    current: dict[str, Any],
    entry_basis_pct: Any = None,
    qty_base: Any = None,
    reference_price_long: Any = None,
    entry_spread: Any = None,
    now: float,
    bar_s: float = 3600.0,
    lookback_days: float = 30.0,
    horizons: Sequence[float] = HORIZONS_H,
    stats_min_samples: tuple[int, int, int] = (12, 48, 120),
    prediction_min_samples: int = 24,
    prediction_min_cond_samples: int = 8,
    velocity_window_h: float = 1.0,
) -> dict[str, Any]:
    """一次生成：历史统计 + 各期限预测 + 持仓状态。仅分析/展示，不参与任何决策。"""
    pts = list(points or [])
    cur_pct = _finite(current.get("basis_pct")) if isinstance(current, dict) else None
    cur_spread = _finite(current.get("spread")) if isinstance(current, dict) else None
    stats = compute_basis_stats(
        pts, now=now, current=current if isinstance(current, dict) else None,
        bar_s=bar_s, lookback_days=lookback_days,
        min_samples_24h=stats_min_samples[0],
        min_samples_7d=stats_min_samples[1],
        min_samples_30d=stats_min_samples[2],
        velocity_window_h=velocity_window_h,
    )
    preds = predict_basis_all_horizons(
        pts, current_basis_pct=cur_pct, now=now,
        qty_base=qty_base, reference_price_long=reference_price_long,
        current_spread=cur_spread, entry_spread=entry_spread,
        horizons=horizons, bar_s=bar_s, lookback_days=lookback_days,
        min_samples=prediction_min_samples,
        min_cond_samples=prediction_min_cond_samples,
    )
    state = classify_basis_state(
        current_basis_pct=cur_pct, entry_basis_pct=entry_basis_pct, stats=stats,
    )
    try:
        horizon_validation = horizon_scaling_validation(
            pts, now=now, horizons=horizons, bar_s=bar_s, lookback_days=lookback_days,
        )
    except Exception:  # noqa: BLE001
        horizon_validation = {"pairs": {}, "error": "validation_failed"}
    try:
        decay_half_life_h = estimate_decay_half_life_h(
            pts, now=now, bar_s=bar_s, lookback_days=lookback_days,
        )
    except Exception:  # noqa: BLE001
        decay_half_life_h = None
    return {
        "as_of": round(float(now), 3),
        "current": current,
        "stats": stats,
        "predictions": preds,
        "state": state,
        "basis_state": state["state"],
        "insufficient": bool(stats.get("insufficient")),
        "horizon_validation": horizon_validation,
        "signal_decay_half_life_h": decay_half_life_h,
        "note": "仅记录/展示/审计，不直接触发平仓；保守预测收益参与候选排序/持仓/轮换",
    }
