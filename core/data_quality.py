"""开仓前数据质量独立硬门槛（不做综合评分；任一关键项失败即拒绝开仓）。

检查项彼此独立、全有或全无：
  1. 盘口更新时间（接收时间 / 交易所时间戳年龄）→ MAX_BOOK_AGE_MS
  2. 两所行情时间偏差 → MAX_CROSS_EXCHANGE_SKEW_MS
  3. 行情连接状态（WebSocket/实时流；REST 模式以盘口时间戳兜底）→ MAX_BOOK_AGE_MS
  4. 买一卖一完整性（有限正数、买一 ≤ 卖一、不缺失）
  5. 盘口深度 / VWAP 冲击（在引擎 _preflight 中独立检查）
  6. 资金费率更新时间 → MAX_FUNDING_AGE_S
  7. 合约规格与乘数一致性 → MAX_CONTRACT_MULT_DIFF_PCT
  8. 合约类型硬门槛：仅允许加密永续，拒绝股票/商品/外汇/TradFi 等非加密合约
"""
from __future__ import annotations

import math
import time

from config import settings
from executor.clients.base import normalize_exchange_ts


def check_quote_freshness(legs: list[tuple[str, str]], metas: dict[str, dict],
                          now_wall: float | None = None) -> str:
    """盘口数据年龄与两腿交易所时间戳偏差检查；返回空串=通过。"""
    max_age = float(getattr(settings, "MAX_BOOK_AGE_MS", 0.0) or 0.0)
    max_skew = float(getattr(settings, "MAX_CROSS_EXCHANGE_SKEW_MS", 0.0) or 0.0)
    if max_age <= 0 and max_skew <= 0:
        return ""
    now = time.time() if now_wall is None else float(now_wall)
    stamps: dict[str, float] = {}
    for ex, sym in legs:
        meta = metas.get(ex)
        if not meta:
            continue
        recv = float(meta.get("received_ts") or 0.0)
        exch = normalize_exchange_ts(meta.get("exchange_ts"))
        if max_age > 0:
            if recv > 0:
                age_ms = max(0.0, (now - recv) * 1000.0)
                if age_ms > max_age + 1e-6:
                    return (f"{ex} {sym} 盘口数据过期 {age_ms:.0f}ms > 上限 {max_age:g}ms"
                            f"（拒绝开仓）")
            if exch > 0:
                age_ms = max(0.0, (now - exch) * 1000.0)
                if age_ms > max_age + max_skew + 1e-6:
                    return (f"{ex} {sym} 交易所盘口时间戳过期 {age_ms:.0f}ms > 上限 "
                            f"{max_age + max_skew:g}ms（拒绝开仓）")
        if exch > 0:
            stamps[ex] = exch
    if max_skew > 0 and len(stamps) >= 2:
        vals = list(stamps.values())
        skew_ms = (max(vals) - min(vals)) * 1000.0
        if skew_ms > max_skew + 1e-6:
            desc = "，".join(f"{ex} {exch:.3f}" for ex, exch in stamps.items())
            return (f"两腿盘口时间偏差 {skew_ms:.0f}ms > 上限 {max_skew:g}ms"
                    f"（{desc}，数据不同步，拒绝开仓）")
    return ""


def check_quote_meta_present(legs: list[tuple[str, str]], metas: dict[str, dict]) -> str:
    """新鲜度门槛开启时，每条腿都必须提供可核验的时间戳元数据（缺失即 fail-closed）。"""
    max_age = float(getattr(settings, "MAX_BOOK_AGE_MS", 0.0) or 0.0)
    max_skew = float(getattr(settings, "MAX_CROSS_EXCHANGE_SKEW_MS", 0.0) or 0.0)
    if max_age <= 0 and max_skew <= 0:
        return ""
    for ex, sym in legs:
        meta = metas.get(ex)
        if not isinstance(meta, dict):
            return f"{ex} {sym} 盘口缺少时间戳元数据（无法确认行情新鲜度，拒绝开仓）"
        recv = float(meta.get("received_ts") or 0.0)
        exch = normalize_exchange_ts(meta.get("exchange_ts"))
        if recv <= 0 and exch <= 0:
            return f"{ex} {sym} 盘口时间戳为空（无法确认行情新鲜度，拒绝开仓）"
    return ""


def validate_top_of_book(exchange: str, symbol: str, bid: float, ask: float) -> str:
    """买一卖一完整性硬门槛：有限正数、买一 ≤ 卖一。"""
    try:
        b, a = float(bid), float(ask)
    except (TypeError, ValueError):
        return f"{exchange} {symbol} 买一卖一非数值（盘口不完整，拒绝开仓）"
    if not (math.isfinite(b) and math.isfinite(a)) or b <= 0 or a <= 0:
        return f"{exchange} {symbol} 买一卖一不完整（bid={bid} ask={ask}，拒绝开仓）"
    if b > a + 1e-12:
        return f"{exchange} {symbol} 买一卖一倒挂（bid {b:g} > ask {a:g}，盘口异常，拒绝开仓）"
    return ""


def check_feed_status(legs: list[tuple[str, str]], clients: dict, now_wall: float | None = None) -> str:
    """行情连接状态（WebSocket / 实时流）硬门槛；REST 模式由盘口时间戳门槛覆盖。"""
    now = time.time() if now_wall is None else float(now_wall)
    max_age_ms = float(getattr(settings, "MAX_BOOK_AGE_MS", 2000.0) or 2000.0)
    for ex, sym in legs:
        client = clients.get(ex)
        fn = getattr(client, "feed_status", None)
        if not callable(fn):
            continue
        try:
            st = fn(sym)
        except Exception as exc:  # noqa: BLE001
            return f"{ex} {sym} 行情连接状态查询异常：{str(exc)[:100]}（拒绝开仓）"
        if not isinstance(st, dict):
            continue
        mode = str(st.get("mode") or "").lower()
        connected = st.get("connected")
        last_ts = normalize_exchange_ts(st.get("last_ts") or st.get("last_msg_ts")
                                        or st.get("ts") or 0.0)
        # 仅对实时流 / WebSocket 或显式报告 connected 的连接做硬校验；REST 模式靠时间戳兜底
        if mode in ("ws", "websocket", "stream") or isinstance(connected, bool):
            if mode in ("ws", "websocket", "stream") and connected is False:
                return f"{ex} {sym} WebSocket 连接断开（拒绝开仓）"
            if connected is False:
                return f"{ex} {sym} 行情连接断开（拒绝开仓）"
            if last_ts > 0:
                age_ms = max(0.0, (now - last_ts) * 1000.0)
                if age_ms > max_age_ms + 1e-6:
                    return (f"{ex} {sym} 实时行情流过期 {age_ms:.0f}ms > 上限 {max_age_ms:g}ms"
                            f"（连接状态异常，拒绝开仓）")
            elif mode in ("ws", "websocket", "stream"):
                return f"{ex} {sym} WebSocket 无最新消息时间（拒绝开仓）"
    return ""


def check_funding_freshness(cand, now_wall: float | None = None) -> str:
    """资金费率（信号）更新时间硬门槛：信号过旧即拒绝开仓。"""
    max_age_s = float(getattr(settings, "MAX_FUNDING_AGE_S", 180.0) or 0.0)
    if max_age_s <= 0:
        return ""
    now = time.time() if now_wall is None else float(now_wall)
    stamps: list[tuple[str, float]] = []
    if getattr(cand, "ts", 0.0):
        stamps.append(("信号", float(cand.ts)))
    for label, leg in (("多腿", cand.long), ("空腿", cand.short)):
        rate_ts = getattr(leg, "rate_ts", None)
        if rate_ts:
            stamps.append((label, float(rate_ts)))
    if not stamps:
        return f"{cand.coin} 资金费率缺少更新时间（无法确认新鲜度，拒绝开仓）"
    for label, ts in stamps:
        age = now - ts
        if age > max_age_s + 1e-6:
            return (f"{cand.coin} {label}资金费率数据过期 {age:.0f}s > 上限 {max_age_s:g}s"
                    f"（拒绝开仓）")
    return ""


def check_contract_specs(cand, clients: dict) -> str:
    """合约规格与乘数一致性硬门槛：乘数必须为正有限值；实盘客户端需与交易所规格一致。"""
    tol_pct = float(getattr(settings, "MAX_CONTRACT_MULT_DIFF_PCT", 1.0) or 1.0)
    for label, leg in (("多腿", cand.long), ("空腿", cand.short)):
        ex = leg.exchange.lower()
        sym = leg.symbol
        try:
            mult = float(leg.mult if leg.mult is not None else 1.0)
        except (TypeError, ValueError):
            return f"{ex} {sym} {label}合约乘数无效（{leg.mult}，拒绝开仓）"
        if not math.isfinite(mult) or mult <= 0:
            return f"{ex} {sym} {label}合约乘数必须为正数（{leg.mult}，拒绝开仓）"
        client = clients.get(ex)
        if client is None:
            return f"没有 {ex} 的客户端（无法校验合约规格，拒绝开仓）"
        if not getattr(client, "live", False):
            continue
        try:
            rules = client.instrument(sym)
            live_mult = float(client.contract_mult(sym) or 0.0)
        except Exception as exc:  # noqa: BLE001
            return f"{ex} {sym} 合约规格查询失败：{str(exc)[:120]}（拒绝开仓）"
        if rules is None or live_mult <= 0:
            return f"{ex} {sym} 合约规格/乘数不可用（拒绝开仓）"
        diff_pct = abs(live_mult - mult) / mult * 100.0
        if diff_pct > tol_pct + 1e-9:
            return (f"{ex} {sym} 合约乘数不一致：信号 {mult:g} vs 交易所 {live_mult:g}"
                    f"（偏差 {diff_pct:.3f}% > 上限 {tol_pct:g}%，拒绝开仓）")
    return ""


_NON_CRYPTO_TYPES = {"STOCK", "COMMODITY", "FOREX", "ETF", "EQUITY", "INDEX", "BOND"}


def check_contract_type(cand, clients: dict) -> str:
    """合约类型硬门槛：仅允许加密永续，拒绝 TradFi/股票/商品/外汇等合约。"""
    for label, leg in (("多腿", cand.long), ("空腿", cand.short)):
        ex = leg.exchange.lower()
        sym = leg.symbol
        client = clients.get(ex)
        if client is None or not getattr(client, "live", False):
            continue
        try:
            rules = client.instrument(sym)
        except Exception as exc:  # noqa: BLE001
            return f"{ex} {sym} {label}合约类型查询失败：{str(exc)[:120]}（拒绝开仓）"
        ct = str(getattr(rules, "contract_type", "") or "").strip()
        st = str(getattr(rules, "symbol_type", "") or "").strip()
        ut = str(getattr(rules, "underlying_type", "") or "").strip()
        mr = str(getattr(rules, "market_region", "") or "").strip()
        subs = tuple(str(x) for x in (getattr(rules, "underlying_subtypes", ()) or ()))
        ct_u = ct.upper()
        st_l = st.lower()
        ut_u = ut.upper()
        bad = False
        if "TRADFI" in ct_u or "TRADIFI" in ct_u or ct_u in _NON_CRYPTO_TYPES:
            bad = True
        if ut_u and ut_u != "COIN":
            bad = True
        if any(("TRADFI" in x.upper() or "TRADIFI" in x.upper() or "TRADITIONAL" in x.upper()
                or x.upper() in _NON_CRYPTO_TYPES) for x in subs):
            bad = True
        if st_l and st_l not in ("crypto", "coin", "cryptocurrency", "perpetual"):
            bad = True
        if mr:
            bad = True
        if bad:
            return (f"{ex} {sym} {label}非加密合约（contractType={ct or '-'}, underlyingType={ut or '-'}, "
                    f"underlyingSubType={list(subs) or '-'}, symbolType={st or '-'}, marketRegion={mr or '-'}；"
                    f"仅支持加密永续，拒绝开仓）")
    return ""
