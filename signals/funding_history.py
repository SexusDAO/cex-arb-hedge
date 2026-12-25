"""72 小时资金费率历史与异常尖峰检测（第一阶段只记录/告警，不改变候选排序与开仓规则）。

数据：五所公开的 funding rate history 接口（无需 API Key），按腿缓存。
统计（全部基于过去 lookback_h 小时已结算费率，原始结算周期 %）：
  - 中位数 median、MAD（median absolute deviation）与当前费率偏离程度；
  - 稳健 z = (当前 - median) / max(1.4826 × MAD, 地板值)，避免低波动币被微小噪声触发；
  - 最近 N 次结算的变化方向（上行/下行/持平）与方向翻转 / 符号翻转；
  - 极端费率需同时满足「绝对偏离 ≥ 下限」与「稳健 z ≥ 阈值」，不把固定 5 倍阈值作为唯一标准；
  - 最近一跳幅度异常或方向反转且偏离明显 → 记录 watch 风险标记。
"""
from __future__ import annotations

import math
import statistics
import threading
import time
from typing import Any

import requests

from config import settings
from executor.clients.base import normalize_exchange_ts

_UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
}

LEVEL_RANK = {"insufficient": 0, "normal": 1, "watch": 2, "spike": 3}


def analyze_funding_history(
    history: list[tuple[float, float]],
    current_rate_pct: float,
    *,
    lookback_h: float = 72.0,
    min_samples: int = 6,
    z_threshold: float = 4.0,
    dev_floor_pct: float = 0.05,
    mad_floor_pct: float = 0.005,
    recent_n: int = 3,
    now: float | None = None,
) -> dict:
    """分析历史结算费率序列（时间升序 [(ts, rate_pct)]）并给出风险标记。"""
    now_ts = time.time() if now is None else float(now)
    cutoff = now_ts - float(lookback_h) * 3600.0
    rows = sorted((float(t), float(r)) for t, r in (history or [])
                  if float(t) >= cutoff - 1.0 and math.isfinite(float(r)))
    vals = [r for _, r in rows]
    out: dict[str, Any] = {
        "ok": False, "level": "insufficient", "flags": ["历史样本不足"],
        "samples": len(vals), "median_pct": None, "mad_pct": None,
        "current_pct": round(float(current_rate_pct), 6),
        "deviation_pct": None, "robust_z": None,
        "recent_rates": vals[-max(1, int(recent_n)):],
        "recent_changes": [], "recent_direction": "unknown",
        "direction_flips": 0, "sign_flips": 0,
        "note": f"{lookback_h:g}h 历史结算样本不足（{len(vals)} < {min_samples}），不作尖峰判断",
        "window_h": float(lookback_h), "newest_ts": (rows[-1][0] if rows else None),
        "oldest_ts": (rows[0][0] if rows else None),
    }
    if len(vals) < max(2, int(min_samples)):
        return out
    current = float(current_rate_pct)
    median = statistics.median(vals)
    mad = statistics.median(abs(v - median) for v in vals)
    scale = max(1.4826 * mad, float(mad_floor_pct), 1e-9)
    deviation = current - median
    z = deviation / scale
    recent = vals[-max(2, int(recent_n)):]
    changes = [recent[i] - recent[i - 1] for i in range(1, len(recent))]
    flips = 0
    for i in range(1, len(changes)):
        if changes[i] * changes[i - 1] < -1e-12:
            flips += 1
    sign_flips = 0
    for i in range(1, len(recent)):
        if recent[i] * recent[i - 1] < -1e-12:
            sign_flips += 1
    if changes:
        last = changes[-1]
        if abs(last) <= 1e-9:
            direction = "flat"
        else:
            direction = "up" if last > 0 else "down"
    else:
        direction = "flat"

    extreme_dev = abs(deviation) >= float(dev_floor_pct) - 1e-12
    extreme_z = abs(z) >= float(z_threshold) - 1e-9
    last_jump = changes[-1] if changes else 0.0
    rapid_jump = (abs(last_jump) >= max(float(dev_floor_pct), 3.0 * scale) - 1e-12
                  and abs(last_jump) > 1e-9)
    direction_reversal = flips >= 1 or sign_flips >= 1
    flags: list[str] = []
    if extreme_dev and extreme_z:
        flags.append(f"极端费率偏离（{deviation:+.4f}% / z={z:+.1f}）")
    if rapid_jump:
        flags.append(f"最近一跳突变（{last_jump:+.4f}%）")
    if direction_reversal:
        flags.append(f"近期方向反转（方向翻转 {flips} 次 / 符号翻转 {sign_flips} 次）")
    if extreme_dev and extreme_z:
        level = "spike"
    elif rapid_jump or (direction_reversal and abs(deviation) >= float(dev_floor_pct) * 0.5):
        level = "watch"
    else:
        level = "normal"
        flags = ["未见异常"]
    rel = "↑" if direction == "up" else ("↓" if direction == "down" else "→")
    note = (f"{lookback_h:g}h 样本 {len(vals)}：中位 {median:+.4f}%，MAD {mad:.4f}%，"
            f"当前 {current:+.4f}%，偏离 {deviation:+.4f}%，稳健z {z:+.1f}，"
            f"近期方向 {rel}{direction}（翻转 {flips} 次）")
    out.update({
        "ok": True, "level": level, "flags": flags,
        "median_pct": round(median, 6), "mad_pct": round(mad, 6),
        "deviation_pct": round(deviation, 6), "robust_z": round(z, 4),
        "recent_rates": [round(x, 6) for x in recent],
        "recent_changes": [round(x, 6) for x in changes],
        "recent_direction": direction, "direction_flips": flips, "sign_flips": sign_flips,
        "note": note,
    })
    return out


class FundingHistoryProvider:
    """五所公开资金费率历史拉取 + 缓存；只读，不下单。"""

    def __init__(self, *, proxies: dict | None = None, timeout: float | None = None,
                 session: requests.Session | None = None) -> None:
        self.proxies = proxies if proxies is not None else settings.PROXIES
        self.timeout = float(timeout if timeout is not None else settings.HTTP_TIMEOUT)
        self.session = session or requests.Session()
        self.session.headers.update(_UA)
        self._cache: dict[tuple[str, str], tuple[float, list[tuple[float, float]]]] = {}
        self._lock = threading.Lock()

    def _get(self, url: str, params: dict, label: str) -> Any:
        last: Exception | None = None
        for attempt in range(2):
            try:
                resp = self.session.get(url, params=params, proxies=self.proxies,
                                        timeout=self.timeout)
                if resp.status_code != 200:
                    raise RuntimeError(f"{label} HTTP {resp.status_code}: {resp.text[:100]}")
                return resp.json()
            except Exception as exc:  # noqa: BLE001
                last = exc
                if attempt == 0:
                    time.sleep(0.25)
        raise RuntimeError(f"{label} 请求失败: {last}")

    @staticmethod
    def _rows(rows: Any, *, rate_keys: tuple[str, ...], ts_keys: tuple[str, ...]) -> list[tuple[float, float]]:
        out: list[tuple[float, float]] = []
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            rate_v = next((row.get(k) for k in rate_keys if row.get(k) not in (None, "")), None)
            ts_v = next((row.get(k) for k in ts_keys if row.get(k) not in (None, "")), None)
            try:
                rate = float(rate_v)
            except (TypeError, ValueError):
                continue
            ts = normalize_exchange_ts(ts_v)
            if ts > 0 and math.isfinite(rate):
                out.append((ts, rate * 100.0))   # 小数 -> 每期 %
        out.sort(key=lambda x: x[0])
        return out

    def _fetch_binance(self, symbol: str, limit: int) -> list[tuple[float, float]]:
        data = self._get("https://fapi.binance.com/fapi/v1/fundingRate",
                         {"symbol": symbol, "limit": min(1000, limit)}, "binance")
        return self._rows(data, rate_keys=("fundingRate",), ts_keys=("fundingTime",))

    def _fetch_bybit(self, symbol: str, limit: int) -> list[tuple[float, float]]:
        data = self._get("https://api.bybit.com/v5/market/funding/history",
                         {"category": "linear", "symbol": symbol, "limit": min(200, limit)}, "bybit")
        if isinstance(data, dict) and data.get("retCode") not in (0, None):
            raise RuntimeError(f"bybit retCode={data.get('retCode')}: {data.get('retMsg')}")
        rows = ((data.get("result") or {}) if isinstance(data, dict) else {}).get("list") or []
        return self._rows(rows, rate_keys=("fundingRate",),
                          ts_keys=("fundingRateTimestamp", "fundingTimestamp", "fundingTime", "timestamp"))

    def _fetch_gate(self, symbol: str, limit: int) -> list[tuple[float, float]]:
        data = self._get("https://api.gateio.ws/api/v4/futures/usdt/funding_rate",
                         {"contract": symbol, "limit": min(1000, limit)}, "gate")
        return self._rows(data, rate_keys=("r", "funding_rate"), ts_keys=("t", "timestamp"))

    def _fetch_bitget(self, symbol: str, limit: int) -> list[tuple[float, float]]:
        data = self._get("https://api.bitget.com/api/v2/mix/market/history-fund-rate",
                         {"symbol": symbol, "productType": "USDT-FUTURES",
                          "pageSize": min(200, limit)}, "bitget")
        if isinstance(data, dict) and str(data.get("code", "00000")) not in ("00000", "0"):
            raise RuntimeError(f"bitget code={data.get('code')}: {data.get('msg')}")
        rows = (data.get("data") or []) if isinstance(data, dict) else []
        return self._rows(rows, rate_keys=("fundingRate", "funding_rate"),
                          ts_keys=("fundingTime", "fundingTimestamp", "ts"))

    def _fetch_okx(self, symbol: str, limit: int) -> list[tuple[float, float]]:
        data = self._get("https://www.okx.com/api/v5/public/funding-rate-history",
                         {"instId": symbol, "limit": min(100, limit)}, "okx")
        if isinstance(data, dict) and str(data.get("code", "0")) != "0":
            raise RuntimeError(f"okx code={data.get('code')}: {data.get('msg')}")
        rows = (data.get("data") or []) if isinstance(data, dict) else []
        return self._rows(rows, rate_keys=("fundingRate",),
                          ts_keys=("fundingTime", "fundingTimestamp"))

    _FETCHERS = {
        "binance": _fetch_binance,
        "bybit": _fetch_bybit,
        "gate": _fetch_gate,
        "bitget": _fetch_bitget,
        "okx": _fetch_okx,
    }

    def history(self, exchange: str, symbol: str, now: float | None = None,
                hours: float | None = None) -> list[tuple[float, float]]:
        ex = str(exchange or "").lower()
        fetcher = self._FETCHERS.get(ex)
        if fetcher is None:
            raise RuntimeError(f"不支持资金费历史的交易所 {exchange}")
        if not symbol:
            raise RuntimeError(f"{ex} 缺少合约代码")
        now_ts = time.time() if now is None else float(now)
        lookback_h = float(getattr(settings, "FUNDING_SPIKE_LOOKBACK_H", 72.0)
                           if hours is None else hours)
        key = (ex, str(symbol))
        ttl = max(0.0, float(getattr(settings, "FUNDING_SPIKE_CACHE_S", 1800.0)))
        with self._lock:
            cached = self._cache.get(key)
            if cached is not None and now_ts - cached[0] <= ttl:
                rows = cached[1]
            else:
                rows = None
        if rows is None:
            limit = max(20, int(lookback_h / 1.0) + 10)  # 1h 周期也够用；8h 币种数据更多也无妨
            rows = fetcher(self, symbol, limit)
            with self._lock:
                self._cache[key] = (now_ts, rows)
        cutoff = now_ts - lookback_h * 3600.0
        return [(t, r) for t, r in rows if t >= cutoff - 1.0]

    def analyze_leg(self, exchange: str, symbol: str, current_rate_8h_pct: float,
                    interval_h: float, now: float | None = None) -> dict:
        now_ts = time.time() if now is None else float(now)
        iv = float(interval_h or 8.0)
        current_pct = float(current_rate_8h_pct or 0.0) * iv / 8.0
        try:
            hist = self.history(exchange, symbol, now=now_ts)
        except Exception as exc:  # noqa: BLE001
            return {
                "ok": False, "level": "insufficient", "flags": ["历史拉取失败"],
                "samples": 0, "note": f"资金费历史获取失败：{str(exc)[:160]}",
                "current_pct": round(current_pct, 6), "exchange": exchange, "symbol": symbol,
            }
        res = analyze_funding_history(
            hist, current_pct,
            lookback_h=float(getattr(settings, "FUNDING_SPIKE_LOOKBACK_H", 72.0)),
            min_samples=int(getattr(settings, "FUNDING_SPIKE_MIN_SAMPLES", 6)),
            z_threshold=float(getattr(settings, "FUNDING_SPIKE_Z", 4.0)),
            dev_floor_pct=float(getattr(settings, "FUNDING_SPIKE_DEV_PCT", 0.05)),
            mad_floor_pct=float(getattr(settings, "FUNDING_SPIKE_MAD_FLOOR_PCT", 0.005)),
            recent_n=int(getattr(settings, "FUNDING_SPIKE_RECENT_N", 3)),
            now=now_ts,
        )
        res.update({"exchange": exchange, "symbol": symbol})
        return res

    def analyze_opportunity(self, opp, now: float | None = None) -> dict:
        """聚合两腿结果：level 取最严重级别，flags 合并。"""
        now_ts = time.time() if now is None else float(now)
        legs: dict[str, dict] = {}
        for side, leg in (("long", opp.long), ("short", opp.short)):
            legs[side] = self.analyze_leg(
                leg.exchange, leg.symbol, leg.rate_8h_pct,
                float(leg.funding_interval_h or 8.0), now_ts)
        worst_side = max(legs, key=lambda k: LEVEL_RANK.get(legs[k].get("level", "insufficient"), 0))
        worst = legs[worst_side]
        level = worst.get("level", "insufficient")
        flags: list[str] = []
        for side, r in legs.items():
            if r.get("level") in ("watch", "spike"):
                for f in r.get("flags") or []:
                    tag = f"{'多' if side == 'long' else '空'}腿({r.get('exchange')}): {f}"
                    if tag not in flags:
                        flags.append(tag)
        note = "；".join(
            f"{'多' if s == 'long' else '空'}腿 {r.get('exchange')} {r.get('note')}"
            for s, r in legs.items())
        return {
            "level": level, "flags": flags,
            "robust_z": max((abs(float(r.get("robust_z") or 0.0))
                             for r in legs.values()), default=0.0),
            "note": note, "legs": legs, "worst_side": worst_side,
        }
