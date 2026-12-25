"""价差候选的 5m 历史 K 线拉取与收敛速度估计（公开接口，无需 API Key）。

引擎按当期接口价差降序对前 PRICE_CONV_TOP_N 个可交易候选调用：拉两腿最近窗口（默认 4h）的 5m 收盘价，
按合约乘数归一成「每币价格」，重建两腿价差序列，再估计同档价位下的：
  - 平均每小时收敛速度 v（%/h，正=价差在缩小）
  - 价差缩小频率（%）
  - 预计收敛时间 T = 当前价差 / v
任何一步失败（接口异常、对齐 K 线不足、样本不足、无收敛/频率过低、历史与信号偏差过大）
都返回 ok=False，由策略 fail-closed 放弃该价差候选。
"""
from __future__ import annotations

import math
import statistics
import threading
import time
from dataclasses import dataclass
from typing import Any

import requests

from config import settings
from executor.clients.base import HttpGetRetryable, request_get_with_retry, retry_after_seconds
from signals.models import Opportunity

BAR_MS = 300_000
_UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
}


@dataclass
class ConvergenceEstimate:
    ok: bool
    speed_pct_h: float | None = None
    hours: float | None = None
    samples: int = 0
    narrow_freq_pct: float | None = None
    coverage_bars: int = 0
    note: str = ""
    # 4h 窗口内部统计（仅展示/可靠性评估，不改变原有 ok / 主模型判定）
    median_speed_pct_h: float | None = None
    speed_std_pct_h: float | None = None
    max_adverse_expansion_pct: float | None = None
    t_low_h: float | None = None
    t_high_h: float | None = None
    reliability: str = ""
    reliability_note: str = ""


def _fail(note: str, *, samples: int = 0, freq: float | None = None,
          speed: float | None = None, bars: int = 0, **extra: Any) -> ConvergenceEstimate:
    allowed = {f for f in ConvergenceEstimate.__dataclass_fields__ if f not in ("ok", "note")}
    kw = {k: v for k, v in extra.items() if k in allowed}
    return ConvergenceEstimate(ok=False, speed_pct_h=speed, hours=None, samples=samples,
                               narrow_freq_pct=freq, coverage_bars=bars, note=note, **kw)


def _window_stats(samples: list[float], step_min: float, gap: float, *,
                  min_samples: int, min_freq_pct: float) -> dict[str, Any]:
    """4h 窗口内部统计：速度中位数、样本波动、单步最大不利扩张、收敛时间区间与可靠性。"""
    n = len(samples)
    factor = 60.0 / max(step_min, 1e-9)
    speeds = [x * factor for x in samples]
    mean_speed = statistics.fmean(speeds)
    median_speed = statistics.median(speeds)
    std_speed = statistics.pstdev(speeds) if n > 1 else 0.0
    freq = 100.0 * sum(1 for x in samples if x > 0) / max(n, 1)
    max_adverse = max(0.0, -min(samples)) if samples else 0.0   # 单步最大不利扩张（价差扩大幅度，%）
    cv = (std_speed / abs(mean_speed)) if abs(mean_speed) > 1e-12 else float("inf")
    adverse_ratio = (max_adverse / gap) if gap > 0 else float("inf")
    score = 0
    score += 2 if n >= max(int(min_samples) * 2, 12) else (1 if n >= int(min_samples) else 0)
    score += 2 if freq >= 75.0 else (1 if freq >= float(min_freq_pct) else 0)
    score += 2 if cv <= 0.5 else (1 if cv <= 1.0 else 0)
    score += 2 if adverse_ratio <= 0.15 else (1 if adverse_ratio <= 0.35 else 0)
    grade = "高" if score >= 7 else ("中" if score >= 4 else "低")
    if mean_speed > 0:
        hours = gap / mean_speed
        t_low = gap / (mean_speed + std_speed) if mean_speed + std_speed > 1e-12 else None
        if std_speed <= 1e-12:
            t_high = hours
        elif mean_speed - std_speed > 1e-12:
            t_high = gap / (mean_speed - std_speed)
        else:
            t_high = None   # 波动超过均值，上界不可估
    else:
        hours, t_low, t_high = None, None, None
    rel_note = (f"可靠性{grade}（{score}/8：样本{n}、缩小频率{freq:.0f}%、"
                f"变异系数{cv:.2f}、单步最大不利扩张{max_adverse:.3f}%"
                f"（占价差{adverse_ratio * 100:.0f}%））")
    return {
        "mean_speed": mean_speed, "median_speed": median_speed, "std_speed": std_speed,
        "freq": freq, "max_adverse": max_adverse, "hours": hours,
        "t_low": t_low, "t_high": t_high, "reliability": grade,
        "reliability_note": rel_note, "cv": cv,
    }


def analyze_spread_series(
    series: list[tuple[int, float]],
    current_gap_pct: float,
    *,
    window_h: float = 4.0,
    step_bars: int = 1,
    bar_ms: int = BAR_MS,
    min_bars: int = 36,
    min_samples: int = 6,
    level_ratio: float = 0.5,
    level_floor_pct: float = 0.2,
    min_freq_pct: float = 50.0,
    min_speed_pct_h: float = 0.0,
    sanity_tol_pct: float = 2.0,
    sanity_ratio: float = 0.5,
) -> ConvergenceEstimate:
    """根据窗口内对齐后的价差序列（时间升序）估计收敛速度、预计收敛时间与窗口内可靠性统计。

    原有 4h 主模型判定（ok / speed_pct_h / hours / narrow_freq_pct）保持不变；
    新增中位数速度、样本波动、最大不利扩张、T 区间与可靠性仅作为展示/审计信息。
    """
    gap = float(current_gap_pct or 0.0)
    if gap <= 0:
        return _fail("当前价差 ≤ 0，无法估计收敛")
    if len(series) < max(1, int(min_bars)):
        return _fail(f"{window_h:g}h 内对齐K线不足（{len(series)} < {min_bars}）",
                     bars=len(series))
    last_sp = float(series[-1][1])
    tol = max(float(sanity_tol_pct), float(sanity_ratio) * abs(gap))
    if last_sp <= 0:
        return _fail(f"历史最新价差 {last_sp:+.2f}% ≤ 0，与信号方向不一致", bars=len(series))
    if abs(last_sp - gap) > tol:
        return _fail(f"历史最新价差 {last_sp:+.2f}% 与信号 {gap:+.2f}% 偏差过大"
                     f"（容差 {tol:.2f}%，可能合约乘数/标的不一致）", bars=len(series))

    anchor = max(float(level_floor_pct), float(level_ratio) * gap)
    step = max(1, int(step_bars))
    samples: list[float] = []
    for i in range(0, len(series) - step, step):
        s0 = float(series[i][1])
        if s0 >= anchor:
            samples.append(s0 - float(series[i + step][1]))
    n = len(samples)
    if n < max(1, int(min_samples)):
        return _fail(f"{window_h:g}h 内同档价差样本不足（{n} < {min_samples}，档位 ≥ {anchor:.2f}%）",
                     samples=n, bars=len(series))
    step_min = max(step * bar_ms / 60_000.0, 1e-9)
    st = _window_stats(samples, step_min, gap, min_samples=min_samples, min_freq_pct=min_freq_pct)
    speed_h = st["mean_speed"]
    freq = st["freq"]
    extra = {
        "median_speed_pct_h": st["median_speed"],
        "speed_std_pct_h": st["std_speed"],
        "max_adverse_expansion_pct": st["max_adverse"],
        "t_low_h": st["t_low"], "t_high_h": st["t_high"],
        "reliability": st["reliability"], "reliability_note": st["reliability_note"],
    }
    suffix = (f"；中位速度 {st['median_speed']:+.3f}%/h，样本波动 σ={st['std_speed']:.3f}%/h，"
              f"单步最大不利扩张 {st['max_adverse']:.3f}%，{st['reliability_note']}")
    if speed_h <= float(min_speed_pct_h):
        base = (f"{window_h:g}h 同档样本 {n}，缩小频率 {freq:.0f}%，"
                f"均速 {speed_h:+.3f}%/h ≤ {min_speed_pct_h:g}%（无收敛趋势）")
        return _fail(base + suffix, samples=n, freq=freq, speed=speed_h,
                     bars=len(series), **extra)
    if freq < float(min_freq_pct) - 1e-9:
        base = (f"{window_h:g}h 同档样本 {n}，缩小频率 {freq:.0f}% < 下限 {min_freq_pct:g}%"
                f"（均速 {speed_h:+.3f}%/h）")
        return _fail(base + suffix, samples=n, freq=freq, speed=speed_h,
                     bars=len(series), **extra)
    hours = gap / speed_h
    t_txt = ""
    if st["t_low"] is not None and st["t_high"] is not None and st["t_high"] > st["t_low"]:
        t_txt = f"（区间 {st['t_low']:.1f}~{st['t_high']:.1f}h）"
    note = (f"{window_h:g}h 同档样本 {n}，缩小频率 {freq:.0f}%，"
            f"均速 {speed_h:.3f}%/h → 预计 {hours:.1f}h 收敛{t_txt}" + suffix)
    return ConvergenceEstimate(ok=True, speed_pct_h=speed_h, hours=hours, samples=n,
                               narrow_freq_pct=freq, coverage_bars=len(series),
                               note=note, **extra)


class SpreadHistoryProvider:
    """拉取五所公开 5m K 线并按腿缓存；只做历史读取，不涉及任何私钥/下单。"""

    def __init__(self, *, proxies: dict | None = None, timeout: float | None = None,
                 session: requests.Session | None = None) -> None:
        self.proxies = proxies if proxies is not None else settings.PROXIES
        self.timeout = float(timeout if timeout is not None else settings.HTTP_TIMEOUT)
        self.session = session or requests.Session()
        self.session.headers.update(_UA)
        self._cache: dict[tuple[str, str, float], tuple[float, dict[int, float]]] = {}
        self._stale_hits = 0
        self._lock = threading.Lock()

    # ---------------- HTTP / 解析 ----------------
    def _get(self, url: str, params: dict, label: str) -> Any:
        def send() -> Any:
            resp = self.session.get(url, params=params, proxies=self.proxies,
                                    timeout=self.timeout)
            status = int(getattr(resp, "status_code", 0) or 0)
            if status == 429 or 500 <= status <= 599:
                raise HttpGetRetryable(f"{label} HTTP {status}: {resp.text[:100]}",
                                       retry_after_seconds(resp))
            if status != 200:
                raise RuntimeError(f"{label} HTTP {status}: {resp.text[:100]}")
            return resp.json()

        try:
            return request_get_with_retry(send, label=label)
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"{label} 请求失败: {exc}") from exc

    @staticmethod
    def _put(out: dict[int, float], ts: Any, close: Any, mult: float) -> None:
        try:
            t = int(float(ts))
            c = float(close)
        except (TypeError, ValueError):
            return
        if t < 10**12:      # Gate 等返回秒级时间戳
            t *= 1000
        if t > 0 and c > 0:
            out[t] = c / mult

    def _fetch_binance(self, symbol: str, mult: float, limit: int, _cutoff_ms: int) -> dict[int, float]:
        data = self._get("https://fapi.binance.com/fapi/v1/klines",
                         {"symbol": symbol, "interval": "5m", "limit": limit}, "binance")
        out: dict[int, float] = {}
        for row in data or []:
            if isinstance(row, (list, tuple)) and len(row) >= 5:
                self._put(out, row[0], row[4], mult)
        return out

    def _fetch_bybit(self, symbol: str, mult: float, limit: int, _cutoff_ms: int) -> dict[int, float]:
        attempts = max(1, int(getattr(settings, "HTTP_GET_ATTEMPTS", 3)))
        base = max(0.0, float(getattr(settings, "HTTP_GET_BACKOFF_S", 0.25)))
        cap = max(0.0, float(getattr(settings, "HTTP_GET_MAX_BACKOFF_S", 2.0)))
        data: Any = None
        for i in range(attempts):
            data = self._get("https://api.bybit.com/v5/market/kline",
                             {"category": "linear", "symbol": symbol, "interval": "5", "limit": limit},
                             "bybit")
            ret_code = data.get("retCode") if isinstance(data, dict) else None
            if str(ret_code) != "10006":
                break
            if i + 1 >= attempts:
                raise RuntimeError(
                    f"bybit retCode={ret_code}: {data.get('retMsg')}（限流重试 {attempts} 次仍失败）")
            delay = base * (2 ** i)
            if cap > 0:
                delay = min(cap, delay)
            if delay > 0:
                time.sleep(delay)
        if isinstance(data, dict):
            ret_code = data.get("retCode")
            if ret_code is not None and str(ret_code) not in ("0", ""):
                raise RuntimeError(f"bybit retCode={ret_code}: {data.get('retMsg')}")
        rows = ((data.get("result") or {}) if isinstance(data, dict) else {}).get("list") or []
        out: dict[int, float] = {}
        for row in rows:
            if isinstance(row, (list, tuple)) and len(row) >= 5:
                self._put(out, row[0], row[4], mult)
        return out

    def _fetch_gate(self, symbol: str, mult: float, limit: int, _cutoff_ms: int) -> dict[int, float]:
        data = self._get("https://api.gateio.ws/api/v4/futures/usdt/candlesticks",
                         {"contract": symbol, "interval": "5m", "limit": limit}, "gate")
        out: dict[int, float] = {}
        for row in data or []:
            if isinstance(row, dict):
                self._put(out, row.get("t"), row.get("c"), mult)
        return out

    def _fetch_bitget(self, symbol: str, mult: float, limit: int, _cutoff_ms: int) -> dict[int, float]:
        # v2 返回稳定；v3 /market/candles 在部分网络下会 SSL EOF
        data = self._get("https://api.bitget.com/api/v2/mix/market/candles",
                         {"symbol": symbol, "productType": "USDT-FUTURES",
                          "granularity": "5m", "limit": limit}, "bitget")
        if isinstance(data, dict) and str(data.get("code", "00000")) not in ("00000", "0"):
            raise RuntimeError(f"bitget code={data.get('code')}: {data.get('msg')}")
        rows = (data.get("data") or []) if isinstance(data, dict) else []
        out: dict[int, float] = {}
        for row in rows:
            if isinstance(row, (list, tuple)) and len(row) >= 5:
                self._put(out, row[0], row[4], mult)
        return out

    def _fetch_okx(self, symbol: str, mult: float, limit: int, cutoff_ms: int) -> dict[int, float]:
        out: dict[int, float] = {}
        after: str | None = None
        for _ in range(8):
            params: dict[str, Any] = {"instId": symbol, "bar": "5m", "limit": "300"}
            if after:
                params["after"] = after
            data = self._get("https://www.okx.com/api/v5/market/candles", params, "okx")
            if isinstance(data, dict) and str(data.get("code", "0")) != "0":
                raise RuntimeError(f"okx code={data.get('code')}: {data.get('msg')}")
            rows = (data.get("data") or []) if isinstance(data, dict) else []
            if not rows:
                break
            oldest = None
            for row in rows:
                if isinstance(row, (list, tuple)) and len(row) >= 5:
                    self._put(out, row[0], row[4], mult)
                    try:
                        t = int(float(row[0]))
                    except (TypeError, ValueError):
                        continue
                    oldest = t if oldest is None else min(oldest, t)
            if oldest is None or oldest <= cutoff_ms or len(rows) < 300:
                break
            after = str(oldest)
        return out

    _FETCHERS = {
        "binance": _fetch_binance,
        "bybit": _fetch_bybit,
        "gate": _fetch_gate,
        "bitget": _fetch_bitget,
        "okx": _fetch_okx,
    }

    def _closes(self, exchange: str, symbol: str, mult: float, now_ts: float) -> dict[int, float]:
        ex = str(exchange or "").lower()
        fetcher = self._FETCHERS.get(ex)
        if fetcher is None:
            raise RuntimeError(f"不支持历史K线的交易所 {exchange}")
        if not symbol:
            raise RuntimeError(f"{ex} 缺少合约代码")
        mult = float(mult or 1.0)
        if mult <= 0:
            mult = 1.0
        key = (ex, str(symbol), mult)
        ttl = max(0.0, float(settings.PRICE_CONV_CACHE_S))
        with self._lock:
            cached = self._cache.get(key)
            if cached is not None and now_ts - cached[0] <= ttl:
                return cached[1]
        window_ms = int(float(settings.PRICE_CONV_WINDOW_H) * 3600_000)
        step_bars = max(1, int(round(float(settings.PRICE_CONV_STEP_MIN) * 60_000 / BAR_MS)))
        need_bars = int(math.ceil(window_ms / BAR_MS)) + step_bars + 4
        limit = min(1000, max(60, need_bars))
        cutoff_ms = int(now_ts * 1000) - window_ms - 2 * BAR_MS
        try:
            closes = fetcher(self, symbol, mult, limit, cutoff_ms)
            if not closes:
                raise RuntimeError(f"{ex} {symbol} K线为空")
        except Exception:  # noqa: BLE001
            stale_age = max(0.0, float(getattr(settings, "PRICE_CONV_STALE_FALLBACK_S", 0.0)))
            if (cached is not None and cached[1] and stale_age > 0
                    and now_ts - cached[0] <= stale_age):
                with self._lock:
                    self._stale_hits += 1
                return cached[1]
            raise
        with self._lock:
            self._cache[key] = (now_ts, closes)
        return closes

    # ---------------- 对外估计 ----------------
    def estimate(self, opp: Opportunity, current_gap_pct: float | None = None,
                 now: float | None = None) -> ConvergenceEstimate:
        gap = float(current_gap_pct if current_gap_pct is not None else (opp.price_gap_pct or 0.0))
        now_ts = time.time() if now is None else float(now)
        try:
            long_closes = self._closes(opp.long.exchange, opp.long.symbol,
                                       float(opp.long.mult or 1.0), now_ts)
            short_closes = self._closes(opp.short.exchange, opp.short.symbol,
                                        float(opp.short.mult or 1.0), now_ts)
        except Exception as exc:  # noqa: BLE001
            return _fail(f"历史K线获取失败：{str(exc)[:180]}")
        common = sorted(k for k in long_closes.keys() if k in short_closes)
        if not common:
            return _fail("两腿没有对齐的 5m K线")
        end_ms = common[-1]
        window_ms = int(float(settings.PRICE_CONV_WINDOW_H) * 3600_000)
        start_ms = end_ms - window_ms
        series: list[tuple[int, float]] = []
        for k in common:
            if k < start_ms:
                continue
            pl, ps = long_closes[k], short_closes[k]
            if pl > 0 and ps > 0:
                series.append((k, (ps - pl) / pl * 100.0))
        step_bars = max(1, int(round(float(settings.PRICE_CONV_STEP_MIN) * 60_000 / BAR_MS)))
        return analyze_spread_series(
            series, gap,
            window_h=float(settings.PRICE_CONV_WINDOW_H),
            step_bars=step_bars,
            bar_ms=BAR_MS,
            min_bars=int(settings.PRICE_CONV_MIN_BARS),
            min_samples=int(settings.PRICE_CONV_MIN_SAMPLES),
            level_ratio=float(settings.PRICE_CONV_LEVEL_RATIO),
            level_floor_pct=float(settings.PRICE_CONV_LEVEL_FLOOR_PCT),
            min_freq_pct=float(settings.PRICE_CONV_MIN_FREQ_PCT),
            min_speed_pct_h=float(settings.PRICE_CONV_MIN_SPEED_PCT_H),
            sanity_tol_pct=float(settings.PRICE_CONV_SANITY_TOL_PCT),
            sanity_ratio=float(settings.PRICE_CONV_SANITY_RATIO),
        )
