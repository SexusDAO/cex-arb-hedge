"""基差历史数据层：按需拉取、按组合隔离持久化、统计/预测服务。

设计原则（按用户要求，不记录全市场每个币种）：
  - 只有候选进入开仓前检查/开仓，或已经持仓时，才按需向交易所公开 1h K 线接口拉取
    两条腿最近 30 天历史，按时间戳对齐、按各自价格乘数归一为每币价格后计算基差。
  - 拉取结果按「币种 + 有方向两腿交易所/合约 + 价格乘数 + 合约乘数」隔离保存，
    不同组合/不同合约/不同乘数互不污染；不插值、不补缺失。
  - 实时观察基差只对实际持仓/开仓组合留痕（默认 5 分钟一条），随基差历史目录持久化；
    不落全市场数据。
  - ArtemonTools 仅充当机会雷达/观察价来源之一，不用于拼接基差历史。
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import threading
import time
from pathlib import Path
from typing import Any

import requests

from config import settings
from core import basis as B

_UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/126.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
}


# ------------------------------------------------------------------ 持久化（每组合独立文件）
class BasisHistoryStore:
    """按 basis_key 分文件保存观察基差点（JSONL），缺失不补、重复时间戳跳过。"""

    def __init__(self, path: str | Path | None = None) -> None:
        self.dir = Path(path) if path else None
        if self.dir is not None:
            self.dir.mkdir(parents=True, exist_ok=True)
        self._mem: dict[str, dict[float, dict[str, Any]]] = {}
        self._loaded: set[str] = set()
        self._lock = threading.RLock()

    def _path_for(self, key: str) -> Path | None:
        if self.dir is None:
            return None
        digest = hashlib.sha1(key.encode("utf-8")).hexdigest()[:24]
        return self.dir / f"basis_{digest}.jsonl"

    @staticmethod
    def _normalize_record(identity: dict[str, Any], point: dict[str, Any], source: str) -> dict[str, Any] | None:
        ts = B._finite(point.get("ts"))
        if ts is None or ts <= 0:
            return None
        lp = B._pos(point.get("price_long"))
        sp = B._pos(point.get("price_short"))
        spread = B._finite(point.get("spread"))
        pct = B._finite(point.get("basis_pct"))
        if lp is not None and sp is not None:
            spread = lp - sp
            pct = spread / lp * 100.0
        elif spread is not None and lp is not None:
            pct = spread / lp * 100.0
        if pct is None or not math.isfinite(pct):
            return None
        if spread is None and lp is not None:
            spread = lp * pct / 100.0
        rec = dict(identity)
        rec.update({
            "ts": round(ts, 3),
            "basis_pct": pct,
            "spread": spread,
            "price_long": lp,
            "price_short": sp,
            "source": str(point.get("source") or source or ""),
            "price_basis": "observation_per_coin_normalized",
        })
        return rec

    def _load_key(self, key: str, identity: dict[str, Any]) -> dict[float, dict[str, Any]]:
        with self._lock:
            if key in self._loaded:
                return self._mem.setdefault(key, {})
            recs: dict[float, dict[str, Any]] = {}
            path = self._path_for(key)
            if path is not None and path.exists():
                try:
                    lines = path.read_text(encoding="utf-8").splitlines()
                except Exception:  # noqa: BLE001
                    lines = []
                for line in lines:
                    try:
                        rec = json.loads(line)
                    except Exception:  # noqa: BLE001
                        continue
                    if not isinstance(rec, dict):
                        continue
                    if B.basis_key(rec) != key:
                        continue
                    ts = B._finite(rec.get("ts"))
                    pct = B._finite(rec.get("basis_pct"))
                    if ts is None or pct is None:
                        continue
                    recs[round(float(ts), 3)] = rec
            self._mem[key] = recs
            self._loaded.add(key)
            return recs

    def add_points(self, identity: dict[str, Any], points: list[dict[str, Any]],
                   *, source: str = "backfill") -> int:
        ident = B.basis_identity(
            identity.get("coin", ""),
            identity.get("long_exchange", ""), identity.get("long_symbol", ""),
            identity.get("short_exchange", ""), identity.get("short_symbol", ""),
            identity.get("long_mult", 1.0), identity.get("short_mult", 1.0),
            identity.get("long_contract_mult"), identity.get("short_contract_mult"),
        )
        key = B.basis_key(ident)
        new_recs: list[dict[str, Any]] = []
        with self._lock:
            recs = self._load_key(key, ident)
            for p in points or []:
                if not isinstance(p, dict):
                    continue
                rec = self._normalize_record(ident, p, source)
                if rec is None:
                    continue
                ts_key = round(float(rec["ts"]), 3)
                if ts_key in recs:
                    continue
                recs[ts_key] = rec
                new_recs.append(rec)
            if not new_recs:
                return 0
            pruned = 0
            retention_days = float(getattr(settings, "BASIS_HISTORY_RETENTION_DAYS", 60.0) or 0.0)
            if retention_days > 0 and recs:
                max_ts = max(float(r.get("ts") or 0.0) for r in recs.values())
                cutoff = max_ts - retention_days * 86400.0
                old_keys = [k for k, r in recs.items() if float(r.get("ts") or 0.0) < cutoff - 1e-6]
                for k in old_keys:
                    recs.pop(k, None)
                pruned = len(old_keys)
            path = self._path_for(key)
            if path is not None:
                path.parent.mkdir(parents=True, exist_ok=True)
                if pruned > 0:
                    tmp = path.with_suffix(path.suffix + ".tmp")
                    ordered = sorted(recs.values(), key=lambda r: float(r.get("ts") or 0.0))
                    with tmp.open("w", encoding="utf-8", newline="\n") as fh:
                        for rec in ordered:
                            fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
                    os.replace(tmp, path)
                else:
                    with path.open("a", encoding="utf-8") as fh:
                        for rec in new_recs:
                            fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
            return len(new_recs)

    def load_series(self, identity: dict[str, Any], *, start_ts: float | None = None,
                    end_ts: float | None = None) -> list[dict[str, Any]]:
        ident = B.basis_identity(
            identity.get("coin", ""),
            identity.get("long_exchange", ""), identity.get("long_symbol", ""),
            identity.get("short_exchange", ""), identity.get("short_symbol", ""),
            identity.get("long_mult", 1.0), identity.get("short_mult", 1.0),
            identity.get("long_contract_mult"), identity.get("short_contract_mult"),
        )
        key = B.basis_key(ident)
        with self._lock:
            recs = self._load_key(key, ident)
            vals = list(recs.values())
        out = []
        for r in vals:
            ts = float(r["ts"])
            if start_ts is not None and ts < start_ts - 1e-6:
                continue
            if end_ts is not None and ts > end_ts + 1e-6:
                continue
            out.append(dict(r))
        out.sort(key=lambda r: float(r["ts"]))
        return out

    def count(self, identity: dict[str, Any]) -> int:
        ident = B.basis_identity(
            identity.get("coin", ""),
            identity.get("long_exchange", ""), identity.get("long_symbol", ""),
            identity.get("short_exchange", ""), identity.get("short_symbol", ""),
            identity.get("long_mult", 1.0), identity.get("short_mult", 1.0),
            identity.get("long_contract_mult"), identity.get("short_contract_mult"),
        )
        key = B.basis_key(ident)
        with self._lock:
            return len(self._load_key(key, ident))

    def quality(self, identity: dict[str, Any], *, now: float,
                lookback_days: float = 30.0, bar_s: float = 3600.0,
                min_samples: int = 24) -> dict[str, Any]:
        """历史基差数据质量（饱和样本覆盖 + 近因），用于候选优先计算，不按样本量线性加权。"""
        ident = B.basis_identity(
            identity.get("coin", ""),
            identity.get("long_exchange", ""), identity.get("long_symbol", ""),
            identity.get("short_exchange", ""), identity.get("short_symbol", ""),
            identity.get("long_mult", 1.0), identity.get("short_mult", 1.0),
            identity.get("long_contract_mult"), identity.get("short_contract_mult"),
        )
        key = B.basis_key(ident)
        now_v = float(now or 0.0)
        lookback_s = max(float(bar_s or 3600.0), float(lookback_days or 30.0) * 86400.0)
        cutoff = now_v - lookback_s
        with self._lock:
            recs = self._load_key(key, ident)
            vals = [r for r in recs.values()
                    if cutoff - 1e-6 <= float(r.get("ts") or 0.0) <= now_v + 1e-6]
        count = len(vals)
        expected = max(1, int(math.ceil(lookback_s / max(60.0, float(bar_s or 3600.0)))))
        coverage = min(1.0, count / expected)
        latest_ts = max((float(r.get("ts") or 0.0) for r in vals), default=0.0)
        age_s = max(0.0, now_v - latest_ts) if latest_ts > 0 else None
        recency = 0.0 if age_s is None else max(0.0, 1.0 - age_s / max(3600.0, float(bar_s or 3600.0) * 4.0))
        sample_score = min(1.0, count / max(1.0, 2.0 * float(min_samples)))
        score = max(0.0, min(1.0, 0.50 * coverage + 0.30 * recency + 0.20 * sample_score))
        return {
            "history_key": key, "sample_count": count, "expected_samples": expected,
            "coverage": round(coverage, 6), "latest_ts": round(latest_ts, 3) if latest_ts else None,
            "age_s": None if age_s is None else round(age_s, 3),
            "quality_score": round(score, 6), "has_history": count > 0,
        }


# ------------------------------------------------------------------ 按需公开 K 线拉取
class BasisHistoryProvider:
    """五所公开 1h K 线拉取（只读公开行情，不涉及任何私钥/账户/下单）。"""

    def __init__(self, *, proxies: dict | None = None, timeout: float | None = None,
                 session: requests.Session | None = None) -> None:
        self.proxies = proxies if proxies is not None else settings.PROXIES
        self.timeout = float(timeout if timeout is not None else settings.HTTP_TIMEOUT)
        self.session = session or requests.Session()
        self.session.headers.update(_UA)
        self._cache: dict[tuple[str, str, float, int, float], tuple[float, dict[int, float]]] = {}
        self._lock = threading.Lock()
        self._key_locks: dict[tuple, threading.Lock] = {}

    def _lock_for(self, key: tuple) -> threading.Lock:
        with self._lock:
            lk = self._key_locks.get(key)
            if lk is None:
                lk = threading.Lock()
                self._key_locks[key] = lk
            return lk

    def _get(self, url: str, params: dict, label: str, *, deadline: float | None = None) -> Any:
        last: Exception | None = None
        base_timeout = min(float(self.timeout), float(getattr(settings, "BASIS_HTTP_TIMEOUT_S", 5.0) or 5.0))
        for attempt in range(2):
            timeout = max(0.05, base_timeout)
            if deadline is not None:
                remaining = float(deadline) - time.monotonic()
                if remaining <= 0.02:
                    raise TimeoutError(f"{label} 基差历史请求超出本轮时间预算")
                timeout = min(timeout, remaining)
            try:
                resp = self.session.get(url, params=params, proxies=self.proxies, timeout=timeout)
                if resp.status_code != 200:
                    raise RuntimeError(f"{label} HTTP {resp.status_code}: {resp.text[:100]}")
                return resp.json()
            except Exception as exc:  # noqa: BLE001
                last = exc
                if isinstance(exc, TimeoutError) and deadline is not None and time.monotonic() >= float(deadline) - 0.02:
                    raise
                if attempt == 0:
                    time.sleep(0.25)
        raise RuntimeError(f"{label} 请求失败: {last}")

    @staticmethod
    def _put(out: dict[int, float], ts: Any, close: Any, mult: float) -> None:
        try:
            t = int(float(ts))
            c = float(close)
        except (TypeError, ValueError):
            return
        if t < 10**12:
            t *= 1000
        if t > 0 and c > 0:
            out[t] = c / mult

    @staticmethod
    def _interval(ex: str, bar_min: int) -> str:
        if ex == "okx":
            return f"{bar_min}m" if bar_min < 60 else f"{bar_min // 60}H"
        if ex == "bybit":
            return str(bar_min)
        return f"{bar_min}m" if bar_min < 60 else f"{bar_min // 60}h"

    def _fetch_pages(self, ex: str, symbol: str, mult: float, bar_min: int,
                     need_bars: int, start_ms: int, end_ms: int,
                     deadline: float | None = None) -> dict[int, float]:
        interval = self._interval(ex, bar_min)
        out: dict[int, float] = {}
        if ex == "binance":
            limit = min(1500, max(10, need_bars))
            data = self._get("https://fapi.binance.com/fapi/v1/klines",
                             {"symbol": symbol, "interval": interval, "limit": limit,
                              "startTime": start_ms, "endTime": end_ms}, "binance", deadline=deadline)
            for row in data or []:
                if isinstance(row, (list, tuple)) and len(row) >= 5:
                    self._put(out, row[0], row[4], mult)
            return out
        if ex == "bybit":
            limit = min(1000, max(10, need_bars))
            data = self._get("https://api.bybit.com/v5/market/kline",
                             {"category": "linear", "symbol": symbol, "interval": interval,
                              "limit": limit, "start": start_ms, "end": end_ms}, "bybit", deadline=deadline)
            if isinstance(data, dict) and data.get("retCode") not in (0, None):
                raise RuntimeError(f"bybit retCode={data.get('retCode')}: {data.get('retMsg')}")
            rows = ((data.get("result") or {}) if isinstance(data, dict) else {}).get("list") or []
            for row in rows:
                if isinstance(row, (list, tuple)) and len(row) >= 5:
                    self._put(out, row[0], row[4], mult)
            return out
        if ex == "gate":
            limit = min(1000, max(10, need_bars))
            data = self._get("https://api.gateio.ws/api/v4/futures/usdt/candlesticks",
                             {"contract": symbol, "interval": interval, "limit": limit,
                              "from": start_ms // 1000, "to": end_ms // 1000}, "gate", deadline=deadline)
            for row in data or []:
                if isinstance(row, dict):
                    self._put(out, row.get("t"), row.get("c"), mult)
            return out
        if ex == "bitget":
            limit = min(1000, max(10, need_bars))
            data = self._get("https://api.bitget.com/api/v2/mix/market/candles",
                             {"symbol": symbol, "productType": "USDT-FUTURES",
                              "granularity": interval, "limit": limit,
                              "startTime": start_ms, "endTime": end_ms}, "bitget", deadline=deadline)
            if isinstance(data, dict) and str(data.get("code", "00000")) not in ("00000", "0"):
                raise RuntimeError(f"bitget code={data.get('code')}: {data.get('msg')}")
            rows = (data.get("data") or []) if isinstance(data, dict) else []
            for row in rows:
                if isinstance(row, (list, tuple)) and len(row) >= 5:
                    self._put(out, row[0], row[4], mult)
            return out
        if ex == "okx":
            after: str | None = None
            max_pages = max(2, int(math.ceil(need_bars / 300.0)) + 2)
            for _ in range(max_pages):
                params: dict[str, Any] = {"instId": symbol, "bar": interval, "limit": "300"}
                if after:
                    params["after"] = after
                data = self._get("https://www.okx.com/api/v5/market/candles", params, "okx", deadline=deadline)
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
                        if t < 10**12:
                            t *= 1000
                        oldest = t if oldest is None else min(oldest, t)
                if oldest is None or oldest <= start_ms or len(rows) < 300:
                    break
                after = str(oldest)
            return out
        raise RuntimeError(f"不支持基差历史K线的交易所 {ex}")

    def _closes(self, exchange: str, symbol: str, mult: float, bar_min: int,
                now_ts: float, lookback_days: float,
                deadline: float | None = None) -> dict[int, float]:
        ex = str(exchange or "").lower()
        if not symbol:
            raise RuntimeError(f"{ex} 缺少合约代码")
        mult = float(mult or 1.0)
        if mult <= 0:
            mult = 1.0
        bar_min = max(1, int(bar_min))
        bar_s = bar_min * 60.0
        need_bars = int(math.ceil(float(lookback_days) * 86400.0 / bar_s)) + 3
        start_ms = int((float(now_ts) - float(lookback_days) * 86400.0 - 2 * bar_s) * 1000)
        end_ms = int(float(now_ts) * 1000)
        key = (ex, str(symbol), mult, bar_min, round(float(lookback_days), 6))
        ttl = max(0.0, float(getattr(settings, "BASIS_CACHE_S", 900.0)))
        with self._lock:
            cached = self._cache.get(key)
            if (cached is not None and 0.0 <= float(now_ts) - cached[0] <= ttl):
                return cached[1]
        # 同交易所同合约同周期 single-flight，避免并发候选重复拉取
        with self._lock_for(key):
            with self._lock:
                cached = self._cache.get(key)
                if (cached is not None and 0.0 <= float(now_ts) - cached[0] <= ttl):
                    return cached[1]
            closes = self._fetch_pages(ex, symbol, mult, bar_min, need_bars, start_ms, end_ms,
                                       deadline=deadline)
            if not closes:
                raise RuntimeError(f"{ex} {symbol} K线为空")
            with self._lock:
                self._cache[key] = (float(now_ts), closes)
            return closes

    def fetch_series(
        self,
        identity: dict[str, Any],
        *,
        now: float,
        lookback_days: float | None = None,
        bar_min: float | None = None,
        deadline: float | None = None,
    ) -> list[dict[str, Any]]:
        ident = B.basis_identity(
            identity.get("coin", ""),
            identity.get("long_exchange", ""), identity.get("long_symbol", ""),
            identity.get("short_exchange", ""), identity.get("short_symbol", ""),
            identity.get("long_mult", 1.0), identity.get("short_mult", 1.0),
            identity.get("long_contract_mult"), identity.get("short_contract_mult"),
        )
        days = float(settings.BASIS_HISTORY_DAYS if lookback_days is None else lookback_days)
        bmin = int(round(float(settings.BASIS_BAR_MIN if bar_min is None else bar_min)))
        bmin = max(1, bmin)
        bar_ms = bmin * 60_000
        now_ms = int(float(now) * 1000)
        start_ms = int((float(now) - days * 86400.0) * 1000)
        lc = self._closes(ident["long_exchange"], ident["long_symbol"], ident["long_mult"],
                          bmin, now, days, deadline=deadline)
        sc = self._closes(ident["short_exchange"], ident["short_symbol"], ident["short_mult"],
                          bmin, now, days, deadline=deadline)
        common = sorted(t for t in lc.keys() if t in sc)
        pts: list[dict[str, Any]] = []
        for t in common:
            # 只使用已完成 K 线，避免把未收盘 bar 当成已实现历史
            if t < start_ms - bar_ms or t + bar_ms > now_ms + 1000:
                continue
            pl, ps = lc[t], sc[t]
            if pl <= 0 or ps <= 0:
                continue
            obs = B.observation_basis(pl, ps, ts=t / 1000.0, source=f"kline_close_{bmin}m")
            if obs.get("available"):
                pts.append({**obs, "bar_seconds": bmin * 60})
        if not pts:
            raise RuntimeError(f"{ident['coin']} 两腿没有对齐的已完成K线")
        return pts


# ------------------------------------------------------------------ 服务（注入引擎）
class BasisHistoryService:
    def __init__(
        self,
        *,
        store: BasisHistoryStore | None = None,
        provider: BasisHistoryProvider | None = None,
        enabled: bool | None = None,
        backfill_enabled: bool | None = None,
    ) -> None:
        self.store = store if store is not None else BasisHistoryStore(None)
        self.provider = provider
        self.enabled = bool(getattr(settings, "BASIS_MODEL_ENABLED", True) if enabled is None else enabled)
        self.backfill_enabled = bool(
            getattr(settings, "BASIS_BACKFILL_ENABLED", True) if backfill_enabled is None else backfill_enabled
        )
        self._attempts: dict[str, tuple[float, dict[str, Any]]] = {}
        self._last_live: dict[str, float] = {}
        self._lock = threading.RLock()
        self._combo_locks: dict[str, threading.Lock] = {}

    def _combo_lock(self, key: str) -> threading.Lock:
        with self._lock:
            lk = self._combo_locks.get(key)
            if lk is None:
                lk = threading.Lock()
                self._combo_locks[key] = lk
            return lk

    @staticmethod
    def _ident(identity: dict[str, Any]) -> dict[str, Any]:
        return B.basis_identity(
            identity.get("coin", ""),
            identity.get("long_exchange", ""), identity.get("long_symbol", ""),
            identity.get("short_exchange", ""), identity.get("short_symbol", ""),
            identity.get("long_mult", 1.0), identity.get("short_mult", 1.0),
            identity.get("long_contract_mult"), identity.get("short_contract_mult"),
        )

    def ensure_history(self, identity: dict[str, Any], *, now: float, force: bool = False,
                       deadline: float | None = None) -> dict[str, Any]:
        ident = self._ident(identity)
        key = B.basis_key(ident)
        if not self.enabled:
            return {"status": "disabled", "added": 0, "fetched": 0, "error": "", "history_key": key}
        if self.provider is None or not self.backfill_enabled:
            return {"status": "skipped", "added": 0, "fetched": 0, "error": "", "history_key": key}
        retry_s = max(0.0, float(getattr(settings, "BASIS_BACKFILL_RETRY_S", 900.0)))
        with self._lock:
            prev = self._attempts.get(key)
            if not force and prev is not None and float(now) - prev[0] < retry_s:
                return dict(prev[1])
        with self._combo_lock(key):
            with self._lock:
                prev = self._attempts.get(key)
                if not force and prev is not None and float(now) - prev[0] < retry_s:
                    return dict(prev[1])
            try:
                try:
                    pts = self.provider.fetch_series(
                        ident, now=now,
                        lookback_days=float(getattr(settings, "BASIS_HISTORY_DAYS", 30.0)),
                        bar_min=float(getattr(settings, "BASIS_BAR_MIN", 60.0)),
                        deadline=deadline,
                    )
                except TypeError as exc:
                    if "deadline" not in str(exc):
                        raise
                    pts = self.provider.fetch_series(
                        ident, now=now,
                        lookback_days=float(getattr(settings, "BASIS_HISTORY_DAYS", 30.0)),
                        bar_min=float(getattr(settings, "BASIS_BAR_MIN", 60.0)),
                    )
                added = self.store.add_points(ident, pts, source="backfill_kline")
                res = {"status": "ok", "added": int(added), "fetched": len(pts), "error": "",
                       "history_key": key}
            except Exception as exc:  # noqa: BLE001
                res = {"status": "error", "added": 0, "fetched": 0,
                       "error": str(exc)[:240], "history_key": key}
            with self._lock:
                self._attempts[key] = (float(now), dict(res))
            return res

    def _persist_observation(self, ident: dict[str, Any], obs: dict[str, Any], now: float,
                             *, force: bool = False) -> bool:
        if not self.enabled or not obs.get("available"):
            return False
        key = B.basis_key(ident)
        interval = max(0.0, float(getattr(settings, "BASIS_LIVE_RECORD_INTERVAL_S", 300.0)))
        with self._lock:
            last = self._last_live.get(key)
            if not force and last is not None and float(now) - last < interval - 1e-6:
                return False
            self._last_live[key] = float(now)
        try:
            return self.store.add_points(ident, [obs], source=str(obs.get("source") or "live")) > 0
        except Exception:  # noqa: BLE001
            return False

    def observe(
        self,
        identity: dict[str, Any],
        *,
        price_long: float,
        price_short: float,
        now: float,
        source: str = "live",
        persist: bool = True,
        force: bool = False,
    ) -> dict[str, Any]:
        """记录/生成观察基差（输入为每币归一化价格）。仅实际持仓/开仓路径应开启 persist。"""
        ident = self._ident(identity)
        obs = B.observation_basis(price_long, price_short, ts=now, source=source)
        obs["history_key"] = B.basis_key(ident)
        obs["persisted"] = self._persist_observation(ident, obs, now, force=force) if persist else False
        return obs

    def analyze(
        self,
        identity: dict[str, Any],
        *,
        now: float,
        current: dict[str, Any] | None = None,
        price_long: float | None = None,
        price_short: float | None = None,
        qty_base: float | None = None,
        entry_spread: float | None = None,
        entry_basis_pct: float | None = None,
        backfill: bool = True,
        persist_current: bool = False,
        source: str = "live",
        force_backfill: bool = False,
        deadline: float | None = None,
    ) -> dict[str, Any]:
        """按需拉取历史并生成 统计 + 1/4/8/12/24h 预测 + 持仓基差状态 快照。"""
        ident = self._ident(identity)
        key = B.basis_key(ident)
        cur = dict(current) if isinstance(current, dict) else None
        if cur is None and price_long is not None and price_short is not None:
            cur = B.observation_basis(price_long, price_short, ts=now, source=source)
        if not self.enabled:
            hist = {"status": "disabled", "added": 0, "fetched": 0, "error": "", "history_key": key}
        else:
            hist = self.ensure_history(ident, now=now, force=force_backfill, deadline=deadline) if backfill else {
                "status": "skipped", "added": 0, "fetched": 0, "error": "", "history_key": key}
            if cur is not None and persist_current:
                cur["persisted"] = self._persist_observation(ident, cur, now)
        try:
            points = self.store.load_series(ident, end_ts=now) if self.enabled else []
        except Exception as exc:  # noqa: BLE001
            points = []
            hist = {**hist, "status": "store_error", "error": str(exc)[:200]}
        bar_s = max(60.0, float(getattr(settings, "BASIS_BAR_MIN", 60.0)) * 60.0)
        lookback_days = float(getattr(settings, "BASIS_HISTORY_DAYS", 30.0))
        stats_min = (
            int(getattr(settings, "BASIS_MIN_STATS_SAMPLES_24H", 12)),
            int(getattr(settings, "BASIS_MIN_STATS_SAMPLES_7D", 48)),
            int(getattr(settings, "BASIS_MIN_STATS_SAMPLES_30D", 120)),
        )
        ref_price = B._finite((cur or {}).get("price_long"))
        entry_s = B._finite(entry_spread)
        snap = B.position_basis_snapshot(
            points=points, current=cur or {}, entry_basis_pct=entry_basis_pct,
            qty_base=qty_base, reference_price_long=ref_price, entry_spread=entry_s,
            now=now, bar_s=bar_s, lookback_days=lookback_days,
            stats_min_samples=stats_min,
            prediction_min_samples=int(getattr(settings, "BASIS_PRED_MIN_SAMPLES", 24)),
            prediction_min_cond_samples=int(getattr(settings, "BASIS_PRED_MIN_COND_SAMPLES", 8)),
            velocity_window_h=float(getattr(settings, "BASIS_VELOCITY_WINDOW_H", 1.0)),
        )
        snap["identity"] = ident
        snap["history_key"] = key
        snap["history"] = {
            **{k: v for k, v in hist.items() if k != "history_key"},
            "samples_loaded": len(points),
            "lookback_days": lookback_days,
            "bar_minutes": bar_s / 60.0,
            "data_start_ts": (min(float(p["ts"]) for p in points) if points else None),
            "data_end_ts": (max(float(p["ts"]) for p in points) if points else None),
        }
        snap["status"] = "ok" if points else "no_history"
        return snap


def format_basis_line(snapshot: dict[str, Any] | None, horizon_key: str = "24h") -> str:
    """把基差模型快照压成一行中文展示（日志/审计用）。"""
    if not isinstance(snapshot, dict):
        return ""
    st = snapshot.get("stats") or {}
    cur = snapshot.get("current") or {}
    state = snapshot.get("state") or {}
    preds = snapshot.get("predictions") or {}
    parts: list[str] = []
    if cur.get("available") and cur.get("basis_pct") is not None:
        parts.append(f"观察基差 {float(cur['basis_pct']):+.4f}%"
                     f"(spread {float(cur.get('spread') or 0.0):+.6g})")
    if st:
        if st.get("median_30d_pct") is not None:
            pct = st.get("historical_percentile")
            pct_txt = f" 百分位 {pct:.0f}%" if pct is not None else ""
            m24 = st.get("median_24h_pct")
            m24_txt = f"{float(m24):+.4f}%" if m24 is not None else "—"
            std_txt = f"{float(st['std_pct']):.4f}%" if st.get("std_pct") is not None else "—"
            parts.append(f"24h中位 {m24_txt}"
                         f" / 30d中位 {st['median_30d_pct']:+.4f}%{pct_txt}"
                         f" σ {std_txt}"
                         f" 样本 {st.get('sample_count', 0)} 覆盖率 {float(st.get('data_coverage') or 0) * 100:.0f}%")
        else:
            parts.append(f"历史样本不足（30d {st.get('sample_count', 0)} 条，"
                         f"覆盖率 {float(st.get('data_coverage') or 0) * 100:.0f}%）")
    if state.get("state"):
        parts.append(f"基差状态 {state['state']}")
    pred = preds.get(horizon_key) if isinstance(preds, dict) else None
    if isinstance(pred, dict):
        if pred.get("available"):
            fav = pred.get("favorable_probability")
            adv = pred.get("adverse_probability")
            exp = pred.get("expected_change_pct")
            pnl = pred.get("expected_pnl_usd")
            med = pred.get("median_pnl_usd")
            exp_txt = f"{float(exp):+.4f}%" if exp is not None else "—"
            pnl_txt = f"(${float(pnl):+.4f})" if pnl is not None else "($—)"
            med_txt = f"${float(med):+.4f}" if med is not None else "$—"
            parts.append(
                f"{horizon_key}预期变化 {exp_txt}{pnl_txt}"
                f" 中位 {med_txt}"
                f" 有利/不利 {float(fav or 0) * 100:.0f}%/{float(adv or 0) * 100:.0f}%"
                f" 压力损失 ${float(pred.get('adverse_scenario_loss_usd') or 0):.4f}"
                f"（样本 {pred.get('sample_count', 0)}，可信度 {pred.get('model_credibility')}）"
            )
        else:
            parts.append(f"{horizon_key}预测：样本不足，不输出预测值（{pred.get('reason') or pred.get('status')}）")
    return " | ".join(parts)
