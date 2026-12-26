"""进程内交易所时钟校准：不修改操作系统时钟，只对本进程的 time.time() 加偏移。

背景：本机时钟可能比交易所快/慢数十秒，导致：
  - 行情新鲜度检查（MAX_BOOK_AGE_MS / MAX_CROSS_EXCHANGE_SKEW_MS）误判；
  - 交易所签名时间戳超出 recvWindow 被拒；
  - 账本/状态/审计时间与交易所时间不一致。

做法：
  - 并发请求多家交易所公开时间接口，复用连接对同一源多次采样取最低 RTT 样本，
    剔除 RTT 偏高/排队污染的源，避免把代理冷连接延迟误算成服务器时间偏移；
  - 取多源中位数共识，剔除离群源；可用源不足或分歧过大时 fail-safe 保留原时钟；
  - 仅 patch 当前进程的 time.time（engine、各客户端、质量门槛都会使用它），
    不调用系统 API 改时间，也不放宽任何行情质量门槛；
  - 支持运行期间按间隔后台重同步（由引擎常驻循环调用）。
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any, Callable

# 模块导入时先保存真实墙钟函数；后续 time.time 被 patch 后仍可测量自身偏移
_REAL_TIME = time.time
_LOCK = threading.RLock()
_PATCHED = False
_OFFSET_S = 0.0
_CONFIG: dict[str, Any] = {}
_LAST_SYNC_MONO = 0.0
_NEXT_SYNC_MONO = 0.0
_LAST_RESULT: dict[str, Any] | None = None

# 公开只读时间接口（主网服务器时间；与下单端点/模拟盘时钟源一致）
CLOCK_SOURCES: dict[str, str] = {
    "binance": "https://fapi.binance.com/fapi/v1/time",
    "bybit": "https://api.bybit.com/v5/market/time",
    "okx": "https://www.okx.com/api/v5/public/time",
    "bitget": "https://api.bitget.com/api/v2/public/time",
    "gate": "https://api.gateio.ws/api/v4/spot/time",
}
_MIN_VALID_TS = 1_577_836_800.0   # 2020-01-01
_MAX_VALID_TS = 4_102_444_800.0   # 2100-01-01

# 代理/跨境首次建连可能排队 1~4s，单次请求的墙钟中点会把排队时间误算成服务器偏移；
# 同一连接上连续探测取最低 RTT 样本，并剔除 RTT 明显偏高的源。
_PROBES_PER_ATTEMPT = 3
_FAST_RTT_MS = 250.0
_MAX_USABLE_RTT_MS = 700.0
_RTT_FILTER_MIN_MS = 400.0
_RTT_FILTER_RATIO = 4.0
_TRANSPORT_LOCK = threading.Lock()
_TRANSPORT_SESSION: Any = None


def real_time() -> float:
    """未加进程偏移的本机墙钟（测量/测试用）。"""
    return float(_REAL_TIME())


def now() -> float:
    """当前进程校准后的墙钟（未校准时等于 time.time()）。"""
    return float(time.time())


def local_now():
    """当前进程校准后的本地时间 datetime（用于日志展示）。"""
    from datetime import datetime
    return datetime.fromtimestamp(now())


def offset_s() -> float:
    return float(_OFFSET_S)


def is_patched() -> bool:
    return bool(_PATCHED)


def _synced_time() -> float:
    return float(_REAL_TIME() + _OFFSET_S)


def _ms_to_seconds(value: Any) -> float:
    v = float(value)
    if v <= 0:
        return 0.0
    if v >= 1e11:          # 毫秒时间戳（约 1.7e12）
        return v / 1000.0
    return v               # 秒时间戳


def _validate_ts(ts: float, source: str) -> float:
    if not math.isfinite(ts) or ts < _MIN_VALID_TS or ts > _MAX_VALID_TS:
        raise ValueError(f"{source} 返回的服务器时间不合理: {ts!r}")
    return float(ts)


def parse_server_time(source: str, payload: Any) -> float:
    """把各交易所公开时间接口响应解析为 Unix 秒。"""
    name = str(source).lower()
    if not isinstance(payload, dict):
        raise ValueError(f"{name} 非 JSON 对象响应")
    if name == "binance":
        ts = _ms_to_seconds(payload.get("serverTime", 0))
    elif name == "bybit":
        if payload.get("time") not in (None, ""):
            ts = _ms_to_seconds(payload["time"])
        else:
            res = payload.get("result") if isinstance(payload.get("result"), dict) else {}
            if res.get("timeNano") not in (None, ""):
                ts = float(res["timeNano"]) / 1e9
            elif res.get("timeMicro") not in (None, ""):
                ts = float(res["timeMicro"]) / 1e6
            elif res.get("timeSecond") not in (None, ""):
                ts = float(res["timeSecond"])
            else:
                ts = 0.0
    elif name == "okx":
        rows = payload.get("data")
        first = rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else {}
        ts = _ms_to_seconds(first.get("ts", 0))
    elif name == "bitget":
        data = payload.get("data")
        raw = data.get("serverTime") if isinstance(data, dict) else data
        if raw in (None, ""):
            raw = payload.get("requestTime", 0)
        ts = _ms_to_seconds(raw or 0)
    elif name == "gate":
        ts = _ms_to_seconds(payload.get("server_time", 0))
    else:
        raise ValueError(f"未知时间源: {source}")
    return _validate_ts(ts, name)


@dataclass
class ClockSample:
    source: str
    ok: bool = False
    offset_s: float = 0.0
    rtt_ms: float = 0.0
    server_time: float = 0.0
    via_proxy: bool = False
    error: str = ""
    inlier: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source, "ok": self.ok,
            "offset_s": round(self.offset_s, 6), "rtt_ms": round(self.rtt_ms, 3),
            "server_time": round(self.server_time, 6), "via_proxy": self.via_proxy,
            "error": self.error, "inlier": self.inlier,
        }


@dataclass
class ClockSyncResult:
    ok: bool = False
    enabled: bool = True
    consensus_offset_s: float | None = None
    applied_offset_s: float = 0.0
    applied: bool = False
    reason: str = ""
    samples: list[ClockSample] = field(default_factory=list)
    min_sources: int = 2
    max_skew_s: float = 2.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok, "enabled": self.enabled,
            "consensus_offset_s": (round(self.consensus_offset_s, 6)
                                   if self.consensus_offset_s is not None else None),
            "applied_offset_s": round(self.applied_offset_s, 6),
            "applied": self.applied, "reason": self.reason,
            "min_sources": self.min_sources, "max_skew_s": self.max_skew_s,
            "samples": [s.to_dict() for s in self.samples],
        }

    def summary(self) -> str:
        parts = []
        for s in self.samples:
            if s.ok:
                parts.append(f"{s.source} {s.offset_s:+.3f}s({s.rtt_ms:.0f}ms)")
            else:
                parts.append(f"{s.source} 失败")
        return "；".join(parts)


def _default_transport(url: str, timeout: float, proxies: dict | None) -> Any:
    import requests

    global _TRANSPORT_SESSION
    session = _TRANSPORT_SESSION
    if session is None:
        with _TRANSPORT_LOCK:
            if _TRANSPORT_SESSION is None:
                s = requests.Session()
                s.trust_env = False
                _TRANSPORT_SESSION = s
            session = _TRANSPORT_SESSION
    resp = session.get(url, timeout=timeout, proxies=proxies,
                       headers={"User-Agent": "cex-arb-hedge-clock-sync/1.0"})
    if resp.status_code >= 400:
        raise RuntimeError(f"HTTP {resp.status_code}")
    return resp.json()


def _probe_once(name: str, url: str, timeout: float, proxies: dict | None,
                via_proxy: bool, transport: Callable[[str, float, dict | None], Any]) -> ClockSample:
    t0 = time.monotonic()
    w0 = real_time()
    payload = transport(url, timeout, proxies)
    w1 = real_time()
    t1 = time.monotonic()
    server_ts = parse_server_time(name, payload)
    midpoint = (w0 + w1) / 2.0
    return ClockSample(
        source=name, ok=True, offset_s=server_ts - midpoint,
        rtt_ms=(t1 - t0) * 1000.0, server_time=server_ts, via_proxy=via_proxy,
    )


def _probe_source(
    name: str,
    url: str,
    *,
    timeout: float,
    proxies: dict | None,
    direct_fallback: bool,
    transport: Callable[[str, float, dict | None], Any],
) -> ClockSample:
    # 有代理时先走代理（部分网络只能通过代理）；失败后回退直连（如 Gate 代理 SSL 失败但直连可用）
    attempts: list[tuple[dict | None, float, bool]] = []
    if proxies:
        attempts.append((proxies, timeout, True))
        if direct_fallback:
            attempts.append((None, min(timeout, 3.0), False))
    else:
        attempts.append((None, timeout, False))

    errors: list[str] = []
    for px, to, via_proxy in attempts:
        best: ClockSample | None = None
        probe_error = ""
        fails = 0
        for _ in range(_PROBES_PER_ATTEMPT):
            try:
                sample = _probe_once(name, url, to, px, via_proxy, transport)
            except Exception as exc:  # noqa: BLE001
                probe_error = f"{type(exc).__name__}: {exc}"
                fails += 1
                if best is None and fails >= 2:
                    break
                continue
            if best is None or sample.rtt_ms < best.rtt_ms:
                best = sample
            if sample.rtt_ms <= _FAST_RTT_MS:
                break
        if best is not None:
            return best
        if probe_error:
            errors.append(probe_error)
    return ClockSample(source=name, ok=False, error=" | ".join(errors)[:400])


def measure_offsets(
    *,
    timeout: float = 4.0,
    proxies: dict | None = None,
    direct_fallback: bool = True,
    sources: dict[str, str] | None = None,
    transport: Callable[[str, float, dict | None], Any] | None = None,
    max_offset_s: float = 604800.0,
    min_sources: int = 2,
    max_skew_s: float = 2.0,
) -> ClockSyncResult:
    specs = dict(sources or CLOCK_SOURCES)
    tr = transport or _default_transport
    samples: list[ClockSample] = []
    if specs:
        pool = ThreadPoolExecutor(max_workers=len(specs))
        try:
            futs = {
                pool.submit(_probe_source, name, url, timeout=float(timeout), proxies=proxies,
                            direct_fallback=bool(direct_fallback), transport=tr): name
                for name, url in specs.items()
            }
            for fut in as_completed(futs):
                try:
                    samples.append(fut.result())
                except Exception as exc:  # noqa: BLE001
                    samples.append(ClockSample(source=futs[fut], ok=False,
                                               error=f"{type(exc).__name__}: {exc}"))
        finally:
            pool.shutdown(wait=False)
    order = list(CLOCK_SOURCES.keys())
    samples.sort(key=lambda s: (order.index(s.source) if s.source in order else 99, s.source))

    result = ClockSyncResult(samples=samples, min_sources=int(min_sources),
                             max_skew_s=float(max_skew_s),
                             applied_offset_s=float(_OFFSET_S), applied=bool(_PATCHED))
    for s in samples:
        if s.ok and abs(s.offset_s) > float(max_offset_s):
            s.ok = False
            s.error = f"偏移 {s.offset_s:+.3f}s 超过合理上限 {float(max_offset_s):g}s"
    usable = [s for s in samples if s.ok]
    if usable:
        min_rtt = min(s.rtt_ms for s in usable)
        rtt_cap = min(_MAX_USABLE_RTT_MS,
                      max(_RTT_FILTER_MIN_MS, min_rtt * _RTT_FILTER_RATIO))
        for s in usable:
            if s.rtt_ms > rtt_cap:
                s.ok = False
                s.error = (f"RTT {s.rtt_ms:.0f}ms 超过可用上限 {rtt_cap:.0f}ms"
                           f"（最快源 {min_rtt:.0f}ms，排队/不对称延迟会污染偏移）")
        usable = [s for s in samples if s.ok]
    if len(usable) < int(min_sources):
        result.reason = (f"可用时间源 {len(usable)}/{len(samples)} 少于最少 {int(min_sources)} 个，"
                         f"保留当前时钟 (offset={_OFFSET_S:+.3f}s)")
        return result

    med = statistics.median(s.offset_s for s in usable)
    inliers = [s for s in usable if abs(s.offset_s - med) <= float(max_skew_s)]
    for s in inliers:
        s.inlier = True
    if len(inliers) < int(min_sources):
        result.reason = (f"时间源偏移分歧超过 {float(max_skew_s):g}s（中位 {med:+.3f}s，"
                         f"内点 {len(inliers)}/{len(usable)}），保留当前时钟 (offset={_OFFSET_S:+.3f}s)")
        return result

    consensus = statistics.median(s.offset_s for s in inliers)
    result.ok = True
    result.consensus_offset_s = consensus
    outliers = len(usable) - len(inliers)
    result.reason = (f"{len(inliers)}/{len(samples)} 源共识偏移 {consensus:+.3f}s"
                     f"（中位数，RTT 最小 {min(s.rtt_ms for s in inliers):.0f}ms"
                     f"{f'，剔除离群 {outliers} 源' if outliers else ''}）")
    return result


def apply_offset(offset: float) -> float:
    """把进程内 time.time() 固定加上 offset（秒）；可重复调用以更新偏移。"""
    global _OFFSET_S, _PATCHED
    with _LOCK:
        _OFFSET_S = float(offset)
        if not _PATCHED:
            time.time = _synced_time
            _PATCHED = True
    return _OFFSET_S


def restore_for_tests() -> None:
    """恢复 time.time 并清空状态（仅测试用）。"""
    global _PATCHED, _OFFSET_S, _CONFIG, _LAST_SYNC_MONO, _NEXT_SYNC_MONO, _LAST_RESULT
    with _LOCK:
        if _PATCHED:
            time.time = _REAL_TIME
        _PATCHED = False
        _OFFSET_S = 0.0
        _CONFIG = {}
        _LAST_SYNC_MONO = 0.0
        _NEXT_SYNC_MONO = 0.0
        _LAST_RESULT = None


def _run_measure(cfg: dict[str, Any], *, transport=None, sources=None) -> ClockSyncResult:
    res = measure_offsets(
        timeout=cfg.get("timeout_s", 4.0),
        proxies=cfg.get("proxies"),
        direct_fallback=cfg.get("direct_fallback", True),
        sources=sources,
        transport=transport,
        max_offset_s=cfg.get("max_offset_s", 604800.0),
        min_sources=cfg.get("min_sources", 2),
        max_skew_s=cfg.get("max_skew_s", 2.0),
    )
    old = float(_OFFSET_S)
    if res.ok and res.consensus_offset_s is not None:
        apply_offset(res.consensus_offset_s)
        res.applied_offset_s = float(_OFFSET_S)
        res.applied = bool(_PATCHED)
        delta = res.applied_offset_s - old
        if abs(delta) > 0.001:
            res.reason += f"，进程偏移更新 {old:+.3f}s → {res.applied_offset_s:+.3f}s"
        else:
            res.reason += f"，进程偏移保持 {res.applied_offset_s:+.3f}s"
    else:
        res.applied_offset_s = float(_OFFSET_S)
        res.applied = bool(_PATCHED)
    return res


def bootstrap_from_settings(settings, log_fn: Callable[[str], None] | None = print, *,
                            transport=None, sources=None, force: bool = False) -> ClockSyncResult:
    """引擎启动时调用：测量交易所时间并应用进程内偏移；失败时保留本机时钟。"""
    global _CONFIG, _LAST_SYNC_MONO, _NEXT_SYNC_MONO, _LAST_RESULT
    cfg = {
        "enabled": bool(getattr(settings, "CLOCK_SYNC_ENABLED", True)),
        "timeout_s": float(getattr(settings, "CLOCK_SYNC_TIMEOUT_S", 4.0)),
        "proxies": getattr(settings, "PROXIES", None),
        "direct_fallback": bool(getattr(settings, "CLOCK_SYNC_DIRECT_FALLBACK", True)),
        "min_sources": int(getattr(settings, "CLOCK_SYNC_MIN_SOURCES", 2)),
        "max_skew_s": float(getattr(settings, "CLOCK_SYNC_MAX_SKEW_S", 2.0)),
        "max_offset_s": float(getattr(settings, "CLOCK_SYNC_MAX_OFFSET_S", 604800.0)),
        "resync_interval_s": float(getattr(settings, "CLOCK_SYNC_RESYNC_INTERVAL_S", 3600.0)),
    }
    with _LOCK:
        _CONFIG = dict(cfg)
    if not cfg["enabled"] and not force:
        res = ClockSyncResult(enabled=False, ok=False, applied=bool(_PATCHED),
                              applied_offset_s=float(_OFFSET_S),
                              reason="CLOCK_SYNC_ENABLED=false，使用本机时钟")
        _LAST_RESULT = res.to_dict()
        _NEXT_SYNC_MONO = 0.0
        if log_fn:
            log_fn("时钟校准：已禁用（使用本机时钟；未修改系统时钟）")
        return res

    res = _run_measure(cfg, transport=transport, sources=sources)
    mono = time.monotonic()
    _LAST_SYNC_MONO = mono
    # 失败时较短间隔重试（不阻塞主循环），成功后按配置间隔周期重同步
    retry_s = min(max(cfg["resync_interval_s"], 5.0), 120.0)
    _NEXT_SYNC_MONO = mono + (max(cfg["resync_interval_s"], 5.0) if res.ok else retry_s)
    _LAST_RESULT = res.to_dict()
    if log_fn:
        if res.ok:
            log_fn(
                f"时钟校准：进程内偏移 {res.applied_offset_s:+.3f}s（交易所时间 − 本机时间；"
                f"{res.reason}；{res.summary()}）| 仅进程内生效，未修改系统时钟、未放宽行情质量门槛"
            )
        else:
            log_fn(
                f"时钟校准失败：{res.reason}；保留当前进程偏移 {res.applied_offset_s:+.3f}s"
                f"（未修改系统时钟；若本机与交易所偏差过大将按原质量门槛 fail-closed 拒开）"
            )
    return res


def maybe_resync(log_fn: Callable[[str], None] | None = None, *,
                 transport=None, sources=None) -> ClockSyncResult | None:
    """运行期间到点重同步；未启用/未到点返回 None。任何异常都不向外抛。"""
    global _LAST_SYNC_MONO, _NEXT_SYNC_MONO, _LAST_RESULT
    with _LOCK:
        cfg = dict(_CONFIG)
    if not cfg or not cfg.get("enabled"):
        return None
    if time.monotonic() < _NEXT_SYNC_MONO:
        return None
    try:
        res = _run_measure(cfg, transport=transport, sources=sources)
    except Exception as exc:  # noqa: BLE001
        res = ClockSyncResult(ok=False, applied=bool(_PATCHED),
                              applied_offset_s=float(_OFFSET_S),
                              reason=f"重同步异常: {type(exc).__name__}: {exc}")
    mono = time.monotonic()
    _LAST_SYNC_MONO = mono
    interval = max(float(cfg.get("resync_interval_s", 3600.0)), 5.0)
    _NEXT_SYNC_MONO = mono + (interval if res.ok else min(interval, 120.0))
    _LAST_RESULT = res.to_dict()
    if log_fn:
        if res.ok:
            log_fn(f"时钟重同步：进程内偏移 {res.applied_offset_s:+.3f}s（{res.reason}）")
        else:
            log_fn(f"时钟重同步失败：{res.reason}；继续使用当前进程偏移 {res.applied_offset_s:+.3f}s")
    return res


def status() -> dict[str, Any]:
    with _LOCK:
        out = {
            "enabled": bool(_CONFIG.get("enabled", False)) if _CONFIG else None,
            "patched": bool(_PATCHED),
            "offset_s": round(float(_OFFSET_S), 6),
            "last_result": _LAST_RESULT,
            "next_resync_mono": _NEXT_SYNC_MONO,
        }
    return out


def main(argv: list[str] | None = None) -> int:
    """只读诊断：测量各所时间偏移并打印，不修改系统时钟、不改变当前进程时钟。"""
    try:
        from config.console import ensure_utf8_stdout
        ensure_utf8_stdout()
    except Exception:  # noqa: BLE001
        pass
    ap = argparse.ArgumentParser(description="交易所时间偏移只读诊断（不修改系统时钟）")
    ap.add_argument("--timeout", type=float, default=4.0, help="单源请求超时秒")
    ap.add_argument("--json", action="store_true", help="输出 JSON")
    args = ap.parse_args(argv)
    try:
        from config import settings
        proxies = settings.PROXIES
        direct = bool(getattr(settings, "CLOCK_SYNC_DIRECT_FALLBACK", True))
        min_sources = int(getattr(settings, "CLOCK_SYNC_MIN_SOURCES", 2))
        max_skew = float(getattr(settings, "CLOCK_SYNC_MAX_SKEW_S", 2.0))
    except Exception:  # noqa: BLE001
        proxies, direct, min_sources, max_skew = None, True, 2, 2.0
    res = measure_offsets(timeout=args.timeout, proxies=proxies, direct_fallback=direct,
                          min_sources=min_sources, max_skew_s=max_skew)
    if args.json:
        print(json.dumps(res.to_dict(), ensure_ascii=False, indent=2))
    else:
        print(f"本机时间: {real_time():.3f}  可调偏移: {_OFFSET_S:+.3f}s（本命令不应用）")
        for s in res.samples:
            if s.ok:
                print(f"  {s.source:8s} {s.offset_s:+.3f}s  RTT {s.rtt_ms:6.0f}ms"
                      f"  代理={'是' if s.via_proxy else '否'}"
                      f"{'  内点' if s.inlier else '  离群'}")
            else:
                print(f"  {s.source:8s} 失败: {s.error}")
        print(("✓ " if res.ok else "✗ ") + res.reason)
    return 0 if res.ok else 1


if __name__ == "__main__":
    sys.exit(main())
