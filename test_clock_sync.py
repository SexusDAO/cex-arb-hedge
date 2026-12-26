"""进程内交易所时钟校准自检（全部离线 fake transport，不联网、不修改系统时钟）。

场景：
  1. 五所公开时间接口响应解析（ms/sec/us/ns、异常输入）
  2. 多源并发测量、中位数共识、离群源剔除、可用源不足/分歧保护
  3. 启动校准：仅 patch 进程内 time.time，不修改系统时钟；偏移上限过滤；失败 fail-safe 保留旧偏移
  4. 代理优先 + 直连回退（仅对成功 attempt 计时，失败源不影响共识）
  5. 周期重同步调度、禁用开关
  6. OKX 签名时间戳与账本时间使用校准后的进程时钟
"""
from __future__ import annotations

import sys
import tempfile
import time
from datetime import datetime, timezone
from types import SimpleNamespace

from config.console import ensure_utf8_stdout
from core import clock_sync


def expect(results: list[bool], title: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    mark = "✓" if cond else "✗"
    print(f"  {mark} {title}" + (f"  ({detail})" if detail else ""))


def _payload(source: str, ts: float) -> dict:
    ms = int(round(ts * 1000))
    if source == "binance":
        return {"serverTime": ms}
    if source == "bybit":
        return {"retCode": 0, "result": {"timeSecond": str(ms // 1000),
                                         "timeNano": f"{ms * 1_000_000:019d}"}, "time": ms}
    if source == "okx":
        return {"code": "0", "data": [{"ts": str(ms)}], "msg": ""}
    if source == "bitget":
        return {"code": "00000", "requestTime": ms, "data": {"serverTime": str(ms)}}
    if source == "gate":
        return {"server_time": ms}
    raise AssertionError(source)


def _source_of(url: str) -> str:
    for name, u in clock_sync.CLOCK_SOURCES.items():
        if u == url:
            return name
    raise AssertionError(f"未知 URL: {url}")


def _transport(offsets: dict[str, float], *, fail: set[str] | None = None):
    fail = fail or set()

    def fn(url: str, timeout: float, proxies: dict | None):
        name = _source_of(url)
        if name in fail:
            raise RuntimeError(f"{name} simulated failure")
        return _payload(name, clock_sync.real_time() + float(offsets.get(name, 0.0)))

    return fn


def _settings(**kw):
    base = dict(
        PROXIES=None,
        CLOCK_SYNC_ENABLED=True,
        CLOCK_SYNC_TIMEOUT_S=1.0,
        CLOCK_SYNC_MIN_SOURCES=2,
        CLOCK_SYNC_MAX_SKEW_S=2.0,
        CLOCK_SYNC_MAX_OFFSET_S=604800.0,
        CLOCK_SYNC_RESYNC_INTERVAL_S=3600.0,
        CLOCK_SYNC_DIRECT_FALLBACK=True,
    )
    base.update(kw)
    return SimpleNamespace(**base)


def scenario_parse(results: list[bool]) -> None:
    print("\n场景 1：交易所公开时间接口解析")
    clock_sync.restore_for_tests()
    base = 1_750_000_000.123
    parsed = {name: clock_sync.parse_server_time(name, _payload(name, base))
              for name in clock_sync.CLOCK_SOURCES}
    expect(results, "五所时间响应均解析为同一 Unix 秒（毫秒精度）",
           all(abs(v - int(base * 1000) / 1000.0) < 1e-9 for v in parsed.values()),
           str(parsed))
    bybit_nano = clock_sync.parse_server_time(
        "bybit", {"result": {"timeNano": "1750000000123000000"}})
    bybit_micro = clock_sync.parse_server_time(
        "bybit", {"result": {"timeMicro": "1750000000123000"}})
    bybit_sec = clock_sync.parse_server_time(
        "bybit", {"result": {"timeSecond": "1750000000"}})
    gate_sec = clock_sync.parse_server_time("gate", {"server_time": 1750000000})
    bitget_req = clock_sync.parse_server_time(
        "bitget", {"requestTime": 1750000000123, "data": {}})
    expect(results, "兼容 bybit 纳秒/微秒/秒、gate 秒、bitget requestTime 兜底",
           abs(bybit_nano - 1750000000.123) < 1e-6
           and abs(bybit_micro - 1750000000.123) < 1e-6
           and bybit_sec == 1750000000.0 and gate_sec == 1750000000.0
           and abs(bitget_req - 1750000000.123) < 1e-6,
           f"nano={bybit_nano} micro={bybit_micro} sec={bybit_sec} gate={gate_sec} bitget={bitget_req}")

    bad_cases = [
        lambda: clock_sync.parse_server_time("binance", {}),
        lambda: clock_sync.parse_server_time("binance", {"serverTime": 123}),
        lambda: clock_sync.parse_server_time("okx", {"data": []}),
        lambda: clock_sync.parse_server_time("okx", {"data": "x"}),
        lambda: clock_sync.parse_server_time("binance", []),
        lambda: clock_sync.parse_server_time("unknown", {"ts": 1750000000000}),
    ]
    raised = []
    for fn in bad_cases:
        try:
            fn()
            raised.append(False)
        except Exception:
            raised.append(True)
    expect(results, "空/非法/越界/未知来源响应均拒绝", all(raised), str(raised))


def scenario_consensus(results: list[bool]) -> None:
    print("\n场景 2：多源中位数共识、离群源剔除与保护")
    clock_sync.restore_for_tests()
    offsets = {"binance": -20.0, "bybit": -20.15, "okx": -19.9,
               "bitget": -20.05, "gate": -20.1}
    res = clock_sync.measure_offsets(transport=_transport(offsets), min_sources=2, max_skew_s=2.0)
    expect(results, "5 源约 -20s 共识：中位数接近 -20.05s，全部内点，仅测量不应用",
           res.ok and res.consensus_offset_s is not None
           and abs(res.consensus_offset_s - (-20.05)) < 0.05
           and all(s.ok and s.inlier for s in res.samples)
           and len(res.samples) == 5 and not res.applied
           and not clock_sync.is_patched() and clock_sync.offset_s() == 0.0,
           f"ok={res.ok} consensus={res.consensus_offset_s} reason={res.reason}")

    outliers = dict(offsets, gate=100.0)
    res2 = clock_sync.measure_offsets(transport=_transport(outliers), min_sources=2, max_skew_s=2.0)
    gate = next(s for s in res2.samples if s.source == "gate")
    expect(results, "单源离群 +100s 被剔除，共识仍取正常 4 源中位数",
           res2.ok and not gate.inlier and "剔除离群" in res2.reason
           and res2.consensus_offset_s is not None
           and abs(res2.consensus_offset_s - (-20.05)) < 0.05,
           f"ok={res2.ok} consensus={res2.consensus_offset_s} gate_inlier={gate.inlier} reason={res2.reason}")

    res3 = clock_sync.measure_offsets(transport=_transport(offsets, fail={"bybit", "gate", "okx"}),
                                      min_sources=2, max_skew_s=2.0)
    failed = [s for s in res3.samples if not s.ok]
    expect(results, "仅 2 源可用达到最少 2 源：成功并记录失败源",
           res3.ok and len(failed) == 3 and all(s.error for s in failed)
           and len(res3.samples) == 5,
           f"ok={res3.ok} failed={[(s.source, s.error[:24]) for s in failed]}")

    res4 = clock_sync.measure_offsets(transport=_transport(offsets, fail={"bybit", "gate", "okx", "binance"}),
                                      min_sources=2, max_skew_s=2.0)
    expect(results, "可用源不足（1<2）：失败并保留当前时钟",
           not res4.ok and res4.consensus_offset_s is None and "少于最少" in res4.reason,
           res4.reason)

    split = {"binance": -20.0, "bybit": -20.0, "okx": 20.0, "bitget": 20.0}
    res5 = clock_sync.measure_offsets(transport=_transport(split, fail={"gate"}),
                                      min_sources=2, max_skew_s=2.0)
    expect(results, "时间源分歧超过阈值（内点不足）：失败且不应用",
           not res5.ok and res5.consensus_offset_s is None and "分歧" in res5.reason,
           res5.reason)


def scenario_fail_safe(results: list[bool]) -> None:
    print("\n场景 3：启动校准仅 patch 进程内时钟；失败 fail-safe 保留原时钟")
    clock_sync.restore_for_tests()
    real_before = clock_sync.real_time()
    logs: list[str] = []
    offsets = {"binance": -20.0, "bybit": -20.1, "okx": -19.95, "bitget": -20.05, "gate": -20.0}
    res = clock_sync.bootstrap_from_settings(_settings(), log_fn=logs.append,
                                             transport=_transport(offsets))
    now1 = time.time()
    real_after = clock_sync.real_time()
    expect(results, "启动校准成功：偏移约 -20s，time.time() 仅本进程偏移",
           res.ok and res.applied and clock_sync.is_patched()
           and abs(clock_sync.offset_s() - (-20.0)) < 0.05
           and abs((now1 - real_after) - clock_sync.offset_s()) < 0.01
           and now1 < real_before - 19.0,
           f"offset={clock_sync.offset_s():.4f} now-real={now1 - real_after:.4f} "
           f"real_delta={real_after - real_before:.3f}")
    expect(results, "日志明确仅进程内生效、未修改系统时钟、未放宽行情质量门槛",
           any("时钟校准：进程内偏移" in x and "未修改系统时钟" in x
               and "未放宽行情质量门槛" in x for x in logs),
           logs[0] if logs else "")

    prev = clock_sync.offset_s()
    logs2: list[str] = []
    res_fail = clock_sync.bootstrap_from_settings(
        _settings(), log_fn=logs2.append, transport=_transport(offsets, fail=set(offsets)))
    expect(results, "全部时间源失败：fail-safe 保留当前偏移与已 patch 时钟",
           not res_fail.ok and res_fail.applied_offset_s == prev
           and clock_sync.offset_s() == prev and clock_sync.is_patched()
           and abs((time.time() - clock_sync.real_time()) - prev) < 0.01
           and any("时钟校准失败" in x and "保留当前进程偏移" in x for x in logs2),
           f"offset={clock_sync.offset_s()} logs={logs2}")

    logs3: list[str] = []
    res_disagree = clock_sync.bootstrap_from_settings(
        _settings(), log_fn=logs3.append,
        transport=_transport({"binance": -20.0, "bybit": -20.0, "okx": 20.0,
                              "bitget": 20.0}, fail={"gate"}))
    expect(results, "重同步时源分歧过大：不更新旧偏移",
           not res_disagree.ok and clock_sync.offset_s() == prev,
           f"ok={res_disagree.ok} offset={clock_sync.offset_s()} reason={res_disagree.reason}")

    logs4: list[str] = []
    res_limit = clock_sync.bootstrap_from_settings(
        _settings(CLOCK_SYNC_MAX_OFFSET_S=600.0), log_fn=logs4.append,
        transport=_transport({k: 1e6 for k in offsets}))
    over = [s for s in res_limit.samples if "超过合理上限" in s.error and not s.ok]
    expect(results, "偏移超过合理上限（604800s/600s）被拒绝并保留旧偏移",
           not res_limit.ok and len(over) == 5 and clock_sync.offset_s() == prev,
           f"over={len(over)} reason={res_limit.reason}")

    # 测量期间通过 real_time 保持真实墙钟；restore 后完全还原
    clock_sync.restore_for_tests()
    expect(results, "restore_for_tests 还原 time.time 且偏移清零",
           not clock_sync.is_patched() and clock_sync.offset_s() == 0.0
           and time.time is clock_sync._REAL_TIME,
           f"patched={clock_sync.is_patched()} offset={clock_sync.offset_s()}")


def scenario_proxy_fallback(results: list[bool]) -> None:
    print("\n场景 4：代理优先 + 失败回退直连（仅成功 attempt 计时）")
    clock_sync.restore_for_tests()
    offsets = {"binance": -20.0, "bybit": -20.1, "okx": -19.95, "bitget": -20.05, "gate": -20.0}
    proxies = {"http": "http://127.0.0.1:7890", "https": "http://127.0.0.1:7890"}
    calls: list[tuple[str, dict | None]] = []

    def tr(url: str, timeout: float, px: dict | None):
        name = _source_of(url)
        calls.append((name, px))
        if name == "gate" and px:
            raise RuntimeError("SSL EOF via proxy")
        return _payload(name, clock_sync.real_time() + offsets[name])

    res = clock_sync.measure_offsets(transport=tr, proxies=proxies, direct_fallback=True,
                                     min_sources=2, max_skew_s=2.0)
    by_name = {s.source: s for s in res.samples}
    gate_calls = [px for n, px in calls if n == "gate"]
    expect(results, "代理成功的源标记 via_proxy=True；Gate 代理两次失败后回退直连成功",
           res.ok and by_name["binance"].via_proxy and by_name["binance"].ok
           and by_name["gate"].ok and not by_name["gate"].via_proxy
           and len(gate_calls) == 3 and gate_calls[0] == proxies
           and gate_calls[1] == proxies and gate_calls[2] is None
           and all(s.inlier for s in res.samples),
           f"gate={by_name['gate']} calls={len(gate_calls)} reason={res.reason}")

    calls2: list[tuple[str, dict | None]] = []

    def tr2(url: str, timeout: float, px: dict | None):
        name = _source_of(url)
        calls2.append((name, px))
        if name == "gate" and px:
            raise RuntimeError("SSL EOF via proxy")
        return _payload(name, clock_sync.real_time() + offsets[name])

    res2 = clock_sync.measure_offsets(transport=tr2, proxies=proxies, direct_fallback=False,
                                      min_sources=2, max_skew_s=2.0)
    g2 = next(s for s in res2.samples if s.source == "gate")
    expect(results, "关闭直连回退：Gate 代理重试后仍失败；其它 4 源仍可达成共识",
           res2.ok and not g2.ok and "SSL EOF" in g2.error
           and len([1 for n, _ in calls2 if n == "gate"]) == 2
           and len([1 for n, px in calls2 if n != "gate" and px == proxies]) == 4,
           f"ok={res2.ok} gate={g2.error} attempts={len(calls2)}")


def scenario_slow_proxy_robustness(results: list[bool]) -> None:
    print("\n场景 4b：慢代理排队/高 RTT 污染防护（同源重测取最低 RTT + 高延迟源剔除）")
    clock_sync.restore_for_tests()
    orig_fast = clock_sync._FAST_RTT_MS
    orig_filter_min = clock_sync._RTT_FILTER_MIN_MS
    orig_max = clock_sync._MAX_USABLE_RTT_MS
    try:
        clock_sync._FAST_RTT_MS = 40.0
        fast_offsets = {"okx": -0.015, "bitget": -0.016, "gate": -0.014}
        calls: dict[str, int] = {}

        def tr_cold(url: str, timeout: float, px: dict | None):
            name = _source_of(url)
            calls[name] = calls.get(name, 0) + 1
            if name == "binance":
                if calls[name] == 1:
                    time.sleep(0.065)
                    return _payload(name, clock_sync.real_time() + 1.189)
                time.sleep(0.001)
                return _payload(name, clock_sync.real_time() - 0.015)
            return _payload(name, clock_sync.real_time() + fast_offsets[name])

        res = clock_sync.measure_offsets(transport=tr_cold, min_sources=2, max_skew_s=2.0)
        b = next(s for s in res.samples if s.source == "binance")
        expect(results, "冷连接首个样本 RTT 高且偏移 +1.189s：自动同源重测并取热连接低 RTT 样本（-0.015s）",
               res.ok and b.ok and calls.get("binance") == 2 and b.rtt_ms < 40.0
               and abs(b.offset_s - (-0.015)) < 0.03
               and res.consensus_offset_s is not None
               and abs(res.consensus_offset_s - (-0.015)) < 0.03,
               f"ok={res.ok} calls={calls.get('binance')} binance={b.offset_s:+.4f}s/{b.rtt_ms:.1f}ms "
               f"consensus={res.consensus_offset_s}")

        clock_sync._FAST_RTT_MS = 10.0
        clock_sync._RTT_FILTER_MIN_MS = 40.0
        clock_sync._MAX_USABLE_RTT_MS = 1000.0
        slow_calls: dict[str, int] = {}

        def tr_slow(url: str, timeout: float, px: dict | None):
            name = _source_of(url)
            slow_calls[name] = slow_calls.get(name, 0) + 1
            if name == "binance":
                time.sleep(0.065)
                return _payload(name, clock_sync.real_time() + 1.5)
            return _payload(name, clock_sync.real_time() - 0.015)

        res2 = clock_sync.measure_offsets(transport=tr_slow, min_sources=2, max_skew_s=2.0)
        b2 = next(s for s in res2.samples if s.source == "binance")
        expect(results, "单源持续高 RTT（排队 65ms，最快源≈0ms）被剔除，不参与共识",
               res2.ok and not b2.ok and "RTT" in b2.error and slow_calls.get("binance") == 3
               and res2.consensus_offset_s is not None
               and abs(res2.consensus_offset_s - (-0.015)) < 0.03,
               f"ok={res2.ok} binance_ok={b2.ok} calls={slow_calls.get('binance')} "
               f"err={b2.error} consensus={res2.consensus_offset_s}")

        clock_sync._RTT_FILTER_MIN_MS = 10.0
        clock_sync._MAX_USABLE_RTT_MS = 50.0

        def tr_all_slow(url: str, timeout: float, px: dict | None):
            name = _source_of(url)
            time.sleep(0.065)
            return _payload(name, clock_sync.real_time() + 2.0)

        res3 = clock_sync.measure_offsets(transport=tr_all_slow, min_sources=2, max_skew_s=2.0)
        expect(results, "所有源 RTT 均超过可用上限：失败且不应用（fail-safe 保留原时钟）",
               not res3.ok and res3.consensus_offset_s is None and "少于最少" in res3.reason,
               res3.reason)

        clock_sync._RTT_FILTER_MIN_MS = 400.0
        clock_sync._MAX_USABLE_RTT_MS = 1000.0
        flaky_calls: dict[str, int] = {}

        def tr_flaky(url: str, timeout: float, px: dict | None):
            name = _source_of(url)
            flaky_calls[name] = flaky_calls.get(name, 0) + 1
            if name == "okx" and flaky_calls[name] == 1:
                raise TimeoutError("cold proxy timeout")
            return _payload(name, clock_sync.real_time() - 0.015)

        res4 = clock_sync.measure_offsets(transport=tr_flaky, min_sources=2, max_skew_s=2.0)
        o4 = next(s for s in res4.samples if s.source == "okx")
        expect(results, "冷代理首次超时：同源重试一次后成功，不直接丢弃该源",
               res4.ok and o4.ok and flaky_calls.get("okx") == 2
               and abs(o4.offset_s - (-0.015)) < 0.03,
               f"ok={res4.ok} okx_calls={flaky_calls.get('okx')} okx={o4.offset_s:+.4f}s")
    finally:
        clock_sync._FAST_RTT_MS = orig_fast
        clock_sync._RTT_FILTER_MIN_MS = orig_filter_min
        clock_sync._MAX_USABLE_RTT_MS = orig_max
        clock_sync.restore_for_tests()


def scenario_schedule(results: list[bool]) -> None:
    print("\n场景 5：周期重同步调度与禁用开关")
    clock_sync.restore_for_tests()
    offsets = {"binance": -20.0, "bybit": -20.1, "okx": -19.95, "bitget": -20.05, "gate": -20.0}
    logs: list[str] = []
    res = clock_sync.bootstrap_from_settings(_settings(CLOCK_SYNC_RESYNC_INTERVAL_S=3600.0),
                                             log_fn=logs.append, transport=_transport(offsets))
    calls: list[str] = []

    def tr2(url: str, timeout: float, px: dict | None):
        calls.append(url)
        return _payload(_source_of(url), clock_sync.real_time() - 25.0)

    r_none = clock_sync.maybe_resync(log_fn=logs.append, transport=tr2)
    expect(results, "未到重同步时间：maybe_resync 直接返回 None 且不发请求",
           res.ok and r_none is None and not calls,
           f"next={clock_sync.status()['next_resync_mono']} calls={len(calls)}")

    clock_sync._NEXT_SYNC_MONO = 0.0
    logs2: list[str] = []
    r_due = clock_sync.maybe_resync(log_fn=logs2.append, transport=tr2)
    expect(results, "到点重同步：测量并更新进程偏移到新值，记录重同步日志",
           r_due is not None and r_due.ok and len(calls) == 5
           and abs(clock_sync.offset_s() - (-25.0)) < 0.05
           and any("时钟重同步：进程内偏移" in x for x in logs2)
           and clock_sync.status()["next_resync_mono"] > time.monotonic(),
           f"offset={clock_sync.offset_s():.4f} logs={logs2} calls={len(calls)}")

    clock_sync.restore_for_tests()
    logs3: list[str] = []
    r_off = clock_sync.bootstrap_from_settings(_settings(CLOCK_SYNC_ENABLED=False),
                                               log_fn=logs3.append, transport=_transport(offsets))
    expect(results, "CLOCK_SYNC_ENABLED=false：禁用校准、不联网、不 patch，maybe_resync 返回 None",
           not r_off.enabled and not r_off.ok and not clock_sync.is_patched()
           and clock_sync.offset_s() == 0.0
           and any("时钟校准：已禁用" in x for x in logs3)
           and clock_sync.maybe_resync() is None,
           f"enabled={r_off.enabled} patched={clock_sync.is_patched()}")
    clock_sync.restore_for_tests()
    expect(results, "未初始化配置时 maybe_resync 不联网直接返回 None",
           clock_sync.maybe_resync() is None, "")
    from config import settings as prod_settings
    expect(results, "生产配置默认重同步间隔 ≤ 300s（防止本机时钟漂移触发签名时间戳拒单）",
           0 < float(prod_settings.CLOCK_SYNC_RESYNC_INTERVAL_S) <= 300.0,
           f"interval={prod_settings.CLOCK_SYNC_RESYNC_INTERVAL_S}")


def scenario_okx_and_ledger(results: list[bool]) -> None:
    print("\n场景 6：OKX 签名时间戳与账本时间跟随进程校准时钟")
    clock_sync.restore_for_tests()
    clock_sync.apply_offset(-20.0)
    try:
        from executor.clients.okx import OkxClient
        ts_txt = OkxClient._timestamp()
        okx_epoch = datetime.strptime(ts_txt, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
            tzinfo=timezone.utc).timestamp()
        real_now = clock_sync.real_time()
        expect(results, "OKX _timestamp() 基于校准后的 time.time()（比本机墙钟慢约 20s）",
               abs(okx_epoch - time.time()) < 1.0
               and abs((okx_epoch - real_now) - (-20.0)) < 1.5
               and ts_txt.endswith("Z"),
               f"ts={ts_txt} okx-real={okx_epoch - real_now:+.3f}s")

        from signals.listener import PollResult
        pr = PollResult()
        expect(results, "PollResult.ts 默认时间也运行时取校准后的 time.time()",
               abs(float(pr.ts) - (real_now - 20.0)) < 1.5,
               f"pr.ts-real={float(pr.ts) - real_now:+.3f}s")

        from core.ledger import AuditLedger
        with tempfile.TemporaryDirectory() as tmp:
            ledger = AuditLedger(tmp, enabled=True, backup_interval_s=999999.0)
            ev = ledger.append_event("clock_sync_test", {"x": 1})
            ev2 = ledger.append_event("clock_sync_test", {"x": 2}, ts=real_now)
            expect(results, "AuditLedger 默认时钟在运行时取 time.time（写入时间校准偏移，显式 ts 不受影响）",
                   ev is not None and ev2 is not None
                   and abs(float(ev["ts"]) - (real_now - 20.0)) < 1.5
                   and abs(float(ev2["ts"]) - real_now) < 1e-3,
                   f"ev_ts-real={float(ev['ts']) - real_now:+.3f}s ev2_ts={ev2['ts']}")
    finally:
        clock_sync.restore_for_tests()


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    try:
        for fn in (scenario_parse, scenario_consensus, scenario_fail_safe,
                   scenario_proxy_fallback, scenario_slow_proxy_robustness,
                   scenario_schedule, scenario_okx_and_ledger):
            fn(results)
    finally:
        clock_sync.restore_for_tests()
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
