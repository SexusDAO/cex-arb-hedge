"""工作流维护自检：异常隔离、心跳诊断、维护模式、有限轮次后自动维护、退出告警与参数。

全离线：假时钟 + 纸面客户端 + 合成信号源，不联网、不下真单；run_forever 用最小 sleep 加速。
"""
from __future__ import annotations

import json
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.ledger import AuditLedger
from engine import _parse_args
from test_engine import (BASE_T, Clock, build_engine, expect, is_flat, make_opp, make_quote,
                         total_calls)


class FakeAlerts:
    def __init__(self) -> None:
        self.items: list[tuple[str, str, str]] = []
        self.enabled = True

    def notify(self, text: str, *, key: str = "", level: str = "WARN", force: bool = False) -> bool:
        self.items.append((key, level, text))
        return True

    def describe(self) -> str:
        return "fake"

    def close(self, timeout: float = 2.0) -> None:
        pass


@contextmanager
def settings_override(**kw):
    old = {k: getattr(settings, k) for k in kw}
    try:
        for k, v in kw.items():
            setattr(settings, k, v)
        yield
    finally:
        for k, v in old.items():
            setattr(settings, k, v)


def _attach(tmp: str, eng):
    hb = Path(tmp) / "state_heartbeat.json"
    eng.heartbeat_path = hb
    eng.ledger = AuditLedger(Path(tmp), enabled=True, backup_interval_s=0)
    alerts = FakeAlerts()
    eng.alerts = alerts
    return hb, alerts


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _events(tmp: str) -> list[dict]:
    p = Path(tmp) / "trade_events.jsonl"
    if not p.exists():
        return []
    return [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines() if line.strip()]


def _event_types(tmp: str, etype: str) -> list[dict]:
    return [e for e in _events(tmp) if e.get("type") == etype]


def _alert_keys(alerts: FakeAlerts) -> list[str]:
    return [k for k, _, _ in alerts.items]


def _open_a(eng, src, clock, *, coin: str = "A"):
    src.opps = [make_opp(coin, "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
    src.quotes = {coin: [make_quote(coin, [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
    return eng.run_once()


def _flip_a_quotes():
    return {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", -1.0, 1.0)])]}


# ====================================================================== A
def scenario_run_once_error_isolation(results: list[bool]) -> None:
    print("\n工作流 A：run_once 异常隔离（不退出、重试、审计/告警，成功后恢复）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        orig = eng.run_once
        calls = {"n": 0}

        def flaky():
            calls["n"] += 1
            if calls["n"] <= 2:
                raise RuntimeError(f"boom-run-{calls['n']}")
            return orig()

        eng.run_once = flaky
        raised = False
        try:
            with settings_override(MONITOR_INTERVAL_S=0.1):
                eng.run_forever(iterations=3, interval=0.02)
        except Exception as exc:  # noqa: BLE001
            raised = True
            print("  unexpected raise:", exc)
        expect(results, "run_once 连续抛异常不穿透主循环，恢复后完成剩余轮次并正常退出",
               raised is False and calls["n"] >= 5 and not store.halted,
               f"raised={raised} calls={calls['n']}")
        expect(results, "日志记录异常隔离与连续异常次数",
               any("执行异常（已隔离，引擎不退出，继续维护" in l and "boom-run-1" in l for l in logs)
               and any("连续异常 2 次" in l and "boom-run-2" in l for l in logs),
               str([l for l in logs if "异常" in l][:3]))
        errs = _event_types(tmp, "ENGINE_ERROR")
        expect(results, "审计账本记录 2 条 ENGINE_ERROR（phase=run_once，含连续次数与持仓数）",
               len(errs) == 2 and all(e["data"].get("phase") == "run_once" for e in errs)
               and [e["data"].get("consecutive_errors") for e in errs] == [1, 2]
               and errs[0]["data"].get("open_positions") == 0,
               str([e["data"] for e in errs]))
        expect(results, "异常告警仅首次强制发送 CRITICAL（key=engine-error-run-once）",
               _alert_keys(alerts).count("engine-error-run-once") == 1
               and alerts.items[0][1] == "CRITICAL"
               and "boom-run-1" in alerts.items[0][2],
               str(alerts.items))
        data = _read_json(hb)
        need = {"pid", "running", "started_wall_ts", "wall_ts", "ts", "mode", "cycle",
                "exit_reason", "state", "halted", "maintain_only", "open_positions", "positions",
                "last_cycle_ts", "last_guard_ts", "consecutive_errors", "last_error",
                "last_error_ts"}
        expect(results, "心跳文件字段完整：已停止、exit_reason=iterations_done、记录最后错误",
               need.issubset(data.keys()) and data["running"] is False and data["mode"] == "stopped"
               and data["exit_reason"] == "iterations_done" and data["cycle"] >= 3
               and data["consecutive_errors"] == 0 and "boom-run-2" in data["last_error"]
               and data["open_positions"] == 0,
               f"cycle={data['cycle']} exit={data['exit_reason']} err={data['last_error']}")


# ====================================================================== B
def scenario_guard_error_isolation(results: list[bool]) -> None:
    print("\n工作流 B：5s 巡检 guard 异常隔离 + 强制退出仍有持仓告警/审计")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        _open_a(eng, src, clock)
        orig_guard = eng.run_guard_once
        calls = {"g": 0}

        def flaky_guard(now=None):
            calls["g"] += 1
            if calls["g"] in (2, 3):
                raise RuntimeError(f"boom-guard-{calls['g']}")
            return orig_guard(now)

        eng.run_guard_once = flaky_guard
        eng.exit_after_iterations = True
        raised = False
        try:
            with settings_override(MONITOR_INTERVAL_S=0.1):
                eng.run_forever(iterations=2, interval=0.35)
        except Exception as exc:  # noqa: BLE001
            raised = True
            print("  unexpected raise:", exc)
        expect(results, "guard 连续抛异常不穿透主循环，后续巡检继续执行并完成轮次",
               raised is False and calls["g"] >= 6, f"raised={raised} guard_calls={calls['g']}")
        expect(results, "日志记录巡检异常隔离（连续异常 2 次）",
               any("持仓巡检异常（已隔离，下一拍继续巡检维护" in l and "boom-guard-2" in l for l in logs)
               and any("连续异常 2 次" in l for l in logs),
               str([l for l in logs if "巡检异常" in l][:3]))
        errs = _event_types(tmp, "ENGINE_ERROR")
        expect(results, "审计账本记录 guard_once 异常 2 条；告警 key=engine-error-guard-once",
               len(errs) == 2 and all(e["data"].get("phase") == "guard_once" for e in errs)
               and _alert_keys(alerts).count("engine-error-guard-once") == 1,
               f"errs={len(errs)} alerts={_alert_keys(alerts)}")
        stops = _event_types(tmp, "ENGINE_STOP_WITH_POSITIONS")
        expect(results, "强制退出仍有持仓：日志/审计/CRITICAL 告警（reason=exit_after_iterations）",
               any("! 引擎退出时仍有 1 个持仓未被维护" in l for l in logs)
               and len(stops) == 1 and stops[0]["data"].get("reason") == "exit_after_iterations"
               and stops[0]["data"].get("positions", [{}])[0].get("coin") == "A"
               and ("stop-with-positions", "CRITICAL") in [(k, lv) for k, lv, _ in alerts.items]
               and len(store.positions) == 1,
               f"stops={len(stops)} alerts={alerts.items}")
        data = _read_json(hb)
        expect(results, "心跳停止并保留持仓数 1、exit_reason=exit_after_iterations",
               data["running"] is False and data["exit_reason"] == "exit_after_iterations"
               and data["open_positions"] == 1 and data["positions"][0]["coin"] == "A",
               f"exit={data['exit_reason']} open={data['open_positions']}")


# ====================================================================== C
def scenario_auto_maintain_then_flat(results: list[bool]) -> None:
    print("\n工作流 C：--iterations 用完后仍有持仓 → 自动进入维护模式 → 翻转平仓清零后退出")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        orig = eng.run_once
        calls = {"n": 0}
        hb_during: dict = {}

        def wrapped():
            calls["n"] += 1
            if calls["n"] == 2:
                hb_during.update(_read_json(hb))
                src.opps = []
                src.quotes = _flip_a_quotes()
            return orig()

        eng.run_once = wrapped
        with settings_override(MONITOR_INTERVAL_S=0.1):
            eng.run_forever(iterations=1, interval=0.02)
        expect(results, "轮次到达仍有持仓：自动进入维护模式（日志/审计/告警）",
               any("自动进入维护模式" in l and "禁止新开空仓" in l for l in logs)
               and len(_event_types(tmp, "MAINTAIN_MODE")) == 1
               and _event_types(tmp, "MAINTAIN_MODE")[0]["data"].get("reason")
               == "iterations_done_with_positions"
               and ("maintain-mode", "WARN") in [(k, lv) for k, lv, _ in alerts.items],
               str([l for l in logs if "维护模式" in l]))
        expect(results, "维护模式运行中：心跳显示 running/maintain_only/持仓 A",
               hb_during.get("running") is True and hb_during.get("maintain_only") is True
               and hb_during.get("open_positions") == 1
               and hb_during.get("positions", [{}])[0].get("coin") == "A",
               str({k: hb_during.get(k) for k in ("running", "mode", "maintain_only", "open_positions")}))
        expect(results, "维护模式下一轮检测到资费翻转 → 平掉 A（不新开仓）→ 持仓清零退出",
               calls["n"] == 2 and len(store.positions) == 0 and is_flat(clients)
               and len(store.trades) == 1 and "资费翻转为亏损" in store.trades[0].get("reason", "")
               and store.daily.get("opens") == 1
               and any("维护模式：持仓已清零，退出" in l for l in logs),
               f"calls={calls['n']} positions={len(store.positions)} trades={len(store.trades)} "
               f"daily={store.daily}")
        data = _read_json(hb)
        expect(results, "心跳最终停止：exit_reason=maintain_flat，maintain_only=True",
               data["running"] is False and data["mode"] == "stopped"
               and data["exit_reason"] == "maintain_flat" and data["maintain_only"] is True
               and data["open_positions"] == 0 and data["cycle"] >= 2,
               f"cycle={data['cycle']} exit={data['exit_reason']} mode={data['mode']}")


# ====================================================================== D
def scenario_exit_after_iterations(results: list[bool]) -> None:
    print("\n工作流 D：--exit-after-iterations / MAINTAIN_AFTER_ITERATIONS=false 强制退出并告警（幂等）")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        _open_a(eng, src, clock)
        eng.exit_after_iterations = True
        with settings_override(MONITOR_INTERVAL_S=0.1):
            eng.run_forever(iterations=1, interval=0.01)
        stops = _event_types(tmp, "ENGINE_STOP_WITH_POSITIONS")
        data = _read_json(hb)
        expect(results, "exit_after_iterations：即使仍有持仓也立即退出，保留仓位并显著告警",
               len(store.positions) == 1 and len(stops) == 1
               and stops[0]["data"].get("reason") == "exit_after_iterations"
               and data["running"] is False and data["exit_reason"] == "exit_after_iterations"
               and data["open_positions"] == 1
               and any("! 引擎退出时仍有 1 个持仓未被维护" in l for l in logs)
               and ("stop-with-positions", "CRITICAL") in [(k, lv) for k, lv, _ in alerts.items],
               f"pos={len(store.positions)} exit={data['exit_reason']} alerts={_alert_keys(alerts)}")
        logs_before = len(logs)
        alerts_before = len(alerts.items)
        eng._report_stop_with_positions("duplicate-call")
        expect(results, "退出持仓告警幂等：重复调用不再重复日志/审计/告警",
               len(logs) == logs_before and len(alerts.items) == alerts_before
               and len(_event_types(tmp, "ENGINE_STOP_WITH_POSITIONS")) == 1,
               f"logs+{len(logs) - logs_before} alerts+{len(alerts.items) - alerts_before}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        _open_a(eng, src, clock)
        with settings_override(MAINTAIN_AFTER_ITERATIONS=False, MONITOR_INTERVAL_S=0.1):
            eng.run_forever(iterations=1, interval=0.01)
        data = _read_json(hb)
        expect(results, "MAINTAIN_AFTER_ITERATIONS=false：轮次用完不进入维护模式，直接告警退出",
               not any("自动进入维护模式" in l for l in logs)
               and len(store.positions) == 1 and len(_event_types(tmp, "ENGINE_STOP_WITH_POSITIONS")) == 1
               and data["running"] is False and data["exit_reason"] == "exit_after_iterations"
               and ("stop-with-positions", "CRITICAL") in [(k, lv) for k, lv, _ in alerts.items],
               f"pos={len(store.positions)} exit={data['exit_reason']}")


# ====================================================================== E
def scenario_maintain_only(results: list[bool]) -> None:
    print("\n工作流 E：--maintain-only 仅维护现有持仓（无仓即退 / 有仓巡检+盯市直到清零 / 过滤新开仓）")
    # E1：无持仓立即退出
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        eng.maintain_only = True
        eng.run_forever(iterations=None, interval=0.01)
        data = _read_json(hb)
        expect(results, "维护模式且无持仓：立即退出（不启动空转）",
               any("维护模式：当前无持仓，无需维护，退出" in l for l in logs)
               and data["running"] is False and data["exit_reason"] == "maintain_flat"
               and data["cycle"] == 0 and data["maintain_only"] is True,
               f"cycle={data['cycle']} exit={data['exit_reason']}")

    # E2：有持仓进入维护模式，翻转后平仓清零退出
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        _open_a(eng, src, clock)
        eng.maintain_only = True
        orig = eng.run_once
        calls = {"n": 0}

        def wrapped():
            calls["n"] += 1
            if calls["n"] == 1:
                src.opps = []
                src.quotes = _flip_a_quotes()
            return orig()

        eng.run_once = wrapped
        with settings_override(MONITOR_INTERVAL_S=0.1):
            eng.run_forever(iterations=None, interval=0.02)
        data = _read_json(hb)
        expect(results, "维护模式有持仓：日志说明 + 盯市检测翻转平仓 + 清零退出",
               any("维护模式：仅维护 1 个现有持仓" in l and "禁止新开空仓" in l for l in logs)
               and calls["n"] == 1 and len(store.positions) == 0 and is_flat(clients)
               and len(store.trades) == 1 and "资费翻转为亏损" in store.trades[0].get("reason", "")
               and any("维护模式：持仓已清零，退出" in l for l in logs)
               and data["running"] is False and data["exit_reason"] == "maintain_flat",
               f"calls={calls['n']} positions={len(store.positions)} exit={data['exit_reason']}")

    # E3：维护模式下 run_once 过滤 OPEN 动作并记录跳过
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.maintain_only = True
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        calls0 = total_calls(clients)
        out = eng.run_once()
        act = out["actions"][0]
        expect(results, "维护模式下 run_once 跳过 OPEN：不下单、不开仓，动作改为 NONE 说明",
               act.type == "NONE" and "维护模式：跳过新开仓，仅维护现有持仓" in act.reason
               and len(store.positions) == 0 and total_calls(clients) == calls0
               and any("维护模式：跳过 1 个新开仓动作（只维护现有持仓，不开新仓）" in l for l in logs),
               f"{act.type} {act.reason}")


# ====================================================================== F
def scenario_stale_startup_warning_and_status(results: list[bool]) -> None:
    print("\n工作流 F：启动维护状态检查（无心跳/上次退出/心跳过期/新鲜正常）+ status_report")
    # F1：有持仓但无心跳文件
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        _open_a(eng, src, clock)
        rep0 = eng.heartbeat_report()
        st = eng.status_report()
        expect(results, "无心跳文件+有持仓：heartbeat_report 给失维护告警，status_report 含心跳/维护段",
               rep0["exists"] is False and rep0["stale"] is True and rep0["open_positions"] == 1
               and "未发现引擎心跳文件" in rep0["warning"]
               and st["heartbeat"]["exists"] is False
               and st["maintenance"]["open_positions"] == 1
               and st["maintenance"]["heartbeat_stale"] is True
               and "未发现引擎心跳文件" in st["maintenance"]["warning"]
               and st["maintenance"]["maintain_only"] is False
               and st["maintenance"]["exit_after_iterations"] is False,
               f"rep={rep0.get('warning')} maint={st.get('maintenance')}")
        msg = eng.check_stale_maintenance_on_start()
        evs = _event_types(tmp, "STALE_MAINTENANCE_ON_START")
        expect(results, "启动检查：无心跳+有持仓 → 显著告警/审计/告警通知（立即恢复 5s 巡检）",
               "未发现上次引擎心跳文件" in msg and "立即恢复 5s 巡检维护" in msg
               and any("启动检查" in l for l in logs)
               and len(evs) == 1 and evs[0]["data"]["heartbeat"]["exists"] is False
               and evs[0]["data"]["positions"][0]["coin"] == "A"
               and ("stale-maintenance", "WARN") in [(k, lv) for k, lv, _ in alerts.items],
               msg)

        # F2：上次进程已退出（running=False）
        eng._heartbeat_write(running=False, mode="stopped", exit_reason="iterations_done")
        msg2 = eng.check_stale_maintenance_on_start()
        expect(results, "启动检查：上次进程已退出仍有持仓 → 告警（含上次进程已退出）",
               "上次进程已退出" in msg2 and "立即恢复 5s 巡检维护" in msg2
               and len(_event_types(tmp, "STALE_MAINTENANCE_ON_START")) == 2,
               msg2)

        # F3：心跳卡住超过阈值（running=True 但 wall_ts 过期）
        hb.write_text(json.dumps({
            "pid": 123, "running": True, "wall_ts": time.time() - 120.0,
            "open_positions": 1, "mode": "guard", "ts": BASE_T,
        }, ensure_ascii=False), encoding="utf-8")
        rep3 = eng.heartbeat_report()
        msg3 = eng.check_stale_maintenance_on_start()
        expect(results, "启动检查：心跳超阈值 → stale 且告警包含心跳停止时长/阈值",
               rep3["exists"] is True and rep3["running"] is True and rep3["stale"] is True
               and rep3["age_s"] is not None and rep3["age_s"] >= 100.0
               and "心跳已停止" in rep3["warning"] and "持仓可能未被巡检维护" in rep3["warning"]
               and "心跳已停止" in msg3 and "阈值" in msg3,
               f"age={rep3.get('age_s')} warn={rep3.get('warning')}")

        # F4：新鲜运行中的心跳且持仓一致 → 不告警
        eng._heartbeat_write(running=True, mode="guard")
        rep4 = eng.heartbeat_report()
        msg4 = eng.check_stale_maintenance_on_start()
        st4 = eng.status_report()
        expect(results, "心跳新鲜且持仓一致：不告警；status_report 维护段正常",
               rep4["exists"] is True and rep4["running"] is True and rep4["stale"] is False
               and rep4["warning"] == "" and msg4 == ""
               and len(_event_types(tmp, "STALE_MAINTENANCE_ON_START")) == 3
               and st4["heartbeat"]["stale"] is False
               and st4["maintenance"]["heartbeat_stale"] is False
               and st4["maintenance"]["warning"] == "",
               f"stale={rep4.get('stale')} warn={rep4.get('warning')!r} msg={msg4!r}")

        # F5：心跳记录持仓数与账本不一致 → 提示
        eng._heartbeat_write(running=True, mode="guard")
        d = _read_json(hb)
        d["open_positions"] = 0
        hb.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
        rep5 = eng.heartbeat_report()
        expect(results, "心跳与账本持仓数不一致 → 给出不一致提示",
               "不一致" in rep5["warning"] and rep5["stale"] is False,
               rep5["warning"])

    # F6：无持仓 / 已停机时不告警
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        _attach(tmp, eng)
        expect(results, "无持仓时启动检查不告警",
               eng.check_stale_maintenance_on_start() == ""
               and _event_types(tmp, "STALE_MAINTENANCE_ON_START") == [])
        _open_a(eng, src, clock)
        store.halted = True
        store.halt_reason = "test-halt"
        expect(results, "已停机（halted）时启动检查不重复告警",
               eng.check_stale_maintenance_on_start() == ""
               and _event_types(tmp, "STALE_MAINTENANCE_ON_START") == [])


# ====================================================================== G
def scenario_halted_loop_exits(results: list[bool]) -> None:
    print("\n工作流 G：停机(halted)时主循环立即退出，不进入维护模式")
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        _open_a(eng, src, clock)
        store.halted = True
        store.halt_reason = "halo-test"
        with settings_override(MONITOR_INTERVAL_S=0.1):
            eng.run_forever(iterations=None, interval=0.01)
        data = _read_json(hb)
        expect(results, "halted：run_forever 当轮退出，exit_reason=halted，不触发维护模式/退出持仓告警",
               not any("自动进入维护模式" in l for l in logs)
               and any("引擎已停机：人工排查后加 --clear-halt 再启动" in l for l in logs)
               and data["running"] is False and data["exit_reason"] == "halted"
               and data["open_positions"] == 1 and len(store.positions) == 1
               and _event_types(tmp, "MAINTAIN_MODE") == []
               and _event_types(tmp, "ENGINE_STOP_WITH_POSITIONS") == [],
               f"exit={data['exit_reason']} pos={len(store.positions)}")


# ====================================================================== I
def scenario_flat_idle_scan_and_nofill_cooldown(results: list[bool]) -> None:
    print("\n工作流 I：空仓常驻扫描（idle 心跳/持续轮次）+ 开仓 NO_FILL 不退出、冷却期不重复挂单")
    from executor.scale_in import ScaledHedgeExecutor

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        eng.scaled = ScaledHedgeExecutor(clients, batches=1, retries=0, pause_s=0.0,
                                         no_fill_wait_s=0.0, logger=lambda *_: None)
        for c in clients.values():
            c.fail_limit = True
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        orig = eng.run_once
        calls = {"n": 0}
        idle_seen: list[dict] = []
        orig_hb_write = eng._heartbeat_write

        def hb_wrap(*, running: bool = True, mode: str = "cycle", exit_reason: str = "") -> None:
            orig_hb_write(running=running, mode=mode, exit_reason=exit_reason)
            if mode == "idle":
                idle_seen.append(_read_json(hb))

        eng._heartbeat_write = hb_wrap

        class StopLoop(BaseException):
            pass

        def wrapped():
            calls["n"] += 1
            if calls["n"] >= 4:
                raise StopLoop()
            return orig()

        eng.run_once = wrapped
        raised_stop = False
        with settings_override(MONITOR_INTERVAL_S=0.05, OPEN_FAIL_COOLDOWN_MIN=5.0):
            try:
                eng.run_forever(iterations=None, interval=0.15)
            except StopLoop:
                raised_stop = True
        data = _read_json(hb)
        failed = _event_types(tmp, "OPEN_FAILED")
        expect(results, "空仓 + NO_FILL 后常驻循环继续跑多轮（不退出、不停机、无仓位）",
               raised_stop and calls["n"] == 4 and data["cycle"] == 4
               and not store.halted and len(store.positions) == 0
               and is_flat(clients) and data["open_positions"] == 0
               and sum(1 for l in logs if "===== 第 " in l) >= 4,
               f"calls={calls['n']} cycle={data['cycle']} halted={store.halted} pos={len(store.positions)}")
        expect(results, "空仓等待下一轮扫描期间持续写 idle 心跳（running=true，mode=idle，多轮均有）",
               len(idle_seen) >= 2
               and {h.get("cycle") for h in idle_seen} >= {1, 2}
               and all(h.get("running") is True and h.get("mode") == "idle"
                       and h.get("open_positions") == 0 and h.get("halted") is False
                       for h in idle_seen),
               str([(h.get("cycle"), h.get("mode"), h.get("running")) for h in idle_seen]))
        expect(results, "NO_FILL 仅记录一次 OPEN_FAILED（含 IOC 自动撤销明细/5min 冷却/重试时间），冷却期内扫描不再重复挂单",
               len(failed) == 1 and failed[0]["data"].get("state") == "NO_FILL"
               and "IOC 未成交单均已自动撤销" in failed[0]["data"].get("detail", "")
               and failed[0]["data"].get("cooldown_min") == 5.0
               and abs(float(failed[0]["data"].get("retry_not_before_ts", 0)) - (BASE_T + 300.0)) < 1e-6
               and total_calls(clients) == 2 and len(clients["binance"].calls) == 1
               and len(clients["bybit"].calls) == 1
               and any("空仓继续扫描其它机会，冷却到期后按最新盘口重新评估" in l for l in logs),
               f"failed={[(f['data'].get('state'), f['data'].get('detail'), f['data'].get('cooldown_min'), f['data'].get('retry_not_before_ts')) for f in failed]} "
               f"calls={total_calls(clients)}")
        expect(results, "收到停止信号后心跳落盘 running=false/exit_reason=finished，未误报停机",
               data["running"] is False and data["exit_reason"] == "finished"
               and data["halted"] is False and data["consecutive_errors"] == 0,
               f"exit={data['exit_reason']} halted={data['halted']} err={data['consecutive_errors']}")

    # 冷却期内继续寻找其它币种机会；冷却到期后原币种按最新盘口重新参与开仓
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        eng.scaled = ScaledHedgeExecutor(clients, batches=1, retries=0, pause_s=0.0,
                                         no_fill_wait_s=0.0, logger=lambda *_: None)
        for c in clients.values():
            c.fail_limit = True
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        with settings_override(OPEN_FAIL_COOLDOWN_MIN=5.0):
            eng.run_once()
            cd_until = store.cooldowns.get("A")
            c0 = total_calls(clients)
            clock.advance(200.0)   # 仍在 A 的 5 分钟冷却内
            for c in clients.values():
                c.fail_limit = False
            src.opps = [
                make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
                make_opp("B", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
            ]
            src.quotes["B"] = [make_quote("B", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]
            eng.run_once()
            expect(results, "A 冷却期内仍扫描其它机会：B 正常建仓，A 不重复挂单",
                   cd_until is not None and abs(cd_until - (BASE_T + 300.0)) < 1e-6
                   and len(store.positions) == 1 and store.positions[0].coin == "B"
                   and store.in_cooldown("A", clock.now())
                   and len(_event_types(tmp, "OPEN_FAILED")) == 1,
                   f"cooldown_until={cd_until} pos={[p.coin for p in store.positions]} "
                   f"calls={c0}->{total_calls(clients)}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        hb, alerts = _attach(tmp, eng)
        eng.scaled = ScaledHedgeExecutor(clients, batches=1, retries=0, pause_s=0.0,
                                         no_fill_wait_s=0.0, logger=lambda *_: None)
        for c in clients.values():
            c.fail_limit = True
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        with settings_override(OPEN_FAIL_COOLDOWN_MIN=5.0):
            eng.run_once()
            expect(results, "首次开仓失败：A 进入 5 分钟冷却，无仓位",
                   store.in_cooldown("A", clock.now()) and len(store.positions) == 0
                   and abs(float(store.cooldowns.get("A", 0.0)) - (BASE_T + 300.0)) < 1e-6,
                   f"cooldown={store.cooldowns.get('A')} pos={len(store.positions)}")
            clock.advance(299.0)
            c_before = total_calls(clients)
            eng.run_once()
            expect(results, "冷却未到期（+299s）：A 仍被过滤，不重新挂单",
                   len(store.positions) == 0 and total_calls(clients) == c_before
                   and len(_event_types(tmp, "OPEN_FAILED")) == 1,
                   f"pos={len(store.positions)} calls={c_before}->{total_calls(clients)}")
            clock.advance(2.0)  # +301s，冷却到期
            for c in clients.values():
                c.fail_limit = False
            eng.run_once()
            expect(results, "冷却到期（+301s）：按最新盘口重新评估并成功开仓 A",
                   len(store.positions) == 1 and store.positions[0].coin == "A"
                   and not store.in_cooldown("A", clock.now())
                   and not is_flat(clients)
                   and len(_event_types(tmp, "OPEN_FAILED")) == 1,
                   f"pos={[p.coin for p in store.positions]} cooldown={store.in_cooldown('A', clock.now())}")


# ====================================================================== H
def scenario_parse_args(results: list[bool]) -> None:
    print("\n工作流 H：命令行参数解析（--maintain-only / --exit-after-iterations）")
    a = _parse_args(["--maintain-only", "--exit-after-iterations", "--iterations", "2"])
    b = _parse_args([])
    expect(results, "新参数正确解析，默认关闭且 --iterations 默认 0",
           a.maintain_only is True and a.exit_after_iterations is True and a.iterations == 2
           and b.maintain_only is False and b.exit_after_iterations is False and b.iterations == 0,
           f"a=({a.maintain_only},{a.exit_after_iterations},{a.iterations}) "
           f"b=({b.maintain_only},{b.exit_after_iterations},{b.iterations})")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_run_once_error_isolation, scenario_guard_error_isolation,
               scenario_auto_maintain_then_flat, scenario_exit_after_iterations,
               scenario_maintain_only, scenario_stale_startup_warning_and_status,
               scenario_halted_loop_exits, scenario_flat_idle_scan_and_nofill_cooldown,
               scenario_parse_args):
        fn(results)
    print(f"\n{'=' * 88}\n工作流维护自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
