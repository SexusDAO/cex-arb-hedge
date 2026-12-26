"""QQ 群通知（core/qq_notify + engine 钩子）与 qq_bridge 桥接离线自检。

全离线：纸面 PaperClient + 假时钟 + 假 QQ API，不联网、不下真单、不打印任何凭据。
覆盖：
  A. 消息格式化（开仓 / 平仓 / 失败 / 战报）
  B. 引擎事件钩子：开仓 +60s、轮换平仓 + 开新仓、开仓失败即时、预检拒绝不推、告警转发
  C. 8h 战报：资费/价差分账、已实现+浮动分开、交易所资金费流水与本地回退、失败复盘、窗口去重/跳过/首启不补发
  D. 命令：/help /status /report /gather /pause /resume（权限、/pause 平仓+核验+归拢到币安、保持暂停、失败告警）
  E. 桥接：outbox 到期发送/被动回复+超限回退/主动频控/永久错误死信/瞬时重试/去重；@事件命令转发与权限；心跳离线/恢复与战报缺失告警；QQApi token/错误码
"""
from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path

import test_engine as te
from config import settings
from config.console import ensure_utf8_stdout
from core.alerts import AlertManager
from core.ledger import AuditLedger
from core.policy import RotationPolicy
from core.qq_notify import (QQNotifier, boundary_key, build_close_message, build_fail_message,
                            build_open_message, clean_text, format_report, report_window,
                            should_push_alert)
from core.funding import TRANSFER_CREATED
from core.state import StateStore
from engine import ArbEngine
from executor.atomic_order import AtomicHedgeExecutor
from executor.clients.paper import PaperClient
from executor.scale_in import ScaleInReport, ScaledHedgeExecutor
from qq_bridge import (QQApi, QQApiError, QQBridge, SEND_FALLBACK, SEND_OK, SEND_PERMANENT,
                       SEND_RATE, SEND_TRANSIENT, MAX_PASSIVE_REPLIES)
from signals.listener import SignalListener

TZ = 8.0
HOURS = [0, 8, 16]

results: list[bool] = []


def expect(title: str, cond: bool, detail: str = "") -> None:
    te.expect(results, title, cond, detail if not cond else "")


def _key(ts: float) -> str:
    return boundary_key(ts, TZ)


# ====================================================================== 引擎构造
def build_qq_engine(tmp: str, clock: "te.Clock", *, delay: float = 60.0, seed_report: bool = True,
                    ledger: bool = True):
    qq_root = Path(tmp) / "qq"
    notifier = QQNotifier(qq_root, now_fn=clock.now, send_delay_s=delay, log_fn=lambda *_: None)
    if seed_report:
        _start, _end, key = report_window(clock.now(), settings.qq_report_hours(), TZ)
        notifier.update_state(last_report_key=key)
    src = te.FakeSource(clock)
    listener = SignalListener(sources=[src], exchanges=["binance", "bybit", "gate"],
                              min_apr=200, min_vol_usd=5e6, min_gap_8h=0.02, max_age_s=180,
                              fee_bps=settings.TAKER_FEE_BPS)
    clients = {ex: PaperClient(ex, latency_ms=1.0) for ex in ("binance", "bybit", "gate")}
    executor = AtomicHedgeExecutor(clients, hard_limit=1.0, logger=lambda *_: None)
    store = StateStore(Path(tmp) / "state.json")
    policy = RotationPolicy(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0, cost_mult=1.5,
                            exit_min_apr=60.0, exit_confirm_cycles=2, min_hold_min=15.0,
                            max_positions=1, max_opens_per_day=12)
    logs: list[str] = []
    alerts = AlertManager(webhook_url="", telegram_bot_token="", telegram_chat_id="",
                          discord_webhook_url="", wecom_webhook_url="", log_fn=logs.append)
    led = AuditLedger(tmp) if ledger else None
    eng = ArbEngine(listener, executor, clients, store, policy, source=src, now_fn=clock.now,
                    log_fn=logs.append, log_file=None, pages=1, alerts=alerts, ledger=led,
                    qq=notifier)
    return eng, src, clients, store, logs, notifier, qq_root


def outbox_msgs(qq_root: Path | str, kind: str | None = None) -> list[dict]:
    out = []
    for p in sorted((Path(qq_root) / "outbox").glob("*.json")):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            continue
        if kind is None or d.get("kind") == kind:
            out.append(d)
    out.sort(key=lambda d: (float(d.get("created_ts") or 0.0), str(d.get("id") or "")))
    return out


def drop_cmd(qq_root: Path | str, cid: str, cmd: str, *, member: str = "M-ADMIN", group: str = "G-TEST",
             msg_id: str = "MSG-1", now: float = 0.0) -> Path:
    d = Path(qq_root) / "commands"
    d.mkdir(parents=True, exist_ok=True)
    payload = {"id": cid, "cmd": cmd, "args": "", "msg_id": msg_id, "group_openid": group,
               "member_openid": member, "member_role": "owner", "ts": now}
    p = d / f"{cid}.json"
    p.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return p


def event_types(tmp: str | Path, etype: str) -> list[dict]:
    p = Path(tmp) / "trade_events.jsonl"
    if not p.exists():
        return []
    out = []
    for raw in p.read_text(encoding="utf-8").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            rec = json.loads(raw)
        except Exception:  # noqa: BLE001
            continue
        if rec.get("type") == etype:
            out.append(rec)
    return out


# ====================================================================== 假 QQ API
class FakeApi:
    def __init__(self, script=None) -> None:
        self.calls: list[dict] = []
        self.script = script

    def send_group_message(self, group_openid: str, content: str, *, msg_id: str = "",
                           msg_seq: int = 0):
        call = {"group": group_openid, "content": content, "msg_id": msg_id, "msg_seq": msg_seq}
        self.calls.append(call)
        if callable(self.script):
            res = self.script(call)
            if res is not None:
                return res
        if isinstance(self.script, list) and self.script:
            return self.script.pop(0)
        return SEND_OK, ""


# ====================================================================== A 消息格式化
def scenario_format() -> None:
    print("\nA. 消息格式化（开仓 / 平仓 / 失败 / 战报）")
    cap = {"by_exchange": {"binance": {"ok": True, "available": 600.0, "margin": 50.0, "unrealized": 1.5, "equity": 651.5},
                           "bybit": {"ok": True, "available": 500.0, "margin": 50.0, "unrealized": -2.0, "equity": 548.0}},
           "total": 1199.5}
    m = build_open_message({
        "coin": "BTC", "mode": "funding", "position_id": "p-1", "long_exchange": "binance",
        "short_exchange": "bybit", "notional_usd": 100.0, "qty_long_base": 0.001, "qty_short_base": 0.001,
        "leverage": 2.0, "entry_price_long": 50000.0, "entry_price_short": 50100.0, "entry_price_gap_pct": 0.2,
        "long_rate_8h_pct": -0.01, "short_rate_8h_pct": 0.02, "funding_gap_8h_pct": 0.03,
        "entry_apr_pct": 49.5, "long_next_ts": 1_800_000_000.0, "short_next_ts": 1_800_000_000.0,
        "funding_hourly_usd": 0.012, "expected_net_pct": 0.12, "expected_annualized_pct": 39.9,
        "entry_fee_usd": 0.08, "entry_slippage_usd": 0.03, "entry_cost_usd": 0.11, "entry_cost_pct": 0.11,
        "capital": cap, "opened_at": 1_800_000_000.0, "state": "HEDGED", "tz_offset_h": TZ,
    })
    expect("开仓消息：标题含币种与模式，含两交易所/资金费/预期收益/已实现磨损/本金合计",
           "双腿开仓成功" in m and "BTC" in m and "资费套利" in m and "binance" in m and "bybit" in m
           and "资金费" in m and "预期" in m and "磨损" in m and "手续费" in m and "滑点" in m
           and "本金" in m and "1199.50" in m and "651.50" in m and "548.00" in m, m)
    c = build_close_message({
        "coin": "BTC", "mode": "funding", "position_id": "p-1", "long_exchange": "binance",
        "short_exchange": "bybit", "notional_usd": 100.0, "entry_price_long": 50000.0,
        "entry_price_short": 50100.0, "exit_price_long": 50050.0, "exit_price_short": 50110.0,
        "entry_price_gap_pct": 0.2, "exit_price_gap_pct": 0.12, "price_pnl_usd": 0.04,
        "funding_est_usd": 0.05, "fee_usd": 0.16, "entry_fee_usd": 0.08, "exit_fee_usd": 0.08,
        "final_net_usd": -0.07, "final_net_pct_on_notional": -0.07, "held_min": 20.0, "reason": "更优机会",
        "closed_at": 1_800_001_200.0, "actual_slippage_usd": 0.02, "wear_usd": 0.18, "capital": cap,
        "tz_offset_h": TZ,
    })
    expect("平仓消息：标题/平仓价/已实现净盈亏/构成/磨损/本金/原因",
           "双腿平仓成功" in c and "BTC" in c and "binance" in c and "bybit" in c and "已实现" in c
           and "手续费" in c and "磨损" in c and "本金" in c and "1199.50" in c and "更优机会" in c
           and "-0.0700" in c, c)
    f = build_fail_message({
        "title": "开仓出现裸仓（单腿成交）", "coin": "ETH", "mode": "funding", "long_exchange": "binance",
        "short_exchange": "gate", "notional_usd": 100.0, "state": "NAKED",
        "detail": "多头腿成交 100，空头腿拒单", "filled_long_usd": 100.0, "filled_short_usd": 0.0,
        "action": "人工核对后 --clear-halt", "cooldown_min": 5.0, "ts": 1_800_000_000.0,
        "engine_state": "HALTED", "tz_offset_h": TZ,
    })
    expect("失败消息：标题/判定（单腿成交+状态码）/成交金额/原因/处置/冷却/状态",
           "ETH" in f and "单腿成交" in f and "（NAKED）" in f and "多头腿成交 100，空头腿拒单" in f
           and "人工核对" in f and "冷却：5 分钟后" in f and "HALTED" in f
           and "多腿 $100.00 / 空腿 $0.00" in f, f)
    expect("clean_text：URL 前缀被去除（QQ 不允许 URL）",
           "example" in clean_text("详见 https://example.com/x") and "https://" not in clean_text("详见 https://example.com/x"))
    expect("clean_text：超长截断",
           len(clean_text("测" * 50, 20)) <= 30 and "截断" in clean_text("测" * 50, 20))

    # 排版：分段（分隔线+空行）且平仓消息持有时间按小时显示
    c_long = build_close_message({
        "coin": "ZIL", "mode": "price", "position_id": "p-9", "long_exchange": "binance",
        "short_exchange": "bybit", "entry_price_long": 0.01, "exit_price_long": 0.0101,
        "entry_price_short": 0.0102, "exit_price_short": 0.0101, "entry_price_gap_pct": -0.5,
        "exit_price_gap_pct": 0.0, "price_pnl_usd": 0.02, "funding_est_usd": 0.01, "fee_usd": 0.04,
        "entry_fee_usd": 0.02, "exit_fee_usd": 0.02, "final_net_usd": -0.0187,
        "final_net_pct_on_notional": -0.02, "held_min": 370.0, "reason": "紧急风控：强平缓冲不足",
        "actual_slippage_usd": 0.01, "wear_usd": 0.05, "capital": cap, "tz_offset_h": TZ,
    })
    expect("平仓消息排版：分隔线分段、亏损/小时显示、关键字段各占一行",
           "────────────" in c_long and "\n\n" in c_long and "（亏）" in c_long
           and "持有 6.2 小时" in c_long and "构成" in c_long and "磨损" in c_long
           and "价格：" in c_long and "价差：" in c_long and "平仓原因" in c_long,
           c_long)
    expect("开仓/失败消息排版：分隔线分段",
           "────────────" in m and "────────────" in f and "\n\n" in m and "\n\n" in f, m + "\n----\n" + f)

    # QQ 静默规则：内部过程告警不转发 QQ，结果类与需人工处理的风险保留
    silent = ["stale-maintenance", "maintain-mode", "emergency-ZIL", "delever-ZIL-1",
              "restore-done-ZIL", "data-stale-pause", "data-stale-recovered",
              "engine-error-run-once", "engine-error-guard-once"]
    keep = ["", "stop-with-positions", "external-position-tampered", "startup-reconcile-failed",
            "engine-fatal", "guard-halt-ZIL", "open-uncertain-ZIL", "open-naked-ZIL",
            "close-naked-ZIL", "delever-partial-uncertain-ZIL-1", "delever-partial-naked-ZIL-1",
            "restore-uncertain-ZIL", "restore-naked-ZIL", "transfer-ambiguous-t1",
            "transfer-FAILED-t1", "funding-spike-A-spike"]
    expect("QQ 静默规则：内部过程告警静默、关键风险告警保留",
           all(not should_push_alert(k) for k in silent) and all(should_push_alert(k) for k in keep),
           f"silent_ok={[k for k in silent if should_push_alert(k)]} keep_ok={[k for k in keep if not should_push_alert(k)]}")


# ====================================================================== B 引擎钩子
def scenario_engine_open_close() -> None:
    print("\nB. 引擎钩子：开仓 +60s / 轮换平仓+开新仓 / 开仓失败即时 / 预检拒绝不推")
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        src.opps = [te.make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [te.make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        msgs = outbox_msgs(root, "open")
        expect("开仓成功写出 1 条 kind=open 消息",
               len(store.positions) == 1 and len(msgs) == 1, f"{[(a.type, a.reason) for a in out['actions']]} msgs={len(msgs)}")
        if msgs:
            m = msgs[0]
            expect("开仓提醒延迟 60s（due_ts=created_ts+60）",
                   abs(float(m["due_ts"]) - float(m["created_ts"]) - 60.0) < 1e-6,
                   f"due-created={float(m['due_ts']) - float(m['created_ts'])}")
            expect("开仓消息内容：币种/两所/资金费/预期/磨损/剩余本金（两所之和）",
                   "双腿开仓成功" in m["text"] and "A" in m["text"] and "binance" in m["text"]
                   and "bybit" in m["text"] and "资金费" in m["text"] and "预期" in m["text"]
                   and "磨损" in m["text"] and "本金" in m["text"] and "合计" in m["text"]
                   and str(round(eng._qq_capital(["binance", "bybit"])["total"], 2)) in m["text"],
                   m["text"])
            expect("开仓消息 dedup_key=open-<pos_id> 且 level=INFO",
                   m.get("dedup_key") == f"open-{store.positions[0].id}" and m.get("level") == "INFO", str(m.get("dedup_key")))

        # +20min 轮换：A 平仓 + B 开仓
        clock.advance(20 * 60)
        src.opps = [te.make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
                    te.make_opp("B", "gate", -2.0, "bybit", 1.0, price=2.0, price_gap=-0.05)]
        src.quotes = {"A": [te.make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
                      "B": [te.make_quote("B", [("gate", -2.0, 2.0), ("bybit", 1.0, 2.0)])]}
        out = eng.run_once()
        closes = outbox_msgs(root, "close")
        opens = outbox_msgs(root, "open")
        expect("轮换后：A 平仓消息 1 条 + B 开仓消息 1 条（共 2 条 open）",
               len(store.positions) == 1 and store.positions[0].coin == "B" and len(closes) == 1
               and len(opens) == 2, f"closes={len(closes)} opens={len(opens)} actions={[(a.type, a.coin) for a in out['actions']]}")
        if closes:
            cm = closes[0]
            expect("平仓提醒延迟 60s 且内容含平仓详情/磨损/本金/交易所",
                   abs(float(cm["due_ts"]) - float(cm["created_ts"]) - 60.0) < 1e-6
                   and "双腿平仓成功" in cm["text"] and "A" in cm["text"] and "binance" in cm["text"]
                   and "bybit" in cm["text"] and "已实现" in cm["text"] and "磨损" in cm["text"]
                   and "本金" in cm["text"] and "更优" in cm["text"], cm["text"])
            expect("平仓消息 dedup_key 以 close- 开头", str(cm.get("dedup_key", "")).startswith("close-"))

        # _notify 告警转发（kind=alert，即时，去重生效）
        eng._notify("测试告警 one", key="qq-test-key", level="WARN")
        eng._notify("测试告警 one", key="qq-test-key", level="WARN")
        alerts = outbox_msgs(root, "alert")
        expect("_notify 转发到 QQ outbox：即时(delay=0)且同 key 去重只 1 条",
               len(alerts) == 1 and float(alerts[0]["due_ts"]) == float(alerts[0]["created_ts"])
               and "测试告警 one" in alerts[0]["text"] and alerts[0]["level"] == "WARN",
               f"n={len(alerts)}")

    # ---- 开仓失败（NO_FILL）：即时推送，便于复盘
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        eng.scaled = ScaledHedgeExecutor(clients, batches=1, retries=0, pause_s=0.0, no_fill_wait_s=0.0,
                                         logger=lambda *_: None)
        for c in clients.values():
            c.fail_limit = True
        src.opps = [te.make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [te.make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        fails = outbox_msgs(root, "open_fail")
        expect("开仓失败(NO_FILL)写出 1 条 open_fail 即时消息（不延迟）",
               len(store.positions) == 0 and len(fails) == 1
               and abs(float(fails[0]["due_ts"]) - float(fails[0]["created_ts"])) < 1e-6, f"n={len(fails)}")
        if fails:
            tm = fails[0]["text"]
            expect("开仓失败消息：含原因 NO_FILL/币种/单腿成交金额/处置（继续扫描）/冷却/引擎状态",
                   "开仓失败" in tm and "NO_FILL" in tm and "A" in tm and "binance" in tm and "bybit" in tm
                   and "成交：" in tm and "扫描下一个机会" in tm and "冷却" in tm and "状态 NORMAL" in tm
                   and fails[0]["level"] == "WARN", tm)

    # ---- 预检拒绝：只记审计，不推 QQ
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        for c in clients.values():
            c.balance = 1.0
            c.spot_balance = 0.0
        src.opps = [te.make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [te.make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        rejected = event_types(tmp, "OPEN_REJECTED")
        expect("预检未通过：写入 OPEN_REJECTED 审计，但不推 QQ 开仓失败消息",
               len(rejected) >= 1 and len(outbox_msgs(root, "open_fail")) == 0
               and len(store.positions) == 0, f"rejected={len(rejected)}")


# ====================================================================== C 8h 战报
def scenario_alert_silence() -> None:
    print("\nB2. 引擎告警 QQ 静默：内部过程只留日志/webhook，关键风险照常推 QQ")
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        recorded: list[tuple[str, str]] = []

        class _RecAlerts:
            def notify(self, text, *, key="", level="WARN", force=False):
                recorded.append((key, text))
                return True

        eng.alerts = _RecAlerts()
        before = len(outbox_msgs(root, "alert"))
        for key, text in [
            ("emergency-ZIL", "紧急风控触发 ZIL，立即双腿市价平仓"),
            ("delever-ZIL-1", "分级减仓触发 ZIL"),
            ("restore-done-ZIL", "分级减仓恢复完成 ZIL"),
            ("data-stale-pause", "仓位数据连续 12 轮拉取失败"),
            ("data-stale-recovered", "仓位数据暂停已解除"),
            ("stale-maintenance", "启动检查：账本仍有 1 个持仓"),
            ("maintain-mode", "进入常驻维护模式"),
            ("engine-error-run-once", "引擎执行异常（已隔离继续维护）"),
        ]:
            eng._notify(text, key=key, level="CRITICAL", force=True)
        after_silent = len(outbox_msgs(root, "alert"))
        n_rec_silent = len(recorded)
        eng._notify("仓位巡检异常 ZIL，引擎停机", key="guard-halt-ZIL", level="CRITICAL")
        eng._notify("引擎主循环异常退出：RuntimeError: boom", key="engine-fatal", level="CRITICAL", force=True)
        after_keep = len(outbox_msgs(root, "alert"))
        msgs = outbox_msgs(root, "alert")
        expect("内部过程告警（紧急风控/分级减仓/数据抖动/启动检查/维护/异常隔离）只走 webhook/日志，不写 QQ outbox",
               after_silent == before and n_rec_silent == 8
               and any(k == "emergency-ZIL" for k, _ in recorded),
               f"before={before} after_silent={after_silent} recorded={n_rec_silent}")
        expect("关键风险告警（巡检异常停机/引擎 fatal）仍正常写 QQ outbox",
               after_keep == after_silent + 2
               and any("guard-halt-ZIL" == m.get("dedup_key") for m in msgs)
               and any("engine-fatal" == m.get("dedup_key") for m in msgs),
               f"after_keep={after_keep} keys={[m.get('dedup_key') for m in msgs]}")


def scenario_report() -> None:
    print("\nC. 8h 战报：资费/价差分账、已实现+浮动分开、资金费流水、失败复盘、窗口逻辑")
    # ---- 直接测 _qq_build_report + _qq_maybe_report
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        clock.t = te.BASE_T + 8 * 3600 + 300.0     # 北京时间 00:05（窗口 16:00→24:00 已结束 5 分钟）
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock, seed_report=False)
        # 先在窗口内开一个仓（浮动/资金费流水需要 OPEN 持仓）
        src.opps = [te.make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [te.make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        clock.t = te.BASE_T - 10 * 3600                 # 在窗口内开仓
        eng.run_once()
        pos = store.positions[0]
        clock.t = te.BASE_T + 8 * 3600 + 300.0          # 回到战报时刻
        start, end, key = report_window(clock.now(), settings.qq_report_hours(), TZ)
        # 账本：窗口内 1 笔资费 +1.5、1 笔价差 -0.5；窗口外 1 笔 +9 忽略
        led = eng.ledger
        led.append_trade("CLOSE", {"coin": "X", "mode": "funding", "closed_at": start + 60,
                                   "final_net_usd": 1.5, "price_pnl_usd": 0.2, "funding_used_in_total_usd": 1.5,
                                   "fee_usd": 0.2, "held_min": 30}, trade_id="t1", ts=start + 60)
        led.append_trade("CLOSE", {"coin": "Y", "mode": "price", "closed_at": start + 120,
                                   "final_net_usd": -0.5, "price_pnl_usd": -0.4, "funding_used_in_total_usd": -0.05,
                                   "fee_usd": 0.05, "held_min": 20}, trade_id="t2", ts=start + 120)
        led.append_trade("CLOSE", {"coin": "Z", "mode": "funding", "closed_at": start - 1,
                                   "final_net_usd": 9.0, "price_pnl_usd": 0.0, "funding_used_in_total_usd": 9.0,
                                   "fee_usd": 0.0, "held_min": 10}, trade_id="t3", ts=start - 1)
        # 事件：窗口内 失败/预检/平仓失败各若干；窗口外 1 个忽略
        led.append_event("OPEN_FAILED", {"coin": "A", "state": "NO_FILL", "detail": "IOC 未成交"}, ts=start + 10)
        led.append_event("OPEN_FAILED", {"coin": "A", "state": "NO_FILL", "detail": "IOC 未成交"}, ts=start + 20)
        led.append_event("OPEN_REJECTED", {"coin": "B", "reason": "余额不足"}, ts=start + 30)
        led.append_event("CLOSE_FAILED", {"coin": "C", "reason": "拒单", "detail": "x"}, ts=start + 40)
        led.append_event("OPEN_FAILED", {"coin": "OLD", "state": "NO_FILL"}, ts=start - 5)
        # 资金费流水：交易所可用（多腿返回流水，空腿返回 None → 本地结算记录）
        clients["binance"].funding_income_history = lambda sym, s, e: [
            {"ts": s + 1, "income": 0.125, "symbol": sym, "type": "FUNDING_FEE"},
            {"ts": e + 1, "income": 999.0, "symbol": sym, "type": "FUNDING_FEE"}]
        pos.cashflow_settlements = [{"ts": start + 50, "exchange": "bybit", "side": "short",
                                     "predicted_usd": -0.02, "actual_usd": -0.03}, {"ts": start - 1,
                                                                                   "exchange": "bybit",
                                                                                   "side": "short",
                                                                                   "predicted_usd": 5.0}]
        clock.advance(0)
        data = eng._qq_build_report(start, end, clock.now())
        rz, fl, cap = data["realized"], data["floating"], data["capital"]
        expect("已实现：资费 +1.5000（1 笔）与价差 -0.5000（1 笔）分开，合计 +1.0000，窗口外忽略",
               abs(rz["total"] - 1.0) < 1e-9 and rz["funding_count"] == 1 and abs(rz["funding_net"] - 1.5) < 1e-9
               and rz["price_count"] == 1 and abs(rz["price_net"] + 0.5) < 1e-9
               and rz["source_label"] == "本地账本", str(rz))
        expect("浮动：与已实现分开展示，含 OPEN 持仓与已计提资金费",
               fl["count"] == 1 and abs(fl["funding_accrued_total"] - pos.funding_est_usd) < 1e-9
               and abs(fl["price_pnl_total"] - fl["positions"][0]["price_pnl"]) < 1e-9, str(fl))
        expect("本金：各所权益 = 可用+保证金+浮动，合计为各所之和",
               abs(cap["total"] - round(sum(v["equity"] for v in cap["by_exchange"].values()), 4)) < 0.01
               and all(v["ok"] for v in cap["by_exchange"].values())
               and abs(cap["by_exchange"]["binance"]["equity"] - round(
                   cap["by_exchange"]["binance"]["available"] + cap["by_exchange"]["binance"]["margin"]
                   + cap["by_exchange"]["binance"]["unrealized"], 4)) < 0.01, str(cap))
        flow = data["funding_flow"]
        expect("资金费流水：交易所流水可用时用真实流水(0.125)，不可用的腿回退本地结算(-0.03)并标注",
               flow["available"] and any(i["usd"] == 0.125 and "(本地)" not in i["side"] for i in flow["items"])
               and any(i["usd"] == -0.03 and "(本地)" in i["side"] for i in flow["items"])
               and "交易所流水" in flow["source_label"], str(flow))
        fai = data["failures"]
        expect("失败复盘：OPEN_FAILED=2 / OPEN_REJECTED=1 / CLOSE_FAILED=1，Top 原因含 A NO_FILL",
               fai["open_failed"] == 2 and fai["open_rejected"] == 1 and fai["close_failed"] == 1
               and any("A" in r and "IOC 未成交" in r for r in fai["top_reasons"]), str(fai))
        txt = format_report(data)
        expect("战报文本：标题/区间/已实现（资费、价差）/浮动/本金/权益对账/资金费流水/失败复盘/当前状态",
               all(k in txt for k in ("套利战报", "已实现", "资费套利", "价差套利", "浮动", "本金",
                                       "权益", "资金费流水", "开仓失败复盘", "当前状态")), txt)

        # ---- _qq_maybe_report：上一窗口 key 已生成时发报并记账；同窗口不重复
        ntf.update_state(last_report_key=_key(start - 1))
        before = len(outbox_msgs(root, "report"))
        eng._qq_maybe_report(clock.now())
        rep = outbox_msgs(root, "report")
        expect("到边界窗口：新增 1 条 report，last_report_key/last_equity 落盘",
               len(rep) - before == 1 and "套利战报" in rep[-1]["text"]
               and ntf.load_state().get("last_report_key") == key
               and "total" in (ntf.load_state().get("last_equity") or {}), f"new={len(rep) - before}")
        eng._qq_maybe_report(clock.now() + 5)
        expect("同窗口再次 tick 不重复发报", len(outbox_msgs(root, "report")) == len(rep))

    # ---- 跳过多个窗口：只补最近一个并提示
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        clock.t = te.BASE_T + 24 * 3600
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock, seed_report=False)
        hours = settings.qq_report_hours()
        _s, e, key = report_window(clock.now(), hours, TZ)
        old_start, _old_end, old_key = report_window(e - 30 * 3600, hours, TZ)
        ntf.update_state(last_report_key=old_key)
        eng._qq_maybe_report(clock.now())
        reps = outbox_msgs(root, "report")
        texts = [m["text"] for m in reps]
        expect("离线跳过多个窗口：补 1 条「跳过 N 个窗口」提示 + 1 条最近战报",
               len(reps) == 2 and any("跳过了" in t for t in texts) and any("套利战报" in t for t in texts)
               and not any("套利战报" in t and "跳过" in t for t in texts)
               and ntf.load_state().get("last_report_key") == key, f"n={len(reps)} texts={[t[:40] for t in texts]}")

    # ---- 首次启动（无 last_report_key）：只发最近一个完整窗口，不补发更早窗口
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        clock.t = te.BASE_T + 20 * 3600
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock, seed_report=False)
        eng._qq_maybe_report(clock.now())
        _s, _e, key = report_window(clock.now(), settings.qq_report_hours(), TZ)
        reps = outbox_msgs(root, "report")
        expect("首次启动：只发最近一个完整窗口的战报（1 条），记下 last_report_key",
               len(reps) == 1 and "套利战报" in reps[0]["text"]
               and ntf.load_state().get("last_report_key") == key, f"n={len(reps)}")


# ====================================================================== D 命令 / pause 流程
def scenario_commands_and_pause() -> None:
    print("\nD. 命令与 /pause：权限命令 → 平仓 → 核验空仓 → 归拢到币安 → 保持暂停 → /resume")

    # ---- /status /gather(有仓拒绝) /report /pause(有仓) /resume 全流程
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        src.opps = [te.make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [te.make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        expect("前置：已开 A 仓", len(store.positions) == 1)

        drop_cmd(root, "c-status", "status", msg_id="M-STATUS", now=clock.now())
        eng._qq_tick(clock.now())
        replies = outbox_msgs(root, "command_reply")
        status_rep = [r for r in replies if r.get("reply_to") == "M-STATUS"]
        expect("/status：被动回复带 msg_id，内容含引擎/持仓/本金/今日开仓",
               len(status_rep) == 1 and "套利哨兵状态" in status_rep[0]["text"] and "A" in status_rep[0]["text"]
               and "本金" in status_rep[0]["text"] and "今日开仓" in status_rep[0]["text"],
               str(status_rep[0]["text"][:200]) if status_rep else "no reply")
        expect("命令文件处理后移入 processed/ 且 cmd_done_ids 记录（幂等）",
               not (Path(root) / "commands" / "c-status.json").exists()
               and (Path(root) / "commands" / "processed" / "c-status.json").exists()
               and "c-status" in (ntf.load_state().get("cmd_done_ids") or []))

        drop_cmd(root, "c-gather-open", "gather", msg_id="M-GATHER1", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-GATHER1"]
        expect("/gather 在有持仓时拒绝且不发起划转",
               len(r) == 1 and "仍有持仓" in r[0]["text"] and len(store.transfers) == 0, r[0]["text"] if r else "")

        drop_cmd(root, "c-report", "report", msg_id="M-REPORT", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-REPORT"]
        expect("/report 立即返回最近 8h 战报文本",
               len(r) == 1 and "套利战报" in r[0]["text"] and "已实现" in r[0]["text"], r[0]["text"][:120] if r else "")

        # ---- /pause：先回执，再平仓并归拢
        clock.advance(60)
        drop_cmd(root, "c-pause", "pause", msg_id="M-PAUSE", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-PAUSE"]
        expect("/pause 回执：停止开新仓/轮换、开始平仓、随后归拢到币安",
               len(r) == 1 and "已收到 /pause" in r[0]["text"] and "平仓" in r[0]["text"]
               and "归拢到币安" in r[0]["text"] and eng._qq_paused, r[0]["text"] if r else "")
        expect("/pause 同一拍内已平掉 A 仓且引擎无持仓",
               te.is_flat(clients) and not [p for p in store.positions if p.status == "OPEN"],
               str([(p.coin, p.status) for p in store.positions]))
        done = False
        for i in range(240):
            clock.advance(30)
            eng._qq_tick(clock.now())
            g = ntf.load_state().get("gather") or {}
            if g and not g.get("active") and g.get("done_ts"):
                done = True
                break
        tasks = list(store.transfers)
        g = ntf.load_state().get("gather") or {}
        expect("归拢完成：各非币安所均发起→binance 任务且全部 COMPLETED（iterate 结束）",
               done and len(tasks) == 2 and {t["source_exchange"] for t in tasks} == {"bybit", "gate"}
               and all(t["dest_exchange"] == "binance" and t["state"] == "COMPLETED" for t in tasks),
               f"done={done} tasks={[(t['source_exchange'], t['state'], t.get('network'), t.get('net_amount')) for t in tasks]}")
        if tasks:
            expect("归拢任务使用 Polygon 主网络（USDT），金额=可用余额",
                   all(t.get("network") for t in tasks) and all(float(t.get("amount_usd") or 0) > 0 for t in tasks)
                   and all(t.get("coin") == "USDT" for t in tasks),
                   str([(t.get("network"), t.get("amount_usd")) for t in tasks]))
            expect("币安现货增加（归拢到账净额保留中心所现货，不划期货）",
                   clients["binance"].spot_balance > 0.0 and abs(clients["binance"].balance - 1000.0) < 1e-9,
                   f"binance={clients['binance'].balance}/{clients['binance'].spot_balance}")
        pause_msgs = outbox_msgs(root, "pause")
        done_msg = [m for m in pause_msgs if "资金归拢结果" in m["text"]]
        expect("桥接消息：归拢结果含每笔来源/到账净额/网络/当前本金合计/保持暂停 /resume 提示",
               len(done_msg) == 1 and "bybit→binance" in done_msg[0]["text"] and "gate→binance" in done_msg[0]["text"]
               and "归拢到账净额" in done_msg[0]["text"] and "保持暂停" in done_msg[0]["text"]
               and "/resume" in done_msg[0]["text"] and "当前本金" in done_msg[0]["text"],
               done_msg[0]["text"] if done_msg else "no done msg")
        expect("审计：QQ_PAUSE / QQ_COMMAND / QQ_GATHER_START / QQ_PAUSE_GATHER_DONE 均有记录",
               all(len(event_types(tmp, k)) >= 1 for k in ("QQ_PAUSE", "QQ_COMMAND", "QQ_GATHER_START",
                                                             "QQ_PAUSE_GATHER_DONE")))
        expect("engine_state：paused=True，gather.active=False 且 done_ts 已写",
               ntf.load_state().get("paused") is True and g.get("active") is False and g.get("done_ts"))

        # ---- 暂停期间不开新仓/不轮换
        src.opps = [te.make_opp("C", "binance", -1.5, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"C": [te.make_quote("C", [("binance", -1.5, 1.0), ("bybit", 0.0, 1.0)])]}
        clock.advance(60)
        out = eng.run_once()
        expect("暂停中：扫描到机会也不开新仓（动作 NONE，提示 /pause 暂停中）",
               len(store.positions) == 0 and out["actions"] and out["actions"][0].type == "NONE"
               and "/pause" in out["actions"][0].reason, str([(a.type, a.reason) for a in out["actions"]]))

        # ---- 再次 /pause 提示已暂停
        drop_cmd(root, "c-pause2", "pause", msg_id="M-PAUSE2", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-PAUSE2"]
        expect("重复 /pause：提示已处于暂停状态", len(r) == 1 and "已处于暂停状态" in r[0]["text"],
               r[0]["text"] if r else "")

        # ---- /resume 恢复后可正常开仓
        drop_cmd(root, "c-resume", "resume", msg_id="M-RESUME", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-RESUME"]
        expect("/resume：空仓且无进行中划转 → 恢复交易，paused=False，审计 QQ_RESUME",
               len(r) == 1 and "已恢复交易" in r[0]["text"] and not eng._qq_paused
               and ntf.load_state().get("paused") is False and len(event_types(tmp, "QQ_RESUME")) == 1,
               r[0]["text"] if r else "")
        clients["bybit"].balance += 300.0    # 模拟用户仍在 Bybit 留有一部分资金用于开仓
        out = eng.run_once()
        opened_now = [p for p in store.positions if p.status == "OPEN"]
        expect("恢复后：下一轮扫描正常开仓 C", len(opened_now) == 1 and opened_now[0].coin == "C" and te.is_flat(clients) is False,
               str([(a.type, a.reason) for a in out["actions"]]))

    # ---- 归拢失败：保持暂停 + 告警；/resume 在归拢进行中/失败时被拒绝
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        clients["bybit"].fail_transfer = True
        drop_cmd(root, "c-pause-f", "pause", msg_id="M-PF", now=clock.now())
        eng._qq_tick(clock.now())
        for _ in range(30):
            clock.advance(30)
            eng._qq_tick(clock.now())
            g = ntf.load_state().get("gather") or {}
            if g and not g.get("active") and g.get("done_ts"):
                break
        tasks = list(store.transfers)
        done_msg = [m for m in outbox_msgs(root, "pause") if "资金归拢结果" in m["text"]]
        by_task = [t for t in tasks if t["source_exchange"] == "bybit"]
        expect("某所归拢失败：任务 FAILED、结果播报含警告，引擎仍保持暂停且不自动重试",
               len(by_task) == 1 and by_task[0]["state"] == "FAILED" and len(done_msg) == 1
               and "有归拢未完成" in done_msg[0]["text"] and eng._qq_paused
               and ntf.load_state().get("paused") is True,
               f"tasks={[(t['source_exchange'], t['state']) for t in tasks]} msg={done_msg[0]['text'] if done_msg else ''}")
        drop_cmd(root, "c-resume-f", "resume", msg_id="M-RF", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-RF"]
        # 失败不阻塞 /resume（无进行中划转），但需明确：空仓+无 active → 允许恢复
        expect("归拢失败终态后 /resume：无进行中划转 → 允许恢复（不卡死）",
               len(r) == 1 and "已恢复交易" in r[0]["text"] and not eng._qq_paused,
               r[0]["text"] if r else "")
        # 进行中拒绝：手工构造 active 划转
        eng._qq_paused = True
        ntf.update_state(paused=True)
        store.transfers.append({"id": "manual-active", "source_exchange": "gate", "dest_exchange": "binance",
                                "state": TRANSFER_CREATED, "amount_usd": 10.0})
        drop_cmd(root, "c-resume-active", "resume", msg_id="M-RA", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-RA"]
        expect("有进行中划转时 /resume 被拒绝", len(r) == 1 and "进行中" in r[0]["text"] and eng._qq_paused,
               r[0]["text"] if r else "")

    # ---- 归拢前核验：账本空仓但交易所仍有残余 → 不归拢并告警一次
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        clients["bybit"].positions["GHOSTUSDT"] = 3.0
        eng._qq_paused = True
        ntf.update_state(paused=True)
        for _ in range(3):
            eng._qq_tick(clock.now())
            clock.advance(5)
        warns = [m for m in outbox_msgs(root, "pause") if "交易所仍有持仓" in m["text"]]
        expect("核验发现残余持仓：不发起任何归拢、告警只发 1 次、保持暂停",
               len(store.transfers) == 0 and len(warns) == 1 and eng._qq_paused, f"warns={len(warns)}")

    # ---- 无持仓 /pause：直接归拢；无钱可归拢时给出说明并结束
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        for ex in ("bybit", "gate"):
            clients[ex].balance = 0.2
        drop_cmd(root, "c-pause-empty", "pause", msg_id="M-PE", now=clock.now())
        eng._qq_tick(clock.now())
        for _ in range(5):
            clock.advance(10)
            eng._qq_tick(clock.now())
        pause_txt = "\n".join(m["text"] for m in outbox_msgs(root, "pause"))
        g = ntf.load_state().get("gather") or {}
        expect("空仓 /pause 但各所余额不足：不发起划转，说明原因并保持暂停",
               len(store.transfers) == 0 and "没有可归拢的资金" in pause_txt
               and g.get("active") is False and eng._qq_paused, pause_txt[:200])

    # ---- /help 命令（引擎侧兜底）
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng, src, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        drop_cmd(root, "c-help", "help", msg_id="M-H", now=clock.now())
        eng._qq_tick(clock.now())
        r = [x for x in outbox_msgs(root, "command_reply") if x.get("reply_to") == "M-H"]
        expect("引擎 /help 回复列出全部命令与战报说明",
               len(r) == 1 and all(k in r[0]["text"] for k in ("/pause", "/resume", "/status", "/gather",
                                                               "/report", "/help", "UTC+8")), r[0]["text"] if r else "")

    # ---- 断线重启续跑：engine_state paused=True，重启后第一拍继续归拢
    with tempfile.TemporaryDirectory() as tmp:
        clock = te.Clock()
        eng1, src1, clients, store, logs, ntf, root = build_qq_engine(tmp, clock)
        src1.opps = [te.make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src1.quotes = {"A": [te.make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng1.run_once()
        ntf.update_state(paused=True, paused_at=clock.now(), gather={})
        clock.advance(10)
        eng2, _s2, c2, st2, logs2, ntf2, root2 = build_qq_engine(tmp, clock)
        expect("重启后读取 engine_state：paused=True 续跑", eng2._qq_paused is True and len(st2.positions) == 1)
        for _ in range(240):
            clock.advance(30)
            eng2._qq_tick(clock.now())
            g = ntf2.load_state().get("gather") or {}
            if g and not g.get("active") and g.get("done_ts"):
                break
        expect("重启续跑：已平仓并完成归拢，保持暂停",
               te.is_flat(c2) and not [p for p in st2.positions if p.status == "OPEN"]
               and len(st2.transfers) == 2 and eng2._qq_paused
               and any("资金归拢结果" in m["text"] for m in outbox_msgs(root2, "pause")),
               f"pos={[(p.coin, p.status) for p in st2.positions]} transfers={[(t['source_exchange'], t['state']) for t in st2.transfers]}")


# ====================================================================== E 桥接
def scenario_bridge() -> None:
    print("\nE. qq_bridge：outbox 发送/被动回复/频控/死信/命令转发/心跳与战报告警/QQApi")

    def make_bridge(tmp: str, api, **kw):
        clock = te.Clock()
        kw.setdefault("report_hours", [0, 8, 16])
        kw.setdefault("report_tz_h", 8.0)
        br = QQBridge(api, Path(tmp) / "qq", now_fn=clock.now, log_fn=lambda *_: None,
                      engine_heartbeat=Path(tmp) / "hb.json", **kw)
        return br, clock

    def push_msg(root: Path, mid: str, text: str, *, due: float, reply_to: str = "", kind: str = "open") -> None:
        d = root / "qq" / "outbox"
        d.mkdir(parents=True, exist_ok=True)
        payload = {"id": mid, "created_ts": due - 60.0, "due_ts": due, "kind": kind, "level": "INFO",
                   "text": text, "reply_to": reply_to, "dedup_key": "", "attempts": 0,
                   "next_try_ts": 0.0, "last_error": ""}
        (d / f"{mid}.json").write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

    def write_hb(path: Path, now: float, *, running: bool = True, age: float = 1.0) -> None:
        path.write_text(json.dumps({"running": running, "wall_ts": now - age, "exit_reason": "",
                                    "open_positions": 0, "mode": "cycle", "state": "ACTIVE",
                                    "halted": False}), encoding="utf-8")

    # ---- 1. 到期发送 / 未到期不发 / 发送后移入 sent
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        br, clock = make_bridge(tmp, api, group_openid="G1")
        write_hb(Path(tmp) / "hb.json", clock.now())
        push_msg(Path(tmp), "m-future", "未来消息", due=clock.now() + 60.0)
        push_msg(Path(tmp), "m-now", "立即消息", due=clock.now() - 1.0)
        st = br.pump_outbox()
        expect("outbox：到期的发出，未到期的不发；成功后移入 sent/",
               st["sent"] == 1 and len(api.calls) == 1 and api.calls[0]["content"] == "立即消息"
               and api.calls[0]["msg_id"] == "" and (Path(tmp) / "qq" / "sent" / "m-now.json").exists()
               and (Path(tmp) / "qq" / "outbox" / "m-future.json").exists(), f"st={st} calls={len(api.calls)}")
        clock.advance(61)
        st = br.pump_outbox()
        expect("到点后补发未到期消息", st["sent"] == 1 and len(api.calls) == 2, f"st={st}")

    # ---- 2. 未绑定群：保留不丢；/bind 后发出
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        br, clock = make_bridge(tmp, api)
        write_hb(Path(tmp) / "hb.json", clock.now())
        push_msg(Path(tmp), "m-unbound", "等绑定", due=clock.now() - 1.0)
        st = br.pump_outbox()
        expect("未绑定群：消息留在 outbox 不发送", st["sent"] == 0 and len(api.calls) == 0
               and (Path(tmp) / "qq" / "outbox" / "m-unbound.json").exists())
        replies = br.handle_at_message({"id": "ev1", "group_openid": "G-NEW", "content": " /bind ",
                                        "author": {"member_openid": "U-OWNER", "member_role": "owner"}})
        expect("/bind（未绑定时）：绑定目标群与首个管理员并回复",
               len(replies) == 1 and replies[0]["msg_id"] == "ev1" and replies[0]["msg_seq"] == 1
               and "已绑定" in replies[0]["content"] and br._group() == "G-NEW"
               and br._admins() == ["U-OWNER"], str(replies))
        st = br.pump_outbox()
        expect("绑定后：发往 G-NEW，消息发出", st["sent"] == 1 and api.calls and api.calls[0]["group"] == "G-NEW")

    # ---- 3. 事件命令：/help / 权限 / 去重 / 非绑定群 / 引擎离线 / 转发命令文件
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        br, clock = make_bridge(tmp, api, group_openid="G1", admins=["U-ADMIN"])
        hb = Path(tmp) / "hb.json"
        # 非绑定群忽略
        r = br.handle_at_message({"id": "e0", "group_openid": "G-OTHER", "content": " /help ",
                                  "author": {"member_openid": "U-ADMIN"}})
        expect("非绑定群消息被忽略", r == [])
        # /help 任何人可用
        r = br.handle_at_message({"id": "e1", "group_openid": "G1", "content": " /help ",
                                  "author": {"member_openid": "U-RANDOM"}})
        expect("/help：群内任何人可用，直接回复且不写命令文件",
               len(r) == 1 and "/pause" in r[0]["content"] and "/bind" in r[0]["content"]
               and not list((Path(tmp) / "qq" / "commands").glob("*.json")), str(r)[:120])
        # 重复 msg_id 去重
        r_dup = br.handle_at_message({"id": "e1", "group_openid": "G1", "content": " /help ",
                                      "author": {"member_openid": "U-RANDOM"}})
        expect("同一 msg_id 重复推送被去重", r_dup == [])
        # 非管理员操作命令被拒
        r = br.handle_at_message({"id": "e2", "group_openid": "G1", "content": " /pause ",
                                  "author": {"member_openid": "U-RANDOM", "member_role": "member"}})
        expect("非管理员 /pause：回复无权限且不转发引擎",
               len(r) == 1 and "无权限" in r[0]["content"]
               and not list((Path(tmp) / "qq" / "commands").glob("*.json")), str(r)[:120])
        # 管理员但引擎离线（无心跳文件）
        r = br.handle_at_message({"id": "e3", "group_openid": "G1", "content": " /pause ",
                                  "author": {"member_openid": "U-ADMIN", "member_role": "owner"}})
        expect("引擎离线时管理员命令：直接回复离线，不转发引擎",
               len(r) == 1 and "离线" in r[0]["content"]
               and not list((Path(tmp) / "qq" / "commands").glob("*.json")), str(r)[:120])
        # 心跳在线 → 写命令文件、无即时回复
        write_hb(hb, clock.now())
        r = br.handle_at_message({"id": "e4", "group_openid": "G1", "content": " /pause ",
                                  "author": {"member_openid": "U-ADMIN", "member_role": "owner"}})
        files = list((Path(tmp) / "qq" / "commands").glob("*.json"))
        expect("引擎在线时管理员 /pause：写入 commands/*.json（cmd/msg_id/群/成员），不即时回复",
               r == [] and len(files) == 1, str(r))
        if files:
            cmd = json.loads(files[0].read_text(encoding="utf-8"))
            expect("命令文件字段：cmd=pause、msg_id/group_openid/member_openid/args 完整",
                   cmd.get("cmd") == "pause" and cmd.get("msg_id") == "e4" and cmd.get("group_openid") == "G1"
                   and cmd.get("member_openid") == "U-ADMIN" and "id" in cmd and "ts" in cmd, str(cmd))
        # 未知命令
        r = br.handle_at_message({"id": "e5", "group_openid": "G1", "content": " /foo ",
                                  "author": {"member_openid": "U-ADMIN", "member_role": "owner"}})
        expect("未知命令：回复提示且不转发", len(r) == 1 and "未知命令" in r[0]["content"]
               and len(list((Path(tmp) / "qq" / "commands").glob("*.json"))) == 1, str(r)[:100])
        # 已绑定后 /bind 他人被拒
        r = br.handle_at_message({"id": "e6", "group_openid": "G1", "content": " /bind ",
                                  "author": {"member_openid": "U-OTHER"}})
        expect("已绑定管理员后他人 /bind 被拒", len(r) == 1 and "无权限" in r[0]["content"], str(r)[:100])
        # 心跳过期（超过阈值）→ 视为离线
        write_hb(hb, clock.now(), age=999.0)
        r = br.handle_at_message({"id": "e7", "group_openid": "G1", "content": " /status ",
                                  "author": {"member_openid": "U-ADMIN"}})
        expect("心跳超时：/status 直接回复引擎离线（心跳已停止）", len(r) == 1 and "离线" in r[0]["content"]
               and "心跳" in r[0]["content"], str(r)[:120])
        write_hb(hb, clock.now(), running=False)
        r = br.handle_at_message({"id": "e8", "group_openid": "G1", "content": " /status ",
                                  "author": {"member_openid": "U-ADMIN"}})
        expect("进程已退出（running=false）：/status 回复离线原因「已退出」", len(r) == 1
               and "离线" in r[0]["content"] and "退出" in r[0]["content"], str(r)[:120])

    # ---- 4. 被动回复序号递增 + 超过 5 次回退主动 + FALLBACK 回退
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        br, clock = make_bridge(tmp, api, group_openid="G1")
        for i in range(7):
            push_msg(Path(tmp), f"m-p{i}", f"回复{i}", due=clock.now() - 10.0, reply_to="M-ORIG", kind="command_reply")
        br.pump_outbox()
        passive = [c for c in api.calls if c["msg_id"]]
        active = [c for c in api.calls if not c["msg_id"]]
        expect("被动回复：同 msg_id 序号 1..5 递增，第 6/7 条回退主动消息",
               [c["msg_seq"] for c in passive] == [1, 2, 3, 4, 5] and len(active) == 2
               and all(c["msg_id"] == "M-ORIG" for c in passive), str([(c["msg_id"], c["msg_seq"]) for c in api.calls]))
    with tempfile.TemporaryDirectory() as tmp:
        script = [(SEND_FALLBACK, "被动回复次数超限"), (SEND_OK, "")]
        api = FakeApi(script)
        br, clock = make_bridge(tmp, api, group_openid="G1")
        push_msg(Path(tmp), "m-fb", "回退测试", due=clock.now() - 10.0, reply_to="M-X", kind="command_reply")
        st = br.pump_outbox()
        expect("被动回复 40034128：同拍改主动消息重发成功",
               st["sent"] == 1 and len(api.calls) == 2 and api.calls[0]["msg_id"] == "M-X"
               and api.calls[1]["msg_id"] == "" and (Path(tmp) / "qq" / "sent" / "m-fb.json").exists(),
               f"st={st} calls={[(c['msg_id'], c['msg_seq']) for c in api.calls]}")
        # 被动消息的 msg_seq 已被标记为上限，后续同 msg_id 直接主动
        api2_calls = len(api.calls)
        push_msg(Path(tmp), "m-fb2", "再来", due=clock.now() - 5.0, reply_to="M-X", kind="command_reply")
        br.pump_outbox()
        expect("被动超限后同 msg_id 后续消息直接走主动",
               api.calls[api2_calls]["msg_id"] == "", str(api.calls[api2_calls]))

    # ---- 5. 永久错误 → 死信；瞬时错误 → 退避重试，超次数 → 死信；频控 → 延后
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi([(SEND_PERMANENT, "主动消息无权限（未认证/未开通）")])
        br, clock = make_bridge(tmp, api, group_openid="G1")
        push_msg(Path(tmp), "m-dead", "无权限", due=clock.now() - 1.0)
        st = br.pump_outbox()
        dead = Path(tmp) / "qq" / "dead" / "m-dead.json"
        expect("永久错误（40034105）：不重试，移入 dead/ 并记录 last_error",
               st["dead"] == 1 and not (Path(tmp) / "qq" / "outbox" / "m-dead.json").exists()
               and dead.exists() and "无权限" in json.loads(dead.read_text(encoding="utf-8"))["last_error"],
               f"st={st}")
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi(lambda call: (SEND_TRANSIENT, "网络异常：TimeoutError"))
        br, clock = make_bridge(tmp, api, group_openid="G1")
        push_msg(Path(tmp), "m-retry", "重试", due=clock.now() - 1.0)
        st = br.pump_outbox()
        pl = json.loads((Path(tmp) / "qq" / "outbox" / "m-retry.json").read_text(encoding="utf-8"))
        expect("瞬时错误：留在 outbox，attempts=1，next_try_ts 退避",
               st["failed"] == 1 and pl["attempts"] == 1 and pl["next_try_ts"] > clock.now()
               and len(api.calls) == 1, f"st={st} pl={pl.get('attempts')} {pl.get('next_try_ts')}")
        br.pump_outbox()
        expect("退避期内不重复调用 API", len(api.calls) == 1)
        for _ in range(10):
            clock.advance(400)
            br.pump_outbox()
        expect("连续失败达上限（6 次）→ 移入 dead/，不再无限重试",
               (Path(tmp) / "qq" / "dead" / "m-retry.json").exists()
               and len(api.calls) == 6 and "重试 6 次" in json.loads(
                   (Path(tmp) / "qq" / "dead" / "m-retry.json").read_text(encoding="utf-8"))["last_error"],
               f"calls={len(api.calls)}")
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi([(SEND_RATE, "发送超频"), (SEND_OK, "")])
        br, clock = make_bridge(tmp, api, group_openid="G1")
        push_msg(Path(tmp), "m-rate", "频控", due=clock.now() - 1.0)
        st = br.pump_outbox()
        pl = json.loads((Path(tmp) / "qq" / "outbox" / "m-rate.json").read_text(encoding="utf-8"))
        expect("频控（40034100）：延后 20s 再试（不消耗 attempts）",
               st["failed"] == 1 and pl["attempts"] == 0 and abs(pl["next_try_ts"] - clock.now() - 20.0) < 1e-6,
               f"st={st} pl={pl.get('attempts')}")
        clock.advance(21)
        st = br.pump_outbox()
        expect("频控窗口过后发送成功", st["sent"] == 1 and len(api.calls) == 2, f"st={st}")

    # ---- 6. 主动消息 QPM 限流
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        br, clock = make_bridge(tmp, api, group_openid="G1", proactive_qpm=2)
        for i in range(3):
            push_msg(Path(tmp), f"m-q{i}", f"主动{i}", due=clock.now() - 1.0)
        st = br.pump_outbox()
        left = list((Path(tmp) / "qq" / "outbox").glob("*.json"))
        expect("主动频控 2/min：3 条只发 2 条，剩余 1 条留队列",
               st["sent"] == 2 and len(api.calls) == 2 and len(left) == 1, f"st={st} left={len(left)}")
        clock.advance(61)
        st = br.pump_outbox()
        expect("60s 后额度恢复，补发剩余 1 条", st["sent"] == 1 and len(api.calls) == 3, f"st={st}")

    # ---- 7. 心跳离线/恢复告警一次；战报缺失告警一次
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi(lambda call: (SEND_PERMANENT, "主动消息无权限（未认证/未开通）"))
        clock = te.Clock()
        br = QQBridge(api, Path(tmp) / "qq", now_fn=clock.now, log_fn=lambda *_: None,
                      engine_heartbeat=Path(tmp) / "hb.json", group_openid="G1", heartbeat_stale_s=180.0,
                      report_hours=[0, 8, 16], report_tz_h=8.0)
        br.pump_heartbeat()
        br.pump_heartbeat(clock.now() + 5)
        br.pump_heartbeat(clock.now() + 60)
        expect("系统消息被拒（40034105 主动消息无权限）：退避 5 分钟不刷屏，offline_alerted 不置位",
               len(api.calls) == 1 and br._state.get("offline_alerted") is False
               and float(br._state.get("sys_alert_next_ts") or 0) == clock.now() + 300.0, f"calls={len(api.calls)}")
        clock.advance(301)
        br.pump_heartbeat()
        expect("退避到期后重试一次", len(api.calls) == 2, f"calls={len(api.calls)}")

    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        clock = te.Clock()
        br = QQBridge(api, Path(tmp) / "qq", now_fn=clock.now, log_fn=lambda *_: None,
                      engine_heartbeat=Path(tmp) / "hb.json", group_openid="G1", heartbeat_stale_s=180.0,
                      report_hours=[0, 8, 16], report_tz_h=8.0)
        br.pump_heartbeat()
        br.pump_heartbeat(clock.now() + 5)
        expect("引擎离线告警：只发 1 次（offline_alerted=True）",
               len(api.calls) == 1 and "引擎离线" in api.calls[0]["content"]
               and br._state.get("offline_alerted") is True, f"n={len(api.calls)}")
        write_hb(Path(tmp) / "hb.json", clock.now())
        br.pump_heartbeat()
        br.pump_heartbeat(clock.now() + 5)
        expect("引擎恢复：发 1 次恢复消息并清 offline_alerted",
               len(api.calls) == 2 and "已恢复在线" in api.calls[1]["content"]
               and br._state.get("offline_alerted") is False, f"n={len(api.calls)}")

    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        clock = te.Clock()
        clock.t = te.BASE_T + 3600          # 北京时间 17:00，最近边界 16:00
        hb = Path(tmp) / "hb.json"
        write_hb(hb, clock.now())
        est = Path(tmp) / "qq" / "engine_state.json"
        est.parent.mkdir(parents=True, exist_ok=True)
        est.write_text(json.dumps({"last_report_key": "2027-01-15T08:00"}), encoding="utf-8")
        br = QQBridge(api, Path(tmp) / "qq", now_fn=clock.now, log_fn=lambda *_: None,
                      engine_heartbeat=hb, group_openid="G1", report_hours=[0, 8, 16], report_tz_h=8.0,
                      report_grace_s=600.0)
        # 距边界 1h > 600s → 应告警；但先确认未到宽限期前不告警
        clock2 = te.Clock(te.BASE_T + 60)
        br2 = QQBridge(FakeApi(), Path(tmp) / "qq2", now_fn=clock2.now, log_fn=lambda *_: None,
                       engine_heartbeat=hb, group_openid="G1", report_hours=[0, 8, 16], report_tz_h=8.0,
                       report_grace_s=600.0)
        br2.pump_heartbeat()
        expect("战报缺失：宽限期内不告警", len(br2.api.calls) == 0)
        br._state["recent_sends"] = []
        br.pump_heartbeat()
        br.pump_heartbeat()
        miss = [c for c in api.calls if "战报缺失" in c["content"]]
        expect("战报缺失：超过宽限期告警 1 次，提示缺失窗口数与范围",
               len(miss) == 1 and "2027-01-15T16:00" in miss[0]["content"]
               and "缺失" in miss[0]["content"] and br._state.get("report_alert_key") == "2027-01-15T16:00",
               str([c["content"][:60] for c in api.calls]))
        # 引擎写出了该窗口战报 → 不再告警
        api2 = FakeApi()
        est.write_text(json.dumps({"last_report_key": "2027-01-15T16:00"}), encoding="utf-8")
        br3 = QQBridge(api2, Path(tmp) / "qq", now_fn=clock.now, log_fn=lambda *_: None,
                       engine_heartbeat=hb, group_openid="G1", report_hours=[0, 8, 16], report_tz_h=8.0,
                       report_grace_s=600.0)
        br3.pump_heartbeat()
        expect("引擎已写出该窗口战报：不告警", len(api2.calls) == 0)

    # ---- 8. tick 组合 + 损坏文件
    with tempfile.TemporaryDirectory() as tmp:
        api = FakeApi()
        br, clock = make_bridge(tmp, api, group_openid="G1")
        write_hb(Path(tmp) / "hb.json", clock.now())
        (Path(tmp) / "qq" / "outbox" / "bad.json").write_text("{not json", encoding="utf-8")
        push_msg(Path(tmp), "m-good", "好消息", due=clock.now() - 1.0)
        st = br.tick()
        expect("tick：损坏 outbox 文件移入 dead/（不阻塞其他消息），好消息照常发送",
               st["sent"] == 1 and st["dead"] == 1 and len(api.calls) == 1, f"st={st}")

    # ---- 9. QQApi：取 token / 调用头 / 失败刷新重试 / 错误码归类 / 不泄露 secret
    class FakePost:
        def __init__(self, responses):
            self.responses = list(responses)
            self.calls = []

        def __call__(self, url, payload, headers=None):
            self.calls.append({"url": url, "payload": dict(payload), "headers": dict(headers or {})})
            return self.responses.pop(0)

    post = FakePost([
        (200, {"access_token": "TOK-1", "expires_in": "7200"}),
        (200, {"id": "msg-1", "timestamp": "1"}),
        (200, {"access_token": "TOK-2", "expires_in": "7200"}),
        (200, {"id": "msg-2", "timestamp": "2"}),
    ])
    now = {"t": 1000.0}
    api = QQApi("APPID", "SUPER-SECRET-VALUE", base_url="https://api.test", now_fn=lambda: now["t"],
                http_post=post)
    kind, detail = api.send_group_message("GROUP1", "hello", msg_id="M1", msg_seq=3)
    expect("QQApi：先取 token（appId/clientSecret）再用 Authorization: QQBot TOKEN 发群消息",
           kind == SEND_OK and len(post.calls) == 2
           and post.calls[0]["url"] == "https://api.test/app/getAppAccessToken"
           and post.calls[0]["payload"] == {"appId": "APPID", "clientSecret": "SUPER-SECRET-VALUE"}
           and post.calls[1]["url"] == "https://api.test/v2/groups/GROUP1/messages"
           and post.calls[1]["headers"].get("Authorization") == "QQBot TOK-1"
           and post.calls[1]["payload"] == {"content": "hello", "msg_type": 0, "msg_id": "M1", "msg_seq": 3},
           f"kind={kind} detail={detail}")
    now["t"] += 7200
    kind, _d = api.send_group_message("GROUP1", "again")
    expect("QQApi：token 临期自动刷新后发送主动消息（无 msg_id），新 token 生效",
           len(post.calls) == 4 and post.calls[2]["url"].endswith("/app/getAppAccessToken")
           and post.calls[3]["payload"] == {"content": "again", "msg_type": 0}
           and post.calls[3]["headers"].get("Authorization") == "QQBot TOK-2", f"calls={len(post.calls)}")
    # token 获取失败：错误信息不含 secret
    post2 = FakePost([(200, {"code": 100007, "message": "invalid appid or secret"})])
    api2 = QQApi("APPID", "SUPER-SECRET-VALUE", base_url="https://api.test", http_post=post2)
    raised = ""
    try:
        api2.refresh_token()
    except QQApiError as exc:
        raised = str(exc)
    expect("token 获取失败抛 QQApiError（含 code），错误信息不含 secret",
           "100007" in raised and "SUPER-SECRET-VALUE" not in raised, raised)
    expect("错误码归类：40034105/40054007/40054010/40034101 → 永久；40034128 → 回退；40034100 → 频控",
           QQApi.classify(40034105)[0] == SEND_PERMANENT and QQApi.classify(40054007)[0] == SEND_PERMANENT
           and QQApi.classify(40054010)[0] == SEND_PERMANENT and QQApi.classify(40034101)[0] == SEND_PERMANENT
           and QQApi.classify(40034128)[0] == SEND_FALLBACK and QQApi.classify(40034100)[0] == SEND_RATE
           and QQApi.classify(50055001, "发送异常")[0] == SEND_TRANSIENT)
    # 发送返回 401 → 强制刷新 token 重试一次
    post3 = FakePost([
        (200, {"access_token": "TOK-OLD", "expires_in": "7200"}),
        (401, {"code": 11244, "message": "token expired"}),
        (200, {"access_token": "TOK-NEW", "expires_in": "7200"}),
        (200, {"id": "msg-2"}),
    ])
    api3 = QQApi("APPID", "SECRET3", base_url="https://api.test", http_post=post3)
    kind, detail = api3.send_group_message("GROUP1", "retry")
    expect("发送遇 401/token 失效：强制刷新 token 后自动重试成功",
           kind == SEND_OK and len(post3.calls) == 4
           and post3.calls[3]["headers"].get("Authorization") == "QQBot TOK-NEW", f"kind={kind} detail={detail}")


def main() -> int:
    print("=" * 88)
    print("QQ 群通知 + qq_bridge 离线自检")
    print("=" * 88)
    scenario_format()
    scenario_engine_open_close()
    scenario_alert_silence()
    scenario_report()
    scenario_commands_and_pause()
    scenario_bridge()
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    ensure_utf8_stdout()
    sys.exit(main())
