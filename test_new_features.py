"""新功能离线自检（不联网、不下真单；临时目录 + 假时钟 + 纸面客户端）。

按项可单独运行：python test_new_features.py 1 2 4 5 6 7 8
不带参数运行全部。各项覆盖：
  1  价差 4h 窗口内部统计（中位速度/缩小频率/最大不利扩张/波动/可靠性）与引擎字段透传
  2  6h/12h/24h 逐笔资金费现金流模拟、预测 vs 实收结算观测（仅展示/审计）
  4  72h 资金费异常尖峰检测（中位数/MAD/稳健z/近期方向；仅记录/告警，不改排序与开仓）
  5  开仓前数据质量独立硬门槛（盘口新鲜度/跨所偏差/连接状态/完整盘口/深度/资金费新鲜度/合约乘数）
  6  独立 append-only 审计账本（哈希链/幂等/校验/备份/故障隔离/CLI）
  7  五态运行状态机（定义与持久化；DEGRADED/RECOVERING/EMERGENCY/HALTED 引擎行为与 CLI）
  8  独立离线回测与收益归因（四策略对比/延迟/部分成交/划转/轮换/资金费结算/无未来函数/归因恒等）
  9  沙盒混合行情（模拟盘交易 + 主网公开盘口/深度，无密钥/模拟盘头，fail-closed 不回退）
"""
from __future__ import annotations

import copy
import io
import json
import math
import os
import subprocess
import sys
import tempfile
import time
from contextlib import redirect_stdout

import requests
from pathlib import Path
from types import SimpleNamespace

import engine as engine_mod
from config import settings
from config.console import ensure_utf8_stdout
from core import data_quality as dq
from core import runtime_state as rs
from core.alerts import AlertManager
from core.cashflow import (DEFAULT_HORIZONS_H, format_cashflow_line, leg_settlement_events,
                           record_settlement, simulate_candidate_cashflow,
                           simulate_funding_cashflow, summarize_settlements)
from core.ledger import AuditLedger, EVENTS_FILE, LEDGER_FILE
from core.qq_notify import QQNotifier
from core.state import Position, StateStore
from executor.clients import build_clients, describe
from executor.clients.base import (HttpGetRetryable, InstrumentRules, is_retryable_get_error,
                                   request_get_with_retry, retry_after_seconds)
from executor.clients.binance import BinanceClient
from executor.clients.bitget import BitgetClient
from executor.clients.bybit import BybitClient
from executor.clients.gate import GateClient
from executor.clients.okx import OkxClient
from executor.clients.paper import PaperClient
from research.backtest import (BacktestConfig, BacktestEngine, STRATEGIES,
                               STRATEGY_DESCRIPTIONS, compare_strategies,
                               format_comparison, load_snapshots, run_backtest)
from signals.funding_history import (LEVEL_RANK, FundingHistoryProvider,
                                     analyze_funding_history)
from signals.spread_history import (ConvergenceEstimate, SpreadHistoryProvider,
                                    analyze_spread_series)
from test_engine import (BASE_T, Clock, FakeHistory, _sym, build_engine, expect, is_flat,
                         make_opp, make_price_opp, make_quote, total_calls)
from test_maintenance import _open_a
from test_optimizations import ENTRY_DEFAULTS, FakeAlerts, make_position, settings_override


def _read_jsonl(path: str | Path) -> list[dict]:
    p = Path(path)
    if not p.exists():
        return []
    return [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]


def _gap_series(gaps: list[float], start_ms: int = 1_700_000_000_000,
                step_ms: int = 300_000) -> list[tuple[int, float]]:
    return [(start_ms + i * step_ms, float(g)) for i, g in enumerate(gaps)]


def _qq_outbox(qq_root: str | Path, kind: str = "alert") -> list[dict]:
    out: list[dict] = []
    for p in sorted((Path(qq_root) / "outbox").glob("*.json")):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            continue
        if d.get("kind") == kind:
            out.append(d)
    out.sort(key=lambda d: (float(d.get("created_ts") or 0.0), str(d.get("id") or "")))
    return out


# ====================================================================== 1 价差多窗口统计
def scenario_1_spread_stats(results: list[bool]) -> None:
    print("\n[1] 价差 4h 窗口内部统计（不改 4h 主模型/开仓条件）")
    volatile = _gap_series([2.5 - 0.04 * i + (0.35 if i % 3 == 0 else 0.0) for i in range(49)])
    est = analyze_spread_series(volatile, 0.93)
    expect(results, "波动样本：主模型 ok，速度/频率保持 0.48%/h、66.67%",
           est.ok and est.speed_pct_h is not None and abs(est.speed_pct_h - 0.48) < 1e-9
           and est.hours is not None and abs(est.hours - 1.9375) < 1e-9
           and est.samples == 48 and est.coverage_bars == 49
           and est.narrow_freq_pct is not None and abs(est.narrow_freq_pct - 66.6666667) < 1e-4,
           f"ok={est.ok} speed={est.speed_pct_h} hours={est.hours} freq={est.narrow_freq_pct} n={est.samples}")
    expect(results, "波动样本：中位速度/σ/最大不利扩张/T下界/可靠性=中",
           est.median_speed_pct_h is not None and abs(est.median_speed_pct_h - 0.48) < 1e-9
           and est.speed_std_pct_h is not None and abs(est.speed_std_pct_h - 3.4292856) < 1e-4
           and est.max_adverse_expansion_pct is not None and abs(est.max_adverse_expansion_pct - 0.31) < 1e-9
           and est.t_low_h is not None and abs(est.t_low_h - 0.237895) < 1e-4
           and est.t_high_h is None and est.reliability == "中"
           and "可靠性中（4/8" in est.note and "中位速度 +0.480%/h" in est.note
           and "区间" not in est.note,
           f"median={est.median_speed_pct_h} std={est.speed_std_pct_h} adv={est.max_adverse_expansion_pct} "
           f"t_low={est.t_low_h} t_high={est.t_high_h} rel={est.reliability}")

    stable = analyze_spread_series(_gap_series([3.0 - 0.06 * i for i in range(49)]), 0.12)
    expect(results, "稳定收敛样本：可靠性高（8/8），T 区间≈点估计",
           stable.ok and stable.hours is not None and abs(stable.hours - 0.1666667) < 1e-4
           and stable.samples == 47 and stable.narrow_freq_pct == 100.0
           and stable.reliability == "高" and "可靠性高（8/8" in stable.note
           and stable.t_low_h is not None and stable.t_high_h is not None
           and abs(stable.t_low_h - stable.hours) < 1e-3 and abs(stable.t_high_h - stable.hours) < 1e-3,
           f"hours={stable.hours} t_low={stable.t_low_h} t_high={stable.t_high_h} rel={stable.reliability}")

    short = analyze_spread_series(_gap_series([2.0 - 0.05 * i for i in range(10)]), 0.5)
    expect(results, "样本不足（10 < 36）：仍按原 fail-closed 失败，统计字段留空",
           not short.ok and "4h 内对齐K线不足（10 < 36）" in short.note
           and short.coverage_bars == 10 and short.median_speed_pct_h is None
           and short.reliability == "",
           short.note)

    const = analyze_spread_series(_gap_series([0.1] * 40), 0.1)
    expect(results, "同档样本不足：失败（不因新增统计而放行）",
           not const.ok and "同档价差样本不足" in const.note and const.samples == 0
           and const.coverage_bars == 40, const.note)

    deviate = analyze_spread_series(_gap_series([0.1] * 40), 5.0)
    expect(results, "历史与信号偏差过大：失败原因保持原逻辑",
           not deviate.ok and "偏差过大" in deviate.note and "2.50%" in deviate.note,
           deviate.note)

    inc = analyze_spread_series(_gap_series([0.5 + 0.02 * i for i in range(40)]), 1.28)
    expect(results, "价差持续扩大：失败但保留中位速度/可靠性等统计信息",
           not inc.ok and "无收敛趋势" in inc.note and inc.speed_pct_h is not None
           and abs(inc.speed_pct_h + 0.24) < 1e-9 and inc.samples == 32
           and inc.narrow_freq_pct == 0.0 and inc.reliability == "中"
           and "可靠性中" in inc.note and inc.hours is None,
           f"speed={inc.speed_pct_h} n={inc.samples} rel={inc.reliability} note={inc.note}")

    # 引擎字段透传（成功 / 失败）
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        fh = FakeHistory({"A": lambda o: ConvergenceEstimate(
            ok=True, speed_pct_h=0.5, hours=2.0, samples=12, narrow_freq_pct=75.0,
            coverage_bars=48, note="4h 收敛 ok", median_speed_pct_h=0.52,
            speed_std_pct_h=0.1, max_adverse_expansion_pct=0.03, t_low_h=1.3, t_high_h=2.4,
            reliability="高", reliability_note="可靠性高（8/8）")})
        eng, src, clients, store, logs = build_engine(tmp, clock, price_history=fh)
        opp = make_price_opp("A", "binance", -1.0, "bybit", 0.0, price_gap=0.8)
        eng._estimate_price_convergence([opp], clock.now())
        expect(results, "引擎成功透传 4h 内部统计到候选对象与审计字段",
               opp.conv_checked and opp.conv_speed_pct_h == 0.5 and opp.conv_hours == 2.0
               and opp.conv_samples == 12 and opp.conv_narrow_freq_pct == 75.0
               and opp.conv_note == "4h 收敛 ok" and opp.conv_median_speed_pct_h == 0.52
               and opp.conv_speed_std_pct_h == 0.1 and opp.conv_max_adverse_pct == 0.03
               and opp.conv_t_low_h == 1.3 and opp.conv_t_high_h == 2.4
               and opp.conv_reliability == "高" and "可靠性高" in opp.conv_reliability_note
               and fh.calls == ["A"],
               f"rel={opp.conv_reliability} median={opp.conv_median_speed_pct_h} t={opp.conv_t_low_h}~{opp.conv_t_high_h}")
        expect(results, "引擎日志包含收敛结论与内部统计",
               any("价差收敛[A 多binance/空bybit]" in l and "4h 收敛 ok" in l for l in logs))
        fh2 = FakeHistory({"B": lambda o: ConvergenceEstimate(
            ok=False, note="4h 内对齐K线不足（10 < 36）")})
        eng.price_history = fh2
        opp_b = make_price_opp("B", "binance", -1.0, "bybit", 0.0, price_gap=0.8)
        eng._estimate_price_convergence([opp_b], clock.now())
        expect(results, "引擎失败：标记已校验、时间留空、可靠性为空并记不达标日志",
               opp_b.conv_checked and opp_b.conv_hours is None and opp_b.conv_reliability == ""
               and any("不达标" in l and "K线不足" in l for l in logs),
               f"hrs={opp_b.conv_hours} rel={opp_b.conv_reliability}")


# ====================================================================== 2 资金费现金流
def scenario_2_cashflow(results: list[bool]) -> None:
    print("\n[2] 6h/12h/24h 逐笔资金费现金流模拟与预测 vs 实收（仅展示/审计）")
    fc = simulate_funding_cashflow(
        long_exchange="binance", long_rate_8h_pct=0.16,
        short_exchange="bybit", short_rate_8h_pct=0.48,
        notional_usd=250.0, long_next_ts=4600, short_next_ts=8200,
        long_interval_h=8, short_interval_h=4, now=1000,
    )
    h6, h12, h24 = (fc["horizons"][k] for k in ("6h", "12h", "24h"))
    expect(results, "6h：3 笔事件，净 +0.8（收 1.2 - 支 0.4）",
           abs(h6["net_usd"] - 0.8) < 1e-6 and abs(h6["income_usd"] - 1.2) < 1e-6
           and abs(h6["expense_usd"] - 0.4) < 1e-6 and len(h6["events"]) == 3,
           f"net={h6['net_usd']} in={h6['income_usd']} out={h6['expense_usd']} n={len(h6['events'])}")
    expect(results, "6h 事件明细：按两腿真实结算时间排序、方向/收付分别计算",
           [(e["ts"], e["side"], e["kind"], round(e["amount_usd"], 6)) for e in h6["events"]]
           == [(4600.0, "long", "expense", -0.4), (8200.0, "short", "income", 0.6),
               (22600.0, "short", "income", 0.6)],
           str(h6["events"]))
    expect(results, "12h：5 笔事件，净 +1.0（收 1.8 - 支 0.8）",
           abs(h12["net_usd"] - 1.0) < 1e-6 and abs(h12["income_usd"] - 1.8) < 1e-6
           and abs(h12["expense_usd"] - 0.8) < 1e-6 and len(h12["events"]) == 5,
           f"net={h12['net_usd']} in={h12['income_usd']} out={h12['expense_usd']} n={len(h12['events'])}")
    expect(results, "24h：9 笔事件，净 +2.4（收 3.6 - 支 1.2）",
           abs(h24["net_usd"] - 2.4) < 1e-6 and abs(h24["income_usd"] - 3.6) < 1e-6
           and abs(h24["expense_usd"] - 1.2) < 1e-6 and len(h24["events"]) == 9,
           f"net={h24['net_usd']} in={h24['income_usd']} out={h24['expense_usd']} n={len(h24['events'])}")
    line = format_cashflow_line(fc)
    expect(results, "展示行格式：6h/12h/24h 净额（收入-支出）",
           line == "6h 净 $+0.8000（收 $1.2000 - 支 $0.4000） | "
                   "12h 净 $+1.0000（收 $1.8000 - 支 $0.8000） | "
                   "24h 净 $+2.4000（收 $3.6000 - 支 $1.2000）", line)

    neg = simulate_funding_cashflow(
        long_exchange="binance", long_rate_8h_pct=-0.16,
        short_exchange="bybit", short_rate_8h_pct=-0.48,
        notional_usd=250.0, long_next_ts=4600, short_next_ts=8200,
        long_interval_h=8, short_interval_h=4, now=1000,
    )
    expect(results, "负费率自动反向：收付与净额符号取反",
           abs(neg["horizons"]["6h"]["net_usd"] + 0.8) < 1e-6
           and abs(neg["horizons"]["12h"]["net_usd"] + 1.0) < 1e-6
           and abs(neg["horizons"]["24h"]["net_usd"] + 2.4) < 1e-6
           and abs(neg["horizons"]["24h"]["income_usd"] - 1.2) < 1e-6
           and abs(neg["horizons"]["24h"]["expense_usd"] - 3.6) < 1e-6)

    ev_roll = leg_settlement_events(exchange="binance", side="long", rate_8h_pct=0.1,
                                    interval_h=4, next_ts=900, notional_usd=250,
                                    now=1000, horizon_h=6)
    ev_zero = leg_settlement_events(exchange="binance", side="long", rate_8h_pct=0.1,
                                    interval_h=8, next_ts=0, notional_usd=250,
                                    now=1000, horizon_h=9)
    expect(results, "已过期 next_ts 自动滚到未来（不补记过去结算）；缺失 next_ts 按 now+周期",
           ev_roll and ev_roll[0]["ts"] == 15300.0 and ev_zero and ev_zero[0]["ts"] == 29800.0,
           f"roll={ev_roll[0]['ts'] if ev_roll else None} zero={ev_zero[0]['ts'] if ev_zero else None}")

    pos = SimpleNamespace(cashflow_forecast=fc, cashflow_settlements=[])
    e1 = record_settlement(pos, side="short", exchange="bybit", settled_ts=8200,
                           interval_h=4, rate_8h_pct=0.48, notional_usd=250, detected_ts=8300)
    e2 = record_settlement(pos, side="short", exchange="bybit", settled_ts=22600,
                           interval_h=4, rate_8h_pct=0.48, notional_usd=250, detected_ts=22700,
                           actual_usd=0.58)
    sm = summarize_settlements(pos.cashflow_settlements)
    expect(results, "结算观测：按最近预测匹配同腿同时间事件并给出预测/实收/差异",
           abs(e1["predicted_usd"] - 0.6) < 1e-6 and abs(e1["actual_usd"] - 0.6) < 1e-6
           and abs(e1["diff_usd"]) < 1e-9 and e1["kind"] == "income"
           and e1["source"] == "settlement_observed_rate"
           and abs(e2["predicted_usd"] - 0.6) < 1e-6 and abs(e2["actual_usd"] - 0.58) < 1e-6
           and abs(e2["diff_usd"] + 0.02) < 1e-6,
           f"e1={e1} e2={e2}")
    expect(results, "已观测结算汇总：笔数/实际/预测/收入/支出",
           sm == {"count": 2, "actual_usd": 1.18, "predicted_usd": 1.2,
                  "income_usd": 1.18, "expense_usd": 0.0}, str(sm))

    pos_none = SimpleNamespace(cashflow_forecast=None, cashflow_settlements=None)
    en = record_settlement(pos_none, side="long", exchange="binance", settled_ts=5000,
                           interval_h=8, rate_8h_pct=0.2, notional_usd=250, detected_ts=5100,
                           actual_usd=-0.5)
    expect(results, "无预测匹配：predicted/diff 为 None，仍记录实收并初始化列表",
           en["predicted_usd"] is None and en["diff_usd"] is None
           and abs(en["actual_usd"] + 0.5) < 1e-9 and en["kind"] == "expense"
           and isinstance(pos_none.cashflow_settlements, list)
           and len(pos_none.cashflow_settlements) == 1, str(en))

    # 引擎闭环：开仓写入初始预测 → 结算时观测预测 vs 实收 → 仅审计不改决策
    with settings_override(CASHFLOW_LOG=True, CASHFLOW_HORIZONS_H=(6.0, 12.0, 24.0)), \
            tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.ledger = AuditLedger(Path(tmp) / "audit", backup_interval_s=0)
        src.opps = [make_opp("A", "binance", -2.0, "bybit", -0.5, price=1.0, price_gap=-0.1,
                             long_next_ts=BASE_T + 600, short_next_ts=BASE_T + 900)]
        src.quotes = {"A": [make_quote("A", [
            ("binance", -2.0, 1.0, 1.0, 8.0, BASE_T + 600),
            ("bybit", -0.5, 1.0, 1.0, 8.0, BASE_T + 900),
        ])]}
        eng.run_once()
        expect(results, "引擎开仓即生成 6h/12h/24h 初始现金流预测",
               len(store.positions) == 1
               and set(store.positions[0].cashflow_forecast.get("horizons", {})) == {"6h", "12h", "24h"},
               str(store.positions[0].cashflow_forecast.get("horizons", {}).keys()) if store.positions else "no pos")
        pos = store.positions[0]
        trades = _read_jsonl(eng.ledger.trade_path)
        events = _read_jsonl(eng.ledger.event_path)
        open_events = [e for e in events if e["type"] == "CASHFLOW_FORECAST"]
        expect(results, "开仓写入 OPEN 交易账本与 CASHFLOW_FORECAST 审计事件（标注仅展示/审计）",
               len(trades) == 1 and trades[0]["type"] == "OPEN"
               and trades[0]["data"].get("id") == pos.id
               and any(e["data"].get("source") == "open"
                       and "第一阶段仅展示/审计" in e["data"].get("note", "")
                       and e["trade_id"] == pos.id for e in open_events),
               f"trades={len(trades)} cf_events={len(open_events)}")

        src.opps = []
        clock.advance(900)
        src.quotes = {"A": [make_quote("A", [
            ("binance", -2.0, 1.0, 1.0, 8.0, BASE_T + 600 + 28800),
            ("bybit", -0.5, 1.0, 1.0, 8.0, BASE_T + 900 + 28800),
        ])]}
        eng.run_once()
        expect(results, "持仓期间检测到两腿结算：不改开平仓决策，仓位保留",
               len(store.positions) == 1 and store.positions[0].id == pos.id
               and not store.halted, f"positions={len(store.positions)}")
        sts = pos.cashflow_settlements
        notional = pos.notional_usd
        expect(results, "已观测结算 2 笔：多腿付资费/空腿负费率反向收入，金额=方向×费率×名义",
               len(sts) == 2
               and abs(sts[0]["actual_usd"] - 0.02 * notional) < 1e-6
               and sts[0]["exchange"] == "binance" and sts[0]["side"] == "long"
               and sts[0]["kind"] == "income"
               and abs(sts[1]["actual_usd"] + 0.005 * notional) < 1e-6
               and sts[1]["exchange"] == "bybit" and sts[1]["side"] == "short"
               and sts[1]["kind"] == "expense",
               f"sts={sts} notional={notional}")
        expect(results, "预测 vs 实收：结算前预测值与观测值一致（差异 0）",
               all(s["predicted_usd"] is not None and abs(s["diff_usd"]) < 1e-6 for s in sts),
               str([(s["predicted_usd"], s["actual_usd"], s["diff_usd"]) for s in sts]))
        summ = (pos.cashflow_forecast or {}).get("settlements_summary") or {}
        expect(results, "最新预测附带已观测结算汇总（count=2）且仍含未来窗口",
               summ.get("count") == 2 and set(pos.cashflow_forecast.get("horizons", {})) == {"6h", "12h", "24h"},
               str(summ))
        events = _read_jsonl(eng.ledger.event_path)
        fs = [e for e in events if e["type"] == "FUNDING_SETTLEMENT"]
        expect(results, "FUNDING_SETTLEMENT 审计事件 2 条：含 position_id/coin/side/source/predicted",
               len(fs) == 2 and all(e["trade_id"] == pos.id
                                    and e["data"].get("position_id") == pos.id
                                    and e["data"].get("coin") == "A"
                                    and e["data"].get("source") == "settlement_observed_rate"
                                    and e["data"].get("predicted_usd") is not None for e in fs),
               f"n={len(fs)}")
        expect(results, "日志输出结算观测（多腿/空腿）与现金流预测 6h 净额",
               any("资金费结算观测 A 多腿 binance" in l for l in logs)
               and any("资金费结算观测 A 空腿 bybit" in l for l in logs)
               and any("现金流预测 6h 净" in l for l in logs))
        ver = eng.ledger.verify()
        expect(results, "账本哈希链校验通过", ver["ok"], str(ver.get("issues")))


# ====================================================================== 4 资金费尖峰
def _spike_result(level: str, flags: list[str] | None = None, z: float = 0.0,
                  note: str = "stub") -> dict:
    return {"level": level, "flags": flags or ["未见异常"], "robust_z": z,
            "note": note, "legs": {}, "worst_side": "long"}


class StubSpikeProvider:
    def __init__(self, results: dict) -> None:
        self.results = results
        self.calls: list[str] = []

    def analyze_opportunity(self, opp, now=None) -> dict:
        self.calls.append(opp.coin)
        val = self.results.get(opp.coin)
        if isinstance(val, Exception):
            raise val
        return val if val is not None else _spike_result("normal")


def scenario_4_funding_spike(results: list[bool]) -> None:
    print("\n[4] 72h 资金费异常尖峰检测（中位数/MAD/稳健z/近期方向；仅记录/告警）")
    now = 1_800_000_000.0

    def rows(vals: list[float], step_h: float = 4.0) -> list[tuple[float, float]]:
        return [(now - (len(vals) - 1 - i) * step_h * 3600.0, v) for i, v in enumerate(vals)]

    rapid = analyze_funding_history(rows([0.20, 0.21] * 5 + [0.20, 0.19, 0.24]), 0.24, now=now)
    expect(results, "最近一跳突变 + 方向反转 → watch（非 spike），中位/MAD/z 正确",
           rapid["ok"] and rapid["level"] == "watch" and rapid["samples"] == 13
           and abs(rapid["median_pct"] - 0.2) < 1e-9 and abs(rapid["mad_pct"] - 0.01) < 1e-9
           and abs(rapid["deviation_pct"] - 0.04) < 1e-9 and abs(rapid["robust_z"] - 2.698) < 1e-2
           and rapid["recent_direction"] == "up" and rapid["direction_flips"] == 1
           and rapid["sign_flips"] == 0
           and any("最近一跳突变（+0.0500%）" in f for f in rapid["flags"])
           and any("近期方向反转（方向翻转 1 次 / 符号翻转 0 次）" in f for f in rapid["flags"]),
           f"level={rapid['level']} z={rapid['robust_z']} flags={rapid['flags']}")
    expect(results, "说明文本包含 72h 样本/中位/MAD/稳健z/近期方向",
           "72h 样本 13" in rapid["note"] and "中位 +0.2000%" in rapid["note"]
           and "稳健z +2.7" in rapid["note"] and "↑up" in rapid["note"], rapid["note"])

    rev = analyze_funding_history(rows([0.0] * 10 + [0.0, 0.06, 0.04]), 0.04, now=now)
    expect(results, "零波动历史 + 当前 0.04%（z=8 但绝对偏离未达 0.05%）→ 仅方向反转 watch，不判极端",
           rev["level"] == "watch" and abs(rev["robust_z"] - 8.0) < 1e-9
           and not any("极端费率偏离" in f for f in rev["flags"])
           and any("近期方向反转" in f for f in rev["flags"])
           and rev["recent_direction"] == "down",
           f"level={rev['level']} z={rev['robust_z']} flags={rev['flags']}")

    vol = analyze_funding_history(rows([0.5, -0.5] * 6), 0.6, now=now)
    expect(results, "高波动 ±0.5% 币种：MAD 放大稳健 z，仅方向反转 watch，不误报极端",
           vol["level"] == "watch" and abs(vol["robust_z"] - 0.8094) < 1e-3
           and not any("极端费率偏离" in f for f in vol["flags"])
           and vol["sign_flips"] == 2 and vol["direction_flips"] == 1,
           f"level={vol['level']} z={vol['robust_z']} flags={vol['flags']}")

    low_norm = analyze_funding_history(rows([0.01, 0.011] * 4 + [0.012, 0.013, 0.014, 0.015]),
                                       0.04, now=now)
    expect(results, "低波动币种缓慢上行（z=5.8 但绝对偏离 0.029% < 0.05%）→ normal，不机械按固定倍数报尖峰",
           low_norm["level"] == "normal" and low_norm["flags"] == ["未见异常"]
           and abs(low_norm["robust_z"] - 5.8) < 1e-9 and low_norm["samples"] == 12,
           f"level={low_norm['level']} z={low_norm['robust_z']} flags={low_norm['flags']}")
    low_spike = analyze_funding_history(rows([0.01, 0.011] * 4 + [0.012, 0.013, 0.014, 0.015]),
                                        0.10, now=now)
    expect(results, "同历史当前跳至 0.10%：绝对偏离 + 稳健 z 同时满足 → spike",
           low_spike["level"] == "spike" and low_spike["flags"]
           == ["极端费率偏离（+0.0890% / z=+17.8）"], str(low_spike["flags"]))

    few = analyze_funding_history(rows([0.01, 0.02, 0.03]), 0.2, now=now)
    expect(results, "样本不足（3 < 6）→ insufficient，不作尖峰判断",
           not few["ok"] and few["level"] == "insufficient" and few["flags"] == ["历史样本不足"]
           and "72h 历史结算样本不足（3 < 6），不作尖峰判断" in few["note"], few["note"])
    old_rows = [(now - 80 * 3600.0, 0.5)] + [(now - (7 - i) * 4 * 3600.0, 0.1) for i in range(7)]
    old = analyze_funding_history(old_rows, 0.1, now=now)
    expect(results, "窗口外（80h 前）样本被过滤，仅保留 72h 内 7 条",
           old["samples"] == 7 and old["oldest_ts"] >= now - 72 * 3600.0 - 1.0,
           f"samples={old['samples']} oldest={old['oldest_ts']}")

    # ---- 五所公开资金费历史拉取 + 缓存 ----
    class FakeResp:
        def __init__(self, data, status: int = 200) -> None:
            self._data = data
            self.status_code = status
            self.text = json.dumps(data)

        def json(self):
            return self._data

    hist_rows = [
        (now - 90 * 3600.0, 0.0006),
        (now - 80 * 3600.0, 0.0005),
        (now - 8 * 3600.0, 0.0001),
        (now - 4 * 3600.0, 0.0003),
        (now, 0.0004),
    ]

    def make_handler(rows, *, fail_exchanges: set[str] | None = None,
                     bybit_err: bool = False):
        fails = fail_exchanges or set()

        def handler(url: str, params: dict):
            if "fapi.binance.com" in url:
                if "binance" in fails:
                    return FakeResp({"msg": "err"}, status=500)
                return FakeResp([{"fundingRate": str(r), "fundingTime": int(t * 1000)}
                                 for t, r in rows])
            if "api.bybit.com" in url:
                if "bybit" in fails:
                    return FakeResp({"msg": "err"}, status=500)
                if bybit_err:
                    return FakeResp({"retCode": 10001, "retMsg": "bad request"})
                return FakeResp({"retCode": 0, "result": {"list": [
                    {"fundingRate": str(r), "fundingTimestamp": str(int(t * 1000))}
                    for t, r in rows]}})
            if "gateio.ws" in url:
                if "gate" in fails:
                    return FakeResp({"msg": "err"}, status=500)
                return FakeResp([{"r": str(r), "t": int(t)} for t, r in rows])
            if "bitget.com" in url:
                if "bitget" in fails:
                    return FakeResp({"msg": "err"}, status=500)
                return FakeResp({"code": "00000", "data": [
                    {"fundingRate": str(r), "fundingTime": str(int(t * 1000))}
                    for t, r in rows]})
            if "okx.com" in url:
                if "okx" in fails:
                    return FakeResp({"msg": "err"}, status=500)
                return FakeResp({"code": "0", "data": [
                    {"fundingRate": str(r), "fundingTime": str(int(t * 1000))}
                    for t, r in rows]})
            return FakeResp({}, status=404)
        return handler

    class FakeSession:
        def __init__(self, handler) -> None:
            self.handler = handler
            self.headers: dict = {}
            self.calls: list[tuple[str, dict]] = []

        def get(self, url: str, params: dict | None = None, proxies=None, timeout=None):
            self.calls.append((url, dict(params or {})))
            return self.handler(url, params or {})
    with settings_override(FUNDING_SPIKE_LOOKBACK_H=72.0, FUNDING_SPIKE_MIN_SAMPLES=6,
                           FUNDING_SPIKE_Z=4.0, FUNDING_SPIKE_DEV_PCT=0.05,
                           FUNDING_SPIKE_MAD_FLOOR_PCT=0.005, FUNDING_SPIKE_RECENT_N=3,
                           FUNDING_SPIKE_CACHE_S=1800.0):
        symbols = {"binance": "BTCUSDT", "bybit": "BTCUSDT", "gate": "BTC_USDT",
                   "bitget": "BTCUSDT", "okx": "BTC-USDT-SWAP"}
        param_key = {"binance": "symbol", "bybit": "symbol", "gate": "contract",
                     "bitget": "symbol", "okx": "instId"}
        sess = FakeSession(make_handler(hist_rows))
        prov = FundingHistoryProvider(proxies={}, timeout=5.0, session=sess)
        all_ok = True
        detail = []
        for ex, sym in symbols.items():
            h = prov.history(ex, sym, now=now)
            rates = [round(r, 6) for _, r in h]
            tsorted = all(h[i][0] <= h[i + 1][0] for i in range(len(h) - 1))
            p = sess.calls[-1][1]
            ok_ex = (len(h) == 3 and rates == [0.01, 0.03, 0.04] and tsorted
                     and p.get(param_key[ex]) == sym)
            all_ok = all_ok and ok_ex
            detail.append(f"{ex}:{rates}:{p.get(param_key[ex])}")
        expect(results, "五所历史接口解析：小数→每期%、剔除 72h 外旧数据、按时间升序、参数正确",
               all_ok, "; ".join(detail))

        sess2 = FakeSession(make_handler(hist_rows))
        prov2 = FundingHistoryProvider(proxies={}, timeout=5.0, session=sess2)
        h1 = prov2.history("binance", "BTCUSDT", now=now)
        h2 = prov2.history("binance", "BTCUSDT", now=now + 60)
        n_after_cached = len(sess2.calls)
        h3 = prov2.history("binance", "BTCUSDT", now=now + 1801)
        expect(results, "缓存 1800s 内复用，不重复请求；过期后重新拉取",
               h1 == h2 == h3 and n_after_cached == 1 and len(sess2.calls) == 2,
               f"calls={len(sess2.calls)} n_cached={n_after_cached}")

        def _err(fn) -> str:
            try:
                fn()
                return ""
            except Exception as exc:  # noqa: BLE001
                return str(exc)

        e1 = _err(lambda: prov.history("kucoin", "BTCUSDT", now=now))
        e2 = _err(lambda: prov.history("binance", "", now=now))
        sess_err = FakeSession(make_handler(hist_rows, bybit_err=True))
        prov_err = FundingHistoryProvider(proxies={}, timeout=5.0, session=sess_err)
        e3 = _err(lambda: prov_err.history("bybit", "BTCUSDT", now=now))
        expect(results, "不支持的交易所 / 缺少合约代码 / bybit retCode 非 0 均明确报错",
               "不支持资金费历史" in e1 and "缺少合约代码" in e2 and "retCode" in e3,
               f"{e1} | {e2} | {e3}")

        # analyze_leg 失败与 analyze_opportunity 聚合
        sess_fail = FakeSession(make_handler(hist_rows, fail_exchanges={"binance"}))
        pf = FundingHistoryProvider(proxies={}, timeout=5.0, session=sess_fail)
        leg_fail = pf.analyze_leg("binance", "BTCUSDT", 0.16, 4.0, now=now)
        expect(results, "analyze_leg 拉取失败 → insufficient/历史拉取失败，当前周期费率换算正确",
               not leg_fail["ok"] and leg_fail["level"] == "insufficient"
               and leg_fail["flags"] == ["历史拉取失败"]
               and "资金费历史获取失败" in leg_fail["note"]
               and abs(leg_fail["current_pct"] - 0.08) < 1e-9
               and leg_fail["exchange"] == "binance" and leg_fail["symbol"] == "BTCUSDT",
               str(leg_fail))
        leg_unsup = pf.analyze_leg("kucoin", "BTCUSDT", 0.1, 8.0, now=now)
        expect(results, "analyze_leg 不支持交易所 → 同样降级为 insufficient（不抛异常）",
               not leg_unsup["ok"] and leg_unsup["flags"] == ["历史拉取失败"]
               and "不支持资金费历史" in leg_unsup["note"], leg_unsup["note"])

        flat_rows = [(now - (11 - i) * 4 * 3600.0, 0.0001) for i in range(12)]
        sess_flat = FakeSession(make_handler(flat_rows))
        pb = FundingHistoryProvider(proxies={}, timeout=5.0, session=sess_flat)
        opp = make_opp("BTC", "binance", 0.01, "bybit", 0.5)
        agg = pb.analyze_opportunity(opp, now=now)
        expect(results, "两腿聚合：取最严重级别（空腿 spike）、flags 带腿标签、稳健 z≈98",
               agg["level"] == "spike" and agg["worst_side"] == "short"
               and agg["flags"] and agg["flags"][0].startswith("空腿(bybit): 极端费率偏离")
               and abs(agg["robust_z"] - 98.0) < 0.1
               and set(agg["legs"]) == {"long", "short"}
               and agg["legs"]["short"]["exchange"] == "bybit"
               and agg["legs"]["long"]["symbol"] == "BTCUSDT"
               and "多腿 binance" in agg["note"] and "空腿 bybit" in agg["note"],
               f"level={agg['level']} flags={agg['flags']} z={agg['robust_z']}")

    # ---- 引擎：只记录/告警，不改排序与开仓 ----
    opp_a = lambda: make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
    opp_b = lambda: make_opp("B", "binance", -0.6, "bybit", 0.0, price=1.0, price_gap=-0.1)
    quotes = {
        "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
        "B": [make_quote("B", [("binance", -0.6, 1.0), ("bybit", 0.0, 1.0)])],
    }
    spike_b = _spike_result("spike", ["极端费率偏离（+0.4900% / z=+98.0）"], z=98.0,
                            note="72h 样本 12：极端")
    with settings_override(FUNDING_SPIKE_ENABLED=True, FUNDING_SPIKE_ALERT=True,
                           FUNDING_SPIKE_TOP_N=10):
        with tempfile.TemporaryDirectory() as tmp:
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            eng.ledger = AuditLedger(Path(tmp) / "audit", backup_interval_s=0)
            eng.alerts = FakeAlerts()
            prov = StubSpikeProvider({"A": _spike_result("normal", note="72h 正常"),
                                      "B": spike_b})
            eng.funding_history = prov
            src.opps = [opp_b(), opp_a()]
            src.quotes = quotes
            eng.run_once()
            pos_coin = store.positions[0].coin if store.positions else None
            expect(results, "尖峰候选 B 带风险标记但排序不变：仍按净年化选更高的 A 开仓",
                   pos_coin == "A" and set(prov.calls) == {"A", "B"} and not store.halted,
                   f"opened={pos_coin} calls={prov.calls}")
            expect(results, "日志与告警：B 标记极端尖峰，明确仅记录/告警不改变排序与开仓",
                   any("资金费异常[极端尖峰] B" in l and "仅记录/告警，不改变排序与开仓规则" in l
                       for l in logs)
                   and any(k == "funding-spike-B-spike" and lv == "WARN"
                           for k, lv, _ in eng.alerts.items),
                   f"alerts={[(k, lv) for k, lv, _ in eng.alerts.items]}")
            events = _read_jsonl(eng.ledger.event_path)
            fs = {e["data"]["coin"]: e for e in events if e["type"] == "FUNDING_SPIKE"}
            cand_ev = [e for e in events if e["type"] == "CANDIDATE_SNAPSHOT"]
            ranked = cand_ev[0]["data"]["funding_ranked"] if cand_ev else []
            by_coin = {r["coin"]: r for r in ranked}
            expect(results, "审计账本记录 FUNDING_SPIKE 与候选排名（含尖峰标记/等级/z）",
                   set(fs) == {"A", "B"} and fs["A"]["trade_id"] == ""
                   and fs["B"]["data"]["level"] == "spike"
                   and fs["B"]["data"]["robust_z"] == 98.0
                   and by_coin.get("A", {}).get("rank") == 1
                   and by_coin.get("B", {}).get("funding_spike_level") == "spike"
                   and by_coin.get("B", {}).get("funding_spike_flags")
                   and by_coin.get("A", {}).get("funding_spike_level") == "normal",
                   f"fs={list(fs)} ranked={[(r['coin'], r.get('rank'), r.get('funding_spike_level')) for r in ranked]}")

        # 告警防刷屏：状态未变化不重发；升级/恢复后再现/超间隔才提醒；同轮多条合并为一条 QQ 摘要
        with settings_override(FUNDING_SPIKE_ENABLED=True, FUNDING_SPIKE_ALERT=True,
                               FUNDING_SPIKE_TOP_N=10, FUNDING_SPIKE_ALERT_REPEAT_S=21600.0):
            with tempfile.TemporaryDirectory() as tmp:
                clock = Clock()
                eng, src, clients, store, logs = build_engine(tmp, clock)
                eng.alerts = FakeAlerts()
                eng.ledger = AuditLedger(Path(tmp) / "audit", backup_interval_s=0)
                qq_root = Path(tmp) / "qq"
                eng.qq = QQNotifier(qq_root, now_fn=clock.now, send_delay_s=60.0,
                                    log_fn=lambda *_: None)
                watch_a = _spike_result("watch", ["近期方向反转"], z=1.0, note="watch A")
                watch_b = _spike_result("watch", ["近期方向反转"], z=1.0, note="watch B")
                prov2 = StubSpikeProvider({"A": watch_a, "B": watch_b})
                eng.funding_history = prov2
                eng._detect_funding_spikes([opp_a(), opp_b()], clock.now())
                qm = _qq_outbox(qq_root)
                expect(results, "同轮多条异常合并为 1 条 QQ 摘要（列出 A/B，仅记录/告警）",
                       len(eng.alerts.items) == 2 and len(qm) == 1
                       and "资金费异常汇总（2 项" in qm[0]["text"]
                       and "资金费异常[需关注] A" in qm[0]["text"]
                       and "资金费异常[需关注] B" in qm[0]["text"]
                       and "仅记录/告警，不改变排序与开仓规则" in qm[0]["text"]
                       and qm[0]["level"] == "WARN" and qm[0].get("dedup_key") == ""
                       and abs(float(qm[0]["due_ts"]) - float(qm[0]["created_ts"])) < 1e-6,
                       f"alerts={len(eng.alerts.items)} qq={len(qm)}")

                n_al, n_qq = len(eng.alerts.items), len(_qq_outbox(qq_root))
                clock.advance(60)
                eng._detect_funding_spikes([opp_a(), opp_b()], clock.now())
                expect(results, "持续同一异常状态（watch 不变）下一轮不重发告警/QQ，仅日志记录持续",
                       len(eng.alerts.items) == n_al and len(_qq_outbox(qq_root)) == n_qq
                       and any("本轮不重复提醒" in l and "A" in l for l in logs),
                       f"alerts={len(eng.alerts.items)} qq={len(_qq_outbox(qq_root))}")

                prov2.results["A"] = spike_b
                clock.advance(60)
                eng._detect_funding_spikes([opp_a(), opp_b()], clock.now())
                qm = _qq_outbox(qq_root)
                expect(results, "等级升级 watch→spike 立即提醒（仅升级项 A，单条不套汇总）",
                       len(eng.alerts.items) == n_al + 1
                       and any(k == "funding-spike-A-spike" for k, _lv, _t in eng.alerts.items)
                       and len(qm) == n_qq + 1
                       and "资金费异常[极端尖峰] A" in qm[-1]["text"]
                       and "汇总" not in qm[-1]["text"],
                       f"alerts={[(k, lv) for k, lv, _ in eng.alerts.items]} qq={len(qm)}")

                prov2.results["A"] = _spike_result("normal", note="normal")
                clock.advance(60)
                eng._detect_funding_spikes([opp_a(), opp_b()], clock.now())
                n_al2, n_qq2 = len(eng.alerts.items), len(_qq_outbox(qq_root))
                expect(results, "恢复正常不提醒且清除状态", n_al2 == n_al + 1 and n_qq2 == n_qq + 1)
                prov2.results["A"] = watch_a
                clock.advance(60)
                eng._detect_funding_spikes([opp_a(), opp_b()], clock.now())
                expect(results, "恢复正常后再次异常视为新事件，重新提醒 A",
                       len(eng.alerts.items) == n_al2 + 1 and len(_qq_outbox(qq_root)) == n_qq2 + 1
                       and "资金费异常[需关注] A" in _qq_outbox(qq_root)[-1]["text"],
                       f"alerts={len(eng.alerts.items)} qq={len(_qq_outbox(qq_root))}")

                with settings_override(FUNDING_SPIKE_ALERT_REPEAT_S=120.0):
                    n_al3, n_qq3 = len(eng.alerts.items), len(_qq_outbox(qq_root))
                    clock.advance(60)
                    eng._detect_funding_spikes([opp_a()], clock.now())
                    still = len(eng.alerts.items) == n_al3 and len(_qq_outbox(qq_root)) == n_qq3
                    clock.advance(60)
                    eng._detect_funding_spikes([opp_a()], clock.now())
                    expect(results, "持续异常未到重复间隔(120s)不重发；到达后按周期再次提醒",
                           still and len(eng.alerts.items) == n_al3 + 1
                           and len(_qq_outbox(qq_root)) == n_qq3 + 1
                           and "资金费异常[需关注] A" in _qq_outbox(qq_root)[-1]["text"],
                           f"still={still} alerts={len(eng.alerts.items)} qq={len(_qq_outbox(qq_root))}")
                with settings_override(FUNDING_SPIKE_ALERT_REPEAT_S=0.0):
                    n_al4, n_qq4 = len(eng.alerts.items), len(_qq_outbox(qq_root))
                    clock.advance(100000)
                    eng._detect_funding_spikes([opp_a()], clock.now())
                    expect(results, "REPEAT_S=0：状态未变化时长期（>24h）也不重复提醒（仅新出现/升级）",
                           len(eng.alerts.items) == n_al4 and len(_qq_outbox(qq_root)) == n_qq4,
                           f"alerts={len(eng.alerts.items)} qq={len(_qq_outbox(qq_root))}")

        with tempfile.TemporaryDirectory() as tmp:
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            eng.funding_history = StubSpikeProvider({"B": spike_b})
            src.opps = [opp_b()]
            src.quotes = {"B": quotes["B"]}
            eng.run_once()
            expect(results, "只有尖峰候选 B 时仍正常开仓（第一阶段不禁止交易）",
                   len(store.positions) == 1 and store.positions[0].coin == "B"
                   and not store.halted)

        with tempfile.TemporaryDirectory() as tmp:
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            eng.ledger = AuditLedger(Path(tmp) / "audit", backup_interval_s=0)
            eng.funding_history = StubSpikeProvider({"A": RuntimeError("history down")})
            src.opps = [opp_a()]
            src.quotes = {"A": quotes["A"]}
            eng.run_once()
            events = _read_jsonl(eng.ledger.event_path)
            cand_ev = [e for e in events if e["type"] == "CANDIDATE_SNAPSHOT"]
            row = cand_ev[0]["data"]["funding_ranked"][0] if cand_ev else {}
            expect(results, "检测异常降级为 insufficient 并记录，但不影响开仓；不产生 FUNDING_SPIKE 事件",
                   len(store.positions) == 1 and store.positions[0].coin == "A"
                   and row.get("funding_spike_checked") is True
                   and row.get("funding_spike_level") == "insufficient"
                   and row.get("funding_spike_flags")
                   and str(row["funding_spike_flags"][0]).startswith("检测异常")
                   and any("资金费尖峰检测异常 A" in l for l in logs)
                   and not any(e["type"] == "FUNDING_SPIKE" for e in events),
                   f"flags={row.get('funding_spike_flags')}")

        with settings_override(FUNDING_SPIKE_ENABLED=False):
            with tempfile.TemporaryDirectory() as tmp:
                clock = Clock()
                eng, src, clients, store, logs = build_engine(tmp, clock)
                prov_off = StubSpikeProvider({"A": spike_b})
                eng.funding_history = prov_off
                src.opps = [opp_a()]
                src.quotes = {"A": quotes["A"]}
                eng.run_once()
                expect(results, "FUNDING_SPIKE_ENABLED=false：不拉历史、不检查、正常开仓",
                       prov_off.calls == [] and len(store.positions) == 1
                       and store.positions[0].coin == "A")
        with tempfile.TemporaryDirectory() as tmp:
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            eng.funding_history = None
            src.opps = [opp_a()]
            src.quotes = {"A": quotes["A"]}
            eng.run_once()
            expect(results, "未注入资金费历史提供者：跳过检测且不报错",
                   len(store.positions) == 1 and not store.halted)


# ====================================================================== 5 数据质量门槛
def scenario_5_data_quality(results: list[bool]) -> None:
    print("\n[5] 开仓前数据质量独立硬门槛（无综合评分，任一关键失败即拒绝）")
    legs2 = [("binance", "AUSDT"), ("bybit", "AUSDT")]
    fresh = {"binance": {"exchange_ts": 4999.9, "received_ts": 4999.9},
             "bybit": {"exchange_ts": 4999.95, "received_ts": 4999.95}}
    with settings_override(MAX_BOOK_AGE_MS=2000.0, MAX_CROSS_EXCHANGE_SKEW_MS=1000.0):
        expect(results, "盘口新鲜：接收/交易所时间戳均在上限内 → 通过",
               dq.check_quote_freshness(legs2, fresh, now_wall=5000.0) == "")
        stale_recv = {"binance": {"exchange_ts": 4999.9, "received_ts": 4996.5},
                      "bybit": fresh["bybit"]}
        w = dq.check_quote_freshness(legs2, stale_recv, now_wall=5000.0)
        expect(results, "盘口接收时间过旧（3500ms > 2000ms）→ 拒绝",
               "盘口数据过期" in w and "3500ms" in w and "拒绝开仓" in w, w)
        stale_ex = {"binance": {"exchange_ts": 4996.5, "received_ts": 4999.95},
                    "bybit": fresh["bybit"]}
        w = dq.check_quote_freshness(legs2, stale_ex, now_wall=5000.0)
        expect(results, "交易所盘口时间戳过旧（3500ms > 2000+1000ms）→ 拒绝",
               "交易所盘口时间戳过期" in w and "上限 3000ms" in w, w)
        skew = {"binance": {"exchange_ts": 4998.3, "received_ts": 4999.95},
                "bybit": {"exchange_ts": 5000.0, "received_ts": 4999.95}}
        w = dq.check_quote_freshness(legs2, skew, now_wall=5000.0)
        expect(results, "两腿交易所时间戳偏差 1700ms > 1000ms → 拒绝（数据不同步）",
               "两腿盘口时间偏差" in w and "1700ms" in w and "数据不同步" in w, w)
    with settings_override(MAX_BOOK_AGE_MS=0.0, MAX_CROSS_EXCHANGE_SKEW_MS=0.0):
        expect(results, "门槛设为 0（关闭）：新鲜度/元数据检查放行",
               dq.check_quote_freshness(legs2, stale_recv, now_wall=5000.0) == ""
               and dq.check_quote_meta_present(legs2, {}) == "")

    with settings_override(MAX_BOOK_AGE_MS=2000.0, MAX_CROSS_EXCHANGE_SKEW_MS=1000.0):
        expect(results, "时间戳元数据齐全 → 通过",
               dq.check_quote_meta_present(legs2, fresh) == "")
        w = dq.check_quote_meta_present(legs2, {"binance": fresh["binance"]})
        expect(results, "缺少一条腿时间戳元数据 → 拒绝",
               "缺少时间戳元数据" in w and "bybit" in w, w)
        empty = {"binance": {"exchange_ts": 0, "received_ts": 0}, "bybit": fresh["bybit"]}
        w = dq.check_quote_meta_present(legs2, empty)
        expect(results, "时间戳全为空 → 拒绝", "盘口时间戳为空" in w, w)

    expect(results, "买一卖一完整（bid ≤ ask）→ 通过",
           dq.validate_top_of_book("binance", "AUSDT", 1.0, 1.0) == "")
    w = dq.validate_top_of_book("binance", "AUSDT", 1.02, 1.0)
    expect(results, "买一卖一倒挂 → 拒绝", "买一卖一倒挂" in w and "拒绝开仓" in w, w)
    w = dq.validate_top_of_book("binance", "AUSDT", 0.0, 1.0)
    expect(results, "买一为 0 → 不完整，拒绝", "买一卖一不完整" in w, w)
    w = dq.validate_top_of_book("binance", "AUSDT", float("nan"), 1.0)
    expect(results, "买一 NaN → 不完整，拒绝", "买一卖一不完整" in w, w)
    w = dq.validate_top_of_book("binance", "AUSDT", "abc", 1.0)
    expect(results, "买一非数值 → 拒绝", "买一卖一非数值" in w, w)

    class _Feed:
        def __init__(self, st=None, exc: Exception | None = None) -> None:
            self.st = st
            self.exc = exc

        def feed_status(self, symbol):
            if self.exc is not None:
                raise self.exc
            return self.st
    with settings_override(MAX_BOOK_AGE_MS=2000.0):
        legs1 = [("binance", "AUSDT")]
        expect(results, "WS 已连接且最新消息新鲜 → 通过",
               dq.check_feed_status(legs1, {"binance": _Feed(
                   {"mode": "ws", "connected": True, "last_ts": 4999.5})}, now_wall=5000.0) == "")
        w = dq.check_feed_status(legs1, {"binance": _Feed(
            {"mode": "ws", "connected": False, "last_ts": 4999.9})}, now_wall=5000.0)
        expect(results, "WebSocket 连接断开 → 拒绝", "WebSocket 连接断开" in w, w)
        w = dq.check_feed_status(legs1, {"binance": _Feed(
            {"mode": "ws", "connected": True, "last_ts": 4996.0})}, now_wall=5000.0)
        expect(results, "WS 最新消息过期 4000ms > 2000ms → 拒绝",
               "实时行情流过期" in w and "4000ms" in w and "上限 2000ms" in w, w)
        w = dq.check_feed_status(legs1, {"binance": _Feed(
            {"mode": "ws", "connected": True})}, now_wall=5000.0)
        expect(results, "WS 缺少最新消息时间 → 拒绝", "WebSocket 无最新消息时间" in w, w)
        expect(results, "REST 模式且未报告连接状态 → 跳过（由盘口时间戳兜底）",
               dq.check_feed_status(legs1, {"binance": _Feed(
                   {"mode": "rest", "connected": None})}, now_wall=5000.0) == "")
        w = dq.check_feed_status(legs1, {"binance": _Feed(
            {"mode": "rest", "connected": False, "last_ts": 4999.5})}, now_wall=5000.0)
        expect(results, "显式报告连接断开 → 拒绝", "行情连接断开" in w, w)
        w = dq.check_feed_status(legs1, {"binance": _Feed(
            exc=RuntimeError("boom"))}, now_wall=5000.0)
        expect(results, "连接状态查询异常 → 拒绝（fail-closed）",
               "行情连接状态查询异常" in w and "boom" in w, w)
        expect(results, "客户端无 feed_status 方法 → 跳过",
               dq.check_feed_status(legs1, {"binance": object()}, now_wall=5000.0) == "")

    with settings_override(MAX_FUNDING_AGE_S=180.0):
        ok_c = SimpleNamespace(coin="A", ts=4950.0, long=SimpleNamespace(rate_ts=None),
                               short=SimpleNamespace(rate_ts=None))
        expect(results, "资金费率信号更新新鲜 → 通过",
               dq.check_funding_freshness(ok_c, now_wall=5000.0) == "")
        stale_c = SimpleNamespace(coin="A", ts=4000.0, long=SimpleNamespace(rate_ts=None),
                                  short=SimpleNamespace(rate_ts=None))
        w = dq.check_funding_freshness(stale_c, now_wall=5000.0)
        expect(results, "资金费率信号过期 1000s > 180s → 拒绝",
               "A 信号资金费率数据过期 1000s" in w and "上限 180s" in w, w)
        long_c = SimpleNamespace(coin="A", ts=4950.0, long=SimpleNamespace(rate_ts=4000.0),
                                 short=SimpleNamespace(rate_ts=None))
        w = dq.check_funding_freshness(long_c, now_wall=5000.0)
        expect(results, "多腿资金费率时间过旧 → 拒绝", "A 多腿资金费率数据过期" in w, w)
        short_c = SimpleNamespace(coin="A", ts=4950.0, long=SimpleNamespace(rate_ts=None),
                                  short=SimpleNamespace(rate_ts=4000.0))
        w = dq.check_funding_freshness(short_c, now_wall=5000.0)
        expect(results, "空腿资金费率时间过旧 → 拒绝", "A 空腿资金费率数据过期" in w, w)
        none_c = SimpleNamespace(coin="A", ts=0.0, long=SimpleNamespace(rate_ts=None),
                                 short=SimpleNamespace(rate_ts=None))
        w = dq.check_funding_freshness(none_c, now_wall=5000.0)
        expect(results, "资金费率缺少更新时间 → 拒绝", "A 资金费率缺少更新时间" in w, w)
    with settings_override(MAX_FUNDING_AGE_S=0.0):
        expect(results, "MAX_FUNDING_AGE_S=0（关闭）→ 放行",
               dq.check_funding_freshness(stale_c, now_wall=5000.0) == "")

    with settings_override(MAX_CONTRACT_MULT_DIFF_PCT=1.0):
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0)

        class _Live:
            live = True

            def __init__(self, rules: bool = True, mult: float = 1.0,
                         err: Exception | None = None) -> None:
                self.rules = rules
                self.mult = mult
                self.err = err

            def instrument(self, symbol):
                if self.err is not None:
                    raise self.err
                return object() if self.rules else None

            def contract_mult(self, symbol):
                return self.mult
        paper = {"binance": PaperClient("binance"), "bybit": PaperClient("bybit")}
        expect(results, "纸面客户端不做交易所规格对比 → 通过",
               dq.check_contract_specs(cand, paper) == "")
        expect(results, "实盘客户端乘数一致 → 通过",
               dq.check_contract_specs(cand, {"binance": _Live(), "bybit": _Live()}) == "")
        w = dq.check_contract_specs(cand, {"binance": _Live(mult=2.0), "bybit": _Live()})
        expect(results, "合约乘数不一致（偏差 100% > 1%）→ 拒绝",
               "合约乘数不一致" in w and "偏差 100.000%" in w and "上限 1%" in w, w)
        expect(results, "乘数偏差 0.5% 在容差内 → 通过",
               dq.check_contract_specs(cand, {"binance": _Live(mult=1.005), "bybit": _Live()}) == "")
        w = dq.check_contract_specs(cand, {"binance": _Live(rules=False), "bybit": _Live()})
        expect(results, "实盘合约规格不可用 → 拒绝", "合约规格/乘数不可用" in w, w)
        w = dq.check_contract_specs(cand, {"binance": _Live(mult=0.0), "bybit": _Live()})
        expect(results, "实盘乘数为 0 → 拒绝", "合约规格/乘数不可用" in w, w)
        w = dq.check_contract_specs(cand, {"binance": _Live(err=RuntimeError("api down")),
                                           "bybit": _Live()})
        expect(results, "合约规格查询异常 → 拒绝", "合约规格查询失败" in w and "api down" in w, w)
        w = dq.check_contract_specs(cand, {"binance": _Live()})
        expect(results, "缺少交易所客户端 → 拒绝", "没有 bybit 的客户端" in w, w)
        bad = make_opp("A", "binance", -1.0, "bybit", 0.0)
        bad.long.mult = 0.0
        w = dq.check_contract_specs(bad, {"binance": _Live(), "bybit": _Live()})
        expect(results, "信号乘数非正 → 拒绝", "多腿合约乘数必须为正数" in w, w)
        bad2 = make_opp("A", "binance", -1.0, "bybit", 0.0)
        bad2.long.mult = "abc"
        w = dq.check_contract_specs(bad2, {"binance": _Live(), "bybit": _Live()})
        expect(results, "信号乘数非数值 → 拒绝", "多腿合约乘数无效" in w, w)
        bad3 = make_opp("A", "binance", -1.0, "bybit", 0.0)
        bad3.long.mult = float("nan")
        w = dq.check_contract_specs(bad3, {"binance": _Live(), "bybit": _Live()})
        expect(results, "信号乘数 NaN → 拒绝", "多腿合约乘数必须为正数" in w, w)

    # ---- 8) 合约类型硬门槛：仅允许加密永续 ----
    cand_t = make_opp("A", "binance", -1.0, "bybit", 0.0)

    class _RulesLive:
        live = True

        def __init__(self, rules=None, err: Exception | None = None) -> None:
            self.rules = rules or InstrumentRules(symbol="AUSDT")
            self.err = err

        def instrument(self, symbol):
            if self.err is not None:
                raise self.err
            return self.rules

    ok_binance = _RulesLive(InstrumentRules(
        symbol="BTCUSDT", contract_type="PERPETUAL", underlying_type="COIN",
        underlying_subtypes=("PoW",)))
    ok_bybit = _RulesLive(InstrumentRules(
        symbol="BTCUSDT", contract_type="LinearPerpetual", symbol_type="", market_region=""))
    expect(results, "加密永续（Binance PERPETUAL/COIN + Bybit 空 symbolType/Region）→ 通过",
           dq.check_contract_type(cand_t, {"binance": ok_binance, "bybit": ok_bybit}) == "")
    expect(results, "纸面客户端 / 缺少客户端跳过类型检查 → 通过",
           dq.check_contract_type(cand_t, paper) == ""
           and dq.check_contract_type(cand_t, {"binance": ok_binance}) == "")

    binance_tradfi = _RulesLive(InstrumentRules(
        symbol="SAMSUNGUSDT", contract_type="TRADIFI_PERPETUAL",
        underlying_type="KR_EQUITY", underlying_subtypes=("TradFi",)))
    w = dq.check_contract_type(cand_t, {"binance": binance_tradfi, "bybit": ok_bybit})
    expect(results, "Binance TradFi 永续（TRADIFI_PERPETUAL/KR_EQUITY/TradFi）→ 拒绝",
           "非加密合约" in w and "TRADIFI_PERPETUAL" in w and "KR_EQUITY" in w
           and "拒绝开仓" in w, w)

    bt_stock = _RulesLive(InstrumentRules(
        symbol="SAMSUNGUSDT", contract_type="LinearPerpetual",
        symbol_type="stock", market_region="KR"))
    w = dq.check_contract_type(cand_t, {"binance": ok_binance, "bybit": bt_stock})
    expect(results, "Bybit 股票合约（symbolType=stock / marketRegion=KR）→ 拒绝",
           "非加密合约" in w and "symbolType=stock" in w and "marketRegion=KR" in w
           and "拒绝开仓" in w, w)

    bt_commodity = _RulesLive(InstrumentRules(symbol="XAUUSDT", symbol_type="commodity"))
    w = dq.check_contract_type(cand_t, {"binance": ok_binance, "bybit": bt_commodity})
    expect(results, "Bybit 商品合约（symbolType=commodity）→ 拒绝",
           "非加密合约" in w and "commodity" in w, w)

    bad_underlying = _RulesLive(InstrumentRules(
        symbol="X", contract_type="PERPETUAL", underlying_type="EQUITY"))
    w = dq.check_contract_type(cand_t, {"binance": bad_underlying, "bybit": ok_bybit})
    expect(results, "underlyingType 非 COIN（EQUITY）→ 拒绝",
           "非加密合约" in w and "underlyingType=EQUITY" in w, w)

    bad_region = _RulesLive(InstrumentRules(symbol="X", market_region="US"))
    w = dq.check_contract_type(cand_t, {"binance": ok_binance, "bybit": bad_region})
    expect(results, "marketRegion 非空（US）→ 拒绝", "非加密合约" in w and "marketRegion=US" in w, w)

    w = dq.check_contract_type(cand_t, {"binance": _RulesLive(err=RuntimeError("meta down")),
                                        "bybit": ok_bybit})
    expect(results, "合约类型查询异常 → 拒绝（fail-closed）",
           "合约类型查询失败" in w and "meta down" in w and "拒绝开仓" in w, w)

    # ---- 预检集成：每一项单独失败都拒绝开仓 ----
    def preflight(name: str, patch=None, extra: dict | None = None) -> str:
        kw = dict(ENTRY_DEFAULTS, MAX_FUNDING_AGE_S=180.0, MAX_CONTRACT_MULT_DIFF_PCT=1.0)
        kw.update(extra or {})
        with tempfile.TemporaryDirectory() as tmp, settings_override(**kw):
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)
            cand.ts = time.time()
            if patch is not None:
                patch(eng, clients, cand)
            return eng._preflight(cand, settings.per_leg_notional_usd())

    why = preflight("base")
    expect(results, "预检基线：全部硬门槛通过", why == "", why)

    def _p_stale(eng, clients, cand):
        c = clients["binance"]

        def ba(symbol):
            t = time.time() - 5.0
            c._record_quote_meta(symbol, t, t, "paper")
            return 1.0, 1.0
        c.best_bid_ask = ba

    def _p_tradfi(eng, clients, cand):
        class _TradFiPaper(PaperClient):
            live = True

            def instrument(self, symbol):
                r = PaperClient.instrument(self, symbol)
                return InstrumentRules(
                    symbol=r.symbol, qty_step=r.qty_step, min_qty=r.min_qty,
                    min_notional=r.min_notional, price_tick=r.price_tick,
                    contract_type="TRADIFI_PERPETUAL", underlying_type="KR_EQUITY",
                    underlying_subtypes=("TradFi",))
            def contract_mult(self, symbol):
                return 1.0
        eng.clients["binance"] = _TradFiPaper("binance", latency_ms=1.0)

    why = preflight("tradfi", _p_tradfi)
    expect(results, "预检：非加密/TradFi 合约 → 拒绝",
           "非加密合约" in why and "TRADIFI_PERPETUAL" in why and "拒绝开仓" in why, why)

    why = preflight("stale", _p_stale)
    expect(results, "预检：盘口过期 → 拒绝", "盘口数据过期" in why and "拒绝开仓" in why, why)

    def _p_nometa(eng, clients, cand):
        c = clients["binance"]
        c.best_bid_ask = lambda symbol: (1.0, 1.0)
        c.quote_meta = lambda symbol: None

    why = preflight("nometa", _p_nometa)
    expect(results, "预检：缺少时间戳元数据 → 拒绝", "缺少时间戳元数据" in why, why)

    def _p_skew(eng, clients, cand):
        for ex in ("binance", "bybit"):
            c = clients[ex]

            def ba(symbol, c=c, ex=ex):
                t = time.time()
                ex_ts = t - 1.8 if ex == "binance" else t - 0.1
                c._record_quote_meta(symbol, ex_ts, t - 0.05, "ws")
                return 1.0, 1.0
            c.best_bid_ask = ba

    why = preflight("skew", _p_skew)
    expect(results, "预检：两腿盘口时间偏差过大 → 拒绝",
           "两腿盘口时间偏差" in why and "数据不同步" in why, why)

    def _p_crossed(eng, clients, cand):
        c = clients["binance"]

        def ba(symbol):
            t = time.time()
            c._record_quote_meta(symbol, t, t, "paper")
            return 1.02, 1.0
        c.best_bid_ask = ba

    why = preflight("crossed", _p_crossed)
    expect(results, "预检：买一卖一倒挂 → 拒绝", "买一卖一倒挂" in why, why)

    def _p_ws(eng, clients, cand):
        clients["bybit"].feed_status = lambda symbol: {
            "mode": "ws", "connected": False, "last_ts": time.time()}

    why = preflight("ws", _p_ws)
    expect(results, "预检：WebSocket 连接断开 → 拒绝", "WebSocket 连接断开" in why, why)

    def _p_depth(eng, clients, cand):
        clients["binance"].order_book = lambda symbol, limit=20: ([(0.999, 1.0)], [(1.0, 1.0)])

    why = preflight("depth", _p_depth)
    expect(results, "预检：盘口深度不足 → 拒绝", "盘口深度不足" in why and "拒绝开仓" in why, why)

    def _p_funding_stale(eng, clients, cand):
        cand.ts = time.time() - 1000.0

    why = preflight("fund_stale", _p_funding_stale)
    expect(results, "预检：资金费率信号过期 → 拒绝", "A 信号资金费率数据过期" in why, why)

    def _p_funding_ts0(eng, clients, cand):
        cand.ts = 0.0

    why = preflight("fund_ts0", _p_funding_ts0)
    expect(results, "预检：资金费率缺少更新时间 → 拒绝", "A 资金费率缺少更新时间" in why, why)

    def _p_mult(eng, clients, cand):
        c = clients["binance"]
        c.live = True
        c.instrument = lambda symbol: object()
        c.contract_mult = lambda symbol: 2.0

    why = preflight("mult", _p_mult)
    expect(results, "预检：合约乘数与交易所规格不一致 → 拒绝", "合约乘数不一致" in why, why)

    def _p_gates_off(eng, clients, cand):
        _p_stale(eng, clients, cand)
        cand.ts = 0.0

    why = preflight("gates_off", _p_gates_off,
                    {"MAX_BOOK_AGE_MS": 0.0, "MAX_CROSS_EXCHANGE_SKEW_MS": 0.0,
                     "MAX_FUNDING_AGE_S": 0.0})
    expect(results, "预检：三项时间门槛显式关闭后放行（开关语义一致）", why == "", why)


# ====================================================================== 6 审计账本
class _LedgerClock:
    def __init__(self, t: float) -> None:
        self.t = float(t)

    def __call__(self) -> float:
        return self.t

    def advance(self, s: float) -> None:
        self.t += s


class BoomLedger:
    def __init__(self) -> None:
        self.calls = 0

    def append_event(self, *a, **k):
        self.calls += 1
        raise RuntimeError("ledger boom event")

    def append_trade(self, *a, **k):
        self.calls += 1
        raise RuntimeError("ledger boom trade")

    def summary(self):
        raise RuntimeError("ledger boom summary")

    def verify(self):
        raise RuntimeError("ledger boom verify")


def scenario_6_ledger(results: list[bool]) -> None:
    print("\n[6] 独立 append-only 审计账本（哈希链/幂等/校验/备份/故障隔离/CLI）")
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        clk = _LedgerClock(1000.0)
        aud = base / "unit"
        led = AuditLedger(aud, backup_interval_s=0.0, clock=clk)
        b1 = led.append_event("TEST_EVT", {"x": 1.0, "nan": float("nan"), "inf": float("inf"),
                                           "p": Path("a/b"), "nested": {"ok": True}},
                              trade_id="T1", run_id="R1", event_id="ev-1")
        expect(results, "追加事件：版本/唯一ID/关联ID/序号/前哈希/校验和齐全，NaN→null、Path→str",
               isinstance(b1, dict) and b1["version"] == 1 and b1["event_id"] == "ev-1"
               and b1["seq"] == 1 and b1["ts"] == 1000.0 and b1["type"] == "TEST_EVT"
               and b1["trade_id"] == "T1" and b1["run_id"] == "R1" and b1["prev_hash"] == ""
               and len(b1["checksum"]) == 64 and b1["data"]["x"] == 1.0
               and b1["data"]["nan"] is None and b1["data"]["inf"] is None
               and b1["data"]["p"] == str(Path("a/b"))
               and b1["data"]["nested"] == {"ok": True}, str(b1))
        dup = led.append_event("TEST_EVT", {}, event_id="ev-1")
        expect(results, "重复 event_id 幂等跳过（不重复记账、不追加行）",
               dup is None and len(_read_jsonl(aud / EVENTS_FILE)) == 1)
        b2 = led.append_event("E2", {"v": 2}, event_id="ev-2")
        expect(results, "事件序号递增且 prev_hash 链接前一条 checksum",
               b2["seq"] == 2 and b2["prev_hash"] == b1["checksum"])
        t1 = led.append_trade("OPEN", {"a": 1}, trade_id="T1", event_id="tr-1")
        expect(results, "交易账本写入独立文件（trade_ledger.jsonl），seq 独立计数",
               t1["seq"] == 1 and t1["type"] == "OPEN" and t1["trade_id"] == "T1"
               and len(_read_jsonl(aud / LEDGER_FILE)) == 1
               and len(_read_jsonl(aud / EVENTS_FILE)) == 2)

        led2 = AuditLedger(aud, backup_interval_s=0.0, clock=clk)
        dup2 = led2.append_event("E2", {}, event_id="ev-2")
        b3 = led2.append_event("E3", {}, event_id="ev-3")
        t2 = led2.append_trade("CLOSE", {}, event_id="tr-2")
        expect(results, "重启后恢复索引：继续去重、序号与哈希链续接",
               dup2 is None and b3["seq"] == 3 and b3["prev_hash"] == b2["checksum"]
               and t2["seq"] == 2 and t2["prev_hash"] == t1["checksum"])
        ver = led2.verify()
        expect(results, "verify() 完整校验通过并统计记录数",
               ver["ok"] and ver["issues"] == []
               and ver["files"]["ledger"]["records"] == 2
               and ver["files"]["events"]["records"] == 3, str(ver))
        summ = led2.summary()
        expect(results, "summary() 展示路径/记录数/错误数",
               summ["enabled"] is True and summ["records"] == {"ledger": 2, "events": 3}
               and summ["errors"] == 0 and Path(summ["trade_path"]).name == LEDGER_FILE,
               str(summ))

        # 篡改：改内容 → checksum 不匹配
        ev_path = aud / EVENTS_FILE
        lines = ev_path.read_text(encoding="utf-8").splitlines()
        lines[0] = lines[0].replace('"type":"TEST_EVT"', '"type":"HACKED"')
        ev_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        ver_t = led2.verify()
        expect(results, "篡改单行内容 → checksum 不匹配，verify 失败",
               not ver_t["ok"]
               and any("events: line 1: checksum 不匹配" in x for x in ver_t["issues"]),
               str(ver_t["issues"]))

        # 删除首行 → seq 不连续 + prev_hash 链断裂
        drop = base / "drop"
        led_d = AuditLedger(drop, backup_interval_s=0.0, clock=clk)
        led_d.append_event("A", {}, event_id="d1")
        led_d.append_event("B", {}, event_id="d2")
        dp = drop / EVENTS_FILE
        dlines = dp.read_text(encoding="utf-8").splitlines()
        dp.write_text("\n".join(dlines[1:]) + "\n", encoding="utf-8")
        ver_d = led_d.verify()
        expect(results, "首行被删 → 检出 seq 不连续与 prev_hash 链断裂",
               not ver_d["ok"]
               and any("events: line 1: seq 不连续（2 != 1）" in x for x in ver_d["issues"])
               and any("events: line 1: prev_hash 链断裂" in x for x in ver_d["issues"]),
               str(ver_d["issues"]))

        # 损坏 JSON 行
        corrupt = base / "corrupt"
        led_c0 = AuditLedger(corrupt, backup_interval_s=0.0, clock=clk)
        led_c0.append_event("A", {}, event_id="c1")
        with (corrupt / EVENTS_FILE).open("a", encoding="utf-8") as fh:
            fh.write("not-json\n")
        ver_c = led_c0.verify()
        expect(results, "损坏 JSON 行 → 检出 JSON 损坏，verify 失败",
               not ver_c["ok"]
               and any("events: line 2: JSON 损坏" in x for x in ver_c["issues"]),
               str(ver_c["issues"]))

        # 定期备份 + 保留 N 份（含首写只建基线不立即备份）
        bdir = base / "backup"
        clk_b = _LedgerClock(1000.0)
        led_b = AuditLedger(bdir, backup_interval_s=60.0, backup_keep=2, clock=clk_b)
        led_b.append_trade("OPEN", {"i": 1}, event_id="b1")
        expect(results, "首次写入只建立备份基线，不产生备份目录",
               not (bdir / "ledger_backups").exists())
        led_b.append_event("E", {}, event_id="e1")
        clk_b.advance(61.0)
        led_b.append_trade("OPEN", {"i": 2}, event_id="b2")
        dirs = sorted((bdir / "ledger_backups").iterdir(), key=lambda p: p.name)
        expect(results, "达到备份间隔 → 备份两本账本文件到时间戳目录",
               len(dirs) == 1
               and {p.name for p in dirs[0].iterdir()} == {LEDGER_FILE, EVENTS_FILE},
               str([p.name for p in dirs]))
        clk_b.advance(61.0)
        led_b.append_trade("OPEN", {"i": 3}, event_id="b3")
        clk_b.advance(61.0)
        led_b.append_trade("OPEN", {"i": 4}, event_id="b4")
        dirs = sorted((bdir / "ledger_backups").iterdir(), key=lambda p: p.name)
        want_names = [time.strftime("%Y%m%d_%H%M%S", time.localtime(t)) for t in (1122.0, 1183.0)]
        expect(results, "超过保留份数（keep=2）→ 仅保留最近 2 份备份",
               [p.name for p in dirs] == want_names,
               f"got={[p.name for p in dirs]} want={want_names}")

        coll = base / "backup_coll"
        led_col = AuditLedger(coll, backup_interval_s=0.0, clock=_LedgerClock(2000.0))
        led_col.append_trade("OPEN", {}, event_id="c1")
        led_col.append_event("E", {}, event_id="ce1")
        r1 = led_col.backup_now()
        r2 = led_col.backup_now()
        expect(results, "backup_now 返回文件夹/文件清单；同秒重复备份自动加 _2 后缀且都含两文件",
               isinstance(r1, dict) and isinstance(r2, dict)
               and r1["folder"] != r2["folder"]
               and Path(r2["folder"]).name.endswith("_2")
               and set(r1["files"]) == {LEDGER_FILE, EVENTS_FILE}
               and set(r2["files"]) == {LEDGER_FILE, EVENTS_FILE}
               and Path(r2["folder"]).is_dir()
               and {p.name for p in Path(r2["folder"]).iterdir()} == {LEDGER_FILE, EVENTS_FILE},
               f"{r1} | {r2}")

        # 禁用 / 初始化失败：绝不抛异常
        dis_dir = base / "disabled"
        led_dis = AuditLedger(dis_dir, enabled=False)
        expect(results, "禁用账本：写入返回 None、verify 返回 ledger disabled、backup_now→None、不建目录",
               led_dis.append_event("A", {}) is None and led_dis.append_trade("OPEN", {}) is None
               and led_dis.verify() == {"ok": True, "files": {}, "issues": ["ledger disabled"]}
               and led_dis.backup_now() is None and led_dis.summary()["enabled"] is False
               and not dis_dir.exists())
        bad_path = base / "not_a_dir"
        bad_path.write_text("x", encoding="utf-8")
        led_bad = AuditLedger(bad_path)
        res_bad = led_bad.append_trade("OPEN", {}, event_id="x1")
        expect(results, "base_dir 为普通文件（初始化失败）→ 构造不抛异常、写入返回 None、错误被记录",
               res_bad is None and led_bad.summary()["errors"] >= 1)

    # ---- 引擎健康路径：开仓 → 单腿缺失紧急平仓，全链路入账 ----
    with tempfile.TemporaryDirectory() as tmp:
        tdir = Path(tmp)
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        aud = tdir / "audit"
        led = AuditLedger(aud, backup_interval_s=0.0)
        eng.ledger = led
        out, pos = _open_a(eng, src, clock)
        trades = _read_jsonl(aud / LEDGER_FILE)
        events = _read_jsonl(aud / EVENTS_FILE)
        expect(results, "开仓写入 OPEN 交易记录（event_id=open-<id>、run_id、候选与初始预测）",
               len(trades) == 1 and trades[0]["type"] == "OPEN"
               and trades[0]["trade_id"] == pos.id
               and trades[0]["event_id"] == f"open-{pos.id}"
               and trades[0]["run_id"].startswith("run-")
               and trades[0]["data"]["id"] == pos.id and trades[0]["data"]["status"] == "OPEN"
               and trades[0]["data"]["candidate"]["coin"] == "A"
               and set(trades[0]["data"]["cashflow_forecast"]["horizons"]) == {"6h", "12h", "24h"},
               f"n={len(trades)}")
        cand_ev = [e for e in events if e["type"] == "CANDIDATE_SNAPSHOT"]
        dec_ev = [e for e in events if e["type"] == "DECISION"]
        cf_ev = [e for e in events if e["type"] == "CASHFLOW_FORECAST"]
        expect(results, "事件链：候选快照(含排名与预期收益) → 决策 OPEN → 现金流预测",
               len(cand_ev) == 1 and cand_ev[0]["data"]["count"] == 1
               and cand_ev[0]["data"]["funding_ranked"][0]["rank"] == 1
               and cand_ev[0]["data"]["funding_ranked"][0]["coin"] == "A"
               and cand_ev[0]["data"]["funding_ranked"][0]["expected_net_pct"] is not None
               and len(dec_ev) == 1 and dec_ev[0]["data"]["actions"][0]["type"] == "OPEN"
               and len(cf_ev) == 1 and cf_ev[0]["trade_id"] == pos.id,
               f"cand={len(cand_ev)} dec={len(dec_ev)} cf={len(cf_ev)}")
        expect(results, "账本与 state.json 分离存放",
               (tdir / "state.json").exists() and not (aud / "state.json").exists()
               and (aud / LEDGER_FILE).exists() and (aud / EVENTS_FILE).exists())

        clients["bybit"].positions[pos.short_symbol] = 0.0
        gout = eng.run_guard_once()
        trades = _read_jsonl(aud / LEDGER_FILE)
        events = _read_jsonl(aud / EVENTS_FILE)
        close_rec = trades[1] if len(trades) > 1 else {}
        cdata = close_rec.get("data") or {}
        expect(results, "单腿缺失紧急平仓：残余已平掉并因外部持仓篡改停机（账本写入不阻塞风控）",
               len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1
               and store.halted and gout["state"] == "HALTED"
               and any(e["type"] == "EXTERNAL_POSITION_TAMPERED" for e in events),
               f"pos={len(store.positions)} state={gout['state']} halted={store.halted}")
        expect(results, "CLOSE 交易终态：成交价/费用/资金费/基差/最终净利/轮换原因齐全",
               len(trades) == 2 and close_rec["type"] == "CLOSE"
               and close_rec["trade_id"] == pos.id
               and close_rec["event_id"] == f"close-{pos.id}"
               and cdata.get("status") == "CLOSED"
               and cdata.get("exit_price_long") is not None
               and cdata.get("exit_price_short") is not None
               and cdata.get("entry_fee_usd") is not None
               and cdata.get("exit_fee_usd") is not None
               and cdata.get("final_net_usd") is not None
               and cdata.get("basis_pnl_usd") is not None
               and cdata.get("funding_observed_usd") is not None
               and str(cdata.get("rotation_reason", "")).startswith("紧急风控"),
               f"close_keys={sorted(cdata)[:12] if cdata else None}")
        em = [e for e in events if e["type"] == "EMERGENCY_CLOSE"]
        tr = [e for e in events if e["type"] == "STATE_TRANSITION"]
        expect(results, "事件链：EMERGENCY_CLOSE(closed=True) + 状态转换 NORMAL→EMERGENCY→HALTED",
               len(em) == 1 and em[0]["data"].get("closed") is True
               and em[0]["data"].get("position_id") == pos.id
               and any(e["data"].get("from") == "NORMAL" and e["data"].get("to") == "EMERGENCY" for e in tr)
               and any(e["data"].get("from") == "NORMAL" and e["data"].get("to") == "HALTED" for e in tr),
               f"em={len(em)} tr={[(e['data'].get('from'), e['data'].get('to')) for e in tr]}")
        ver = led.verify()
        expect(results, "健康路径全链路哈希链校验通过", ver["ok"], str(ver.get("issues")))

    # ---- 故障隔离：账本全部抛异常也不能阻塞开仓/紧急平仓/查询 ----
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        boom = BoomLedger()
        eng.ledger = boom
        out, pos = _open_a(eng, src, clock)
        expect(results, "账本写入抛异常：不影响正常开仓",
               len(store.positions) == 1 and store.positions[0].id == pos.id
               and boom.calls > 0 and not store.halted,
               f"calls={boom.calls}")
        clients["bybit"].positions[pos.short_symbol] = 0.0
        gout = eng.run_guard_once()
        expect(results, "账本写入抛异常：不影响紧急平仓与成交记录，外部篡改后正常停机",
               len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1
               and store.halted and gout["state"] == "HALTED",
               f"positions={len(store.positions)} state={gout['state']}")
        rep = eng.status_report()
        expect(results, "status_report 容错：ledger 返回 error 对象、ledger_verify 为 None、查询正常",
               rep["ledger"] == {"error": "ledger boom summary"}
               and rep["ledger_verify"] is None and rep["state"]["state"] == "HALTED"
               and rep["trades"] == 1, str(rep["ledger"]))

    # ---- CLI：--ledger-verify / --backup-ledger ----
    with tempfile.TemporaryDirectory() as tmp:
        tdir = Path(tmp)
        pre = AuditLedger(tdir, enabled=True, backup_interval_s=0.0)
        pre.append_trade("OPEN", {"id": "x"}, trade_id="x", event_id="bk-1")
        pre.append_event("X", {"k": 1}, event_id="ev-1")
        state_path = tdir / "state.json"

        def run_cli(args: list[str]) -> tuple[int, str]:
            buf = io.StringIO()
            with settings_override(DRY_RUN=True, SANDBOX=False, LEDGER_ENABLED=True,
                                   LEDGER_BACKUP_INTERVAL_S=0.0), redirect_stdout(buf):
                rc = engine_mod.main(args)
            return rc, buf.getvalue()

        rc, out = run_cli(["--ledger-verify", "--state", str(state_path)])
        ver = json.loads(out)
        expect(results, "CLI --ledger-verify：退出码 0，输出 JSON ok=True 与记录数",
               rc == 0 and ver["ok"] is True
               and ver["files"]["ledger"]["records"] == 1
               and ver["files"]["events"]["records"] == 1, f"rc={rc}")
        rc, out = run_cli(["--backup-ledger", "--state", str(state_path)])
        res = json.loads(out)
        expect(results, "CLI --backup-ledger：退出码 0，备份目录存在且含两文件",
               rc == 0 and Path(res["folder"]).is_dir()
               and set(res["files"]) == {LEDGER_FILE, EVENTS_FILE}
               and (Path(res["folder"]) / LEDGER_FILE).exists()
               and (Path(res["folder"]) / EVENTS_FILE).exists(), f"rc={rc} res={res}")
        with (tdir / EVENTS_FILE).open("a", encoding="utf-8") as fh:
            fh.write("not-json\n")
        rc, out = run_cli(["--ledger-verify", "--state", str(state_path)])
        ver2 = json.loads(out)
        expect(results, "CLI --ledger-verify 发现损坏行：退出码 2、ok=False、issues 指明 JSON 损坏",
               rc == 2 and ver2["ok"] is False and ver2["issues"]
               and any("JSON 损坏" in x for x in ver2["issues"]),
               f"rc={rc} issues={ver2.get('issues')}")


# ====================================================================== 7 运行状态机
def scenario_7_runtime_state(results: list[bool]) -> None:
    print("\n[7] 五态运行状态机（定义/迁移矩阵/持久化；引擎 DEGRADED/RECOVERING/EMERGENCY/HALTED；CLI）")
    # ---- 纯定义与迁移矩阵 ----
    expect(results, "五态定义齐全，交易/禁止开仓集合正确",
           rs.STATES == ("NORMAL", "DEGRADED", "RECOVERING", "EMERGENCY", "HALTED")
           and rs.TRADING_STATES == {rs.NORMAL}
           and rs.NO_ENTRY_STATES == {rs.DEGRADED, rs.RECOVERING, rs.EMERGENCY, rs.HALTED},
           str(rs.STATES))
    expect(results, "normalize_state：小写归一、halted 覆盖为 HALTED、未知/空回退 NORMAL",
           rs.normalize_state(" degraded ") == "DEGRADED"
           and rs.normalize_state("emergency") == "EMERGENCY"
           and rs.normalize_state("DEGRADED", halted=True) == "HALTED"
           and rs.normalize_state("bogus") == "NORMAL"
           and rs.normalize_state("") == "NORMAL" and rs.normalize_state(None) == "NORMAL")
    matrix_ok = (
        rs.can_transition(rs.NORMAL, rs.DEGRADED)
        and rs.can_transition(rs.NORMAL, rs.RECOVERING)
        and rs.can_transition(rs.NORMAL, rs.EMERGENCY)
        and rs.can_transition(rs.NORMAL, rs.HALTED)
        and rs.can_transition(rs.DEGRADED, rs.NORMAL)
        and rs.can_transition(rs.DEGRADED, rs.RECOVERING)
        and rs.can_transition(rs.DEGRADED, rs.EMERGENCY)
        and rs.can_transition(rs.RECOVERING, rs.NORMAL)
        and rs.can_transition(rs.RECOVERING, rs.DEGRADED)
        and rs.can_transition(rs.RECOVERING, rs.EMERGENCY)
        and rs.can_transition(rs.EMERGENCY, rs.NORMAL)
        and rs.can_transition(rs.EMERGENCY, rs.RECOVERING)
        and rs.can_transition(rs.EMERGENCY, rs.DEGRADED)
        and rs.can_transition(rs.EMERGENCY, rs.HALTED)
        and rs.can_transition(rs.HALTED, rs.NORMAL)
        and rs.can_transition(rs.HALTED, rs.RECOVERING)
        and rs.can_transition(rs.HALTED, rs.DEGRADED)
        and not rs.can_transition(rs.HALTED, rs.EMERGENCY)
    )
    expect(results, "迁移矩阵：同态恒等；仅 HALTED→EMERGENCY 非法",
           matrix_ok and all(rs.can_transition(s, s) for s in rs.STATES)
           and rs.ALLOWED_TRANSITIONS[rs.HALTED] == frozenset({rs.NORMAL, rs.RECOVERING, rs.DEGRADED}),
           str(sorted(rs.ALLOWED_TRANSITIONS[rs.HALTED])))
    expect(results, "describe 带中文说明；make_record 归一化/时间戳舍入/meta 复制",
           rs.describe(rs.DEGRADED).startswith("DEGRADED（")
           and "数据异常" in rs.describe(rs.DEGRADED)
           and "停机" in rs.describe(rs.HALTED)
           and rs.make_record("normal", "halted", "boom", ts=123.4567, meta={"a": 1}) ==
               {"ts": 123.457, "from": "NORMAL", "to": "HALTED", "reason": "boom", "meta": {"a": 1}})

    # ---- StateStore 持久化 / 非法转换 / 停机人工恢复 ----
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "state.json"
        st = StateStore(path)
        expect(results, "set_runtime_state NORMAL→DEGRADED 成功并记录历史",
               st.set_runtime_state(rs.DEGRADED, "数据异常", now=100.0) is True
               and st.runtime_state == "DEGRADED" and st.state_reason == "数据异常"
               and st.state_changed_ts == 100.0
               and st.state_history == [{"ts": 100.0, "from": "NORMAL", "to": "DEGRADED",
                                         "reason": "数据异常", "meta": {}}],
               str(st.state_history))
        st.save()
        st2 = StateStore(path)
        expect(results, "状态与历史持久化到 state.json（version 2）并可重载",
               st2.runtime_state == "DEGRADED" and st2.state_reason == "数据异常"
               and st2.state_changed_ts == 100.0 and len(st2.state_history) == 1
               and json.loads(path.read_text(encoding="utf-8"))["version"] == 2)
        expect(results, "同状态重复设置：仅更新原因，不追加历史记录",
               st2.set_runtime_state(rs.DEGRADED, "原因2", now=150.0) is True
               and st2.state_reason == "原因2" and len(st2.state_history) == 1
               and st2.state_changed_ts == 100.0)
        st2.halt("h", now=200.0)
        expect(results, "halt()：进入 HALTED、置 halted/halt_reason、追加 DEGRADED→HALTED 历史",
               st2.halted is True and st2.runtime_state == "HALTED"
               and st2.halt_reason == "h" and st2.state_reason == "h"
               and st2.state_history[-1]["from"] == "DEGRADED"
               and st2.state_history[-1]["to"] == "HALTED"
               and st2.state_history[-1]["ts"] == 200.0)
        expect(results, "HALTED 禁止自动离开：非 manual 的 NORMAL 转换返回 False 且不改状态",
               st2.set_runtime_state(rs.NORMAL, "auto", now=250.0) is False
               and st2.halted is True and st2.runtime_state == "HALTED"
               and len(st2.state_history) == 2)
        expect(results, "HALTED→EMERGENCY 非法：即使 manual=True 也返回 False",
               st2.set_runtime_state(rs.EMERGENCY, "x", now=260.0, manual=True) is False
               and st2.runtime_state == "HALTED" and len(st2.state_history) == 2)
        snap = st2.state_snapshot()
        expect(results, "state_snapshot：HALTED 描述/停机原因/最近转换",
               snap["state"] == "HALTED" and snap["halted"] is True
               and snap["halt_reason"] == "h" and "停机" in snap["description"]
               and len(snap["recent_transitions"]) == 2)
        ok = st2.clear_halt(next_state=rs.RECOVERING, reason="人工清除停机", now=300.0)
        expect(results, "clear_halt(RECOVERING)：解除 halted、记录 HALTED→RECOVERING、状态 RECOVERING",
               ok is True and st2.halted is False and st2.halt_reason == ""
               and st2.runtime_state == "RECOVERING" and st2.state_reason == "人工清除停机"
               and st2.state_changed_ts == 300.0
               and st2.state_history[-1] == {"ts": 300.0, "from": "HALTED", "to": "RECOVERING",
                                             "reason": "人工清除停机", "meta": {}})
        st2.save()
        st3 = StateStore(path)
        expect(results, "RECOVERING 重新加载后 halted=False、状态保持",
               st3.runtime_state == "RECOVERING" and st3.halted is False
               and st3.state_history[-1]["to"] == "RECOVERING")
        st4 = StateStore(Path(tmp) / "state2.json")
        st4.halt("h2", now=10.0)
        st4.save()
        st5 = StateStore(Path(tmp) / "state2.json")
        expect(results, "无持仓 clear_halt 回 NORMAL；历史 HALTED→NORMAL",
               st5.clear_halt(next_state=rs.NORMAL, reason="人工清除停机", now=20.0) is True
               and st5.runtime_state == rs.NORMAL and st5.halted is False
               and st5.state_history[-1]["from"] == "HALTED"
               and st5.state_history[-1]["to"] == "NORMAL")

    def _boom(*_a, **_k):
        raise RuntimeError("api down")

    # ---- 引擎 DEGRADED：数据不完整 → 禁止新开/轮换、非裸仓；数据恢复自动解除 ----
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        out, pos = _open_a(eng, src, clock)
        expect(results, "基线：正常开仓后运行状态 NORMAL",
               out.get("state") == "NORMAL" and len(store.positions) == 1,
               str(out.get("state")))
        bad = clients["bybit"]
        orig_risk, orig_qty = bad.position_risk, bad.position_qty
        bad.position_risk = _boom
        bad.position_qty = _boom
        calls0 = total_calls(clients)
        src.opps = [make_opp("B", "binance", -2.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"B": [make_quote("B", [("binance", -2.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "数据不完整 → NORMAL→DEGRADED：拒绝新开/轮换、不下单、非裸仓、不停机",
               out["state"] == "DEGRADED" and out["halted"] is False
               and out["actions"][0].type == "NONE" and "数据" in out["actions"][0].reason
               and len(store.positions) == 1 and total_calls(clients) == calls0
               and len(store.trades) == 0 and not store.halted
               and store.runtime_state == "DEGRADED"
               and any("NORMAL → DEGRADED" in x for x in logs),
               f"state={out['state']} reason={out['actions'][0].reason}")
        reloaded = StateStore(Path(tmp) / "state.json")
        expect(results, "DEGRADED 已持久化到 state.json（含 NORMAL→DEGRADED 历史）",
               reloaded.runtime_state == "DEGRADED"
               and reloaded.state_history[-1]["from"] == "NORMAL"
               and reloaded.state_history[-1]["to"] == "DEGRADED"
               and "数据" in reloaded.state_reason,
               str(reloaded.state_history[-1:]))
        out2 = eng.run_once()
        expect(results, "DEGRADED 持续期间保持 DEGRADED，不重复追加历史",
               out2["state"] == "DEGRADED" and out2["actions"][0].type == "NONE"
               and len(store.state_history) == 1 and total_calls(clients) == calls0,
               f"hist={len(store.state_history)}")
        bad.position_risk, bad.position_qty = orig_risk, orig_qty
        src.opps = []
        src.quotes = {}
        out3 = eng.run_once()
        expect(results, "数据恢复完整 → 自动解除 DEGRADED 回 NORMAL，原仓保留",
               out3["state"] == "NORMAL" and store.runtime_state == "NORMAL"
               and any("解除 DEGRADED" in x for x in logs)
               and len(store.positions) == 1 and store.positions[0].id == pos.id
               and store.state_history[-1]["from"] == "DEGRADED"
               and store.state_history[-1]["to"] == "NORMAL"
               and len(store.trades) == 0 and total_calls(clients) == calls0,
               f"state={out3['state']} hist={[(h['from'], h['to']) for h in store.state_history]}")

    # ---- 引擎 RECOVERING：不盲目重提交；完整巡检确认后退出；有减仓残留则升级 EMERGENCY ----
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        out, pos = _open_a(eng, src, clock)
        ok = eng._set_state(rs.RECOVERING, "启动对账通过，存在持仓，等待首轮巡检确认后恢复 NORMAL",
                            clock.now())
        expect(results, "_set_state RECOVERING 成功并持久化/记录转换日志",
               ok is True and store.runtime_state == "RECOVERING"
               and any("NORMAL → RECOVERING" in x for x in logs))
        bad = clients["bybit"]
        orig_risk, orig_qty = bad.position_risk, bad.position_qty
        bad.position_risk = _boom
        bad.position_qty = _boom
        calls0 = total_calls(clients)
        src.opps = [make_opp("B", "binance", -2.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"B": [make_quote("B", [("binance", -2.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "RECOVERING + 数据不完整：不降级、不盲目下单/重提交、保持 RECOVERING",
               out["state"] == "RECOVERING" and out["actions"][0].type == "NONE"
               and "本轮仓位数据不完整" in out["actions"][0].reason
               and len(store.positions) == 1 and total_calls(clients) == calls0
               and len(store.trades) == 0 and not store.halted
               and store.runtime_state == "RECOVERING",
               f"state={out['state']} reason={out['actions'][0].reason}")
        bad.position_risk, bad.position_qty = orig_risk, orig_qty
        src.opps = []
        src.quotes = {}
        out = eng.run_once()
        expect(results, "RECOVERING：数据完整且首轮巡检确认 → 自动退出 RECOVERING 回 NORMAL，原仓保留",
               out["state"] == "NORMAL" and store.runtime_state == "NORMAL"
               and any("退出 RECOVERING" in x for x in logs)
               and len(store.positions) == 1 and store.positions[0].id == pos.id
               and store.state_history[-1]["from"] == "RECOVERING"
               and store.state_history[-1]["to"] == "NORMAL"
               and len(store.trades) == 0 and total_calls(clients) == calls0,
               f"state={out['state']} hist={[(h['from'], h['to']) for h in store.state_history]}")

    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        out, pos = _open_a(eng, src, clock)
        pos.delever_active = True
        eng._set_state(rs.RECOVERING, "恢复对账", clock.now())
        calls0 = total_calls(clients)
        guard = eng.run_guard_once()
        expect(results, "RECOVERING 巡检发现 delever_active 残留 → 升级 EMERGENCY（不盲目恢复/下单）",
               guard["state"] == "EMERGENCY" and store.runtime_state == "EMERGENCY"
               and not store.halted and pos.delever_active is True
               and pos.status == "OPEN"
               and "恢复期发现减仓/划转/未完成风险处置" in store.state_reason
               and any("尚无对应划转任务记录" in x for x in logs)
               and len(store.positions) == 1 and total_calls(clients) == calls0
               and len(store.trades) == 0
               and store.state_history[-1]["from"] == "RECOVERING"
               and store.state_history[-1]["to"] == "EMERGENCY",
               f"state={guard['state']} reason={store.state_reason}")

    # ---- 引擎 EMERGENCY：暂停常规开仓/轮换，保留风险处置能力 ----
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        out, pos = _open_a(eng, src, clock)
        pos.delever_active = True
        ok = eng._set_state(rs.EMERGENCY, "risk disposal", clock.now())
        calls0 = total_calls(clients)
        src.opps = [make_opp("B", "binance", -2.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"B": [make_quote("B", [("binance", -2.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "EMERGENCY：巡检保持 EMERGENCY，常规开仓/轮换暂停且不下单、持仓保留",
               ok is True and out["state"] == "EMERGENCY" and out["halted"] is False
               and out["actions"][0].type == "NONE"
               and "运行状态 EMERGENCY" in out["actions"][0].reason
               and "暂停常规开仓/轮换" in out["actions"][0].reason
               and len(store.positions) == 1 and store.positions[0].id == pos.id
               and total_calls(clients) == calls0 and len(store.trades) == 0,
               f"state={out['state']} reason={out['actions'][0].reason}")

    # ---- 引擎 HALTED：停止自动交易，但不阻塞人工查询 ----
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        out, pos = _open_a(eng, src, clock)
        store.halt("test halt", clock.now())
        calls0 = total_calls(clients)
        src.opps = [make_opp("B", "binance", -2.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"B": [make_quote("B", [("binance", -3.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        expect(results, "HALTED：run_once 直接返回 halted=True/state=HALTED、无动作、不下单、持仓保留",
               out["halted"] is True and out["actions"] == [] and out["state"] == "HALTED"
               and len(store.positions) == 1 and total_calls(clients) == calls0
               and len(store.trades) == 0 and any("[已停机] test halt" in x for x in logs),
               f"halted={out.get('halted')} state={out.get('state')}")
        guard = eng.run_guard_once()
        expect(results, "HALTED：巡检不执行任何交易（halted=True, checked=0, results=[]）",
               guard["halted"] is True and guard["checked"] == 0 and guard["results"] == []
               and guard["state"] == "HALTED")
        rep = eng.status_report()
        expect(results, "HALTED：status_report 仍可查询（状态/停机原因/持仓/无账本）",
               rep["state"]["state"] == "HALTED" and rep["state"]["halted"] is True
               and rep["state"]["reason"] == "test halt"
               and "停机" in rep["state"]["description"]
               and len(rep["positions"]) == 1 and rep["trades"] == 0
               and rep["ledger"] is None and rep["ledger_verify"] is None,
               f"state={rep['state']['state']} reason={rep['state']['reason']}")

    # ---- CLI：--status 在 HALTED 下可用；--clear-halt 人工恢复 ----
    with tempfile.TemporaryDirectory() as tmp:
        tdir = Path(tmp)
        state_path = tdir / "state.json"
        st = StateStore(state_path)
        st.add_position(make_position("A"))
        st.halt("test halt", now=BASE_T)
        st.save()

        def run_cli(args: list[str]) -> tuple[int, str]:
            buf = io.StringIO()
            saved_alert_cls = engine_mod.AlertManager

            def _disabled_alert(**kw):
                return AlertManager(webhook_url="", telegram_bot_token="", telegram_chat_id="",
                                    discord_webhook_url="", wecom_webhook_url="",
                                    log_fn=kw.get("log_fn"))

            engine_mod.AlertManager = _disabled_alert
            try:
                with settings_override(DRY_RUN=True, SANDBOX=False, PRICE_CONV_ENABLED=False,
                                       FUNDING_SPIKE_ENABLED=False, LEDGER_ENABLED=True,
                                       LEDGER_BACKUP_INTERVAL_S=0.0), redirect_stdout(buf):
                    rc = engine_mod.main(args)
            finally:
                engine_mod.AlertManager = saved_alert_cls
            return rc, buf.getvalue()

        rc, out = run_cli(["--status", "--state", str(state_path), "--no-log-file"])
        rep = json.loads(out)
        expect(results, "CLI --status 在 HALTED 下可用：退出码 0、纯 JSON、状态/原因/持仓/账本校验",
               rc == 0 and rep["state"]["state"] == "HALTED" and rep["state"]["halted"] is True
               and rep["state"]["reason"] == "test halt" and len(rep["positions"]) == 1
               and rep["ledger_verify"]["ok"] is True, f"rc={rc} out={out[:120]!r}")
        rc, out = run_cli(["--clear-halt", "--status", "--state", str(state_path), "--no-log-file"])
        rep = json.loads(out)
        expect(results, "CLI --clear-halt（有持仓）→ RECOVERING：halted=False、描述含对账/恢复",
               rc == 0 and rep["state"]["state"] == "RECOVERING" and rep["state"]["halted"] is False
               and rep["state"]["reason"] == "人工清除停机"
               and "对账/恢复" in rep["state"]["description"]
               and len(rep["positions"]) == 1, f"rc={rc} state={rep.get('state')}")
        st2 = StateStore(state_path)
        expect(results, "清停机后持久化：state.json 为 RECOVERING、历史含 HALTED→RECOVERING",
               st2.runtime_state == "RECOVERING" and st2.halted is False
               and st2.state_history[-1]["from"] == "HALTED"
               and st2.state_history[-1]["to"] == "RECOVERING"
               and st2.state_history[-1]["reason"] == "人工清除停机")
        events = _read_jsonl(tdir / EVENTS_FILE)
        tr = [e for e in events if e["type"] == "STATE_TRANSITION"]
        expect(results, "清停机写入 STATE_TRANSITION 审计事件（HALTED→RECOVERING）",
               len(tr) == 1 and tr[0]["data"]["from"] == "HALTED"
               and tr[0]["data"]["to"] == "RECOVERING"
               and tr[0]["data"]["reason"] == "人工清除停机",
               str(tr))
        rc, out = run_cli(["--ledger-verify", "--state", str(state_path)])
        ver = json.loads(out)
        expect(results, "清停机后账本哈希链校验通过", rc == 0 and ver["ok"] is True, f"rc={rc}")

        state2 = tdir / "state_empty.json"
        st3 = StateStore(state2)
        st3.halt("h-empty", now=BASE_T)
        st3.save()
        rc, out = run_cli(["--clear-halt", "--status", "--state", str(state2), "--no-log-file"])
        rep2 = json.loads(out)
        st4 = StateStore(state2)
        ev2 = [e for e in _read_jsonl(tdir / EVENTS_FILE) if e["type"] == "STATE_TRANSITION"]
        expect(results, "无持仓 --clear-halt → NORMAL（state.json 历史与审计事件均为 HALTED→NORMAL）",
               rc == 0 and rep2["state"]["state"] == "NORMAL" and rep2["state"]["halted"] is False
               and st4.runtime_state == "NORMAL"
               and st4.state_history[-1]["from"] == "HALTED"
               and st4.state_history[-1]["to"] == "NORMAL"
               and ev2[-1]["data"]["from"] == "HALTED" and ev2[-1]["data"]["to"] == "NORMAL",
               f"rc={rc} state={rep2.get('state')}")


# ====================================================================== 8 离线回测与收益归因
def scenario_8_backtest(results: list[bool]) -> None:
    print("\n[8] 独立离线回测与收益归因（四策略/延迟/部分成交/划转/轮换/资金费结算/无未来函数/归因恒等）")
    root = Path(__file__).resolve().parent

    def near(a, b, tol=1e-6):
        try:
            return a is not None and b is not None and abs(float(a) - float(b)) <= tol
        except (TypeError, ValueError):
            return False

    def q(bid, ask, **kw):
        d = {"bid": float(bid), "ask": float(ask)}
        d.update(kw)
        return d

    def f(rate_pct, next_ts, interval_h=8.0):
        return {"rate_pct": float(rate_pct), "interval_h": float(interval_h), "next_ts": float(next_ts)}

    def raises(fn, exc_type, contains=""):
        try:
            fn()
        except exc_type as exc:
            return contains in str(exc)
        except Exception:  # noqa: BLE001
            return False
        return False

    def att_ok(res):
        m = res["metrics"]
        return (m["attribution_check"]["ok"] is True
                and abs(float(m["accounting_diff_usd"])) < 1e-4
                and near(m["attribution_check"]["identity_net_usd"], m["net_profit_usd"], 1e-4))

    # ---- A. 加载器 / 标准化 / 配置 ----
    raw = [{
        "ts": 300,
        "quotes": {"Binance": {"a": {"bid": 1.0, "ask": 1.1}}},
        "funding": {"Bybit": {"a": {"rate_pct": 0.01, "interval_h": 8.0, "next_ts": 999}}},
        "transfers": {"Binance->Bybit": {"allowed": False}},
    }]
    got = load_snapshots(raw)
    expect(results, "加载器：交易所小写/币种大写，ts 转 float，transfers 键归一",
           got == [{"ts": 300.0,
                    "quotes": {"binance": {"A": {"bid": 1.0, "ask": 1.1}}},
                    "funding": {"bybit": {"A": {"rate_pct": 0.01, "interval_h": 8.0, "next_ts": 999}}},
                    "transfers": {"binance->bybit": {"allowed": False}}}], str(got))
    nested = load_snapshots([{
        "ts": 1, "quotes": {}, "funding": {},
        "transfer_rules": {"binance": {"bybit": {"allowed": True, "fee_usd": 0.5}, "gate": True}},
    }])[0]
    expect(results, "加载器：transfer_rules 嵌套规则归一为 a->b（含布尔简写）",
           nested["transfers"] == {"binance->bybit": {"allowed": True, "fee_usd": 0.5},
                                   "binance->gate": {"allowed": True}}, str(nested.get("transfers")))
    expect(results, "加载器：空列表/重复时间戳/非法 ts/缺 ts/非对象均明确报错",
           raises(lambda: load_snapshots([]), ValueError, "快照列表为空")
           and raises(lambda: load_snapshots([{"ts": 1.0}, {"ts": 1.0}]), ValueError, "快照时间戳重复")
           and raises(lambda: load_snapshots([{"ts": 0}]), ValueError, "快照 ts 非法")
           and raises(lambda: load_snapshots([{"quotes": {}}]), ValueError, "快照缺少有效 ts")
           and raises(lambda: load_snapshots(["x"]), ValueError, "快照必须是 JSON 对象"))
    with tempfile.TemporaryDirectory() as tmp:
        tdir = Path(tmp)
        s300 = {"ts": 300, "quotes": {}, "funding": {}}
        s100 = {"ts": 100, "quotes": {}, "funding": {}}
        (tdir / "good.json").write_text(json.dumps({"snapshots": [s300, s100]}), encoding="utf-8")
        ok_json = load_snapshots(tdir / "good.json")
        expect(results, "加载器：JSON 对象 {snapshots:[...]} 支持并按 ts 排序",
               [s["ts"] for s in ok_json] == [100.0, 300.0])
        (tdir / "good.jsonl").write_text(
            "# header\n\n" + json.dumps(s300) + "\n" + json.dumps(s100) + "\n", encoding="utf-8")
        ok_jsonl = load_snapshots(tdir / "good.jsonl")
        expect(results, "加载器：JSONL 支持（忽略空行/注释）并按 ts 排序",
               [s["ts"] for s in ok_jsonl] == [100.0, 300.0])
        (tdir / "bad.jsonl").write_text(json.dumps(s300) + "\nnot-json\n", encoding="utf-8")
        expect(results, "加载器：JSONL 坏行报错含文件名与行号",
               raises(lambda: load_snapshots(tdir / "bad.jsonl"), ValueError, "bad.jsonl:2 JSON 解析失败"))
        (tdir / "bad.json").write_text("{\"foo\": 1}", encoding="utf-8")
        expect(results, "加载器：JSON 对象缺少 snapshots 数组时报错",
               raises(lambda: load_snapshots(tdir / "bad.json"), ValueError,
                      "需要 JSON 数组或带 snapshots 字段的对象"))
        expect(results, "加载器：文件不存在报错",
               raises(lambda: load_snapshots(tdir / "missing.json"), FileNotFoundError, "快照文件不存在"))
        one = load_snapshots([{"ts": 1.0}])
        snaps_bal = load_snapshots([{"ts": 1.0, "quotes": {
            "binance": {"A": {"bid": 1.0, "ask": 1.01}}, "bybit": {"A": {"bid": 1.0, "ask": 1.01}}}}])
        expect(results, "配置：默认每腿名义 $248.75；未知策略/非法资金参数明确报错",
               near(BacktestConfig().target_notional_per_leg_usd(), 248.75, 1e-9)
               and raises(lambda: BacktestEngine(one, strategy="nope"), ValueError, "未知策略 nope")
               and raises(lambda: compare_strategies(one, strategies=["nope"]), ValueError, "未知策略 nope")
               and raises(lambda: BacktestEngine(one, config=BacktestConfig(initial_capital_usd=0.0)),
                          ValueError, "initial_capital_usd 必须 > 0")
               and raises(lambda: BacktestEngine(snaps_bal, config=BacktestConfig(
                   initial_balances={"binance": 10.0, "bybit": 10.0})), ValueError, "initial_capital_usd")
               and raises(lambda: BacktestEngine(one), ValueError, "没有任何交易所"))

    # ---- B. 四策略选择 + 入场延迟 + 资金费结算 + 归因 ----
    T0 = 1_700_000_000.0

    def selection_snapshots(fund_gap_after=True):
        out = []
        for i in range(31):
            t = T0 + 300.0 * i
            g = 0.05 if t < T0 + 3000 else 3.5 - 0.5 * ((t - (T0 + 3000.0)) / 3600.0)
            bb = 1.0002 * (1.0 + g / 100.0)
            fund_short = 0.5 if (fund_gap_after and t >= T0 + 4800) else 0.0
            fund_next = T0 + 5400.0 if t < T0 + 5400 else T0 + 34200.0
            out.append({
                "ts": t,
                "quotes": {
                    "binance": {"PRICE": q(1.0, 1.0002), "FUND": q(2.0, 2.0002)},
                    "bybit": {"PRICE": q(bb, bb + 0.0002), "FUND": q(2.0, 2.0002)},
                },
                "funding": {
                    "binance": {"PRICE": f(0.0, T0 + 864000.0), "FUND": f(0.0, fund_next)},
                    "bybit": {"PRICE": f(0.0, T0 + 864000.0), "FUND": f(fund_short, fund_next)},
                },
            })
        return out

    base_snaps = selection_snapshots(True)
    cfg_sel = BacktestConfig(min_hold_s=1e9)
    res_f = run_backtest(base_snaps, strategy="funding_only", config=cfg_sel)
    res_p = run_backtest(base_snaps, strategy="price_only", config=cfg_sel)
    res_fa = run_backtest(base_snaps, strategy="funding_first_price_aux", config=cfg_sel)
    res_u = run_backtest(base_snaps, strategy="unified_dynamic", config=cfg_sel)
    tf = res_f["metrics"]["trades_detail"][0] if res_f["metrics"]["trades"] == 1 else {}
    tp = res_p["metrics"]["trades_detail"][0] if res_p["metrics"]["trades"] == 1 else {}
    tfa = res_fa["metrics"]["trades_detail"][0] if res_fa["metrics"]["trades"] == 1 else {}
    tu = res_u["metrics"]["trades_detail"][0] if res_u["metrics"]["trades"] == 1 else {}
    expect(results, "四策略选择：funding_only→FUND funding；price_only→PRICE price；"
                    "funding_first→FUND funding；unified_dynamic→PRICE price（年化更高）",
           [r["metrics"]["trades"] for r in (res_f, res_p, res_fa, res_u)] == [1, 1, 1, 1]
           and (tf.get("coin"), tf.get("mode")) == ("FUND", "funding")
           and (tp.get("coin"), tp.get("mode")) == ("PRICE", "price")
           and (tfa.get("coin"), tfa.get("mode")) == ("FUND", "funding")
           and (tu.get("coin"), tu.get("mode")) == ("PRICE", "price"),
           f"kinds={[(x.get('coin'), x.get('mode')) for x in (tf, tp, tfa, tu)]}")

    pc = tp.get("entry", {}).get("candidate") or {}
    conv = pc.get("price_convergence") or {}
    expect(results, "price 候选：4h 窗口历史 17 根/同档样本 6 个即 T0+4800 达标；速度 0.5%/h、预计 6.5h、"
                    "可靠性高、预期净 1.335%、年化 1799.17%（未扣未来资金费，haircut 0.5）",
           tp.get("decision_ts") == T0 + 4800 and tp.get("entry_ts") == T0 + 5100
           and pc.get("coin") == "PRICE" and pc.get("mode") == "price"
           and near(pc.get("price_gap_pct"), 3.25, 1e-6)
           and near(pc.get("roundtrip_cost_pct"), 0.29, 1e-9)
           and conv.get("ok") is True and conv.get("reliability") == "高"
           and near(conv.get("speed_pct_h"), 0.5, 1e-6) and near(conv.get("hours"), 6.5, 1e-6)
           and near(conv.get("narrow_freq_pct"), 100.0, 1e-6)
           and near(pc.get("expected_net_pct"), 1.335, 1e-6)
           and near(pc.get("annualized_net_pct"), 1799.1692, 0.001)
           and pc.get("qualifies") is True,
           f"gap={pc.get('price_gap_pct')} conv={conv} exp={pc.get('expected_net_pct')} ann={pc.get('annualized_net_pct')}")
    expect(results, "入场执行延迟：T0+4800 决策 → 首个 ≥T0+4801 快照 T0+5100 成交（300s），按成交快照盘口+滑点定价",
           near(tp["entry"]["fill"]["latency_s"], 300.0)
           and tp["entry"]["fill"]["decision_ts"] == T0 + 4800
           and tp["entry"]["fill"]["due_ts"] == T0 + 4801
           and tp["entry"]["fill"]["partial_fill"] is False
           and near(tp["entry"]["fill"]["fill_ratio"], 1.0, 1e-9)
           and near(tp["entry"]["ideal_price_long"], 1.0002, 1e-9)
           and near(tp["entry"]["exec_price_long"], 1.0002 * 1.0002, 1e-7)
           and near(tp["entry"]["exec_price_short"],
                    1.0002 * (1.0 + (3.5 - 0.5 * (2100.0 / 3600.0)) / 100.0) * 0.9998, 1e-6),
           f"fill={tp['entry']['fill']}")

    fc = tf.get("entry", {}).get("candidate") or {}
    fd = tf.get("funding") or {}
    ev_f = fd.get("settlements") or []
    expect(results, "funding 候选：FUND gap 0.5%/8h、预期净 1.21%、年化 441.65%；T0+4800 达标、T0+5100 成交",
           (fc.get("coin"), fc.get("mode")) == ("FUND", "funding")
           and near(fc.get("gap_8h_pct"), 0.5, 1e-9)
           and near(fc.get("expected_net_pct"), 1.21, 1e-6)
           and near(fc.get("annualized_net_pct"), 441.65, 0.01)
           and fc.get("qualifies") is True
           and tf.get("decision_ts") == T0 + 4800 and tf.get("entry_ts") == T0 + 5100
           and near(tf["entry"]["fill"]["latency_s"], 300.0),
           f"gap={fc.get('gap_8h_pct')} exp={fc.get('expected_net_pct')} ann={fc.get('annualized_net_pct')}")
    expect(results, "FUND 持仓 T0+5400 结算：多头 0% (0U)、空头 +0.5% 收入 >1.0U；净额=逐笔之和",
           fd.get("count") == 2 and len(ev_f) == 2
           and fd.get("net_usd", 0.0) > 1.0
           and near(fd.get("income_usd"), fd.get("net_usd"), 1e-9) and near(fd.get("expense_usd"), 0.0, 1e-12)
           and near(sum(e["amount_usd"] for e in ev_f), fd.get("net_usd"), 1e-6)
           and all(e["ts"] == T0 + 5400.0 for e in ev_f)
           and {(e["exchange"], e["side"], round(e["rate_pct"], 6), round(e["interval_h"], 6)) for e in ev_f}
           == {("binance", "long", 0.0, 8.0), ("bybit", "short", 0.5, 8.0)},
           f"funding={ {k: fd.get(k) for k in ('count', 'net_usd', 'income_usd', 'expense_usd')} }")
    expect(results, "四策略期末强制平仓（T0+9000 '回测结束强制平仓'），归因恒等/账目差≈0",
           all(r["metrics"]["trades_detail"][0]["exit_reason"] == "回测结束强制平仓"
               and r["metrics"]["trades_detail"][0]["exit_ts"] == T0 + 9000
               and r["metrics"]["trades_detail"][0]["exit"]["fill_count"] == 1
               and r["metrics"]["trades_detail"][0]["exit"]["fills"][0]["forced"] is True
               and att_ok(r) for r in (res_f, res_p, res_fa, res_u)),
           str([(r["metrics"]["trades_detail"][0]["exit_reason"],
                  r["metrics"]["accounting_diff_usd"]) for r in (res_f, res_p, res_fa, res_u)]))

    snaps_nf = selection_snapshots(False)
    res_nf = run_backtest(snaps_nf, strategy="funding_only", config=cfg_sel)
    res_fa2 = run_backtest(snaps_nf, strategy="funding_first_price_aux", config=cfg_sel)
    res_u2 = run_backtest(snaps_nf, strategy="unified_dynamic", config=cfg_sel)
    tfa2 = res_fa2["metrics"]["trades_detail"][0] if res_fa2["metrics"]["trades"] == 1 else {}
    expect(results, "无资费机会（FUND 费差恒 0）：funding_only 不交易；funding_first_price_aux 回落做价差；"
                    "unified_dynamic 做价差",
           res_nf["metrics"]["trades"] == 0 and near(res_nf["metrics"]["net_profit_usd"], 0.0)
           and near(res_nf["metrics"]["final_equity_usd"], 100.0) and att_ok(res_nf)
           and res_fa2["metrics"]["trades"] == 1
           and (tfa2.get("coin"), tfa2.get("mode")) == ("PRICE", "price")
           and res_u2["metrics"]["trades"] == 1
           and (res_u2["metrics"]["trades_detail"][0].get("coin"),
                res_u2["metrics"]["trades_detail"][0].get("mode")) == ("PRICE", "price")
           and att_ok(res_fa2) and att_ok(res_u2),
           f"nf_trades={res_nf['metrics']['trades']} fa2={(tfa2.get('coin'), tfa2.get('mode'))}")

    # ---- C. 无未来函数：篡改未来快照 + 前缀重放 ----
    mutated = copy.deepcopy(base_snaps)
    for s in mutated:
        if s["ts"] >= T0 + 5100 - 1e-9:
            for ex in s["quotes"].values():
                for qq in ex.values():
                    qq["bid"] = round(qq["bid"] * 3.0, 8)
                    qq["ask"] = round(qq["ask"] * 3.0, 8)
            for ex in s["funding"].values():
                for ff in ex.values():
                    ff["rate_pct"] = 9.0
    res_mut = run_backtest(mutated, strategy="unified_dynamic", config=cfg_sel)
    tm = res_mut["metrics"]["trades_detail"][0] if res_mut["metrics"]["trades"] == 1 else {}
    expect(results, "无未来函数：篡改 t≥T0+5100 行情(×3)/费率(9%) 后，首笔决策时点/候选/预期收益完全一致（仅成交价随新盘口变）",
           bool(tm) and tm["decision_ts"] == tu["decision_ts"] == T0 + 4800
           and tm["entry_ts"] == tu["entry_ts"] == T0 + 5100
           and tm["coin"] == tu["coin"] and tm["mode"] == tu["mode"]
           and tm["entry"]["candidate"] == tu["entry"]["candidate"]
           and near(tm["entry"]["expected_return_at_entry_pct"], tu["entry"]["expected_return_at_entry_pct"])
           and near(tm["entry"]["expected_annualized_at_entry_pct"], tu["entry"]["expected_annualized_at_entry_pct"])
           and near(tm["entry"]["exec_price_long"], tu["entry"]["exec_price_long"] * 3.0, 1e-4)
           and att_ok(res_mut),
           f"base=({tu.get('coin')},{tu.get('mode')},{tu.get('decision_ts')}) "
           f"mut=({tm.get('coin')},{tm.get('mode')},{tm.get('decision_ts')})")
    pe = BacktestEngine(copy.deepcopy(base_snaps), strategy="unified_dynamic", config=cfg_sel)
    snap_4500 = snap_4800 = None
    for s in pe.snapshots:
        t = float(s["ts"])
        if t > T0 + 4800 + 1e-9:
            break
        pe._settle_due(t)
        pe._apply_snapshot_state(s, t)
        pe._refresh_last_quotes(s)
        if abs(t - (T0 + 4500)) < 1e-9:
            snap_4500 = s
        snap_4800 = s
    cands_4500 = pe._evaluate_candidates(snap_4500, T0 + 4500)
    price_4500 = [c for c in cands_4500 if c.coin == "PRICE" and c.mode == "price"][0]
    expect(results, "无未来函数（前缀重放）：仅用 ≤T0+4500 数据时价差候选仅 5 个同档样本 → 不达标（不得提前开仓）",
           price_4500.qualifies is False
           and any("同档价差样本不足" in r for r in price_4500.reject_reasons),
           str(price_4500.reject_reasons))
    chosen = pe._select_entry_candidate(pe._evaluate_candidates(snap_4800, T0 + 4800))
    expect(results, "无未来函数（前缀重放）：仅用 ≤T0+4800 数据选出的候选与完整回测首笔候选逐字段一致",
           chosen is not None and chosen.mode == "price" and chosen.coin == "PRICE"
           and pe.position is None and pe.pending_entry is None
           and chosen.to_dict() == tu["entry"]["candidate"],
           f"chosen={None if chosen is None else (chosen.coin, chosen.mode)}")

    # ---- D. 盘口深度 → 部分成交 / 无深度拒绝 ----
    def fr_snapshots(depth_usd):
        out = []
        for i in range(4):
            out.append({
                "ts": T0 + 300.0 * i,
                "quotes": {"binance": {"FR": q(1.0, 1.0, depth_usd=depth_usd)},
                           "bybit": {"FR": q(1.0, 1.0, depth_usd=depth_usd)}},
                "funding": {"binance": {"FR": f(0.0, T0 + 864000.0)},
                            "bybit": {"FR": f(0.5, T0 + 864000.0)}},
            })
        return out

    res_pf = run_backtest(fr_snapshots(498), strategy="funding_only")
    mpf = res_pf["metrics"]
    tpf = mpf["trades_detail"][0] if mpf["trades"] == 1 else {}
    ef = tpf.get("entry") or {}
    ff = ef.get("fill") or {}
    target_q = 248.75 / 1.0002
    fill_q = 124.5 / 1.0002
    expect(results, "盘口深度 498×25%=124.5U → 目标 248.70 币仅成交约一半（按两腿可成交深度等比减量）",
           mpf["trades"] == 1 and tpf.get("coin") == "FR" and tpf.get("mode") == "funding"
           and tpf.get("decision_ts") == T0 and tpf.get("entry_ts") == T0 + 300
           and near(ff.get("latency_s"), 300.0) and ff.get("partial_fill") is True
           and near(ff.get("target_qty"), target_q, 1e-6)
           and near(ff.get("filled_qty"), fill_q, 1e-6)
           and near(ef.get("fill_ratio"), fill_q / target_q, 1e-6)
           and near(ef.get("fill_ratio"), 0.5005, 0.001)
           and near(ef.get("notional_long_usd"), 124.5, 1e-6)
           and near(ef.get("notional_short_usd"), fill_q * 0.9998, 1e-6)
           and near(ef.get("notional_long_usd"), ff.get("filled_qty") * 1.0002, 1e-6),
           f"filled={ff.get('filled_qty')} target={ff.get('target_qty')} ratio={ef.get('fill_ratio')} "
           f"nl={ef.get('notional_long_usd')} ns={ef.get('notional_short_usd')}")
    expect(results, "部分成交仍等币数对冲：qty_base=实际成交量，期末强平后归因/账目一致",
           near(tpf.get("qty_base"), fill_q, 1e-6)
           and near(tpf.get("exit_qty_base"), fill_q, 1e-6)
           and tpf.get("exit_reason") == "回测结束强制平仓"
           and tpf.get("exit_ts") == T0 + 900.0 and att_ok(res_pf),
           f"qty_base={tpf.get('qty_base')} exit_qty={tpf.get('exit_qty_base')}")
    res_sh = run_backtest(fr_snapshots(100), strategy="funding_only")
    msh = res_sh["metrics"]
    expect(results, "盘口深度 100×25%=25U < 最小成交量(0.25×248.70=62.18) → 拒绝开仓 no_depth，不交易不亏费",
           msh["trades"] == 0 and msh["blocked"]["no_depth"] == 4
           and near(msh["net_profit_usd"], 0.0) and near(msh["final_equity_usd"], 100.0)
           and att_ok(res_sh), f"trades={msh['trades']} blocked={msh['blocked']}")

    # ---- E. 平仓分批切片（跨快照按盘口深度减量；未平完由期末强平兜底） ----
    def slice_snapshots(bq_binance, aq_bybit):
        out = []
        for i in range(10):
            t = T0 + 300.0 * i
            out.append({
                "ts": t,
                "quotes": {
                    "binance": {"SL": q(1.0, 1.0, bid_qty=bq_binance, ask_qty=10000)},
                    "bybit": {"SL": q(1.0, 1.0, bid_qty=10000, ask_qty=aq_bybit)},
                },
                "funding": {"binance": {"SL": f(0.0, T0 + 864000.0)},
                            "bybit": {"SL": f(0.5 if t < T0 + 1200 else 0.0, T0 + 864000.0)}},
            })
        return out

    res_sa = run_backtest(slice_snapshots(200, 200), strategy="funding_only")
    msa = res_sa["metrics"]
    tsa = msa["trades_detail"][0] if msa["trades"] == 1 else {}
    fills_a = (tsa.get("exit") or {}).get("fills") or []
    slice_q = 50.0 / 1.0002
    expect(results, "平仓分批：T0+1200 资费消失触发平仓，T0+1500 起每快照按卖盘深度 50U 减量（每片≈49.99 币，约 5 次）",
           msa["trades"] == 1 and str(tsa.get("exit_reason", "")).startswith("资费优势消失")
           and len(fills_a) == 5
           and all(f.get("forced") is False for f in fills_a)
           and [f["ts"] for f in fills_a] == [T0 + 300.0 * i for i in range(5, 10)]
           and all(near(f["filled_qty"], slice_q, 1e-5) for f in fills_a[:4])
           and fills_a[0]["decision_ts"] == T0 + 1200
           and fills_a[0]["remaining_qty"] > 190.0,
           f"n={len(fills_a)} qty={[round(f['filled_qty'], 4) for f in fills_a]} reason={tsa.get('exit_reason')}")
    expect(results, "平仓分批：最后一片了结剩余全部数量，累计平仓量=入场量，归因一致",
           near(fills_a[-1]["filled_qty"], 248.70026 - 4 * slice_q, 1e-4)
           and fills_a[-1]["remaining_qty"] == 0.0
           and near(sum(f["filled_qty"] for f in fills_a), tsa["qty_base"], 1e-6)
           and near(tsa["exit_qty_base"], tsa["qty_base"], 1e-6)
           and near(tsa["exit"]["exec_price_long"], 0.9998, 1e-9)
           and near(tsa["exit"]["exec_price_short"], 1.0002, 1e-9)
           and att_ok(res_sa),
           f"last={fills_a[-1] if fills_a else None} exit={tsa.get('exit', {}).get('exec_price_long')}")
    res_sb = run_backtest(slice_snapshots(100, 100), strategy="funding_only")
    msb = res_sb["metrics"]
    tsb = msb["trades_detail"][0] if msb["trades"] == 1 else {}
    fills_b = (tsb.get("exit") or {}).get("fills") or []
    slice_qb = 25.0 / 1.0002
    expect(results, "平仓分批 + 期末兜底：每片≈24.995 币（受空腿买盘深度限制），剩余 ~123.7 币由 '回测结束强制平仓' 全量了结",
           msb["trades"] == 1 and tsb.get("exit_reason") == "回测结束强制平仓"
           and len(fills_b) == 6
           and all(f.get("forced") is False for f in fills_b[:5])
           and all(near(f["filled_qty"], slice_qb, 1e-5) for f in fills_b[:5])
           and fills_b[5].get("forced") is True and fills_b[5]["ts"] == T0 + 2700.0
           and near(fills_b[5]["filled_qty"], 248.70026 - 5 * slice_qb, 1e-3)
           and fills_b[5]["filled_qty"] > 120.0
           and near(sum(f["filled_qty"] for f in fills_b), tsb["qty_base"], 1e-6)
           and att_ok(res_sb),
           f"n={len(fills_b)} qty={[round(f['filled_qty'], 5) for f in fills_b]} reason={tsb.get('exit_reason')}")

    # ---- F. 资金划转限制 / 手续费 / 到账延迟 ----
    def transfer_snapshots():
        out = []
        for i in range(16):
            out.append({
                "ts": T0 + 60.0 * i,
                "quotes": {"binance": {"TR": q(1.0, 1.0)}, "bybit": {"TR": q(1.0, 1.0)}},
                "funding": {"binance": {"TR": f(0.0, T0 + 864000.0)},
                            "bybit": {"TR": f(0.5, T0 + 864000.0)}},
            })
        return out

    tr_snaps = transfer_snapshots()
    res_blk = run_backtest(tr_snaps, strategy="funding_only",
                           config=BacktestConfig(initial_balances={"binance": 100.0, "bybit": 0.0},
                                                 transfer_rules={"binance->bybit": {"allowed": False}}))
    mblk = res_blk["metrics"]
    expect(results, "划转受限（binance->bybit 禁止）：空腿所在所无余额且无法划入 → 拒绝开仓 transfer_blocked",
           mblk["trades"] == 0 and mblk["blocked"]["transfer_blocked"] == 16
           and near(mblk["net_profit_usd"], 0.0) and near(mblk["final_equity_usd"], 100.0)
           and att_ok(res_blk), f"trades={mblk['trades']} blocked={mblk['blocked']}")
    res_fee = run_backtest(tr_snaps, strategy="funding_only", config=BacktestConfig(
        initial_balances={"binance": 100.0, "bybit": 0.0}, latency_s=5.0,
        transfer_rules={"binance->bybit": {"allowed": True, "fee_usd": 0.20, "delay_s": 120}}))
    mfee = res_fee["metrics"]
    tfee = mfee["trades_detail"][0] if mfee["trades"] == 1 else {}
    tr0 = (tfee.get("transfer") or {}).get("transfers") or []
    res_free = run_backtest(tr_snaps, strategy="funding_only", config=BacktestConfig(
        initial_balances={"binance": 100.0, "bybit": 0.0}, latency_s=5.0,
        transfer_rules={"binance->bybit": {"allowed": True, "fee_usd": 0.0, "delay_s": 0.0}}))
    mfree = res_free["metrics"]
    tfree = mfree["trades_detail"][0] if mfree["trades"] == 1 else {}
    expect(results, "划转费 0.20U + 延迟 120s + 下单延迟 5s：实际成交延迟=125s → 首个 ≥T0+125 快照 T0+180 成交，划转明细入账",
           mfee["trades"] == 1 and tfee.get("decision_ts") == T0 and tfee.get("entry_ts") == T0 + 180.0
           and near(tfee["entry"]["fill"]["latency_s"], 180.0)
           and near(tfee["entry"]["fill"]["transfer_delay_s"], 120.0)
           and near(tfee["entry"]["fill"]["transfer_fee_usd"], 0.20)
           and near(tfee["transfer"]["fees_usd"], 0.20)
           and near(tfee["transfer"]["delay_s"], 120.0)
           and len(tr0) == 1 and tr0[0]["from"] == "binance" and tr0[0]["to"] == "bybit"
           and near(tr0[0]["fee_usd"], 0.20) and near(tr0[0]["delay_s"], 120.0)
           and tr0[0]["amount_usd"] > 49.0
           and near(tfee["final_net_usd"], tfee["price_pnl"]["actual_usd"] + tfee["funding"]["net_usd"]
                     - tfee["fees"]["total_usd"] - 0.20, 1e-6)
           and att_ok(res_fee),
           f"entry_ts={tfee.get('entry_ts')} latency={tfee.get('entry', {}).get('fill', {}).get('latency_s')} "
           f"transfers={tr0}")
    expect(results, "免划转费基线（延迟 0）：T0+60 成交；数量/价格一致，扣费后净收益差恰为 0.20U",
           mfree["trades"] == 1 and tfree.get("entry_ts") == T0 + 60.0
           and near(tfree["entry"]["fill"]["latency_s"], 60.0)
           and near(tfree["transfer"]["fees_usd"], 0.0)
           and near(tfree["qty_base"], tfee["qty_base"], 1e-9)
           and near(tfree["entry"]["exec_price_long"], tfee["entry"]["exec_price_long"], 1e-9)
           and near(tfree["entry"]["exec_price_short"], tfee["entry"]["exec_price_short"], 1e-9)
           and near(tfree["final_net_usd"] - tfee["final_net_usd"], 0.20, 1e-6)
           and att_ok(res_free),
           f"free_ts={tfree.get('entry_ts')} diff={tfree.get('final_net_usd', 0) - tfee.get('final_net_usd', 0)}")

    # ---- G. 轮换（共同 24h 窗口增量 + 预检 fail-closed + 负对照） ----
    def rotation_snapshots(eth_gap=1.0, eth_depth=None):
        out = []
        for i in range(13):
            t = T0 + 300.0 * i
            eth_short_rate = eth_gap if t >= T0 + 600 else 0.0
            q_eth = q(1.0, 1.0, **({"depth_usd": eth_depth} if (eth_depth is not None and t >= T0 + 600) else {}))
            out.append({
                "ts": t,
                "quotes": {
                    "binance": {"BTC": q(1.0, 1.0), "ETH": q_eth},
                    "bybit": {"BTC": q(1.0, 1.0), "ETH": q_eth},
                },
                "funding": {
                    "binance": {"BTC": f(0.0, T0 + 86400.0), "ETH": f(0.0, T0 + 86400.0)},
                    "bybit": {"BTC": f(0.40, T0 + 86400.0), "ETH": f(eth_short_rate, T0 + 86400.0)},
                },
            })
        return out

    cfg_rot = BacktestConfig(min_hold_s=300.0)
    res_rot = run_backtest(rotation_snapshots(1.0), strategy="unified_dynamic", config=cfg_rot)
    mrot = res_rot["metrics"]
    trot = mrot["trades_detail"]
    rlog = mrot["rotation_log"]
    r0 = rlog[0] if rlog else {}
    ROT_N = 248.700259948
    expect(results, "轮换：BTC 入场 T0+300 → T0+600 共同 24h 窗口增量达标 → 记录 ROT0001（先决策、后平旧仓）",
           mrot["trades"] == 2 and len(rlog) == 1 and r0.get("rotation_id") == "ROT0001"
           and trot[0]["coin"] == "BTC" and trot[0]["entry_ts"] == T0 + 300.0
           and r0.get("ts") == T0 + 600.0 and r0.get("from_coin") == "BTC" and r0.get("to_coin") == "ETH"
           and r0.get("from_long_exchange") == "binance" and r0.get("from_short_exchange") == "bybit"
           and r0.get("to_long_exchange") == "binance" and r0.get("to_short_exchange") == "bybit",
           f"trades={mrot['trades']} rotations={len(rlog)} first={r0.get('ts')}")
    expect(results, "轮换经济性：继续持有 24h $2.9844 vs 切换净收益 $6.7398 → 增量 $3.7554 ≥ 最小优势 $0.2487；"
                    "原因含“共同24h窗口”",
           near(r0.get("hold_window_usd"), ROT_N * 0.004 * 3.0, 1e-3)
           and near(r0.get("switch_window_usd"), ROT_N * 0.0271, 1e-3)
           and near(r0.get("advantage_usd"), ROT_N * 0.0151, 1e-3)
           and near(r0.get("min_advantage_usd"), 0.001 * ROT_N, 1e-6)
           and "共同24h窗口" in r0.get("reason", ""),
           f"hold={r0.get('hold_window_usd')} switch={r0.get('switch_window_usd')} "
           f"adv={r0.get('advantage_usd')} min={r0.get('min_advantage_usd')}")
    expect(results, "轮换执行：T0+900 平旧仓（exit_reason=rotation）→ T0+1200 开新仓 ETH（entry_reason=rotation），延迟 300s",
           len(trot) == 2
           and trot[0]["exit_reason"] == "rotation" and trot[0]["exit_ts"] == T0 + 900.0
           and "共同24h窗口" in trot[0]["rotation_reason"]
           and near(trot[0]["rotation_expected_advantage_usd"], ROT_N * 0.0151, 1e-3)
           and trot[1]["rotation_expected_advantage_usd"] is None
           and trot[0]["entry_reason"] == "entry"
           and trot[1]["coin"] == "ETH" and trot[1]["entry_reason"] == "rotation"
           and trot[1]["decision_ts"] == T0 + 900.0 and trot[1]["entry_ts"] == T0 + 1200.0
           and near(trot[1]["entry"]["fill"]["latency_s"], 300.0)
           and trot[1]["exit_reason"] == "回测结束强制平仓" and trot[1]["exit_ts"] == T0 + 3600.0
           and r0.get("status") == "entered" and r0.get("from_trade_id") == trot[0]["trade_id"]
           and r0.get("new_trade_id") == trot[1]["trade_id"]
           and r0.get("old_closed_ts") == T0 + 900.0 and r0.get("new_entry_ts") == T0 + 1200.0
           and r0.get("entry_failure") is None,
           f"status={r0.get('status')} old={r0.get('old_closed_ts')} new={r0.get('new_entry_ts')} "
           f"eth_entry={trot[1].get('entry_ts') if len(trot) > 1 else None}")
    expect(results, "轮换统计与归因：rotations=1、decisions=1、completed=1、entry_failures=0；两笔交易归因恒等",
           mrot["rotations"] == 1 and mrot["rotation_decisions"] == 1
           and mrot["rotations_completed"] == 1 and mrot["rotation_entry_failures"] == 0
           and att_ok(res_rot),
           f"rot={mrot['rotations']}/{mrot['rotation_decisions']}/{mrot['rotations_completed']}/"
           f"{mrot['rotation_entry_failures']}")
    res_neg = run_backtest(rotation_snapshots(0.48), strategy="unified_dynamic", config=cfg_rot)
    mneg = res_neg["metrics"]
    tneg = mneg["trades_detail"][0] if mneg["trades"] == 1 else {}
    expect(results, "轮换负对照：ETH gap 0.48% → 增量 $2.8603-$2.9844=-$0.124 < $0.2487 → 不轮换，持有 BTC 至期末强平",
           mneg["trades"] == 1 and mneg["rotation_decisions"] == 0 and mneg["rotations"] == 0
           and tneg.get("coin") == "BTC" and tneg.get("exit_reason") == "回测结束强制平仓"
           and tneg.get("exit_ts") == T0 + 3600.0 and att_ok(res_neg),
           f"trades={mneg['trades']} rot={mneg['rotation_decisions']} coin={tneg.get('coin')}")
    res_pre = run_backtest(rotation_snapshots(1.0, eth_depth=50.0), strategy="unified_dynamic", config=cfg_rot)
    mpre = res_pre["metrics"]
    tpre = mpre["trades_detail"][0] if mpre["trades"] == 1 else {}
    expect(results, "轮换预检 fail-closed：ETH 盘口深度不足（no_depth）→ 不平旧仓、旧仓 BTC 保留至期末强平",
           mpre["trades"] == 1 and mpre["rotation_decisions"] == 0 and mpre["rotations"] == 0
           and mpre["blocked"]["no_depth"] == 11
           and tpre.get("coin") == "BTC" and tpre.get("exit_reason") == "回测结束强制平仓"
           and att_ok(res_pre), f"trades={mpre['trades']} blocked={mpre['blocked']} coin={tpre.get('coin')}")

    # ---- H. 资金费结算：真实结算时间 / 周期切换 / 旧费率结算后再更新 ----
    TF = 1_700_006_400.0

    def schedule_snapshots():
        out = []
        for i in range(25):
            t = TF + 300.0 * i
            if t < TF + 1800:
                lr, sr, iv, nxt = 0.02, 0.32, 0.5, TF + 1800.0
            elif t < TF + 5400:
                lr, sr, iv, nxt = 0.10, 0.42, 1.0, TF + 5400.0
            else:
                lr, sr, iv, nxt = 0.10, 0.42, 1.0, TF + 9000.0
            out.append({
                "ts": t,
                "quotes": {"binance": {"BTC": q(100000.0, 100001.0)},
                           "bybit": {"BTC": q(100000.0, 100001.0)}},
                "funding": {"binance": {"BTC": f(lr, nxt, iv)}, "bybit": {"BTC": f(sr, nxt, iv)}},
            })
        return out

    cfg_sch = BacktestConfig(min_apr_pct=100.0, min_hold_s=0.0, exit_min_apr_pct=0.0, latency_s=1.0)
    res_sch = run_backtest(schedule_snapshots(), strategy="funding_only", config=cfg_sch)
    msch = res_sch["metrics"]
    tsch = msch["trades_detail"][0] if msch["trades"] == 1 else {}
    fd_sch = tsch.get("funding") or {}
    ev_sch = fd_sch.get("settlements") or []
    expect(results, "结算周期 0.5h→1.0h：按两腿真实结算时间逐笔结算共 4 笔（T0+1800 旧费率 2 笔、T0+5400 新费率 2 笔）",
           msch["trades"] == 1 and tsch.get("entry_ts") == TF + 300.0
           and near(tsch["entry"]["long_interval_h"], 0.5) and near(tsch["entry"]["short_interval_h"], 0.5)
           and near(tsch["entry"]["long_rate_pct"], 0.02) and near(tsch["entry"]["short_rate_pct"], 0.32)
           and [(round(e["ts"] - TF, 3), e["side"], e["exchange"]) for e in ev_sch] == [
               (1800.0, "long", "binance"), (1800.0, "short", "bybit"),
               (5400.0, "long", "binance"), (5400.0, "short", "bybit")]
           and near(ev_sch[0]["rate_pct"], 0.02) and near(ev_sch[1]["rate_pct"], 0.32)
           and near(ev_sch[0]["interval_h"], 0.5) and near(ev_sch[1]["interval_h"], 0.5)
           and near(ev_sch[2]["rate_pct"], 0.10) and near(ev_sch[3]["rate_pct"], 0.42)
           and near(ev_sch[2]["interval_h"], 1.0) and near(ev_sch[3]["interval_h"], 1.0)
           and tsch.get("exit_reason") == "回测结束强制平仓" and tsch.get("exit_ts") == TF + 7200.0
           and att_ok(res_sch),
           f"n={len(ev_sch)} events={[(round(e['ts'] - TF, 1), e['side'], e['rate_pct'], e['interval_h']) for e in ev_sch]}")
    expect(results, "结算金额：多头费率>0 支出(负)、空头收入(正)，金额=方向×rate_pct/100×名义；名义=数量×标记价",
           len(ev_sch) == 4
           and all(near(e["amount_usd"],
                        (1.0 if e["side"] == "short" else -1.0) * e["rate_pct"] / 100.0 * e["notional_usd"], 1e-6)
                   for e in ev_sch)
           and all(near(e["qty"], tsch["qty_base"], 1e-8)
                   and near(e["notional_usd"], tsch["qty_base"] * e["mark_price"], 1e-3) for e in ev_sch)
           and ev_sch[0]["amount_usd"] < 0 and ev_sch[1]["amount_usd"] > 0
           and ev_sch[2]["amount_usd"] < 0 and ev_sch[3]["amount_usd"] > 0,
           f"amounts={[round(e['amount_usd'], 5) for e in ev_sch]}")
    expect(results, "资金费归因：净额=逐笔之和=收入-支出；income/expense 分别累计；来源标注结算时已知费率；账目差≈0",
           near(fd_sch.get("net_usd"), sum(e["amount_usd"] for e in ev_sch), 1e-6)
           and near(fd_sch.get("income_usd"),
                    sum(e["amount_usd"] for e in ev_sch if e["amount_usd"] > 0), 1e-6)
           and near(fd_sch.get("expense_usd"),
                    -sum(e["amount_usd"] for e in ev_sch if e["amount_usd"] < 0), 1e-6)
           and fd_sch.get("income_usd", 0.0) > 0 and fd_sch.get("expense_usd", 0.0) > 0
           and fd_sch.get("count") == 4
           and fd_sch.get("source") == "backtest_scheduled_known_rate_at_settlement"
           and near(fd_sch.get("net_usd"), fd_sch.get("income_usd") - fd_sch.get("expense_usd"), 1e-6)
           and att_ok(res_sch),
           f"funding={ {k: fd_sch.get(k) for k in ('net_usd', 'income_usd', 'expense_usd', 'count')} }")

    # ---- I. 负费率方向 ----
    def neg_snapshots():
        out = []
        for i in range(4):
            t = T0 + 600.0 * i
            nxt = T0 + 1200.0 if t < T0 + 1200 else T0 + 8400.0
            out.append({
                "ts": t,
                "quotes": {"binance": {"NR": q(1.0, 1.0)}, "bybit": {"NR": q(1.0, 1.0)}},
                "funding": {"binance": {"NR": f(-0.50, nxt)}, "bybit": {"NR": f(-0.10, nxt)}},
            })
        return out

    res_nr = run_backtest(neg_snapshots(), strategy="funding_only")
    mnr = res_nr["metrics"]
    tnr = mnr["trades_detail"][0] if mnr["trades"] == 1 else {}
    fnr = tnr.get("funding") or {}
    ev_nr = fnr.get("settlements") or []
    qty_nr = 248.75 / 1.0002
    expect(results, "负费率：gap=(-0.10)-(-0.50)=+0.40%/8h 仍可套利；T0+600 入场、T0+1200 结算、T0+1800 期末强平",
           mnr["trades"] == 1 and tnr.get("entry_ts") == T0 + 600.0
           and near(tnr["entry"]["gap_8h_pct"], 0.40, 1e-9)
           and len(ev_nr) == 2 and all(e["ts"] == T0 + 1200.0 for e in ev_nr)
           and tnr.get("exit_reason") == "回测结束强制平仓" and tnr.get("exit_ts") == T0 + 1800.0,
           f"n={len(ev_nr)} gap={tnr.get('entry', {}).get('gap_8h_pct')} entry_ts={tnr.get('entry_ts')}")
    expect(results, "负费率结算方向：多头 -0.50% 反而收取 +1.2435U（income），空头 -0.10% 支付 -0.2487U（expense），净 +0.9948U",
           len(ev_nr) == 2
           and ev_nr[0]["side"] == "long" and ev_nr[0]["kind"] == "income"
           and near(ev_nr[0]["amount_usd"], 0.005 * qty_nr, 1e-5)
           and ev_nr[1]["side"] == "short" and ev_nr[1]["kind"] == "expense"
           and near(ev_nr[1]["amount_usd"], -0.001 * qty_nr, 1e-5)
           and near(fnr.get("net_usd"), 0.004 * qty_nr, 1e-5)
           and fnr.get("income_usd", 0.0) > 0 and fnr.get("expense_usd", 0.0) > 0 and fnr.get("count") == 2
           and att_ok(res_nr),
           f"amounts={[round(e['amount_usd'], 5) for e in ev_nr]} net={fnr.get('net_usd')}")

    # ---- J. 单日开仓上限 ----
    def day_snapshots():
        out = []
        for i in range(10):
            t = TF + 300.0 * i
            rate_short = 0.5 if (i <= 4 or i >= 7) else 0.0
            out.append({
                "ts": t,
                "quotes": {"binance": {"A": q(1.0, 1.0)}, "bybit": {"A": q(1.0, 1.0)}},
                "funding": {"binance": {"A": f(0.0, TF + 864000.0)},
                            "bybit": {"A": f(rate_short, TF + 864000.0)}},
            })
        return out

    res_day = run_backtest(day_snapshots(), strategy="funding_only", config=BacktestConfig(max_opens_per_day=1))
    mday = res_day["metrics"]
    tday = mday["trades_detail"][0] if mday["trades"] == 1 else {}
    expect(results, "单日开仓上限 1：T0 入场 → T0+1500 资费消失 → T0+1800 平仓；T0+2100 起机会恢复但当日额度已满被拒 3 次",
           mday["trades"] == 1 and tday.get("entry_ts") == TF + 300.0
           and tday.get("exit_ts") == TF + 1800.0
           and str(tday.get("exit_reason", "")).startswith("资费优势消失")
           and mday["blocked"]["max_opens_per_day"] == 3 and att_ok(res_day),
           f"trades={mday['trades']} exit={tday.get('exit_ts')} blocked={mday['blocked']}")

    # ---- K. 期末未成交挂单 ----
    one_snap = [{
        "ts": T0,
        "quotes": {"binance": {"A": q(1.0, 1.0)}, "bybit": {"A": q(1.0, 1.0)}},
        "funding": {"binance": {"A": f(0.0, T0 + 864000.0)},
                    "bybit": {"A": f(0.5, T0 + 864000.0)}},
    }]
    res_one = run_backtest(one_snap, strategy="funding_only")
    mone = res_one["metrics"]
    expect(results, "单快照数据：产生入场决策但无后续快照成交 → 记账 unfilled_at_end，无交易/无盈亏",
           mone["trades"] == 0 and mone["blocked"]["unfilled_at_end"] == 1
           and near(mone["net_profit_usd"], 0.0) and near(mone["final_equity_usd"], 100.0)
           and res_one["data_summary"]["snapshots"] == 1 and att_ok(res_one),
           f"trades={mone['trades']} blocked={mone['blocked']}")

    # ---- L. 四策略对比 / 文本摘要 / CLI / 独立性 ----
    comp = compare_strategies(base_snaps, config=cfg_sel)
    rows = comp["comparison"]
    nets = [r["net_profit_usd"] for r in rows]
    expect(results, "四策略对比：module/live_engine_independent/四行按净收益降序/说明齐全/best_strategy 合法/全部归因 ok",
           comp["module"] == "research.backtest" and comp["live_engine_independent"] is True
           and len(rows) == 4 and {r["strategy"] for r in rows} == set(STRATEGIES)
           and all(r["description"] == STRATEGY_DESCRIPTIONS[r["strategy"]] for r in rows)
           and nets == sorted(nets, reverse=True)
           and comp["best_strategy"] in STRATEGIES
           and set(comp["strategies"]) == set(STRATEGIES)
           and all(comp["strategies"][s]["attribution_check"]["ok"] is True for s in STRATEGIES)
           and set(comp["no_lookahead_policy"]) == {"decision_data", "execution",
                                                    "funding_settlement", "price_convergence"},
           f"best={comp.get('best_strategy')} rows={[(r['strategy'], r['trades'], r['net_profit_usd']) for r in rows]}")
    text = format_comparison(comp)
    expect(results, "文本摘要：表头 + 四策略净收益/年化/交易/轮换/回撤/归因分项",
           text.startswith("策略对比（离线回测，已扣手续费/滑点/实际资金费/划转与轮换成本）：")
           and all(s in text for s in STRATEGIES)
           and all(k in text for k in ("净收益 $", "年化", "交易 ", "轮换 ", "最大回撤",
                                        "资费 ", "基差 ", "滑点 ", "手续费 ", "划转费 ")),
           text.splitlines()[0] if text else "")
    with tempfile.TemporaryDirectory() as tmp:
        tdir = Path(tmp)
        inp = tdir / "snaps.json"
        out_json = tdir / "out" / "result.json"
        inp.write_text(json.dumps(base_snaps), encoding="utf-8")
        env = dict(os.environ, PYTHONIOENCODING="utf-8")

        def run_cli_mod(args):
            return subprocess.run([sys.executable, "-m", "research.backtest", *args],
                                  cwd=str(root), capture_output=True, text=True,
                                  encoding="utf-8", errors="replace", env=env, timeout=180)

        cp = run_cli_mod(["--input", str(inp), "--out", str(out_json),
                          "--min-hold-min", "1000000000"])
        expect(results, "CLI：默认四策略对比 + --out 写出完整 JSON，退出码 0",
               cp.returncode == 0 and "策略对比（离线回测" in cp.stdout
               and all(s in cp.stdout for s in STRATEGIES)
               and f"完整结果已写入：{out_json}" in cp.stdout and out_json.exists(),
               f"rc={cp.returncode} stdout={cp.stdout[:120]!r} stderr={cp.stderr[:160]!r}")
        cli_res = json.loads(out_json.read_text(encoding="utf-8")) if out_json.exists() else {}
        expect(results, "CLI --out 结果：module/live_engine_independent/comparison 4 行/strategies 4 策略/与库调用一致",
               cli_res.get("module") == "research.backtest"
               and cli_res.get("live_engine_independent") is True
               and len(cli_res.get("comparison") or []) == 4
               and set(cli_res.get("strategies") or {}) == set(STRATEGIES)
               and all(cli_res["strategies"][s]["attribution_check"]["ok"] is True for s in STRATEGIES)
               and cli_res.get("best_strategy") == comp["best_strategy"]
               and all(near(cli_res["strategies"][s]["net_profit_usd"],
                            comp["strategies"][s]["net_profit_usd"], 1e-6) for s in STRATEGIES)
               and all(cli_res["strategies"][s]["trades"] == comp["strategies"][s]["trades"]
                       for s in STRATEGIES),
               f"best={cli_res.get('best_strategy')} vs {comp.get('best_strategy')}")
        cp_bad = run_cli_mod(["--input", str(inp), "--strategies", "nope"])
        expect(results, "CLI 未知策略：退出码 2，stderr 含“回测失败：未知策略 nope”",
               cp_bad.returncode == 2 and "回测失败：未知策略 nope" in cp_bad.stderr,
               f"rc={cp_bad.returncode} stderr={cp_bad.stderr.strip()[:120]!r}")
        cp_miss = run_cli_mod(["--input", str(tdir / "missing.json")])
        expect(results, "CLI 输入文件缺失：退出码 2，stderr 含“回测失败”与“快照文件不存在”",
               cp_miss.returncode == 2 and "回测失败" in cp_miss.stderr
               and "快照文件不存在" in cp_miss.stderr,
               f"rc={cp_miss.returncode} stderr={cp_miss.stderr.strip()[:120]!r}")
        cp_pretty = run_cli_mod(["--input", str(inp), "--strategies", "funding_only", "--pretty",
                                 "--min-hold-min", "1000000000"])
        pretty = {}
        if cp_pretty.returncode == 0:
            try:
                pretty = json.loads(cp_pretty.stdout)
            except Exception:  # noqa: BLE001
                pretty = {}
        expect(results, "CLI --pretty：打印完整 JSON（单策略），退出码 0",
               cp_pretty.returncode == 0 and pretty.get("module") == "research.backtest"
               and list(pretty.get("strategies") or {}) == ["funding_only"],
               f"rc={cp_pretty.returncode} stderr={cp_pretty.stderr[:120]!r}")
        cp_ind = subprocess.run(
            [sys.executable, "-c",
             "import sys; import research.backtest; "
             "bad=[m for m in ('engine','executor','signals','core','config') if m in sys.modules]; "
             "assert not bad, bad; print('INDEP_OK')"],
            cwd=str(root), capture_output=True, text=True, encoding="utf-8",
            errors="replace", env=env, timeout=60)
        expect(results, "独立性：import research.backtest 不加载 engine/executor/signals/core/config 模块",
               cp_ind.returncode == 0 and "INDEP_OK" in cp_ind.stdout,
               f"rc={cp_ind.returncode} out={cp_ind.stdout.strip()!r} err={cp_ind.stderr.strip()[:120]!r}")


# ====================================================================== 9 沙盒混合行情
class _FakeResp:
    def __init__(self, payload, status_code: int = 200):
        self._payload = payload
        self.status_code = status_code
        self.text = json.dumps(payload, ensure_ascii=False)

    def json(self):
        return self._payload


class _HybridSession:
    """模拟 requests.Session：合并 session 默认头与单次请求头，记录 url/params/headers。"""

    def __init__(self, responder, headers: dict | None = None):
        self.calls: list[dict] = []
        self.headers = dict(headers or {})
        self.responder = responder

    def request(self, method, url, data=None, params=None, headers=None, proxies=None, timeout=None):
        eff = dict(self.headers)
        eff.update(headers or {})
        call = {"method": method, "url": url, "data": data, "params": dict(params or {}),
                "headers": eff, "timeout": timeout}
        self.calls.append(call)
        return self.responder(call)

    def get(self, url, **kw):
        return self.request("GET", url, **kw)


class _NoNetBinance(BinanceClient):
    def _sync_time(self) -> None:
        self._offset = 0.0


class _NoNetBybit(BybitClient):
    def _sync_time(self) -> None:
        self._offset = 0.0


def scenario_9_sandbox_market(results: list[bool]) -> None:
    print("\n项 9：沙盒混合行情（模拟盘交易 + 主网公开盘口/深度）")
    now_ms = int(time.time() * 1000)
    now_s = time.time()

    def binance_resp(call):
        url = call["url"]
        if "/fapi/v1/ticker/bookTicker" in url:
            return _FakeResp({"symbol": "BTCUSDT", "bidPrice": "1.0", "askPrice": "1.1", "time": now_ms})
        if "/fapi/v1/depth" in url:
            return _FakeResp({"bids": [["1.0", "10"]], "asks": [["1.1", "10"]], "E": now_ms})
        if "/fapi/v2/balance" in url:
            return _FakeResp([{"asset": "USDT", "availableBalance": "50"}])
        raise AssertionError(f"unexpected binance url {url}")

    def bybit_resp(call):
        url = call["url"]
        if "/v5/market/tickers" in url:
            return _FakeResp({"retCode": 0, "retMsg": "OK", "time": now_ms,
                              "result": {"list": [{"symbol": "BTCUSDT", "bid1Price": "1.0",
                                                    "ask1Price": "1.1"}]}})
        if "/v5/market/orderbook" in url:
            return _FakeResp({"retCode": 0, "retMsg": "OK", "time": now_ms,
                              "result": {"b": [["1.0", "10"]], "a": [["1.1", "10"]], "ts": now_ms}})
        if "/v5/account/wallet-balance" in url:
            return _FakeResp({"retCode": 0, "retMsg": "OK", "time": now_ms,
                              "result": {"list": [{"totalAvailableBalance": "50"}]}})
        raise AssertionError(f"unexpected bybit url {url}")

    def gate_resp(call):
        url = call["url"]
        if "/order_book" in url:
            return _FakeResp({"bids": [["1.0", 10]], "asks": [["1.1", 10]], "current": now_s, "id": 1})
        if "/accounts" in url:
            return _FakeResp({"available": "50"})
        raise AssertionError(f"unexpected gate url {url}")

    def bitget_resp(call):
        url = call["url"]
        if "/api/v3/market/tickers" in url:
            return _FakeResp({"code": "00000", "msg": "success",
                              "data": [{"symbol": "BTCUSDT", "bid1Price": "1.0",
                                        "ask1Price": "1.1", "ts": str(now_ms)}]})
        if "/api/v3/market/orderbook" in url:
            return _FakeResp({"code": "00000", "msg": "success",
                              "data": {"bids": [["1.0", "10"]], "asks": [["1.1", "10"]],
                                       "ts": str(now_ms)}})
        if "/api/v3/account/assets" in url:
            return _FakeResp({"code": "00000", "msg": "success",
                              "data": {"assets": [{"coin": "USDT", "available": "50"}]}})
        raise AssertionError(f"unexpected bitget url {url}")

    def okx_resp(call):
        url = call["url"]
        if "/api/v5/market/ticker" in url:
            return _FakeResp({"code": "0", "msg": "", "data": [{
                "instId": "BTC-USDT-SWAP", "bidPx": "1.0", "askPx": "1.1", "ts": str(now_ms)}]})
        if "/api/v5/market/books" in url:
            return _FakeResp({"code": "0", "msg": "", "data": [{
                "bids": [["1.0", "10", "0", "1"]], "asks": [["1.1", "10", "0", "1"]],
                "ts": str(now_ms)}]})
        if "/api/v5/account/balance" in url:
            return _FakeResp({"code": "0", "msg": "", "data": [{
                "details": [{"ccy": "USDT", "availEq": "50"}]}]})
        raise AssertionError(f"unexpected okx url {url}")

    specs = [
        dict(ex="binance", cls=BinanceClient, build_cls=_NoNetBinance, symbol="BTCUSDT",
             src_bid="bookTicker", src_book="depth", responder=binance_resp, demo=False),
        dict(ex="bybit", cls=BybitClient, build_cls=_NoNetBybit, symbol="BTCUSDT",
             src_bid="tickers", src_book="orderbook", responder=bybit_resp, demo=False),
        dict(ex="gate", cls=GateClient, build_cls=GateClient, symbol="BTC_USDT",
             src_bid="order_book", src_book="order_book", responder=gate_resp, demo=False),
        dict(ex="bitget", cls=BitgetClient, build_cls=BitgetClient, symbol="BTCUSDT",
             src_bid="tickers", src_book="orderbook", responder=bitget_resp, demo=True),
        dict(ex="okx", cls=OkxClient, build_cls=OkxClient, symbol="BTC-USDT-SWAP",
             src_bid="ticker", src_book="books", responder=okx_resp, demo=True),
    ]

    def sbx_url(spec) -> str:
        return settings.sandbox_base(spec["ex"]) or spec["cls"].BASE

    def public_clean(ex: str, call: dict) -> bool:
        h = call["headers"]
        if ex == "binance":
            return (not h.get("X-MBX-APIKEY") and "signature=" not in call["url"]
                    and "timestamp" not in call["params"] and "recvWindow" not in call["params"])
        if ex == "bybit":
            return not any(k in h for k in ("X-BAPI-API-KEY", "X-BAPI-SIGN", "X-BAPI-TIMESTAMP"))
        if ex == "gate":
            return not any(k in h for k in ("KEY", "SIGN", "Timestamp"))
        if ex == "bitget":
            return not any(k in h for k in ("ACCESS-KEY", "ACCESS-SIGN", "ACCESS-PASSPHRASE", "paptrading"))
        if ex == "okx":
            return not any(k in h for k in ("OK-ACCESS-KEY", "OK-ACCESS-SIGN",
                                            "OK-ACCESS-PASSPHRASE", "x-simulated-trading"))
        return False

    def private_auth_ok(ex: str, call: dict) -> bool:
        h = call["headers"]
        if ex == "binance":
            return (h.get("X-MBX-APIKEY") == "sbx-key" and "signature=" in call["url"]
                    and "timestamp=" in call["url"])
        if ex == "bybit":
            return h.get("X-BAPI-API-KEY") == "sbx-key" and bool(h.get("X-BAPI-SIGN"))
        if ex == "gate":
            return h.get("KEY") == "sbx-key" and bool(h.get("SIGN"))
        if ex == "bitget":
            return (h.get("ACCESS-KEY") == "sbx-key" and bool(h.get("ACCESS-SIGN"))
                    and h.get("paptrading") == "1")
        if ex == "okx":
            return (h.get("OK-ACCESS-KEY") == "sbx-key" and bool(h.get("OK-ACCESS-SIGN"))
                    and h.get("x-simulated-trading") == "1")
        return False

    def new_client(spec, hybrid: bool = True, responder=None):
        ex = spec["ex"]
        cls = spec["build_cls"]
        kwargs: dict = {"base_url": sbx_url(spec), "timeout": 2.0}
        if spec["demo"]:
            kwargs["demo"] = True
            kwargs["passphrase"] = "sbx-pass"
        if hybrid:
            kwargs["market_data_base"] = spec["cls"].BASE
        c = cls("sbx-key", "sbx-secret", **kwargs)
        sess_headers = {"X-MBX-APIKEY": "sbx-key"} if ex == "binance" else {}
        c.session = _HybridSession(responder or spec["responder"], headers=sess_headers)
        return c

    # 1) 混合模式：公开行情走主网只读端点（无 Key/无签名/无模拟盘头），私有接口仍走模拟盘
    for spec in specs:
        ex, sym = spec["ex"], spec["symbol"]
        mainnet_url, sandbox_url = spec["cls"].BASE, sbx_url(spec)
        c = new_client(spec, hybrid=True)

        q = c.best_bid_ask(sym)
        call = c.session.calls[-1]
        meta = c.quote_meta(sym) or {}
        expect(results,
               f"{ex} 混合：best_bid_ask 走主网公开接口（无密钥/模拟盘头），quote_meta=mainnet_public/{spec['src_bid']}",
               q == (1.0, 1.1) and call["url"].startswith(mainnet_url + "/")
               and public_clean(ex, call) and meta.get("source") == spec["src_bid"]
               and meta.get("market_source") == "mainnet_public"
               and c.market_data_source == "mainnet_public"
               and meta.get("exchange_ts", 0) > 0,
               f"q={q} url={call['url']} headers={call['headers']} meta={meta}")

        ob = c.order_book(sym, limit=5)
        call = c.session.calls[-1]
        meta = c.quote_meta(sym) or {}
        expect(results,
               f"{ex} 混合：order_book 走主网公开接口（无密钥/模拟盘头），quote_meta=mainnet_public/{spec['src_book']}",
               isinstance(ob, tuple) and ob[0] == [(1.0, 10.0)] and ob[1] == [(1.1, 10.0)]
               and call["url"].startswith(mainnet_url + "/") and public_clean(ex, call)
               and meta.get("source") == spec["src_book"]
               and meta.get("market_source") == "mainnet_public",
               f"ob={ob} url={call['url']} headers={call['headers']} meta={meta}")

        avail = c.available_usd()
        call = c.session.calls[-1]
        prev_urls = [x["url"] for x in c.session.calls[:-1]]
        expect(results,
               f"{ex} 混合：available_usd 仍走模拟盘（模拟盘密钥/头），公开行情未落到模拟盘地址",
               avail == 50.0 and call["url"].startswith(sandbox_url + "/")
               and private_auth_ok(ex, call)
               and (sandbox_url == mainnet_url
                    or all(not u.startswith(sandbox_url + "/") for u in prev_urls)),
               f"avail={avail} url={call['url']} headers={call['headers']} prev={prev_urls}")

    # 2) 主网公开行情失败/返回空：fail-closed 返回 None，不回退模拟盘端点、不二次请求
    def boom(_call):
        raise RuntimeError("mainnet public market unavailable")

    invalid_payloads = {
        "binance": {"bidPrice": "0", "askPrice": "0", "bids": [], "asks": []},
        "bybit": {"retCode": 0, "result": {"list": [{"bid1Price": "0", "ask1Price": "0"}],
                                           "b": [], "a": []}, "time": now_ms},
        "gate": {"bids": [], "asks": []},
        "bitget": {"code": "00000", "data": [{"bid1Price": "0", "ask1Price": "0"}]},
        "okx": {"code": "0", "data": [{"bidPx": "0", "askPx": "0", "bids": [], "asks": []}]},
    }
    for spec in specs:
        ex, sym = spec["ex"], spec["symbol"]
        mainnet_url, sandbox_url = spec["cls"].BASE, sbx_url(spec)
        c = new_client(spec, hybrid=True, responder=boom)
        q, ob = c.best_bid_ask(sym), c.order_book(sym)
        urls = [x["url"] for x in c.session.calls]
        expect(results,
               f"{ex} 混合：主网行情异常 → best_bid_ask/order_book 均返回 None，且未回退/重试",
               q is None and ob is None and len(urls) == 2
               and all(u.startswith(mainnet_url + "/") for u in urls)
               and all(public_clean(ex, x) for x in c.session.calls),
               f"q={q} ob={ob} urls={urls}")
        bad = invalid_payloads[ex]
        c = new_client(spec, hybrid=True, responder=lambda _call, p=bad: _FakeResp(p))
        q, ob = c.best_bid_ask(sym), c.order_book(sym)
        urls = [x["url"] for x in c.session.calls]
        expect(results,
               f"{ex} 混合：主网返回无效盘口 → 返回 None（fail-closed），不回退模拟盘报价",
               q is None and ob is None and len(urls) == 2
               and (sandbox_url == mainnet_url
                    or all(u.startswith(mainnet_url + "/") for u in urls)),
               f"q={q} ob={ob} urls={urls}")

    # 3) 关闭混合/非沙盒：公开行情仍走模拟盘原端点（模拟盘头保持），market_source=direct
    for spec in specs:
        ex, sym = spec["ex"], spec["symbol"]
        sandbox_url = sbx_url(spec)
        c = new_client(spec, hybrid=False)
        q = c.best_bid_ask(sym)
        call = c.session.calls[-1]
        meta = c.quote_meta(sym) or {}
        h = call["headers"]
        expect(results,
               f"{ex} 非混合：best_bid_ask 走原模拟盘端点/模拟盘头，market_source=direct",
               q == (1.0, 1.1) and call["url"].startswith(sandbox_url + "/")
               and meta.get("source") == spec["src_bid"]
               and meta.get("market_source") == "direct"
               and c.market_data_source == "direct"
               and c.market_data_base == ""
               and (ex != "bitget" or h.get("paptrading") == "1")
               and (ex != "okx" or h.get("x-simulated-trading") == "1"),
               f"q={q} url={call['url']} headers={h} meta={meta}")

    # 4) build_clients / describe 装配联调（不联网：临时禁用 binance/bybit 校时）
    all_ex = ["binance", "gate", "bybit", "bitget", "okx"]
    expected_cls = {"binance": BinanceClient, "bybit": BybitClient, "gate": GateClient,
                    "bitget": BitgetClient, "okx": OkxClient}

    def expected_sbx(ex: str) -> str:
        return settings.sandbox_base(ex) or expected_cls[ex].BASE

    def fake_creds(ex, sandbox=False):
        return ("sbx-key", "sbx-secret", "sbx-pass")

    old_b_sync, old_y_sync = BinanceClient._sync_time, BybitClient._sync_time

    def _no_sync(self):
        self._offset = 0.0

    BinanceClient._sync_time = _no_sync
    BybitClient._sync_time = _no_sync
    try:
        with settings_override(api_credentials=fake_creds, SANDBOX_MAINNET_MARKET_DATA=True):
            hyb = build_clients(all_ex, dry_run=False, sandbox=True)
        desc_hyb = describe(hyb, sandbox=True)
        expect(results,
               "build_clients(沙盒+默认开关)：五家均 base=模拟盘、market_data_base=主网 BASE、source=mainnet_public、DEMO+主网行情",
               set(hyb) == set(all_ex)
               and all(isinstance(hyb[ex], expected_cls[ex]) for ex in all_ex)
               and all(hyb[ex].base == expected_sbx(ex)
                       and hyb[ex].market_data_base == expected_cls[ex].BASE
                       and hyb[ex].market_data_source == "mainnet_public" for ex in all_ex)
               and all((getattr(hyb[ex], "demo", False) is True) for ex in ("bitget", "okx"))
               and all(f"{ex}(DEMO+主网行情)" in desc_hyb for ex in all_ex),
               f"desc={desc_hyb}")

        with settings_override(api_credentials=fake_creds, SANDBOX_MAINNET_MARKET_DATA=False):
            pure = build_clients(all_ex, dry_run=False, sandbox=True)
        desc_pure = describe(pure, sandbox=True)
        expect(results,
               "build_clients(SANDBOX_MAINNET_MARKET_DATA=false)：纯模拟盘行情（无主网 BASE，direct，DEMO）",
               all(pure[ex].market_data_base == "" and pure[ex].market_data_source == "direct"
                   and pure[ex].base == expected_sbx(ex) for ex in all_ex)
               and desc_pure == " | ".join(f"{ex}(DEMO)" for ex in all_ex),
               f"desc={desc_pure}")

        with settings_override(api_credentials=fake_creds, SANDBOX_MAINNET_MARKET_DATA=True):
            probe_like = build_clients(all_ex, dry_run=False, sandbox=True,
                                       mainnet_market_data=False)
        expect(results,
               "build_clients(mainnet_market_data=False)：可显式强制纯模拟盘行情（testnet_probe 用），不受 .env 开关影响",
               all(probe_like[ex].market_data_base == ""
                   and probe_like[ex].market_data_source == "direct" for ex in all_ex)
               and "+主网行情" not in describe(probe_like, sandbox=True),
               f"desc={describe(probe_like, sandbox=True)}")

        with settings_override(api_credentials=fake_creds, SANDBOX=False,
                               SANDBOX_MAINNET_MARKET_DATA=True):
            live = build_clients(all_ex, dry_run=False, sandbox=False)
        desc_live = describe(live, sandbox=False)
        expect(results,
               "build_clients(LIVE)：真实模式不受混合开关影响（base=主网、market_data_base 空、direct、LIVE）",
               all(live[ex].base == expected_cls[ex].BASE and live[ex].market_data_base == ""
                   and live[ex].market_data_source == "direct" for ex in all_ex)
               and all(getattr(live[ex], "demo", False) is False for ex in ("bitget", "okx"))
               and desc_live == " | ".join(f"{ex}(LIVE)" for ex in all_ex),
               f"desc={desc_live}")

        with settings_override(api_credentials=fake_creds, DRY_RUN=True):
            paper = build_clients(all_ex, dry_run=True, sandbox=True)
        expect(results,
               "build_clients(DRY_RUN)：纸面客户端不受影响（paper，无主网行情标记）",
               all(isinstance(paper[ex], PaperClient) and not paper[ex].live
                   and paper[ex].market_data_source == "direct" for ex in all_ex)
               and describe(paper, sandbox=True) == " | ".join(f"{ex}(paper)" for ex in all_ex),
               f"desc={describe(paper, sandbox=True)}")
    finally:
        BinanceClient._sync_time = old_b_sync
        BybitClient._sync_time = old_y_sync


# ====================================================================== 10 只读 GET 重试与执行侧盘口
class _RespHeaders(_FakeResp):
    def __init__(self, payload, status_code: int = 200, headers: dict | None = None):
        super().__init__(payload, status_code)
        self.headers = dict(headers or {})


def scenario_10_read_retry_execution(results: list[bool]) -> None:
    print("\n项 10：只读 GET 安全重试/退避 + 执行侧 demo/testnet 盘口（不覆盖主网 quote_meta）")
    now_ms = int(time.time() * 1000)
    now_s = time.time()

    # 1) 重试分类与退避 helper：仅网络/429/5xx/HttpGetRetryable 重试，普通 RuntimeError 不重试
    sleeps: list[float] = []
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise HttpGetRetryable("429", 0.7)
        return "ok"

    got = request_get_with_retry(flaky, attempts=3, backoff_s=0.1, max_backoff_s=1.0,
                                 sleep=sleeps.append)
    expect(results, "helper：HttpGetRetryable 指数退避且尊重 Retry-After，重试后成功",
           got == "ok" and calls["n"] == 3 and sleeps == [0.7, 0.7],
           f"got={got} calls={calls['n']} sleeps={sleeps}")
    calls["n"] = 0

    def plain_boom():
        calls["n"] += 1
        raise RuntimeError("plain error")

    raised_plain = False
    try:
        request_get_with_retry(plain_boom, attempts=3, backoff_s=0.0, sleep=lambda _x: None)
    except RuntimeError:
        raised_plain = True
    expect(results, "helper：普通 RuntimeError 不重试（仅 1 次）",
           raised_plain and calls["n"] == 1, f"raised={raised_plain} calls={calls['n']}")
    cls_ok = (is_retryable_get_error(HttpGetRetryable("x", 1.5)) == (True, 1.5)
              and is_retryable_get_error(TimeoutError("t"))[0]
              and is_retryable_get_error(ConnectionError("c"))[0]
              and is_retryable_get_error(requests.exceptions.ConnectionError("x"))[0]
              and is_retryable_get_error(requests.exceptions.Timeout("x"))[0]
              and is_retryable_get_error(RuntimeError("x")) == (False, 0.0))
    expect(results, "helper：异常分类正确（超时/断连/限流可重试，普通异常不可重试）",
           cls_ok, str([is_retryable_get_error(e) for e in (
               HttpGetRetryable("x", 1.5), TimeoutError("t"), RuntimeError("x"))]))
    expect(results, "retry_after_seconds：支持 Retry-After，且兼容无 headers 的响应对象",
           retry_after_seconds(_RespHeaders({}, 429, {"Retry-After": "1.25"})) == 1.25
           and retry_after_seconds(_FakeResp({}, 429)) == 0.0,
           f"with={retry_after_seconds(_RespHeaders({}, 429, {'Retry-After': '1.25'}))} "
           f"without={retry_after_seconds(_FakeResp({}, 429))}")

    def sbx_url(ex: str, cls) -> str:
        return settings.sandbox_base(ex) or cls.BASE

    spec_list = [
        dict(ex="binance", cls=BinanceClient, build_cls=_NoNetBinance, symbol="BTCUSDT",
             demo=False, src="bookTicker",
             ok={"symbol": "BTCUSDT", "bidPrice": "1.0", "askPrice": "1.1", "time": now_ms},
             fail=_FakeResp({"msg": "down"}, 503),
             exec_payload={"symbol": "BTCUSDT", "bidPrice": "0.90", "askPrice": "0.95"}),
        dict(ex="bybit", cls=BybitClient, build_cls=_NoNetBybit, symbol="BTCUSDT",
             demo=False, src="tickers",
             ok={"retCode": 0, "retMsg": "OK", "time": now_ms,
                 "result": {"list": [{"symbol": "BTCUSDT", "bid1Price": "1.0",
                                       "ask1Price": "1.1"}]}},
             fail=_FakeResp({"retCode": 10006, "retMsg": "Too many visits"}, 200),
             exec_payload={"retCode": 0, "retMsg": "OK", "time": now_ms,
                           "result": {"list": [{"symbol": "BTCUSDT", "bid1Price": "0.90",
                                                 "ask1Price": "0.95"}]}}),
        dict(ex="gate", cls=GateClient, build_cls=GateClient, symbol="BTC_USDT",
             demo=False, src="order_book",
             ok={"bids": [["1.0", 10]], "asks": [["1.1", 10]], "current": now_s},
             fail=_FakeResp({"label": "down"}, 502),
             exec_payload={"bids": [["0.90", 1]], "asks": [["0.95", 1]], "current": now_s}),
        dict(ex="bitget", cls=BitgetClient, build_cls=BitgetClient, symbol="BTCUSDT",
             demo=True, src="tickers",
             ok={"code": "00000", "msg": "success",
                 "data": [{"symbol": "BTCUSDT", "bid1Price": "1.0",
                           "ask1Price": "1.1", "ts": str(now_ms)}]},
             fail=_FakeResp({"code": "42910", "msg": "rate limit"}, 200),
             exec_payload={"code": "00000", "msg": "success",
                           "data": [{"symbol": "BTCUSDT", "bid1Price": "0.90",
                                     "ask1Price": "0.95", "ts": str(now_ms)}]}),
        dict(ex="okx", cls=OkxClient, build_cls=OkxClient, symbol="BTC-USDT-SWAP",
             demo=True, src="ticker",
             ok={"code": "0", "msg": "", "data": [{
                 "instId": "BTC-USDT-SWAP", "bidPx": "1.0", "askPx": "1.1", "ts": str(now_ms)}]},
             fail=_FakeResp({"code": "50011", "msg": "rate limit"}, 200),
             exec_payload={"code": "0", "msg": "", "data": [{
                 "instId": "BTC-USDT-SWAP", "bidPx": "0.90", "askPx": "0.95", "ts": str(now_ms)}]}),
    ]

    def new_client(sp: dict, responder) -> object:
        kwargs: dict = {"base_url": sbx_url(sp["ex"], sp["cls"]), "timeout": 2.0,
                        "market_data_base": sp["cls"].BASE}
        if sp["demo"]:
            kwargs["demo"] = True
            kwargs["passphrase"] = "sbx-pass"
        c = sp["build_cls"]("sbx-key", "sbx-secret", **kwargs)
        sess_headers = {"X-MBX-APIKEY": "sbx-key"} if sp["ex"] == "binance" else {}
        c.session = _HybridSession(responder, headers=sess_headers)
        return c

    # 2) 五家 GET 瞬时失败（HTTP 5xx / 429 / Bybit 10006 / Bitget 42910 / OKX 50011）自动重试一次成功
    with settings_override(HTTP_GET_ATTEMPTS=3, HTTP_GET_BACKOFF_S=0.0,
                           HTTP_GET_MAX_BACKOFF_S=0.0, PRICE_CONV_STALE_FALLBACK_S=900.0):
        for sp in spec_list:
            ex = sp["ex"]
            calls["n"] = 0

            def responder(_call, sp=sp):
                calls["n"] += 1
                return sp["fail"] if calls["n"] == 1 else _FakeResp(sp["ok"])

            c = new_client(sp, responder)
            q = c.best_bid_ask(sp["symbol"])
            call_list = c.session.calls
            expect(results,
                   f"{ex} GET 瞬时失败（{'503' if ex == 'binance' else sp['fail'].status_code if False else '限流/5xx'}）→ 退避重试后成功（恰好 2 次，仍走主网行情）",
                   q == (1.0, 1.1) and len(call_list) == 2
                   and all(x["url"].startswith(sp["cls"].BASE + "/") for x in call_list),
                   f"q={q} calls={len(call_list)} urls={[x['url'] for x in call_list]}")

            # 网络异常同样可重试；普通 RuntimeError 不重试
            calls["n"] = 0

            def net_responder(_call, sp=sp):
                calls["n"] += 1
                if calls["n"] == 1:
                    raise requests.exceptions.ConnectionError("connection reset")
                return _FakeResp(sp["ok"])

            c_net = new_client(sp, net_responder)
            q_net = c_net.best_bid_ask(sp["symbol"])
            expect(results, f"{ex} GET 网络异常 → 重试后成功（2 次）",
                   q_net == (1.0, 1.1) and len(c_net.session.calls) == 2,
                   f"q={q_net} calls={len(c_net.session.calls)}")

        # 3) 写请求（POST/DELETE）即使 5xx 也绝不重试
        write_checks = [
            ("binance", lambda c: c._request("POST", "/fapi/v1/order", {"symbol": "X"}, signed=True)),
            ("binance-DELETE", lambda c: c._request("DELETE", "/fapi/v1/order", {"symbol": "X"}, signed=True)),
            ("bybit", lambda c: c._call("POST", "/v5/order/create", {"category": "linear"})),
            ("gate", lambda c: c._request("POST", "/api/v4/futures/usdt/orders",
                                          body={"contract": "X"}, signed=True)),
            ("gate-DELETE", lambda c: c._request("DELETE", "/api/v4/futures/usdt/orders/1", signed=True)),
            ("bitget", lambda c: c._request("POST", "/api/v3/trade/place-order",
                                            body={"symbol": "X"}, signed=True)),
            ("okx", lambda c: c._request("POST", "/api/v5/trade/order",
                                         body={"instId": "X"}, signed=True)),
        ]
        sp_by_ex = {sp["ex"]: sp for sp in spec_list}
        for name, fn in write_checks:
            ex = name.split("-")[0]
            sp = sp_by_ex[ex]
            c = new_client(sp, lambda _call: _FakeResp({"msg": "down", "retCode": -1,
                                                        "code": "40001"}, 503))
            raised = False
            try:
                fn(c)
            except Exception:  # noqa: BLE001
                raised = True
            expect(results, f"{name} 写请求 503 → 直接失败且不重试（恰好 1 次）",
                   raised and len(c.session.calls) == 1,
                   f"raised={raised} calls={len(c.session.calls)}")

        # 4) 执行侧盘口：固定走 demo/testnet，不覆盖已记录的主网 quote_meta
        for sp in spec_list:
            ex, sym = sp["ex"], sp["symbol"]
            mainnet_url = sp["cls"].BASE
            sandbox_url = sbx_url(ex, sp["cls"])
            c = new_client(sp, lambda _call, p=sp["ok"]: _FakeResp(p))
            q_main = c.best_bid_ask(sym)
            meta_before = copy.deepcopy(c.quote_meta(sym) or {})
            c.session = _HybridSession(lambda _call, p=sp["exec_payload"]: _FakeResp(p))
            q_exec = c.execution_best_bid_ask(sym)
            call = c.session.calls[-1] if c.session.calls else {}
            meta_after = c.quote_meta(sym) or {}
            h = call.get("headers") or {}
            url = call.get("url", "")
            url_ok = url.startswith(sandbox_url + "/")
            demo_hdr_ok = ((ex != "bitget" or h.get("paptrading") == "1")
                           and (ex != "okx" or h.get("x-simulated-trading") == "1"))
            signed_ok = (ex != "bybit" or h.get("X-BAPI-API-KEY") == "sbx-key")
            expect(results,
                   f"{ex} execution_best_bid_ask 走模拟盘端点/头（demo 盘口 0.90/0.95），不覆盖主网 quote_meta",
                   q_main == (1.0, 1.1) and q_exec == (0.90, 0.95)
                   and url_ok and demo_hdr_ok and signed_ok
                   and meta_before.get("market_source") == "mainnet_public"
                   and meta_before.get("source") == sp["src"]
                   and meta_after == meta_before,
                   f"main={q_main} exec={q_exec} url={url} headers={h} meta_after={meta_after}")

        # 执行侧盘口失败返回 None，不写 meta
        sp = spec_list[3]
        c = new_client(sp, lambda _call, p=sp["ok"]: _FakeResp(p))
        c.best_bid_ask(sp["symbol"])
        meta_before = copy.deepcopy(c.quote_meta(sp["symbol"]) or {})
        c.session = _HybridSession(lambda _call: (_ for _ in ()).throw(RuntimeError("exec down")))
        q_bad = c.execution_best_bid_ask(sp["symbol"])
        expect(results, "execution_best_bid_ask 失败 → None（fail-safe 回退参考价），不污染 quote_meta",
               q_bad is None and c.quote_meta(sp["symbol"]) == meta_before)

        # 5) Binance instrument 负缓存：存在不支持标的时 exchangeInfo 只加载一次
        bn = _NoNetBinance("sbx-key", "sbx-secret", base_url=sbx_url("binance", BinanceClient),
                           timeout=2.0)
        bn.session = _HybridSession(lambda _call: _FakeResp({"symbols": [{
            "symbol": "BTCUSDT",
            "filters": [{"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "5"},
                        {"filterType": "PRICE_FILTER", "tickSize": "0.01"}]}]}))
        bad1 = bad2 = False
        try:
            bn.instrument("NVDUSDT")
        except Exception as exc:  # noqa: BLE001
            bad1 = "找不到合约" in str(exc)
        try:
            bn.instrument("NVDUSDT")
        except Exception as exc:  # noqa: BLE001
            bad2 = "找不到合约" in str(exc)
        rules = bn.instrument("BTCUSDT")
        expect(results, "Binance instrument：不支持标的显式报错且负缓存（exchangeInfo 仅 1 次），已加载标的不再请求",
               bad1 and bad2 and rules.symbol == "BTCUSDT" and len(bn.session.calls) == 1,
               f"bad1={bad1} bad2={bad2} calls={len(bn.session.calls)}")


    # 6) 价差历史 K 线：Bybit retCode=10006 退避重试；"0" 字符串兼容；缓存过期拉取失败时按年龄降级
    class _SeqHTTP:
        def __init__(self, responder):
            self.responder = responder
            self.calls: list[tuple[str, dict]] = []
            self.headers = {}

        def get(self, url, params=None, proxies=None, timeout=None):
            self.calls.append((url, dict(params or {})))
            r = self.responder(len(self.calls), url, params)
            if isinstance(r, BaseException):
                raise r
            return r

    bybit_row = [now_ms, 0, 0, 0, "2.0", 0]

    def bybit_ok():
        return _FakeResp({"retCode": "0", "retMsg": "OK",
                          "result": {"list": [bybit_row]}})

    with settings_override(HTTP_GET_ATTEMPTS=3, HTTP_GET_BACKOFF_S=0.0,
                           HTTP_GET_MAX_BACKOFF_S=0.0, PRICE_CONV_CACHE_S=300.0,
                           PRICE_CONV_STALE_FALLBACK_S=900.0):
        sess = _SeqHTTP(lambda n, _u, _p: (
            _FakeResp({"retCode": 10006, "retMsg": "Too many visits"}) if n <= 2 else bybit_ok()))
        prov = SpreadHistoryProvider(session=sess, timeout=1.0)
        closes = prov._closes("bybit", "AUSDT", 1.0, BASE_T)
        expect(results, "SpreadHistoryProvider：Bybit K 线 retCode=10006 退避重试 2 次后成功；字符串 retCode='0' 视为成功",
               closes.get(now_ms) == 2.0 and len(sess.calls) == 3,
               f"closes={closes} calls={len(sess.calls)}")

        sess2 = _SeqHTTP(lambda n, _u, _p: (
            _FakeResp({"err": "down"}, 500) if n == 1 else bybit_ok()))
        prov2 = SpreadHistoryProvider(session=sess2, timeout=1.0)
        closes2 = prov2._closes("bybit", "AUSDT", 1.0, BASE_T)
        expect(results, "SpreadHistoryProvider：GET 500（无 headers 响应对象）重试后成功",
               closes2.get(now_ms) == 2.0 and len(sess2.calls) == 2,
               f"closes={closes2} calls={len(sess2.calls)}")

        # 缓存有效期内直接用缓存；过期后拉取失败按 stale 窗口降级；超龄 fail-closed
        state = {"mode": "ok"}
        sess3 = _SeqHTTP(lambda _n, _u, _p: (
            bybit_ok() if state["mode"] == "ok" else _FakeResp({"err": "down"}, 503)))
        prov3 = SpreadHistoryProvider(session=sess3, timeout=1.0)
        first = prov3._closes("bybit", "AUSDT", 1.0, BASE_T)
        n_after_first = len(sess3.calls)
        state["mode"] = "fail"
        fresh = prov3._closes("bybit", "AUSDT", 1.0, BASE_T + 100.0)
        fresh_calls = len(sess3.calls) - n_after_first
        stale = prov3._closes("bybit", "AUSDT", 1.0, BASE_T + 301.0)
        n_after_stale = len(sess3.calls)
        stale_ok = stale == first and prov3._stale_hits == 1 and n_after_stale > n_after_first + fresh_calls
        expired_raised = False
        try:
            prov3._closes("bybit", "AUSDT", 1.0, BASE_T + 901.0)
        except RuntimeError:
            expired_raised = True
        expect(results, "SpreadHistoryProvider：TTL 内命中缓存；过期拉取失败按 PRICE_CONV_STALE_FALLBACK_S 降级旧 K 线",
               fresh == first and fresh_calls == 0 and stale_ok,
               f"fresh={fresh} fresh_calls={fresh_calls} stale_ok={stale_ok} hits={prov3._stale_hits}")
        expect(results, "SpreadHistoryProvider：缓存年龄超过 stale 上限仍失败 → fail-closed 抛错",
               expired_raised, f"raised={expired_raised}")


SCENARIOS = [
    ("1", "价差 4h 窗口内部统计", scenario_1_spread_stats),
    ("2", "资金费逐笔现金流模拟与预测 vs 实收", scenario_2_cashflow),
    ("4", "72h 资金费异常尖峰检测", scenario_4_funding_spike),
    ("5", "数据质量独立硬门槛", scenario_5_data_quality),
    ("6", "独立 append-only 审计账本", scenario_6_ledger),
    ("7", "五态运行状态机", scenario_7_runtime_state),
    ("8", "离线回测与收益归因", scenario_8_backtest),
    ("9", "沙盒主网公开行情混合模式", scenario_9_sandbox_market),
    ("10", "只读 GET 安全重试与执行侧盘口", scenario_10_read_retry_execution),
]


def main() -> int:
    ensure_utf8_stdout()
    want = {a.strip().lower() for a in sys.argv[1:] if a.strip()}
    selected = [(k, t, fn) for k, t, fn in SCENARIOS if not want or "all" in want or k in want]
    if not selected:
        print(f"未知测试项：{sorted(want)}；可选：{', '.join(k for k, _, _ in SCENARIOS)}")
        return 2
    results: list[bool] = []
    for _k, _title, fn in selected:
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
