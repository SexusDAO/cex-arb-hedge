"""24 小时资费套利引擎：信号 → 决策 → 原子执行 → 持仓盯市 → 轮换 / 退出。

每轮（默认 60 秒）：
  1. 拉信号：listener 过滤链 → 候选机会
  2. 持仓盯市：按币查实时双边报价（不受入场阈值影响），更新持仓 gap / APR / 预估资费
  3. policy.decide()：OPEN / HOLD / CLOSE（优势消失）/ ROTATE（更优机会）
  4. executor 执行：OPEN → execute()；CLOSE → close_position()；ROTATE → 先比较确认更优 → 新候选预检 → 平旧释放保证金 → 开新
  5. 状态落盘 data/state.json，日志写 logs/engine_YYYYMMDD.log

安全闸：
  - 默认 DRY_RUN=true 全纸面（PaperClient）
  - 任何操作出现裸仓（NAKED / CLOSE_NAKED）→ 立即停机并落盘 halted，需人工 --clear-halt
  - 单日开仓上限、平仓后冷却、最短持有、退出确认轮数、疑似假机会禁开
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import sys
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

from config import settings
from config.console import ensure_utf8_stdout
from core import basis as B
from core import clock_sync
from core import runtime_state as rs
from core.alerts import AlertManager
from core.basis_history import (BasisHistoryProvider, BasisHistoryService, BasisHistoryStore,
                                format_basis_line)
from core.cashflow import (apply_actual_income, format_cashflow_line, match_income_record,
                           record_settlement, schedule_income_sync, simulate_candidate_cashflow,
                           simulate_position_cashflow, summarize_settlements)
from core.data_quality import (check_contract_specs, check_contract_type, check_feed_status,
                               check_funding_freshness, check_quote_freshness,
                               check_quote_meta_present, validate_top_of_book)
from core.funding import (FundingRouter, TRANSFER_ACTIVE_STATES, TRANSFER_COMPLETED,
                          TRANSFER_FAILED, TRANSFER_SKIPPED)
from core.ledger import AuditLedger
from core.maintenance import (HedgeCheck, HedgeMonitor, LEVEL_EMERGENCY, LEVEL_HALT,
                              LEVEL_OK, LEVEL_WARN, entry_funding_timing_guard,
                              entry_settlement_guard, profit_leg_ttf_guard,
                              reconcile_positions_runtime, reconcile_state_on_startup,
                              settlement_guard_until)
from core.qq_notify import (MODE_TXT, QQNotifier, build_close_message, build_fail_message,
                            build_open_message, count_boundaries_between, fmt_ts, format_report,
                            report_window, should_push_alert)
from core.policy import (Action, RotationPolicy, basis_pnl_usd, basis_scenarios_usd,
                         funding_both_legs_settled, funding_carry_gone,
                         funding_forward_net_pct, funding_hourly_usd,
                         horizon_yield_pct, leg_spread_pct, next_funding_income_usd,
                         oneway_fee_pct, position_entry_price_gap_pct, price_carry_gone,
                         roundtrip_friction_pct, trade_cost_pct)
from core.state import Position, StateStore
from executor.atomic_order import (CLOSE_NAKED, NAKED, NO_QTY, PARTIAL_CLOSED, PARTIAL_FAILED,
                                   PARTIAL_NAKED, PARTIAL_UNCERTAIN, AtomicHedgeExecutor,
                                   CloseReport, HedgeReport, PartialCloseReport)
from executor.clients import build_clients, describe
from executor.clients.base import BUY, SELL
from executor.scale_in import ScaledHedgeExecutor, ScaleInReport, UNCERTAIN, spread_pct
from signals.funding_history import FundingHistoryProvider
from signals.listener import SignalListener, format_opportunities
from signals.models import (Opportunity, match_pair_quote, opportunity_identity,
                            position_identity)
from signals.spread_history import SpreadHistoryProvider



_UNSUPPORTED_SYMBOL_HINTS = (
    "找不到合约", "contract_not_found", "invalid symbol", "-1121",
    "instrument id does not exist", "symbol not found", "symbol does not exist",
    "symbol not exist", "contract does not exist", "unknown symbol", "51001",
    "code=25100",
)


def _is_symbol_unsupported_error(msg: object) -> bool:
    """确定性「该交易所模拟盘/合约不存在该标的」错误；瞬时网络/限流错误不匹配。"""
    text = str(msg or "").lower()
    if "trading pair" in text and "does not exist" in text:
        return True
    return any(hint in text for hint in _UNSUPPORTED_SYMBOL_HINTS)

def depth_vwap_impact_bps(
    book: tuple[list[tuple[float, float]], list[tuple[float, float]]],
    side: str,
    target_native_qty: float,
) -> tuple[bool, float, float, float]:
    """按盘口逐档吃单估算 VWAP 冲击（bps）。返回 (深度是否足够, 冲击bps, 已成交张数, VWAP)。"""
    bids, asks = book
    if side.upper() == BUY:
        levels = sorted(((float(p), float(q)) for p, q in (asks or []) if float(p) > 0 and float(q) > 0),
                        key=lambda x: x[0])
        top = levels[0][0] if levels else 0.0
    else:
        levels = sorted(((float(p), float(q)) for p, q in (bids or []) if float(p) > 0 and float(q) > 0),
                        key=lambda x: -x[0])
        top = levels[0][0] if levels else 0.0
    target = float(target_native_qty)
    if top <= 0 or target <= 0:
        return False, float("inf"), 0.0, 0.0
    remaining = target
    cost = 0.0
    filled = 0.0
    stop_eps = max(target * 1e-9, 1e-12)
    for price, qty in levels:
        take = min(remaining, qty)
        cost += take * price
        filled += take
        remaining -= take
        if remaining <= stop_eps:
            break
    if filled + stop_eps < target:
        return False, float("inf"), filled, (cost / filled if filled > 0 else 0.0)
    vwap = cost / filled
    if side.upper() == BUY:
        impact = (vwap / top - 1.0) * 10000.0
    else:
        impact = (1.0 - vwap / top) * 10000.0
    return True, max(0.0, impact), filled, vwap


class ArbEngine:
    def __init__(
        self,
        listener: SignalListener,
        executor: AtomicHedgeExecutor,
        clients: dict,
        store: StateStore,
        policy: RotationPolicy | None = None,
        *,
        source=None,
        now_fn=None,
        log_fn=print,
        log_file: str | Path | None = None,
        pages: int | None = None,
        scaled_executor: ScaledHedgeExecutor | None = None,
        leverage: float | None = None,
        alerts: AlertManager | None = None,
        price_history: SpreadHistoryProvider | None = None,
        price_conv_top_n: int | None = None,
        ledger: AuditLedger | None = None,
        funding_history: FundingHistoryProvider | None = None,
        basis_service: BasisHistoryService | None = None,
        heartbeat_path: str | Path | None = None,
        qq: QQNotifier | None = None,
    ) -> None:
        self.listener = listener
        self.executor = executor
        self.clients = {k.lower(): v for k, v in clients.items()}
        self.store = store
        self.policy = policy or RotationPolicy(fee_bps=listener.fee_bps)
        self.price_history = price_history
        if self.price_history is not None:
            # 注入历史收敛提供者才启用价差收敛模型（按价差排名校验前 PRICE_CONV_TOP_N 个候选）
            self.policy.price_convergence_enabled = True
        self.price_conv_top_n = max(
            1, int(settings.PRICE_CONV_TOP_N if price_conv_top_n is None else price_conv_top_n))
        self.source = source if source is not None else (listener.sources[0] if listener.sources else None)
        # 运行时再取 time.time，确保进程内时钟校准（core.clock_sync）即使晚于 import 生效
        self._now = now_fn if now_fn is not None else (lambda: time.time())
        self._print = log_fn
        self.log_file = Path(log_file) if log_file else None
        self.pages = settings.PAGES if pages is None else int(pages)
        self.leverage = settings.LEVERAGE if leverage is None else float(leverage)
        self._pending_leverages: dict[str, float] = {}
        self.scaled = scaled_executor or ScaledHedgeExecutor(self.clients, logger=self._print)
        self.fee_bps = dict(listener.fee_bps)
        self._fee_ts = 0.0
        self.monitor = HedgeMonitor(self.clients)
        self.funding = FundingRouter(self.clients, logger=self._log)
        self._guard_log: dict[str, tuple[str, float, str]] = {}
        self._guard_stale_cycles = 0
        self._data_stale_paused = False
        self._last_runtime_reconcile_ts = 0.0
        self._min_lot_cache: dict[tuple[str, str], float] = {}
        self._exec_lock = threading.RLock()
        self._skip_sweep_once = False  # 分配任务刚完成时先给一次开仓评估机会，避免资金刚到腿就被回笼
        self._watchdog_stop = threading.Event()
        self._watchdog_thread: threading.Thread | None = None
        self._watchdog_monitor_factory = lambda: HedgeMonitor(self.clients)
        self.emergency_flag = False
        self._watchdog_trigger_count = 0
        self._restore_log: dict[str, tuple[str, float]] = {}
        self.alerts = alerts if alerts is not None else AlertManager(log_fn=self._log)
        # 独立审计账本（默认不启用，避免测试/临时实例写盘；main 显式注入开启）
        self.ledger = ledger
        self.funding_history = funding_history
        # 基差收益模型（第一阶段仅记录/展示/审计；默认离线安全：内存存储、不联网、不回填）
        self.basis = basis_service if basis_service is not None else BasisHistoryService(
            store=BasisHistoryStore(None), provider=None,
            enabled=bool(getattr(settings, "BASIS_MODEL_ENABLED", True)), backfill_enabled=False,
        )
        self._basis_audit_sig: dict[str, str] = {}
        self._run_id = ""
        self._run_seq = 0
        self._spike_log: dict[str, tuple[str, float]] = {}
        self._spike_alert_state: dict[str, dict] = {}
        self._cashflow_sig: dict[str, str] = {}
        # 工作流维护：心跳文件 / 维护模式 / 有限轮次结束后自动转维护
        self.heartbeat_path = Path(heartbeat_path) if heartbeat_path else None
        self.maintain_only = False
        self.exit_after_iterations = False
        self._hb_started_wall = 0.0
        self._hb_cycle = 0
        self._hb_last_cycle_ts = 0.0
        self._hb_last_guard_ts = 0.0
        self._hb_errors = 0
        self._hb_last_error = ""
        self._hb_last_error_ts = 0.0
        self._stop_position_warned = False
        # 模拟盘可交易性过滤缓存：(exchange, symbol) -> (是否可交易, 过期时间, 是否确定性, 原因)
        self._sandbox_tradability_cache: dict[tuple[str, str], tuple[bool, float, bool, str]] = {}
        self._sandbox_filter_sig: Any = None
        # 合约类型过滤去重签名：仅在剔除结果变化时写日志/审计
        self._contract_type_filter_sig: Any = None
        # QQ 群通知（默认 None=完全不参与；main 显式注入并写 outbox，由 qq_bridge.py 发送）
        self.qq = qq
        self._qq_paused = bool((qq.load_state() if qq is not None else {}).get("paused"))
        self._qq_last_block_reason = ""
        self._qq_engine_started_ts = self._now()

    # ------------------------------------------------------------------ 日志
    def _log(self, msg: str = "") -> None:
        line = f"[{clock_sync.local_now():%H:%M:%S}] {msg}" if msg else ""
        try:
            self._print(line)
        except Exception:  # noqa: BLE001
            pass
        if self.log_file:
            try:
                self.log_file.parent.mkdir(parents=True, exist_ok=True)
                with self.log_file.open("a", encoding="utf-8") as fh:
                    fh.write(line + "\n")
            except Exception:  # noqa: BLE001
                pass

    def _sync_mark(self, exchange: str, symbol: str, price: float | None) -> None:
        """纸面客户端同步标记价（真实客户端没有 set_price，自动跳过）。"""
        client = self.clients.get(exchange.lower())
        setter = getattr(client, "set_price", None)
        if setter is None or not price:
            return
        try:
            setter(float(price), symbol=symbol)
        except TypeError:
            setter(float(price))

    def _notify(self, text: str, *, key: str = "", level: str = "WARN", force: bool = False) -> bool:
        """单向异步入队告警；未配置/异常时静默返回 False，不影响交易与风控。"""
        try:
            ok = bool(self.alerts.notify(text, key=key, level=level, force=force))
        except Exception:  # noqa: BLE001
            ok = False
        # QQ 独立于 webhook 通道：仅结果类/需人工处理的告警转发 QQ，内部过程告警只留日志/webhook
        if self.qq is not None and should_push_alert(key):
            self._qq_push(text, kind="alert", level=level, delay_s=0.0, dedup_key=key, force=force)
        return ok

    def _qq_push(self, text: str, *, kind: str, level: str = "INFO", delay_s: float = 0.0,
                 reply_to: str = "", dedup_key: str = "", force: bool = False) -> None:
        """写 QQ outbox（异常全部吞掉，绝不影响交易）。"""
        if self.qq is None:
            return
        try:
            self.qq.push(text, kind=kind, level=level, delay_s=delay_s, reply_to=reply_to,
                         dedup_key=dedup_key, force=force, now=self._now())
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ 通知入队失败（已忽略）：{exc}")

    # ------------------------------------------------------------------ 心跳 / 仓位维护
    def _heartbeat_write(self, *, running: bool = True, mode: str = "cycle",
                         exit_reason: str = "") -> None:
        """原子写心跳文件（不阻塞交易；任何异常吞掉）。"""
        path = self.heartbeat_path
        if path is None:
            return
        pos_list = [{
            "id": p.id, "coin": p.coin, "status": p.status,
            "long_exchange": p.long_exchange, "short_exchange": p.short_exchange,
            "short_symbol": p.short_symbol, "mode": p.mode,
        } for p in self.store.positions]
        now_wall = time.time()
        payload = {
            "pid": os.getpid(),
            "running": bool(running),
            "started_wall_ts": self._hb_started_wall or now_wall,
            "wall_ts": now_wall,
            "ts": self._now(),
            "mode": mode,
            "cycle": self._hb_cycle,
            "exit_reason": exit_reason,
            "state": self._runtime_state(),
            "halted": bool(self.store.halted),
            "maintain_only": bool(self.maintain_only),
            "open_positions": len(pos_list),
            "positions": pos_list,
            "last_cycle_ts": self._hb_last_cycle_ts,
            "last_guard_ts": self._hb_last_guard_ts,
            "consecutive_errors": self._hb_errors,
            "last_error": self._hb_last_error,
            "last_error_ts": self._hb_last_error_ts,
        }
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(path.suffix + ".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, path)
        except Exception:  # noqa: BLE001
            pass

    @staticmethod
    def _read_json_dict(path: Path | None) -> dict | None:
        if path is None:
            return None
        try:
            if not path.exists():
                return None
            data = json.loads(path.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else None
        except Exception:  # noqa: BLE001
            return None

    def heartbeat_report(self) -> dict:
        """读取心跳并与当前账本持仓对照，给出是否失维护的诊断。"""
        stale_s = max(1.0, float(getattr(settings, "HEARTBEAT_STALE_S", 60.0)))
        data = self._read_json_dict(self.heartbeat_path)
        cur_pos = len([p for p in self.store.positions if p.status == "OPEN"])
        path_txt = str(self.heartbeat_path) if self.heartbeat_path else ""
        if data is None:
            warn = ""
            if cur_pos > 0:
                warn = (f"仍有 {cur_pos} 个持仓，但未发现引擎心跳文件（{path_txt or '未配置'}）："
                        f"持仓可能未被巡检维护，请启动引擎常驻运行")
            return {
                "path": path_txt, "exists": False, "running": False, "stale": True,
                "age_s": None, "stale_after_s": stale_s, "open_positions": cur_pos,
                "warning": warn,
            }
        wall_ts = float(data.get("wall_ts") or 0.0)
        age = max(0.0, time.time() - wall_ts) if wall_ts > 0 else None
        running = bool(data.get("running"))
        stale = (not running) or (age is None) or (age > stale_s)
        hb_pos = int(data.get("open_positions") or 0)
        warn = ""
        if cur_pos > 0 and stale:
            state_txt = ("上次引擎进程已退出" if not running
                         else f"心跳已停止 {age:.0f}s（阈值 {stale_s:g}s）")
            warn = (f"仍有 {cur_pos} 个持仓，但{state_txt}：持仓可能未被巡检维护，"
                    f"请尽快启动引擎（python engine.py 或 --maintain-only）")
        elif cur_pos > 0 and hb_pos != cur_pos:
            warn = f"心跳记录持仓 {hb_pos} 与账本持仓 {cur_pos} 不一致"
        return {
            "path": path_txt, "exists": True, "running": running, "stale": bool(stale),
            "age_s": (round(age, 3) if age is not None else None),
            "stale_after_s": stale_s, "mode": data.get("mode", ""),
            "ts": data.get("ts"), "wall_ts": data.get("wall_ts"),
            "pid": data.get("pid"), "cycle": data.get("cycle"),
            "open_positions": hb_pos, "state": data.get("state"),
            "halted": bool(data.get("halted")),
            "maintain_only": bool(data.get("maintain_only")),
            "last_cycle_ts": data.get("last_cycle_ts"),
            "last_guard_ts": data.get("last_guard_ts"),
            "consecutive_errors": data.get("consecutive_errors"),
            "last_error": data.get("last_error", ""),
            "exit_reason": data.get("exit_reason", ""),
            "warning": warn,
        }

    def check_stale_maintenance_on_start(self) -> str:
        """启动时若仍有持仓但上次引擎心跳缺失/过期/已退出，显著告警并审计。"""
        if not self.store.positions or self.store.halted:
            return ""
        rep = self.heartbeat_report()
        if rep.get("exists") is False:
            msg = (f"⚠ 启动检查：账本仍有 {len(self.store.positions)} 个持仓，但未发现上次引擎心跳文件"
                   f"（{rep.get('path')}）→ 持仓可能在上次进程退出后一直未被巡检维护；"
                   f"本次启动将立即恢复 5s 巡检维护")
        elif rep.get("stale"):
            age = rep.get("age_s")
            age_txt = "未知" if age is None else f"{age:.0f}s"
            state_txt = ("上次进程已退出" if not rep.get("running")
                         else f"心跳已停止 {age_txt}（阈值 {rep.get('stale_after_s', 0):g}s）")
            msg = (f"⚠ 启动检查：账本仍有 {len(self.store.positions)} 个持仓，但{state_txt}"
                   f" → 持仓可能未被巡检维护；本次启动将立即恢复 5s 巡检维护")
        else:
            return ""
        self._log(msg)
        self._audit_event("STALE_MAINTENANCE_ON_START", {
            "heartbeat": rep,
            "positions": [{"id": p.id, "coin": p.coin} for p in self.store.positions],
        })
        self._notify(msg, key="stale-maintenance", level="WARN", force=True)
        return msg

    def _report_stop_with_positions(self, reason: str) -> None:
        """进程退出时仍有持仓且未停机：显著告警/审计（幂等，避免重复）。"""
        if self._stop_position_warned or not self.store.positions or self.store.halted:
            return
        self._stop_position_warned = True
        coins = ", ".join(p.coin for p in self.store.positions)
        msg = (f"! 引擎退出时仍有 {len(self.store.positions)} 个持仓未被维护：{coins}；"
               f"5s 巡检/离场策略已停止，请常驻运行 python engine.py 或 --maintain-only 保持维护")
        self._log(msg)
        self._audit_event("ENGINE_STOP_WITH_POSITIONS", {
            "reason": str(reason or ""),
            "positions": [{"id": p.id, "coin": p.coin} for p in self.store.positions],
        })
        self._notify(msg, key="stop-with-positions", level="CRITICAL", force=True)

    # ------------------------------------------------------------------ 审计 / 状态机
    def _begin_run(self, now: float) -> str:
        self._run_seq += 1
        self._run_id = f"run-{int(now * 1000)}-{self._run_seq}-{uuid.uuid4().hex[:6]}"
        return self._run_id

    def _audit_event(self, event_type: str, data: dict, *, trade_id: str = "",
                     event_id: str = "", run_id: str | None = None) -> None:
        """审计账本事件写入；任何异常都被吞掉，绝不阻塞交易/紧急平仓。"""
        led = self.ledger
        if led is None:
            return
        try:
            rid = self._run_id if run_id is None else run_id
            led.append_event(event_type, data, trade_id=trade_id, run_id=rid,
                             event_id=event_id, ts=self._now())
        except Exception:  # noqa: BLE001
            pass

    def _audit_trade(self, trade_type: str, data: dict, *, trade_id: str = "",
                     event_id: str = "", run_id: str | None = None) -> None:
        led = self.ledger
        if led is None:
            return
        try:
            rid = self._run_id if run_id is None else run_id
            led.append_trade(trade_type, data, trade_id=trade_id, run_id=rid,
                             event_id=event_id, ts=self._now())
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------------ 基差收益模型辅助（仅分析/记录，不参与决策）
    @staticmethod
    def _basis_horizon_key(h: float) -> str:
        return f"{float(h):g}h"

    @classmethod
    def _basis_expected_horizon(cls) -> tuple[str, float]:
        try:
            want = float(getattr(settings, "BASIS_EXPECTED_HORIZON_H", 24.0))
        except Exception:  # noqa: BLE001
            want = 24.0
        for h in B.HORIZONS_H:
            if abs(float(h) - want) < 1e-9:
                return cls._basis_horizon_key(h), float(h)
        return "24h", 24.0

    def _basis_decision_horizon(self) -> tuple[str, float]:
        """策略实际持有周期对应的基差预测窗口（1/4/8/12/24h 中最接近者）。"""
        try:
            return self.policy.basis_decision_horizon()
        except Exception:  # noqa: BLE001
            h = float(getattr(self.policy, "horizon_h", 24.0) or 24.0)
            return B.decision_horizon(h) or ("24h", 24.0)

    def _basis_decision_config(self) -> dict:
        try:
            return self.policy.basis_config()
        except Exception:  # noqa: BLE001
            return {
                "min_samples": int(getattr(settings, "BASIS_DECISION_MIN_SAMPLES", 24)),
                "min_credibility": str(getattr(settings, "BASIS_DECISION_MIN_CREDIBILITY", "medium")),
                "cred_floor": float(getattr(settings, "BASIS_DECISION_CRED_FLOOR", 0.35)),
                "cred_power": float(getattr(settings, "BASIS_DECISION_CRED_POWER", 1.0)),
                "min_fav_prob": float(getattr(settings, "BASIS_DECISION_MIN_FAV_PROB", 0.55)),
                "tail_penalty_mult": float(getattr(settings, "BASIS_DECISION_TAIL_PENALTY_MULT", 0.5)),
                "vol_penalty_coef": float(getattr(settings, "BASIS_DECISION_VOL_PENALTY_COEF", 0.10)),
                "horizon_weights": B.parse_horizon_weights(
                    getattr(settings, "BASIS_DECISION_HORIZON_WEIGHTS", "")),
            }

    def _basis_validity_config(self) -> dict:
        try:
            return self.policy.basis_validity_config()
        except Exception:  # noqa: BLE001
            return {
                "min_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MIN_S", 300.0)),
                "max_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MAX_S", 7200.0)),
                "valid_bar_mult": float(getattr(settings, "BASIS_PRED_VALID_BAR_MULT", 2.0)),
                "valid_poll_cycles": float(getattr(settings, "BASIS_PRED_VALID_POLL_CYCLES", 5.0)),
                "valid_horizon_frac": float(getattr(settings, "BASIS_PRED_VALID_HORIZON_FRAC", 0.5)),
                "decay_factor_floor": float(getattr(settings, "BASIS_PRED_DECAY_FACTOR_FLOOR", 0.25)),
            }

    def _basis_bar_poll(self) -> tuple[float, float]:
        bar_s = max(60.0, float(getattr(settings, "BASIS_BAR_MIN", 60.0)) * 60.0)
        poll_s = max(1.0, float(getattr(settings, "POLL_INTERVAL", 60.0)))
        return bar_s, poll_s

    def _basis_select_prediction(self, snap: dict, target_h: float) -> tuple[dict, dict, float]:
        validation = snap.get("horizon_validation") if isinstance(snap, dict) else None
        try:
            plan = self.policy.basis_decision_plan(target_h, validation=validation)
        except Exception:  # noqa: BLE001
            plan = B.decision_horizon_plan(target_h, validation=validation)
        try:
            hw = float(self.policy.basis_horizon_weight(plan))
        except Exception:  # noqa: BLE001
            hw = 0.0
        preds = (snap.get("predictions") or {}) if isinstance(snap, dict) else {}
        pred = B.interpolated_prediction(preds, plan, horizon_weight=hw if plan.get("available") else None)
        return pred, plan, hw

    @staticmethod
    def _basis_plan_fields(plan: dict, target_h: float) -> dict:
        return {
            "target_horizon_h": float(target_h),
            "horizon_h": float(target_h),
            "horizon_key": plan.get("horizon_key"),
            "prediction_horizon_key": plan.get("horizon_key"),
            "prediction_horizon_h": plan.get("adopted_horizon_h"),
            "prediction_horizons_used": list(plan.get("horizons_used") or []),
            "prediction_weights": dict(plan.get("weights") or {}),
            "interpolation": plan.get("interpolation") or plan.get("method") or "",
            "prediction_plan": {k: plan.get(k) for k in (
                "method", "interpolation", "horizon_key", "adopted_horizon_h",
                "horizons_used", "weights", "positive_allowed", "reason")},
        }

    def _basis_decision_unavailable(self, reason: str, horizon_key: str | None = None) -> dict:
        hk = horizon_key or self._basis_decision_horizon()[0]
        return {"available": False, "applied": False, "reason": str(reason or "unavailable"),
                "fallback": True, "horizon_key": hk, "adjusted_expected_pnl_usd": None,
                "raw_expected_pnl_usd": None}

    def _basis_leg_mult(self, ex: str, leg) -> tuple[float, float]:
        """返回 (价格乘数, 张→币数量乘数)，口径与开仓预检/分批执行器一致。"""
        pm = float(getattr(leg, "mult", 1.0) or 1.0)
        if pm <= 0:
            pm = 1.0
        qm = pm
        client = self.clients.get(str(ex).lower())
        if client is not None and getattr(client, "live", False):
            try:
                client.instrument(leg.symbol)
                qm = float(client.contract_mult(leg.symbol) or 1.0)
            except Exception:  # noqa: BLE001
                qm = 1.0
        return pm, (qm if qm > 0 else 1.0)

    @staticmethod
    def _basis_compact_pred(p: dict | None) -> dict:
        if not isinstance(p, dict):
            return {}
        keep = (
            "available", "status", "reason", "horizon_h", "horizon_key",
            "expected_change_pct", "expected_spread_change", "expected_pnl_usd",
            "median_change_pct", "median_spread_change", "median_pnl_usd",
            "favorable_probability", "adverse_probability", "neutral_probability",
            "interval_low_change_pct", "interval_high_change_pct", "interval_level",
            "adverse_scenario_loss_usd", "sample_count", "historical_samples",
            "conditional_sample_count", "similar_state_used", "similar_state_insufficient",
            "model_credibility", "model_credibility_score", "model_credibility_note",
            "current_basis_pct", "current_spread", "reference_price_long", "qty_base",
            "entry_spread", "expected_exit_spread", "expected_pnl_vs_entry_usd",
            "median_pnl_vs_entry_usd", "adverse_scenario_loss_vs_entry_usd",
            "scenarios",
        )
        out = {k: p.get(k) for k in keep if k in p}
        model = p.get("model") or {}
        out["lookahead_free"] = model.get("lookahead_free")
        out["last_outcome_ts"] = model.get("last_outcome_ts")
        out["method"] = model.get("method")
        return out

    @classmethod
    def _basis_compact_snapshot(cls, snap: dict | None) -> dict:
        if not isinstance(snap, dict):
            return {}
        preds = snap.get("predictions") or {}
        return {
            "as_of": snap.get("as_of"),
            "status": snap.get("status"),
            "identity": snap.get("identity") or {},
            "history_key": snap.get("history_key") or "",
            "history": snap.get("history") or {},
            "current": snap.get("current") or {},
            "stats": snap.get("stats") or {},
            "state": snap.get("state") or {},
            "basis_state": snap.get("basis_state") or "",
            "insufficient": bool(snap.get("insufficient")),
            "horizon_validation": snap.get("horizon_validation") or {},
            "signal_decay_half_life_h": snap.get("signal_decay_half_life_h"),
            "predictions": {k: cls._basis_compact_pred(v) for k, v in preds.items()},
            "note": snap.get("note") or "",
        }

    def _basis_expected_payload(self, snapshot: dict | None, funding_forecast: dict | None, *,
                                notional: float, long_exchange: str, short_exchange: str,
                                selected_raw_basis_usd: Any = None,
                                selected_adjusted_basis_usd: Any = None) -> dict:
        """预期收益审计口径：原始预测与保守调整预测严格分开，决策只使用调整后值。

        - raw_expected_basis_pnl_usd / expected_basis_pnl_usd（兼容旧字段）= 原始预测
        - adjusted_expected_basis_pnl_usd / decision_basis_pnl_usd = 保守调整（进入决策）
        - expected_trading_cost_usd = expected_fees_usd + expected_slippage_usd
        - expected_net_pnl_usd（兼容旧字段）= 资金费 + 原始基差 − 费用 − 滑点（仅供审计对照）
        - decision_expected_net_pnl_usd = 资金费 + 保守基差 − 费用 − 滑点（决策口径）
        预测不可用（样本不足）时基差与净值均为 None，不伪造 0。
        """
        sel_key, sel_h = self._basis_expected_horizon()
        try:
            preds = (snapshot or {}).get("predictions") or {}
            stats = (snapshot or {}).get("stats") or {}
            fh = (funding_forecast or {}).get("horizons") or {}
            n = float(notional or 0.0)
            oneway = float(oneway_fee_pct(long_exchange, short_exchange, self.fee_bps))
            fee_usd = n * oneway / 100.0 * 2.0
            slip_bps = float(self.policy.slippage_bps)
            slippage_usd = 4.0 * n * slip_bps / 1e4
            trading_cost = fee_usd + slippage_usd
            cfg = self._basis_decision_config()
            by: dict[str, dict] = {}
            for hval in B.HORIZONS_H:
                hk = self._basis_horizon_key(hval)
                p = preds.get(hk) if isinstance(preds.get(hk), dict) else {}
                fund = (fh.get(hk) or {}).get("net_usd") if isinstance(fh.get(hk), dict) else None
                raw_usd = None
                if p.get("available"):
                    raw_usd = p.get("expected_pnl_vs_entry_usd")
                    if raw_usd is None:
                        raw_usd = p.get("expected_pnl_usd")
                adj_usd = None
                if p.get("available") and raw_usd is not None:
                    dec_h = B.conservative_basis_expected_pnl(
                        p, raw_pnl_usd=raw_usd,
                        qty_base=p.get("qty_base"), reference_price_long=p.get("reference_price_long"),
                        std_pct=stats.get("std_pct"), horizon_h=float(hval), config=cfg,
                    )
                    if dec_h.get("applied"):
                        adj_usd = dec_h.get("adjusted_expected_pnl_usd")
                if hk == sel_key:
                    if selected_raw_basis_usd is not None or selected_adjusted_basis_usd is not None:
                        raw_usd = selected_raw_basis_usd
                        adj_usd = selected_adjusted_basis_usd
                raw_net = None
                if raw_usd is not None and fund is not None:
                    raw_net = float(fund) + float(raw_usd) - fee_usd - slippage_usd
                dec_net = None
                if adj_usd is not None and fund is not None:
                    dec_net = float(fund) + float(adj_usd) - fee_usd - slippage_usd
                extra = {
                    "horizon_key": hk,
                    "raw_expected_basis_pnl_usd": B._round(raw_usd, 6) if raw_usd is not None else None,
                    "adjusted_expected_basis_pnl_usd": B._round(adj_usd, 6) if adj_usd is not None else None,
                    "decision_basis_pnl_usd": B._round(adj_usd, 6) if adj_usd is not None else None,
                    "expected_trading_cost_usd": B._round(trading_cost, 6),
                    "raw_expected_net_pnl_usd": B._round(raw_net, 6) if raw_net is not None else None,
                    "decision_expected_net_pnl_usd": B._round(dec_net, 6) if dec_net is not None else None,
                    "basis_prediction_status": p.get("status") or ("ok" if p.get("available") else "unavailable"),
                    "basis_model_credibility": p.get("model_credibility"),
                    "basis_sample_count": p.get("sample_count"),
                    "basis_conditional_sample_count": p.get("conditional_sample_count"),
                    "basis_expected_pnl_vs_entry_usd": p.get("expected_pnl_vs_entry_usd"),
                    "basis_median_pnl_usd": p.get("median_pnl_usd"),
                    "basis_adverse_scenario_loss_usd": p.get("adverse_scenario_loss_usd"),
                    "fee_bps_used": round(oneway, 6),
                    "slippage_bps_used": slip_bps,
                    "funding_source": "cashflow_simulation_same_formula",
                    "basis_affects_trading_decision": True,
                    "basis_decision_model": "conservative_credibility_discounted",
                    "basis_field_semantics": ("expected_basis_pnl_usd/expected_net_pnl_usd are legacy raw "
                                              "prediction audit fields; trading decisions use "
                                              "adjusted_expected_basis_pnl_usd/decision_expected_net_pnl_usd"),
                }
                # 兼容旧字段：expected_basis_pnl_usd/expected_net_pnl_usd 保留原始预测语义，
                # 新增 adjusted/decision 字段用于统一决策口径；原始值不参与交易决策。
                by[hk] = B.expected_net_pnl(
                    expected_funding_pnl_usd=fund, expected_basis_pnl_usd=raw_usd,
                    expected_fees_usd=fee_usd, expected_slippage_usd=slippage_usd,
                    horizon_h=float(hval), extra=extra,
                )
                by[hk]["raw_expected_basis_pnl_usd"] = extra["raw_expected_basis_pnl_usd"]
                by[hk]["adjusted_expected_basis_pnl_usd"] = extra["adjusted_expected_basis_pnl_usd"]
                by[hk]["expected_trading_cost_usd"] = extra["expected_trading_cost_usd"]
                by[hk]["raw_expected_net_pnl_usd"] = extra["raw_expected_net_pnl_usd"]
                by[hk]["decision_expected_net_pnl_usd"] = extra["decision_expected_net_pnl_usd"]
            sel = dict(by.get(sel_key) or by.get("24h") or {})
            sel["horizon_key"] = sel_key
            sel["horizon_h"] = sel_h
            sel["by_horizon"] = by
            sel["basis_affects_trading_decision"] = True
            sel["note"] = ("原始预测(raw_expected_basis_pnl_usd/expected_basis_pnl_usd)仅审计；"
                           "决策仅使用保守调整后的 adjusted_expected_basis_pnl_usd/decision_expected_net_pnl_usd"
                           "（可信度折扣/有利概率门槛/尾部与波动惩罚），预测不可用时退化为原资金费模型")
            return sel
        except Exception as exc:  # noqa: BLE001
            return {
                "expected_net_pnl_usd": None, "expected_funding_pnl_usd": None,
                "expected_basis_pnl_usd": None, "raw_expected_basis_pnl_usd": None,
                "adjusted_expected_basis_pnl_usd": None, "expected_trading_cost_usd": None,
                "expected_fees_usd": None, "expected_slippage_usd": None,
                "horizon_key": sel_key, "horizon_h": sel_h,
                "status": "error", "error": str(exc)[:200],
                "basis_affects_trading_decision": True,
                "formula": "ExpectedNetPnL = ExpectedFundingPnL + ExpectedBasisPnL - ExpectedFees - ExpectedSlippage",
            }

    @staticmethod
    def _basis_arrival_refs_from_books(*, lx: str, sx: str, long_symbol: str, short_symbol: str,
                                       books: dict, pm_l: float, pm_s: float,
                                       now: float, source: str = "preflight_bbo") -> dict:
        out = {
            "ts": round(float(now), 3), "source": source, "valid": False,
            "long": {"exchange": lx, "symbol": long_symbol, "price_mult": pm_l, "bid": None, "ask": None},
            "short": {"exchange": sx, "symbol": short_symbol, "price_mult": pm_s, "bid": None, "ask": None},
        }
        try:
            if lx in books:
                bid, ask = books[lx]
                out["long"]["bid"], out["long"]["ask"] = float(bid), float(ask)
            if sx in books:
                bid, ask = books[sx]
                out["short"]["bid"], out["short"]["ask"] = float(bid), float(ask)
        except Exception:  # noqa: BLE001
            pass
        try:
            out["valid"] = bool(
                out["long"]["bid"] > 0 and out["long"]["ask"] > 0
                and out["short"]["bid"] > 0 and out["short"]["ask"] > 0
            )
        except Exception:  # noqa: BLE001
            out["valid"] = False
        return out

    @staticmethod
    def _basis_ref_prices(refs: dict | None) -> tuple[float, float, float, float] | None:
        if not isinstance(refs, dict) or not refs.get("valid"):
            return None
        try:
            lb = float(refs["long"]["bid"])
            la = float(refs["long"]["ask"])
            sb = float(refs["short"]["bid"])
            sa = float(refs["short"]["ask"])
        except Exception:  # noqa: BLE001
            return None
        if lb <= 0 or la <= 0 or sb <= 0 or sa <= 0:
            return None
        return lb, la, sb, sa

    @classmethod
    def _basis_slippage_attribution(
        cls, pos: Position, *,
        entry_price_long: float, entry_price_short: float,
        qty_long_base: float, qty_short_base: float,
        exit_price_long: float | None = None, exit_price_short: float | None = None,
        exit_arrival_refs: dict | None = None,
        notional_usd: float | None = None,
    ) -> dict:
        """实际滑点：只有存在可靠开/平仓前盘口基准时才计算；缺失返回 None，不伪造。"""
        pm_l = float(pos.price_mult_long or 1.0) or 1.0
        pm_s = float(pos.price_mult_short or 1.0) or 1.0
        ql = float(qty_long_base or 0.0)
        qs = float(qty_short_base or 0.0)
        entry_refs = getattr(pos, "basis_arrival_refs", None)
        entry_ref = cls._basis_ref_prices(entry_refs)
        exit_ref = cls._basis_ref_prices(exit_arrival_refs)
        entry_usd = None
        exit_usd = None
        entry_detail: dict = {"available": False, "usd": None, "long_bps": None, "short_bps": None,
                              "source": (entry_refs or {}).get("source") if isinstance(entry_refs, dict) else None,
                              "benchmark_ts": (entry_refs or {}).get("ts") if isinstance(entry_refs, dict) else None}
        exit_detail: dict = {"available": False, "usd": None, "long_bps": None, "short_bps": None,
                             "source": (exit_arrival_refs or {}).get("source") if isinstance(exit_arrival_refs, dict) else None,
                             "benchmark_ts": (exit_arrival_refs or {}).get("ts") if isinstance(exit_arrival_refs, dict) else None}
        if entry_ref is not None and ql >= 0 and qs >= 0:
            lb, la, sb, sa = entry_ref
            ask_l = la / pm_l
            bid_s = sb / pm_s
            long_usd = (float(entry_price_long) - ask_l) * ql
            short_usd = (bid_s - float(entry_price_short)) * qs
            entry_usd = long_usd + short_usd
            entry_detail.update({
                "available": True, "usd": round(entry_usd, 6),
                "long_bps": (round((float(entry_price_long) - ask_l) / ask_l * 1e4, 4) if ask_l > 0 else None),
                "short_bps": (round((bid_s - float(entry_price_short)) / bid_s * 1e4, 4) if bid_s > 0 else None),
                "long_usd": round(long_usd, 6), "short_usd": round(short_usd, 6),
                "long_benchmark": "arrival_ask", "short_benchmark": "arrival_bid",
                "long_arrival_coin": round(ask_l, 10), "short_arrival_coin": round(bid_s, 10),
            })
        if exit_ref is not None and exit_price_long is not None and exit_price_short is not None and ql >= 0 and qs >= 0:
            lb, la, sb, sa = exit_ref
            bid_l = lb / pm_l
            ask_s = sa / pm_s
            long_usd = (bid_l - float(exit_price_long)) * ql
            short_usd = (float(exit_price_short) - ask_s) * qs
            exit_usd = long_usd + short_usd
            exit_detail.update({
                "available": True, "usd": round(exit_usd, 6),
                "long_bps": (round((bid_l - float(exit_price_long)) / bid_l * 1e4, 4) if bid_l > 0 else None),
                "short_bps": (round((float(exit_price_short) - ask_s) / ask_s * 1e4, 4) if ask_s > 0 else None),
                "long_usd": round(long_usd, 6), "short_usd": round(short_usd, 6),
                "long_benchmark": "arrival_bid", "short_benchmark": "arrival_ask",
                "long_arrival_coin": round(bid_l, 10), "short_arrival_coin": round(ask_s, 10),
            })
        if entry_usd is not None and exit_usd is not None:
            total = entry_usd + exit_usd
            status = "ok"
        else:
            total = None
            if entry_usd is None and exit_usd is None:
                status = "benchmark_unavailable"
            elif entry_usd is None:
                status = "entry_benchmark_unavailable"
            else:
                status = "exit_benchmark_unavailable"
        pct = None
        if total is not None and notional_usd is not None and float(notional_usd) > 0:
            pct = round(total / float(notional_usd) * 100.0, 6)
        return {
            "actual_slippage_usd": (round(total, 6) if total is not None else None),
            "actual_slippage_status": status,
            "actual_slippage_entry_usd": (round(entry_usd, 6) if entry_usd is not None else None),
            "actual_slippage_exit_usd": (round(exit_usd, 6) if exit_usd is not None else None),
            "actual_slippage_pct_of_notional": pct,
            "actual_slippage_attribution_only": True,
            "actual_slippage_included_in_price_pnl": True,
            "actual_slippage_detail": {
                "sign_convention": "positive=滑点成本（相对到达盘口更差），negative=价格改善",
                "entry": entry_detail, "exit": exit_detail,
            },
            "actual_slippage_note": "仅使用可靠的执行前盘口基准计算；基准缺失返回 None，不伪造；仅归因，已包含在两腿成交价中",
        }

    def _basis_attach_candidate_decision(
        self, cand: Opportunity, notional: float, now: float, *,
        books: dict | None = None, order_books: dict | None = None,
        leg_params: dict | None = None, fetch_books: bool = True, log: bool = False,
        skip_without_history: bool = False, deadline: float | None = None,
    ) -> dict:
        """为资费候选按需计算保守基差预测收益并挂载到 cand._basis_decision（决策前调用）。

        - 观察基差用实时 BBO 中间价（缺失回退信号价）；可执行基差用盘口深度 VWAP（BUY/SELL）。
        - 候选预期基差收益以「可执行入场基差」为起点：raw = expected_pnl_vs_entry_usd
          （entry_spread=可执行基差价差，current_spread=观察价差）；可执行基差不可得 → 不给正向加成。
        - 预测不可用/无历史且无法回填 → 返回 fallback 决策，策略按 0 退化原资金费模型。
        """
        target_h = float(getattr(self.policy, "horizon_h", 24.0) or 24.0)
        h = target_h
        hk = f"{target_h:g}h"
        if not bool(getattr(settings, "BASIS_DECISION_ENABLED", True)) or not getattr(self.basis, "enabled", False):
            dec = self._basis_decision_unavailable("disabled", hk)
            cand._basis_decision = dec
            return dec
        if (cand.mode or "funding") == "price" and not bool(getattr(settings, "BASIS_DECISION_PRICE_MODE", False)):
            dec = self._basis_decision_unavailable("price_mode_not_applied", hk)
            cand._basis_decision = dec
            return dec
        lx, sx = cand.long.exchange.lower(), cand.short.exchange.lower()
        lp = leg_params or {}
        if lx in lp:
            pm_l, qm_l, top_l = lp[lx]
        else:
            pm_l, qm_l = self._basis_leg_mult(lx, cand.long)
            top_l = 0.0
        if sx in lp:
            pm_s, qm_s, top_s = lp[sx]
        else:
            pm_s, qm_s = self._basis_leg_mult(sx, cand.short)
            top_s = 0.0
        ident = B.basis_identity(cand.coin.upper(), lx, cand.long.symbol, sx, cand.short.symbol,
                                 pm_l, pm_s, qm_l, qm_s)
        # 无历史且无法回填：不发起任何额外行情请求，安全退化
        has_hist = False
        try:
            has_hist = self.basis.store.count(ident) > 0
        except Exception:  # noqa: BLE001
            has_hist = False
        can_backfill = bool(getattr(self.basis, "backfill_enabled", False)
                            and getattr(self.basis, "provider", None) is not None)
        if not has_hist and not can_backfill and skip_without_history:
            dec = self._basis_decision_unavailable("no_history", hk)
            cand._basis_decision = dec
            return dec

        bks = dict(books or {})
        if fetch_books:
            for ex, leg in ((lx, cand.long), (sx, cand.short)):
                if ex in bks and bks[ex][0] > 0 and bks[ex][1] > 0:
                    continue
                try:
                    ba = self.clients[ex].best_bid_ask(leg.symbol)
                except Exception:  # noqa: BLE001
                    ba = None
                if ba and ba[0] and ba[1] and float(ba[0]) > 0 and float(ba[1]) > 0:
                    bks[ex] = (float(ba[0]), float(ba[1]))
        bid_l, ask_l = bks.get(lx, (0.0, 0.0))
        bid_s, ask_s = bks.get(sx, (0.0, 0.0))
        mid_l_raw = ((bid_l + ask_l) / 2.0) if (bid_l > 0 and ask_l > 0) else float(cand.long.price or 0.0)
        mid_s_raw = ((bid_s + ask_s) / 2.0) if (bid_s > 0 and ask_s > 0) else float(cand.short.price or 0.0)
        mid_l_coin = (mid_l_raw / pm_l) if mid_l_raw > 0 else None
        mid_s_coin = (mid_s_raw / pm_s) if mid_s_raw > 0 else None
        obs_source = "preflight_bbo_mid" if (lx in bks and sx in bks) else "signal_mark"
        obs = self.basis.observe(ident, price_long=mid_l_coin, price_short=mid_s_coin, now=now,
                                 source=obs_source, persist=False)
        obs_pct = B._finite(obs.get("basis_pct")) if obs.get("available") else None
        if obs_pct is None:
            dec = self._basis_decision_unavailable("observation_basis_unavailable", hk)
            dec.update({"notional_usd": round(float(notional), 6)})
            cand._basis_decision = dec
            return dec

        obs_books = dict(order_books or {})
        if fetch_books and (lx not in obs_books or sx not in obs_books):
            limit = max(1, int(getattr(settings, "BASIS_DECISION_BOOK_LIMIT", 20)))
            for ex, leg in ((lx, cand.long), (sx, cand.short)):
                if ex in obs_books and obs_books[ex] and obs_books[ex][0] and obs_books[ex][1]:
                    continue
                client = self.clients.get(ex)
                fn = getattr(client, "order_book", None)
                if fn is None:
                    continue
                try:
                    ob = fn(leg.symbol, limit=limit)
                except Exception:  # noqa: BLE001
                    ob = None
                if ob and ob[0] and ob[1]:
                    obs_books[ex] = ob
        if lx in obs_books and sx in obs_books:
            try:
                top_l_px = top_l if top_l > 0 else float(obs_books[lx][1][0][0])
                top_s_px = top_s if top_s > 0 else float(obs_books[sx][0][0][0])
                ql_exec = notional / (top_l_px / pm_l) if top_l_px > 0 else 0.0
                qs_exec = notional / (top_s_px / pm_s) if top_s_px > 0 else 0.0
                exec_basis = B.executable_basis(
                    long_book=obs_books[lx], short_book=obs_books[sx],
                    long_side=BUY, short_side=SELL,
                    qty_long_base=ql_exec, qty_short_base=qs_exec,
                    long_price_mult=pm_l, short_price_mult=pm_s,
                    long_qty_mult=qm_l, short_qty_mult=qm_s,
                    phase="open", ts=now,
                )
            except Exception as exc:  # noqa: BLE001
                exec_basis = {"available": False, "reason": f"exec_error:{str(exc)[:80]}", "phase": "open",
                              "price_basis": "order_book_vwap_per_coin", "spread": None, "basis_pct": None}
        else:
            exec_basis = {"available": False, "reason": "order_book_unavailable", "phase": "open",
                          "price_basis": "order_book_vwap_per_coin", "spread": None, "basis_pct": None}
        q_l_ref = (notional / mid_l_coin) if (mid_l_coin and mid_l_coin > 0) else None
        q_s_ref = (notional / mid_s_coin) if (mid_s_coin and mid_s_coin > 0) else None
        qty_ref = min(q_l_ref, q_s_ref) if (q_l_ref and q_s_ref) else (q_l_ref or q_s_ref)
        exec_ok = bool(exec_basis.get("available"))
        entry_spread = exec_basis.get("spread") if exec_ok else obs.get("spread")
        entry_pct = exec_basis.get("basis_pct") if exec_ok else obs.get("basis_pct")
        snap = self.basis.analyze(
            ident, now=now, current=obs, qty_base=qty_ref,
            entry_spread=entry_spread, entry_basis_pct=entry_pct,
            backfill=True, persist_current=False, source=obs_source, deadline=deadline,
        )
        pred, plan, hw = self._basis_select_prediction(snap, target_h)
        stats = snap.get("stats") or {}
        ref_price = B._finite((snap.get("current") or {}).get("price_long")) or mid_l_coin
        raw_forward = pred.get("expected_pnl_usd") if pred.get("available") else None
        if exec_ok and pred.get("available"):
            raw = pred.get("expected_pnl_vs_entry_usd")
            raw_source = "expected_pnl_vs_entry_usd(executable_entry)"
        else:
            raw = None
            raw_source = ("executable_basis_unavailable" if not exec_ok else "prediction_unavailable")
        cfg = self._basis_decision_config()
        if plan.get("available"):
            cfg["horizon_weight"] = hw
        dec = B.conservative_basis_expected_pnl(
            pred, raw_pnl_usd=raw, qty_base=qty_ref, reference_price_long=ref_price,
            std_pct=stats.get("std_pct"), horizon_h=target_h, horizon_weight=hw, config=cfg,
        )
        plan_fields = self._basis_plan_fields(plan, target_h)
        dec.update({
            "notional_usd": round(float(notional), 6), "qty_base": qty_ref,
            "reference_price_long": ref_price,
            "entry_source": ("executable_basis" if exec_ok else "observation_basis"),
            "executable_available": exec_ok,
            "entry_spread": B._round(entry_spread), "current_spread": B._round(obs.get("spread")),
            "current_basis_pct": B._round(obs_pct), "raw_source": raw_source,
            "raw_forward_pnl_usd": B._round(raw_forward),
            **plan_fields,
        })
        dec["raw_expected_basis_pnl_usd"] = B._round(raw, 6) if raw is not None else None
        dec["adjusted_expected_basis_pnl_usd"] = dec.get("adjusted_expected_pnl_usd")
        if raw is None:
            dec.update({"available": False, "applied": False, "adjusted_expected_pnl_usd": None,
                        "adjusted_expected_basis_pnl_usd": None,
                        "fallback": True,
                        "reason": dec.get("reason") or raw_source})
        bar_s, poll_s = self._basis_bar_poll()
        stale = "" if raw is not None else str(dec.get("reason") or raw_source)
        dec = B.apply_prediction_validity(
            dec, as_of=float(obs.get("ts") or now),
            source_quote_ts=float(obs.get("ts") or now), horizon_h=target_h, now=now,
            decay_half_life_h=snap.get("signal_decay_half_life_h"),
            bar_s=bar_s, poll_interval_s=poll_s, config=self._basis_validity_config(),
            stale_reason=stale,
        )
        dec["adjusted_expected_basis_pnl_usd"] = dec.get("adjusted_expected_pnl_usd")
        hk = str(dec.get("horizon_key") or hk)
        try:
            fc = simulate_candidate_cashflow(cand, notional, now, (h,))
            funding_usd = ((fc.get("horizons") or {}).get(hk) or {}).get("net_usd")
        except Exception:  # noqa: BLE001
            fc, funding_usd = {}, None
        dec["funding_net_usd"] = funding_usd
        adj = dec.get("adjusted_expected_pnl_usd")
        dec["expected_net_decision_usd"] = (round(float(funding_usd) + float(adj), 6)
                                            if (funding_usd is not None and adj is not None) else None)
        cand._basis_identity = ident
        cand._basis_observation = obs
        cand._basis_executable = exec_basis
        cand._basis_snapshot = snap
        cand._basis_decision = dec
        cand._basis_arrival_refs = self._basis_arrival_refs_from_books(
            lx=lx, sx=sx, long_symbol=cand.long.symbol, short_symbol=cand.short.symbol,
            books=bks, pm_l=pm_l, pm_s=pm_s, now=now, source="preflight_bbo",
        )
        try:
            cand._basis_expected = self._basis_expected_payload(
                snap, fc, notional=notional, long_exchange=lx, short_exchange=sx)
        except Exception:  # noqa: BLE001
            pass
        if log:
            self._log(self._basis_decision_line(cand.coin, dec, hk))
        return dec

    @staticmethod
    def _basis_decision_line(coin: str, dec: dict, hk: str) -> str:
        def _u(v) -> str:
            return "—" if v is None else f"${float(v):+.4f}"
        def _plan_txt() -> str:
            if not isinstance(dec, dict):
                return ""
            tgt = dec.get("target_horizon_h")
            pk = dec.get("prediction_horizon_key") or dec.get("horizon_key")
            interp = dec.get("interpolation") or ""
            stale = dec.get("prediction_stale_reason") or ""
            exp = dec.get("prediction_expires_at")
            parts = []
            if tgt is not None:
                parts.append(f"目标{tgt:g}h")
            if pk:
                parts.append(f"采用{pk}")
            if interp:
                parts.append(f"方式{interp}")
            if exp:
                parts.append(f"有效期至{exp}")
            if stale:
                parts.append(f"失效:{stale}")
            return (" | " + " ".join(parts)) if parts else ""
        if not isinstance(dec, dict) or not dec.get("available"):
            return (f"  基差决策 {coin}[{hk}]：不可用（{dec.get('reason') if isinstance(dec, dict) else 'n/a'}）"
                    f" → 退化为原资金费收益模型（基差记 0）" + _plan_txt())
        return (f"  基差决策 {coin}[{hk}]：原始预期基差 {_u(dec.get('raw_expected_pnl_usd'))}"
                f"（{dec.get('raw_source')}，可执行基差{'可用' if dec.get('executable_available') else '不可用'}）"
                f" → 可信度 {dec.get('credibility')}({dec.get('credibility_score')})"
                f" 权重 {dec.get('credibility_weight')} 有利概率 {dec.get('favorable_probability')}"
                f" 尾部惩罚 {_u(-(dec.get('tail_penalty_usd') or 0.0))}"
                f" 波动惩罚 {_u(-(dec.get('vol_penalty_usd') or 0.0))}"
                f" = 保守调整 {_u(dec.get('adjusted_expected_pnl_usd'))}"
                f" | 资金费 {_u(dec.get('funding_net_usd'))} → 决策净额 {_u(dec.get('expected_net_decision_usd'))}"
                + _plan_txt())

    def _basis_preflight_attach(self, cand: Opportunity, notional: float, now: float,
                                books: dict, order_books: dict, leg_params: dict) -> None:
        """开仓预检时用实时盘口刷新观察/可执行基差与保守决策（并写入候选，参与实时净期望复验）。"""
        try:
            dec = self._basis_attach_candidate_decision(
                cand, notional, now, books=books, order_books=order_books,
                leg_params=leg_params, fetch_books=not order_books, log=False,
            )
        except Exception as exc:  # noqa: BLE001
            cand._basis_decision = self._basis_decision_unavailable(f"error:{str(exc)[:80]}")
            dec = cand._basis_decision
        snap = getattr(cand, "_basis_snapshot", None) or {}
        exec_basis = getattr(cand, "_basis_executable", None) or {}
        expected = getattr(cand, "_basis_expected", None) or {}
        key = expected.get("horizon_key") or self._basis_decision_horizon()[0]
        if exec_basis.get("available"):
            exec_txt = (f"可执行基差 {exec_basis['basis_pct']:+.4f}%"
                        f"(spread {exec_basis['spread']:+.6g}, "
                        f"多VWAP {exec_basis['long'].get('vwap_coin'):.6g}/"
                        f"空VWAP {exec_basis['short'].get('vwap_coin'):.6g})")
        else:
            exec_txt = f"可执行基差不可用（{exec_basis.get('reason') or 'no_book'}）"

        def _usd(v) -> str:
            return "—" if v is None else f"${float(v):+.4f}"

        self._log(
            f"  基差模型 {cand.coin}：{exec_txt} | {format_basis_line(snap, key)} | "
            f"综合预期[{key}] 资金费 {_usd(expected.get('expected_funding_pnl_usd'))} + "
            f"基差 {_usd(expected.get('expected_basis_pnl_usd'))} − "
            f"手续费 {_usd(expected.get('expected_fees_usd'))} − "
            f"滑点 {_usd(expected.get('expected_slippage_usd'))} = "
            f"{_usd(expected.get('expected_net_pnl_usd'))}"
        )
        self._log(self._basis_decision_line(cand.coin, dec, self._basis_decision_horizon()[0]))

    def _basis_candidate_quality(self, o: Opportunity, now: float) -> dict:
        try:
            lx, sx = o.long.exchange.lower(), o.short.exchange.lower()
            pm_l = float(getattr(o.long, "mult", 1.0) or 1.0) or 1.0
            pm_s = float(getattr(o.short, "mult", 1.0) or 1.0) or 1.0
            ident = B.basis_identity(o.coin.upper(), lx, o.long.symbol, sx, o.short.symbol,
                                     pm_l, pm_s, pm_l, pm_s)
            bar_s = max(60.0, float(getattr(settings, "BASIS_BAR_MIN", 60.0)) * 60.0)
            lookback = float(getattr(settings, "BASIS_HISTORY_DAYS", 30.0))
            min_samples = int(getattr(settings, "BASIS_DECISION_HISTORY_MIN_SAMPLES", 24))
            store = getattr(self.basis, "store", None)
            if store is not None and hasattr(store, "quality"):
                return store.quality(ident, now=now, lookback_days=lookback,
                                     bar_s=bar_s, min_samples=min_samples)
            n = store.count(ident) if store is not None else 0
            return {"sample_count": n, "has_history": n > 0,
                    "quality_score": min(1.0, n / max(1.0, 2.0 * min_samples)) * 0.5}
        except Exception:  # noqa: BLE001
            return {"sample_count": 0, "has_history": False, "quality_score": 0.0}

    def _select_basis_candidates_for_decision(
        self, pool: list[Opportunity], now: float, top_n: int, price_mode: bool,
    ) -> tuple[list[Opportunity], dict]:
        """有限预算候选选择：完整保留资金费 Top N + 有限的 Top N 外分层探索名额。

        - Top N 全部保留（原资金费最高候选优先）；
        - 额外探索预算 BASIS_DECISION_EXPLORE_N（默认 2，总数受 Top N+探索上限约束）；
        - 探索候选只从 Top N 之外选，按资金费收益分层（BASIS_DECISION_STRATA_N）轮转，
          结合饱和历史质量（覆盖+近因，不按样本量线性加权）与周期轮换，避免高样本组合无条件优先；
        - 去重始终使用完整组合身份。
        """
        def _pre_key(o: Opportunity) -> float:
            try:
                if (o.mode or "funding") == "price":
                    return float(o.price_gap_pct or 0.0)
                return float(self.policy.annualized_net_pct(o))
            except Exception:  # noqa: BLE001
                return -1e18

        def _key(o: Opportunity) -> tuple:
            return opportunity_identity(o)

        uniq: list[Opportunity] = []
        seen_keys: set[tuple] = set()
        for o in pool:
            k = _key(o)
            if k in seen_keys:
                continue
            seen_keys.add(k)
            uniq.append(o)
        uniq.sort(key=lambda o: (-_pre_key(o), str(_key(o))))
        top_n = max(1, int(top_n))
        n = len(uniq)
        if n == 0:
            return [], {"pool_unique": 0, "top_n": top_n, "top_quota": 0,
                        "strata_n": 0, "explore_n": 0, "picked": 0,
                        "top_funding_coverage": 0.0, "top_funding_selected": 0,
                        "top_funding_target": 0, "explore_selected": 0,
                        "strata_bands_covered": 0, "strata_bands_target": 0,
                        "budget_exceeded": 0}
        core_n = min(top_n, n)
        top_n_keys = [_key(o) for o in uniq[:core_n]]
        top_n_set = set(top_n_keys)
        try:
            strata_n = max(0, int(getattr(settings, "BASIS_DECISION_STRATA_N", 2)))
            explore_n = max(0, int(getattr(settings, "BASIS_DECISION_EXPLORE_N", 2)))
            rotate_s = max(1.0, float(getattr(settings, "BASIS_DECISION_EXPLORE_ROTATE_S", 3600.0)))
        except Exception:  # noqa: BLE001
            strata_n, explore_n, rotate_s = 2, 2, 3600.0
        # 额外请求上限：默认最多 2 个（可配置；不超过 Top N，避免请求失控）
        extra_budget = min(max(0, explore_n), max(1, top_n)) if n > core_n else 0
        if extra_budget > 0:
            strata_n = max(1, min(strata_n or 1, extra_budget))
        else:
            strata_n = 0
        picked: list[Opportunity] = []
        picked_keys: set[tuple] = set()

        def _add(o: Opportunity | None) -> bool:
            if o is None:
                return False
            k = _key(o)
            if k in picked_keys:
                return False
            picked_keys.add(k)
            picked.append(o)
            return True

        # 1) 保留原 Top N 机制：资金费收益最高的候选全部进入
        for o in uniq[:core_n]:
            _add(o)

        bucket = int(float(now) // rotate_s)
        qcache: dict[tuple, float] = {}
        pre_rank = {_key(o): i for i, o in enumerate(uniq)}

        def _quality(o: Opportunity) -> float:
            k = _key(o)
            if k not in qcache:
                qcache[k] = float(self._basis_candidate_quality(o, now).get("quality_score") or 0.0)
            return qcache[k]

        def _rot(o: Opportunity) -> float:
            raw = hashlib.sha1(f"{_key(o)}|{bucket}".encode("utf-8")).hexdigest()[:12]
            return int(raw, 16) / float(0xFFFFFFFFFFFF)

        def _pre_norm(o: Opportunity) -> float:
            if n <= 1:
                return 1.0
            return max(0.0, 1.0 - pre_rank.get(_key(o), n - 1) / float(n - 1))

        def _score(o: Opportunity) -> float:
            # 历史质量仅占一部分且已饱和；轮换与收益排名保证不是"样本多就无条件优先"
            return 0.50 * _quality(o) + 0.30 * _rot(o) + 0.20 * _pre_norm(o)

        # 2) Top N 之外探索名额：按收益排名分层，优先覆盖不同资金费区间
        outside = [o for o in uniq if _key(o) not in top_n_set]
        explore_selected = 0
        strata_bands_covered = 0
        if extra_budget > 0 and outside:
            ordered = sorted(outside, key=_pre_key, reverse=True)
            m = len(ordered)
            bands: list[list[Opportunity]] = []
            bands_used = min(strata_n, m, extra_budget)
            for i in range(max(1, bands_used)):
                lo = int(i * m / max(1, bands_used))
                hi = int((i + 1) * m / max(1, bands_used))
                if hi > lo:
                    bands.append(ordered[lo:hi])
            for band in bands:
                if explore_selected >= extra_budget:
                    break
                cand = max(band, key=_score)
                if _add(cand):
                    explore_selected += 1
                    strata_bands_covered += 1
            # 若还有探索预算，从剩余 Top N 外候选按综合分补足
            rest = [o for o in outside if _key(o) not in picked_keys]
            rest.sort(key=_score, reverse=True)
            for o in rest:
                if explore_selected >= extra_budget:
                    break
                if _add(o):
                    explore_selected += 1

        target_top = core_n
        selected_top = sum(1 for k in top_n_keys[:target_top] if k in picked_keys)
        meta = {
            "pool_unique": n, "top_n": top_n, "top_quota": core_n,
            "strata_n": strata_n, "explore_n": extra_budget,
            "picked": len(picked), "top_funding_selected": selected_top,
            "top_funding_target": target_top,
            "top_funding_coverage": round(selected_top / target_top, 6) if target_top else 1.0,
            "strata_bands_covered": strata_bands_covered,
            "strata_bands_target": strata_n if extra_budget > 0 else 0,
            "explore_selected": explore_selected,
            "explore_candidates": len(outside),
            "max_total_budget": top_n + extra_budget,
        }
        return picked, meta

    def _basis_attach_candidates_for_decision(self, opps: list[Opportunity], now: float) -> int:
        """在 policy 决策前，按有限预算为候选按需计算基差预测收益。

        机制：保留资金费收益最高的核心名额；对剩余名额按收益分层覆盖、历史基差数据质量
        （饱和覆盖+近因，不按样本量线性加权）优先，并保留只从 funding Top N 之外选择的
        探索名额。总额仍受 BASIS_DECISION_TOP_N 限制；无历史且不可回填/超时/异常只退化
        该候选基差为 0，不降低原资金费候选的可执行性；去重始终使用完整组合身份。
        """
        if not bool(getattr(settings, "BASIS_DECISION_ENABLED", True)) or not getattr(self.basis, "enabled", False):
            return 0
        try:
            top_n = max(1, int(getattr(settings, "BASIS_DECISION_TOP_N", 10)))
        except Exception:  # noqa: BLE001
            top_n = 10
        notional = self._current_notional()
        held = {position_identity(p) for p in self.store.positions if p.status == "OPEN"}
        black_coins = {c.upper() for c in settings.ENTRY_BLACKLIST_COINS}
        black_syms = set(settings.ENTRY_BLACKLIST_SYMBOLS)
        price_mode = bool(getattr(settings, "BASIS_DECISION_PRICE_MODE", False))
        pool: list[Opportunity] = []
        for o in opps:
            mode = o.mode or "funding"
            if mode == "price" and not price_mode:
                continue
            if (o.note or "").startswith("疑似"):
                continue
            if opportunity_identity(o) in held:
                continue
            if o.coin.upper() in black_coins:
                continue
            if o.long.symbol.lower() in black_syms or o.short.symbol.lower() in black_syms:
                continue
            if self.store.in_cooldown(o.coin, now):
                continue
            if self.store.candidate_in_cooldown(o.coin, o.long.exchange, o.short.exchange, now):
                continue
            pool.append(o)
        if not pool:
            return 0
        picked, meta = self._select_basis_candidates_for_decision(pool, now, top_n, price_mode)
        if not picked:
            return 0
        try:
            budget_s = float(getattr(settings, "BASIS_DECISION_BUDGET_S", 8.0) or 0.0)
        except Exception:  # noqa: BLE001
            budget_s = 8.0
        deadline = (time.monotonic() + budget_s) if budget_s > 0 else None
        attached = 0
        skipped_budget = 0
        hk = f"{float(getattr(self.policy, 'horizon_h', 24.0) or 24.0):g}h"
        for o in picked:
            if deadline is not None and time.monotonic() >= deadline:
                o._basis_decision = self._basis_decision_unavailable("budget_exceeded", hk)
                skipped_budget += 1
                continue
            try:
                dec = self._basis_attach_candidate_decision(
                    o, notional, now, fetch_books=True, log=False,
                    skip_without_history=True, deadline=deadline)
                if isinstance(dec, dict) and dec.get("available"):
                    attached += 1
            except Exception as exc:  # noqa: BLE001
                o._basis_decision = self._basis_decision_unavailable(f"error:{str(exc)[:80]}", hk)
        meta["budget_exceeded"] = skipped_budget
        meta["attached"] = attached
        self._log(
            f"基差决策：决策前按需计算 {len(picked)} 个候选（Top {top_n} + 探索 {meta.get('explore_n')}；"
            f"分层 {meta.get('strata_n')}；池 {meta.get('pool_unique')}；"
            f"Top资金费覆盖 {meta.get('top_funding_selected')}/{meta.get('top_funding_target')}；"
            f"探索命中 {meta.get('explore_selected')}；预算超时跳过 {skipped_budget}），"
            f"可用 {attached} 个，周期 {hk}"
        )
        for o in picked:
            d = getattr(o, "_basis_decision", None)
            if isinstance(d, dict) and d.get("available"):
                self._log(self._basis_decision_line(o.coin, d, str(d.get("horizon_key") or hk)))
        return attached

    def _mark_position_basis_refresh_failed(self, pos: Position, now: float, reason: str) -> None:
        """刷新失败/不可用时标记预测状态，阻止旧预测持续生效；不触发任何平仓动作。"""
        reason_txt = str(reason or "refresh_failed")[:200]
        d = dict(pos.last_basis_decision) if isinstance(pos.last_basis_decision, dict) else {}
        as_of = B._finite(d.get("prediction_as_of"))
        if as_of is None:
            as_of = B._finite(pos.last_basis_update_ts) or B._finite(pos.last_quote_ts)
        if not d:
            target_h = float(getattr(self.policy, "horizon_h", 24.0) or 24.0)
            d = {
                "available": False, "applied": False, "fallback": True,
                "reason": reason_txt, "target_horizon_h": target_h, "horizon_h": target_h,
                "horizon_key": f"{target_h:g}h", "adjusted_expected_pnl_usd": None,
                "raw_expected_pnl_usd": None, "adjusted_expected_basis_pnl_usd": None,
                "raw_expected_basis_pnl_usd": None,
            }
        age = max(0.0, float(now) - float(as_of)) if as_of is not None else None
        d.update({
            "prediction_refresh_status": "failed",
            "prediction_refresh_error": reason_txt,
            "prediction_stale_reason": f"refresh_failed:{reason_txt}",
            "prediction_age_s": round(age, 3) if age is not None else d.get("prediction_age_s"),
        })
        if as_of is not None and d.get("prediction_as_of") is None:
            d["prediction_as_of"] = round(float(as_of), 3)
        pos.last_basis_decision = d
        last = getattr(self, "_basis_fail_last", None)
        if not isinstance(last, dict):
            last = {}
            self._basis_fail_last = last
        if last.get(pos.id) != reason_txt:
            last[pos.id] = reason_txt
            self._log(f"  ! 基差预测刷新失败 {pos.coin}：{reason_txt}（旧预测已标记失效，按0处理，不触发平仓）")
            try:
                self._audit_event("BASIS_REFRESH_FAILED", {
                    "position_id": pos.id, "coin": pos.coin, "reason": reason_txt,
                    "prediction_as_of": d.get("prediction_as_of"),
                    "prediction_expires_at": d.get("prediction_expires_at"),
                    "prediction_stale_reason": d.get("prediction_stale_reason"),
                    "note": "预测刷新失败仅标记失效并按0退化，不触发平仓，不影响实际持仓风险巡检",
                }, trade_id=pos.id)
            except Exception:  # noqa: BLE001
                pass

    def _basis_update_position(self, pos: Position, now: float, *, price_long_coin: float | None,
                               price_short_coin: float | None, source: str = "pair_quote_mark",
                               source_quote_ts: float | None = None,
                               deadline: float | None = None) -> None:
        """持仓观察基差留痕 + 统计/预测/状态更新；预测带有效期，仅有效预测参与持仓/轮换。"""
        if not getattr(self.basis, "enabled", False):
            self._mark_position_basis_refresh_failed(pos, now, "basis_model_disabled")
            return
        if price_long_coin is None or price_short_coin is None or price_long_coin <= 0 or price_short_coin <= 0:
            self._mark_position_basis_refresh_failed(pos, now, "missing_quote")
            return
        pm_l = float(pos.price_mult_long or 1.0) or 1.0
        pm_s = float(pos.price_mult_short or 1.0) or 1.0
        qm_l = float(pos.qty_mult_long or pm_l) or 1.0
        qm_s = float(pos.qty_mult_short or pm_s) or 1.0
        ident = B.basis_identity(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
            pm_l, pm_s, qm_l, qm_s,
        )
        if not isinstance(pos.basis_identity, dict) or not pos.basis_identity.get("coin"):
            pos.basis_identity = ident
        else:
            ident = pos.basis_identity
        try:
            obs = self.basis.observe(
                ident, price_long=price_long_coin, price_short=price_short_coin,
                now=now, source=source, persist=True,
            )
        except Exception as exc:  # noqa: BLE001
            self._mark_position_basis_refresh_failed(pos, now, f"observe_error:{str(exc)[:80]}")
            return
        if not obs.get("available"):
            self._mark_position_basis_refresh_failed(pos, now, "observation_basis_unavailable")
            return
        entry_pct = B._finite(pos.entry_basis_pct)
        if entry_pct is None and pos.entry_price_long > 0 and pos.entry_price_short > 0:
            legacy = B.observation_basis(
                pos.entry_price_long, pos.entry_price_short, ts=pos.entry_ts,
                source="legacy_entry_price", price_mult_long=1.0, price_mult_short=1.0,
            )
            entry_pct = B._finite(legacy.get("basis_pct"))
            pos.entry_basis_pct = entry_pct
            if pos.entry_basis_spread is None:
                pos.entry_basis_spread = legacy.get("spread")
        entry_spread = B._finite(pos.entry_basis_spread)
        base_l = float(pos.qty_long_base or pos.qty or abs(pos.qty_long) or 0.0)
        base_s = float(pos.qty_short_base or pos.qty or abs(pos.qty_short) or 0.0)
        qty_base = min(base_l, base_s) if (base_l > 0 and base_s > 0) else (base_l or base_s or None)
        try:
            snap = self.basis.analyze(
                ident, now=now, current=obs, qty_base=qty_base,
                entry_spread=entry_spread, entry_basis_pct=entry_pct,
                backfill=True, persist_current=False, source=source, deadline=deadline,
            )
        except Exception as exc:  # noqa: BLE001
            self._mark_position_basis_refresh_failed(pos, now, f"analyze_error:{str(exc)[:80]}")
            return
        compact = self._basis_compact_snapshot(snap)
        prev_state = pos.last_basis_state or ""
        had_snapshot = bool(pos.last_basis_snapshot)
        pos.last_observation_basis = obs
        pos.last_basis_snapshot = compact
        pos.last_basis_state = str((snap.get("state") or {}).get("state") or "")
        pos.last_basis_update_ts = now
        key = self._basis_expected_horizon()[0]
        # 决策用：目标持有周期的预测（精确/验证插值/较短回退）→ 保守调整收益；有效期由周期/更新频率/衰减半衰期决定
        target_h = float(getattr(self.policy, "horizon_h", 24.0) or 24.0)
        pred, plan, hw = self._basis_select_prediction(snap, target_h)
        stats = snap.get("stats") or {}
        ref_price = B._finite((snap.get("current") or {}).get("price_long")) or price_long_coin
        raw_fwd = pred.get("expected_pnl_usd") if pred.get("available") else None
        cfg = self._basis_decision_config()
        if plan.get("available"):
            cfg["horizon_weight"] = hw
        dec = B.conservative_basis_expected_pnl(
            pred, raw_pnl_usd=raw_fwd, qty_base=qty_base, reference_price_long=ref_price,
            std_pct=stats.get("std_pct"), horizon_h=target_h, horizon_weight=hw, config=cfg,
        )
        dec.update({
            "notional_usd": round(float(pos.notional_usd or 0.0), 6), "qty_base": qty_base,
            "reference_price_long": ref_price,
            "raw_source": "expected_pnl_usd(forward_from_current)",
            "raw_forward_pnl_usd": B._round(raw_fwd),
            "current_basis_pct": B._round(obs.get("basis_pct")),
            "current_spread": B._round(obs.get("spread")),
            "entry_basis_pct": B._round(entry_pct),
            "sunk_note": "相对入场的历史基差变化与已付开仓成本为沉没项，不计入未来决策",
            **self._basis_plan_fields(plan, target_h),
        })
        dec["raw_expected_basis_pnl_usd"] = B._round(raw_fwd, 6) if raw_fwd is not None else None
        dec["adjusted_expected_basis_pnl_usd"] = dec.get("adjusted_expected_pnl_usd")
        if raw_fwd is None:
            dec.update({"available": False, "applied": False, "adjusted_expected_pnl_usd": None,
                        "adjusted_expected_basis_pnl_usd": None, "fallback": True,
                        "reason": dec.get("reason") or "prediction_unavailable"})
        bar_s, poll_s = self._basis_bar_poll()
        quote_ts = B._finite(source_quote_ts)
        as_of = float(obs.get("ts") or now)
        stale = "" if raw_fwd is not None else str(dec.get("reason") or "prediction_unavailable")
        dec = B.apply_prediction_validity(
            dec, as_of=as_of, source_quote_ts=(quote_ts if quote_ts and quote_ts > 0 else as_of),
            horizon_h=target_h, now=now, decay_half_life_h=snap.get("signal_decay_half_life_h"),
            bar_s=bar_s, poll_interval_s=poll_s, config=self._basis_validity_config(),
            stale_reason=stale,
        )
        dec["adjusted_expected_basis_pnl_usd"] = dec.get("adjusted_expected_pnl_usd")
        dec["prediction_refresh_status"] = "ok" if raw_fwd is not None else "unavailable"
        dec["prediction_refresh_error"] = ""
        pos.last_basis_decision = dec
        last_fail = getattr(self, "_basis_fail_last", None)
        if isinstance(last_fail, dict):
            last_fail.pop(pos.id, None)
        hk = str(dec.get("horizon_key") or key)
        self._log(f"  基差模型 {pos.coin}：{format_basis_line(snap, key)} | "
                  f"状态仅记录不直接触发平仓/轮换；基差预测收益已接入持仓/轮换决策（有效期至 "
                  f"{datetime.fromtimestamp(float(dec.get('prediction_expires_at') or now)):%H:%M:%S}）")
        self._log(self._basis_decision_line(pos.coin, dec, hk))
        state_changed = pos.last_basis_state != prev_state
        if obs.get("persisted") or state_changed or not had_snapshot:
            sig_payload = {
                "state": pos.last_basis_state,
                "obs_pct": round(float(obs.get("basis_pct") or 0.0), 6),
                "sample_count": (snap.get("stats") or {}).get("sample_count"),
                "median_30d_pct": (snap.get("stats") or {}).get("median_30d_pct"),
                "std_pct": (snap.get("stats") or {}).get("std_pct"),
                "pred": {k: {kk: (v or {}).get(kk) for kk in
                             ("available", "expected_pnl_usd", "expected_pnl_vs_entry_usd",
                              "favorable_probability", "model_credibility", "sample_count")}
                         for k, v in (compact.get("predictions") or {}).items() if isinstance(v, dict)},
            }
            sig = json.dumps(sig_payload, sort_keys=True, ensure_ascii=False, default=str)
            if self._basis_audit_sig.get(pos.id) != sig:
                self._basis_audit_sig[pos.id] = sig
                self._audit_event("BASIS_SNAPSHOT", {
                    "position_id": pos.id, "coin": pos.coin, "source": "position_monitor",
                    "basis_state": pos.last_basis_state,
                    "persisted": bool(obs.get("persisted")), **compact,
                    "basis_decision": dec,
                    "unrealized_pnl_usd": B._round(getattr(pos, "last_basis_pnl_usd", None), 6),
                    "note": "快照用于记录/审计；保守基差预测收益已接入持仓/轮换决策，预测带有效期",
                }, trade_id=pos.id)

    def _basis_open_attach(self, pos: Position, cand: Opportunity, now: float, *,
                           px_l_native: float, px_s_native: float,
                           pm_l: float, pm_s: float, qm_l: float, qm_s: float,
                           base_l: float, base_s: float, filled_notional: float) -> dict:
        """实际开仓时写入三口径基差（观察/可执行/成交）与独立预期收益字段；仅记录/审计。"""
        lx, sx = pos.long_exchange.lower(), pos.short_exchange.lower()
        pm_l = float(pm_l or 1.0) or 1.0
        pm_s = float(pm_s or 1.0) or 1.0
        qm_l = float(qm_l or pm_l) or 1.0
        qm_s = float(qm_s or pm_s) or 1.0
        ident = B.basis_identity(
            pos.coin, lx, pos.long_symbol, sx, pos.short_symbol, pm_l, pm_s, qm_l, qm_s)
        pre_obs = getattr(cand, "_basis_observation", None)
        if isinstance(pre_obs, dict) and pre_obs.get("available"):
            try:
                entry_obs = self.basis.observe(
                    ident, price_long=pre_obs.get("price_long"), price_short=pre_obs.get("price_short"),
                    now=now, source=str(pre_obs.get("source") or "preflight_bbo_mid"),
                    persist=True, force=True,
                )
            except Exception:  # noqa: BLE001
                entry_obs = dict(pre_obs)
        else:
            try:
                entry_obs = self.basis.observe(
                    ident, price_long=float(cand.long.price or 0.0) / pm_l,
                    price_short=float(cand.short.price or 0.0) / pm_s,
                    now=now, source="signal_mark_entry", persist=True, force=True,
                )
            except Exception:  # noqa: BLE001
                entry_obs = dict(pre_obs) if isinstance(pre_obs, dict) else {}
        pre_exec = getattr(cand, "_basis_executable", None)
        if isinstance(pre_exec, dict):
            entry_exec = dict(pre_exec)
        else:
            entry_exec = {
                "available": False, "reason": "preflight_order_book_unavailable", "phase": "open",
                "price_basis": "order_book_vwap_per_coin", "spread": None, "basis_pct": None,
            }
        entry_fill = B.fill_basis(
            avg_price_long=px_l_native, avg_price_short=px_s_native,
            long_price_mult=pm_l, short_price_mult=pm_s, ts=now, phase="entry",
        )
        refs = getattr(cand, "_basis_arrival_refs", None)
        if not isinstance(refs, dict):
            refs = self._basis_arrival_refs_from_books(
                lx=lx, sx=sx, long_symbol=pos.long_symbol, short_symbol=pos.short_symbol,
                books={}, pm_l=pm_l, pm_s=pm_s, now=now,
            )
        matched = min(float(base_l or 0.0), float(base_s or 0.0)) or None
        if entry_fill.get("available"):
            entry_spread = entry_fill.get("spread")
            entry_pct = entry_fill.get("basis_pct")
        elif entry_exec.get("available"):
            entry_spread = entry_exec.get("spread")
            entry_pct = entry_exec.get("basis_pct")
        else:
            entry_spread = entry_obs.get("spread") if isinstance(entry_obs, dict) else None
            entry_pct = entry_obs.get("basis_pct") if isinstance(entry_obs, dict) else None
        pre_snap = getattr(cand, "_basis_snapshot", None)
        try:
            snap = self.basis.analyze(
                ident, now=now, current=entry_obs if isinstance(entry_obs, dict) else {},
                qty_base=matched, entry_spread=entry_spread, entry_basis_pct=entry_pct,
                backfill=not isinstance(pre_snap, dict), persist_current=False,
                source=str((entry_obs or {}).get("source") or "open"),
            )
        except Exception:  # noqa: BLE001
            snap = dict(pre_snap) if isinstance(pre_snap, dict) else {}
        target_h = float(getattr(self.policy, "horizon_h", 24.0) or 24.0)
        pred, plan, hw = self._basis_select_prediction(snap, target_h)
        compact = self._basis_compact_snapshot(snap)
        state = str((snap.get("state") or {}).get("state") or "")
        stats = snap.get("stats") or {}
        ref_price = B._finite((snap.get("current") or {}).get("price_long")) or (
            px_l_native / pm_l if pm_l > 0 else None)
        cfg = self._basis_decision_config()
        if plan.get("available"):
            cfg["horizon_weight"] = hw
        plan_fields = self._basis_plan_fields(plan, target_h)
        raw_entry = pred.get("expected_pnl_vs_entry_usd") if pred.get("available") else None
        entry_dec = B.conservative_basis_expected_pnl(
            pred, raw_pnl_usd=raw_entry, qty_base=matched, reference_price_long=ref_price,
            std_pct=stats.get("std_pct"), horizon_h=target_h, horizon_weight=hw, config=cfg,
        )
        entry_dec.update({
            "notional_usd": round(float(filled_notional or 0.0), 6), "qty_base": matched,
            "reference_price_long": ref_price,
            "entry_source": "actual_fill_basis", "entry_spread": B._round(entry_spread),
            "current_basis_pct": B._round((entry_obs or {}).get("basis_pct")),
            "raw_source": "expected_pnl_vs_entry_usd(actual_fill_entry)",
            **plan_fields,
        })
        entry_dec["raw_expected_basis_pnl_usd"] = B._round(raw_entry, 6) if raw_entry is not None else None
        entry_dec["adjusted_expected_basis_pnl_usd"] = entry_dec.get("adjusted_expected_pnl_usd")
        if raw_entry is None:
            entry_dec.update({"available": False, "applied": False,
                              "adjusted_expected_pnl_usd": None,
                              "adjusted_expected_basis_pnl_usd": None, "fallback": True,
                              "reason": entry_dec.get("reason") or "prediction_unavailable"})
        bar_s, poll_s = self._basis_bar_poll()
        as_of_entry = float((entry_obs or {}).get("ts") or now)
        entry_dec = B.apply_prediction_validity(
            entry_dec, as_of=as_of_entry, source_quote_ts=as_of_entry,
            horizon_h=target_h, now=now, decay_half_life_h=snap.get("signal_decay_half_life_h"),
            bar_s=bar_s, poll_interval_s=poll_s, config=self._basis_validity_config(),
            stale_reason=("" if raw_entry is not None else str(entry_dec.get("reason") or "prediction_unavailable")),
        )
        entry_dec["adjusted_expected_basis_pnl_usd"] = entry_dec.get("adjusted_expected_pnl_usd")
        # 持仓决策用「相对当前观察的前瞻变化」（入场瞬间≈成交后观察；历史成交价差不重复作为未来收益）
        raw_fwd = pred.get("expected_pnl_usd") if pred.get("available") else None
        fwd_dec = B.conservative_basis_expected_pnl(
            pred, raw_pnl_usd=raw_fwd, qty_base=matched, reference_price_long=ref_price,
            std_pct=stats.get("std_pct"), horizon_h=target_h, horizon_weight=hw, config=cfg,
        )
        fwd_dec.update({
            "notional_usd": round(float(filled_notional or 0.0), 6), "qty_base": matched,
            "reference_price_long": ref_price,
            "raw_source": "expected_pnl_usd(forward_from_current)",
            "current_basis_pct": B._round((entry_obs or {}).get("basis_pct")),
            "entry_basis_pct": B._round(entry_pct),
            "sunk_note": "相对入场的历史基差变化与已付开仓成本为沉没项，不计入未来决策",
            **plan_fields,
        })
        fwd_dec["raw_expected_basis_pnl_usd"] = B._round(raw_fwd, 6) if raw_fwd is not None else None
        fwd_dec["adjusted_expected_basis_pnl_usd"] = fwd_dec.get("adjusted_expected_pnl_usd")
        if raw_fwd is None:
            fwd_dec.update({"available": False, "applied": False,
                            "adjusted_expected_pnl_usd": None,
                            "adjusted_expected_basis_pnl_usd": None, "fallback": True,
                            "reason": fwd_dec.get("reason") or "prediction_unavailable"})
        fwd_dec = B.apply_prediction_validity(
            fwd_dec, as_of=as_of_entry, source_quote_ts=as_of_entry,
            horizon_h=target_h, now=now, decay_half_life_h=snap.get("signal_decay_half_life_h"),
            bar_s=bar_s, poll_interval_s=poll_s, config=self._basis_validity_config(),
            stale_reason=("" if raw_fwd is not None else str(fwd_dec.get("reason") or "prediction_unavailable")),
        )
        fwd_dec["adjusted_expected_basis_pnl_usd"] = fwd_dec.get("adjusted_expected_pnl_usd")
        fwd_dec["prediction_refresh_status"] = "ok" if raw_fwd is not None else "unavailable"
        fwd_dec["prediction_refresh_error"] = ""
        funding_fc = simulate_position_cashflow(pos, now, tuple(B.HORIZONS_H))
        expected = self._basis_expected_payload(
            snap, funding_fc, notional=filled_notional, long_exchange=lx, short_exchange=sx,
            selected_raw_basis_usd=entry_dec.get("raw_expected_basis_pnl_usd"),
            selected_adjusted_basis_usd=entry_dec.get("adjusted_expected_pnl_usd"),
        )
        expected["basis_decision"] = entry_dec
        pos.basis_identity = ident
        pos.entry_observation_basis = entry_obs if isinstance(entry_obs, dict) else {}
        pos.entry_executable_basis = entry_exec
        pos.entry_fill_basis = entry_fill
        pos.entry_basis_pct = B._finite(entry_pct)
        pos.entry_basis_spread = B._finite(entry_spread)
        pos.basis_arrival_refs = refs
        pos.last_observation_basis = pos.entry_observation_basis
        pos.last_executable_basis = entry_exec
        pos.last_basis_snapshot = compact
        pos.last_basis_state = state
        pos.last_basis_update_ts = now
        pos.last_basis_decision = fwd_dec
        pos.entry_expected_basis_usd = expected.get("expected_basis_pnl_usd")
        pos.entry_expected_funding_usd = expected.get("expected_funding_pnl_usd")
        pos.entry_expected_fees_usd = expected.get("expected_fees_usd")
        pos.entry_expected_slippage_usd = expected.get("expected_slippage_usd")
        pos.entry_expected_net_usd = expected.get("expected_net_pnl_usd")
        try:
            pos.entry_expected_horizon_h = float(expected.get("horizon_h") or 24.0)
        except Exception:  # noqa: BLE001
            pos.entry_expected_horizon_h = 24.0
        pos.entry_expected_net = expected
        return {
            "identity": ident, "observation": pos.entry_observation_basis,
            "executable": entry_exec, "fill": entry_fill,
            "snapshot": compact, "expected": expected, "state": state, "arrival_refs": refs,
        }

    def _set_state(self, state: str, reason: str, now: float, *,
                   manual: bool = False, force: bool = False) -> bool:
        """切换运行状态并持久化/审计；非法转换返回 False 且不改变状态。"""
        before = rs.normalize_state(self.store.runtime_state, halted=self.store.halted)
        dst = rs.normalize_state(state)
        if dst == rs.HALTED:
            # 走统一停机入口以保持 halted/halt_reason 语义一致（已停机时也刷新原因）
            self.store.halt(reason, now=now)
            ok = True
        else:
            ok = self.store.set_runtime_state(dst, reason, now=now, manual=manual, force=force)
        if not ok:
            return False
        after = rs.normalize_state(self.store.runtime_state, halted=self.store.halted)
        if after != before:
            try:
                self.store.save()
            except Exception:  # noqa: BLE001
                pass
            self._audit_event("STATE_TRANSITION", {
                "from": before, "to": after, "reason": str(reason or ""),
                "state_snapshot": self.store.state_snapshot(),
            })
            self._log(f"运行状态：{before} → {after}（{reason}）")
        elif dst == rs.HALTED:
            try:
                self.store.save()
            except Exception:  # noqa: BLE001
                pass
        return True

    def _runtime_state(self) -> str:
        return rs.normalize_state(self.store.runtime_state, halted=self.store.halted)

    def status_report(self) -> dict:
        """人工查询用快照（停机状态也可调用，不触发交易/巡检）。"""
        led_summary = None
        led_verify = None
        if self.ledger is not None:
            try:
                led_summary = self.ledger.summary()
                led_verify = self.ledger.verify()
            except Exception as exc:  # noqa: BLE001
                led_summary = {"error": str(exc)}
        return {
            "ts": self._now(),
            "state": self.store.state_snapshot(),
            "positions": [p.to_dict() for p in self.store.positions],
            "trades": len(self.store.trades),
            "transfers": self.store.transfers[-10:],
            "daily": dict(self.store.daily),
            "realized_usd": round(self.store.realized_usd, 6),
            "funding_usd": round(self.store.funding_usd, 6),
            "risk_pause_until": self.store.risk_pause_until,
            "ledger": led_summary,
            "ledger_verify": ({"ok": led_verify.get("ok"), "issues": led_verify.get("issues", [])[:20]}
                              if isinstance(led_verify, dict) else None),
            "basis_model": {
                "enabled": bool(getattr(self.basis, "enabled", False)),
                "backfill_enabled": bool(getattr(self.basis, "backfill_enabled", False)),
                "history_days": float(getattr(settings, "BASIS_HISTORY_DAYS", 30.0)),
                "bar_minutes": float(getattr(settings, "BASIS_BAR_MIN", 60.0)),
                "expected_horizon": self._basis_expected_horizon()[0],
                "decision_horizon": self._basis_decision_horizon()[0],
                "affects_trading_decision": True,
                "decision_enabled": bool(getattr(settings, "BASIS_DECISION_ENABLED", True)),
                "decision_top_n": int(getattr(settings, "BASIS_DECISION_TOP_N", 10)),
                "decision_model": "conservative_credibility_discounted",
                "position_states": {p.id: p.last_basis_state for p in self.store.positions
                                    if p.last_basis_state},
                "position_decisions": {p.id: p.last_basis_decision for p in self.store.positions
                                       if p.last_basis_decision},
                "note": ("保守基差预测收益已接入候选排序/开仓/持仓/轮换决策；按需拉取公开K线，"
                         "不落全市场数据；预测不可用时安全退化原资金费模型"),
            },
            "heartbeat": self.heartbeat_report(),
            "maintenance": {
                "open_positions": len([p for p in self.store.positions if p.status == "OPEN"]),
                "maintain_only": bool(self.maintain_only),
                "exit_after_iterations": bool(self.exit_after_iterations),
                "heartbeat_stale": bool(self.heartbeat_report().get("stale")),
                "warning": self.heartbeat_report().get("warning", ""),
            },
        }

    # ------------------------------------------------------------------ 单轮
    # ------------------------------------------------------------------ 独立 Watchdog 风控线程
    def _set_emergency_flag(self, value: bool) -> None:
        val = bool(value)
        self.emergency_flag = val
        try:
            self.store.emergency_flag = val  # 共享状态镜像（不持久化）
        except Exception:  # noqa: BLE001
            pass

    def acknowledge_watchdog(self) -> None:
        """主线程确认已响应 Watchdog 紧急中断，清除标志位（下一轮按冷却/暂停状态恢复）。"""
        self._set_emergency_flag(False)

    def _watchdog_risk_reason(self, pos: Position, chk: HedgeCheck, now: float) -> str:
        """Watchdog 专属硬风控判定：单腿/净敞口异常立即全平；强平消耗达阈值且主线程停滞/分级减仓耗尽则全平。"""
        if not chk.data_ok or chk.actual_long_base is None or chk.actual_short_base is None:
            return ""
        ql = float(chk.actual_long_base)
        qs = float(chk.actual_short_base)
        gross = (abs(ql) + abs(qs)) / 2.0
        delta_pct = abs(ql + qs) / gross * 100.0 if gross > 0 else 0.0
        delta_thr = float(getattr(settings, "HEDGE_DELTA_CLOSE_PCT", 1.0))
        one_leg = gross > 0 and ((abs(ql) <= 1e-9) != (abs(qs) <= 1e-9))
        if one_leg or (gross > 0 and delta_pct >= delta_thr):
            return (f"单腿/净敞口异常：实际多 {ql:+g} 币 / 空 {qs:+g} 币，"
                    f"净敞口 {delta_pct:.2f}% ≥ {delta_thr:g}%")
        _, _, max_cons, leg = self._liq_consumed(pos, chk)
        trigger = float(getattr(settings, "DELEVER_TRIGGER_CONSUMED_PCT", 30.0))
        if max_cons is None or max_cons < trigger:
            return ""
        stale_s = max(0.1, float(getattr(settings, "WATCHDOG_MAIN_STALE_S", 12.0)))
        main_stale = pos.last_monitor_ts <= 0 or (now - pos.last_monitor_ts) >= stale_s
        exhausted = ((not bool(getattr(settings, "DELEVER_ENABLED", True)))
                     or pos.delever_steps >= int(getattr(settings, "DELEVER_MAX_STEPS", 3)))
        if not (main_stale or exhausted):
            return ""
        why = "主线程巡检停滞" if main_stale else "分级减仓已达上限/已关闭"
        return (f"强平缓冲消耗 {max_cons:.1f}% ≥ {trigger:g}%（{leg}，{why}；"
                f"初始 多 {pos.init_liq_dist_long_pct:.2f}%/空 {pos.init_liq_dist_short_pct:.2f}%）")

    def watchdog_tick(self, monitor=None, now: float | None = None) -> list[dict]:
        """执行一次 Watchdog 检查：只做两腿 position_risk/风险判定，触发时绕过常规流程直接市价全平。"""
        if self.store.halted:
            return []
        if not bool(getattr(settings, "WATCHDOG_ENABLED", True)):
            return []
        now = self._now() if now is None else float(now)
        monitor = monitor if monitor is not None else self._watchdog_monitor_factory()
        positions = [p for p in list(self.store.positions) if p.status == "OPEN"]
        fired: list[dict] = []
        for pos in positions:
            try:
                chk = monitor.check(pos, now)
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! Watchdog 风险检查异常（{pos.coin}，下拍重试）：{type(exc).__name__}: {exc}")
                continue
            if pos.init_liq_dist_long_pct <= 0 or pos.init_liq_dist_short_pct <= 0:
                self._set_liq_baseline(pos, chk)
            reason = self._watchdog_risk_reason(pos, chk, now)
            if not reason:
                continue
            self._set_emergency_flag(True)
            self._watchdog_trigger_count += 1
            self._audit_event("WATCHDOG_TRIGGER", {
                "position_id": pos.id, "coin": pos.coin, "reason": reason,
                "liq_dist_long_pct": chk.liq_dist_long_pct,
                "liq_dist_short_pct": chk.liq_dist_short_pct,
                "actual_long_base": chk.actual_long_base,
                "actual_short_base": chk.actual_short_base,
                "last_monitor_ts": pos.last_monitor_ts,
                "trigger_count": self._watchdog_trigger_count,
            }, trade_id=pos.id, event_id=f"watchdog-trigger-{pos.id}-{int(now * 1000)}")
            rep = None
            with self._exec_lock:
                live_pos = next((p for p in self.store.positions
                                 if p.id == pos.id and p.status == "OPEN"), None)
                if live_pos is not None:
                    rep = self._emergency_close(
                        live_pos, now, f"Watchdog 最高优先风控：{reason}", chk)
            fired.append({
                "coin": pos.coin, "position_id": pos.id, "reason": reason,
                "closed": bool(rep.closed) if rep is not None else False,
                "report": rep,
            })
        return fired

    def _watchdog_loop(self, stop_event: threading.Event) -> None:
        monitor = self._watchdog_monitor_factory()
        interval = max(0.05, float(getattr(settings, "WATCHDOG_INTERVAL_S", 3.0)))
        while not stop_event.wait(interval):
            try:
                self.watchdog_tick(monitor=monitor)
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! Watchdog 线程异常（已隔离，继续巡检）：{type(exc).__name__}: {exc}")

    def start_watchdog(self, *, force: bool = False) -> bool:
        """启动独立 Watchdog 线程（实盘/模拟盘默认自动启动；纸面模式仅在 force 或测试时启动）。"""
        if self._watchdog_thread is not None and self._watchdog_thread.is_alive():
            return False
        if not force:
            if not bool(getattr(settings, "WATCHDOG_ENABLED", True)):
                return False
            if not any(getattr(c, "live", False) for c in self.clients.values()):
                return False
        self._watchdog_stop = threading.Event()
        t = threading.Thread(target=self._watchdog_loop, args=(self._watchdog_stop,),
                             name="arb-watchdog", daemon=True)
        self._watchdog_thread = t
        t.start()
        self._log(f"🛡 Watchdog 独立风控线程已启动（间隔 {float(settings.WATCHDOG_INTERVAL_S):g}s，"
                  f"主线程停滞阈值 {float(settings.WATCHDOG_MAIN_STALE_S):g}s）")
        self._audit_event("WATCHDOG_STARTED", {
            "interval_s": float(settings.WATCHDOG_INTERVAL_S),
            "main_stale_s": float(settings.WATCHDOG_MAIN_STALE_S),
            "delever_trigger_pct": float(settings.DELEVER_TRIGGER_CONSUMED_PCT),
            "delta_close_pct": float(settings.HEDGE_DELTA_CLOSE_PCT),
        })
        return True

    def stop_watchdog(self, timeout: float | None = None) -> bool:
        t = self._watchdog_thread
        if t is None:
            return False
        self._watchdog_stop.set()
        if t.is_alive():
            t.join(timeout=float(settings.WATCHDOG_EXIT_TIMEOUT_S) if timeout is None else float(timeout))
        alive = t.is_alive()
        self._watchdog_thread = None
        self._log("🛡 Watchdog 线程已停止" + ("（join 超时，线程将自行退出）" if alive else ""))
        self._audit_event("WATCHDOG_STOPPED", {"joined": not alive})
        return not alive

    def watchdog_status(self) -> dict:
        t = self._watchdog_thread
        return {
            "enabled": bool(getattr(settings, "WATCHDOG_ENABLED", True)),
            "alive": bool(t is not None and t.is_alive()),
            "emergency_flag": bool(self.emergency_flag),
            "trigger_count": int(self._watchdog_trigger_count),
            "interval_s": float(settings.WATCHDOG_INTERVAL_S),
            "main_stale_s": float(settings.WATCHDOG_MAIN_STALE_S),
        }

    # ------------------------------------------------------------------ 运行期持仓对账（防外部篡改/幽灵仓）
    def _cached_min_lot(self, client, symbol: str) -> float:
        key = (str(getattr(client, "name", "") or "").lower(), str(symbol))
        if key in self._min_lot_cache:
            return self._min_lot_cache[key]
        val = 0.0
        try:
            rules = client.instrument(symbol)
            val = float(getattr(rules, "min_qty", 0.0) or 0.0)
        except Exception:  # noqa: BLE001
            val = 0.0
        if val > 0:
            self._min_lot_cache[key] = val
        return val

    def runtime_reconcile(self, now: float, *, force: bool = False):
        """每轮/每 60s 轻量对账：只查账本两腿 symbol 的真实持仓，发现外部变动立即停机。"""
        if self.store.halted or not bool(getattr(settings, "RUNTIME_RECONCILE_ENABLED", True)):
            return None
        if not any(getattr(c, "live", False) for c in self.clients.values()):
            return None
        interval = max(0.1, float(getattr(settings, "RUNTIME_RECONCILE_INTERVAL_S", 60.0)))
        if (not force and self._last_runtime_reconcile_ts > 0
                and now - self._last_runtime_reconcile_ts < interval):
            return None
        self._last_runtime_reconcile_ts = now
        res = reconcile_positions_runtime(
            self.store, self.clients,
            min_lot_qty=float(getattr(settings, "RUNTIME_RECONCILE_MIN_LOT_QTY", 0.0) or 0.0),
            min_lot_fn=self._cached_min_lot,
            log_fn=self._log,
        )
        if res.skipped:
            return res
        if res.tampered:
            closed_reports: list[CloseReport] = []
            if res.residuals:
                hit_ids = {str(r.get("position_id") or "") for r in res.residuals}
                for pos in [p for p in self.store.positions if p.status == "OPEN"]:
                    if pos.id not in hit_ids:
                        continue
                    rep = self._emergency_close(
                        pos, now,
                        f"运行期对账检测外部持仓变动，立即市价平掉残余仓位：{'；'.join(res.issues)[:300]}",
                    )
                    closed_reports.append(rep)
            self._handle_external_tamper(
                res.issues, res.mismatches, res.residuals, now,
                source="runtime_reconcile", closed_reports=closed_reports,
            )
        elif res.query_errors:
            msg = "；".join(res.query_errors)[:300]
            self._log(f"  ! 运行期对账查询失败（本轮不据此停机，巡检继续保护，下轮重试）：{msg}")
            self._audit_event("RUNTIME_RECONCILE_ERROR", {"errors": res.query_errors},
                              event_id=f"recon-err-{int(now)}")
        return res

    def _external_tamper_evidence(self, pos: Position, chk: HedgeCheck) -> dict | None:
        """从巡检快照识别账本外/非预期持仓变动（阈值：交易所最小变动量或 RECONCILE_TOL_PCT）。"""
        if not chk.data_ok or chk.actual_long_base is None or chk.actual_short_base is None:
            return None
        m_l = float(pos.qty_mult_long or pos.price_mult_long or 1.0) or 1.0
        m_s = float(pos.qty_mult_short or pos.price_mult_short or 1.0) or 1.0
        exp_l_base = abs(float(chk.expected_long_base or 0.0))
        exp_s_base = abs(float(chk.expected_short_base or 0.0))
        act_l_base = float(chk.actual_long_base)
        act_s_base = float(chk.actual_short_base)
        exp_l_n = exp_l_base / m_l
        exp_s_n = exp_s_base / m_s
        act_l_n = act_l_base / m_l
        act_s_n = act_s_base / m_s
        eps = 1e-9
        legs = (
            ("多腿", "long", pos.long_exchange, pos.long_symbol, act_l_n, +exp_l_n, exp_l_base, m_l),
            ("空腿", "short", pos.short_exchange, pos.short_symbol, act_s_n, -exp_s_n, exp_s_base, m_s),
        )
        both_zero = abs(act_l_base) <= eps and abs(act_s_base) <= eps and (exp_l_base > eps or exp_s_base > eps)
        issues: list[str] = []
        mismatches: list[dict] = []
        residuals: list[dict] = []
        if both_zero:
            issue = (f"两腿实际持仓均为 0（可能已被强平/交易所平仓/人工操作），账本仍为 OPEN："
                     f"多@{pos.long_exchange} {pos.long_symbol} 账本 {exp_l_base:g} 币 / "
                     f"空@{pos.short_exchange} {pos.short_symbol} 账本 {exp_s_base:g} 币")
            issues.append(issue)
            for label, side, ex, sym, act_n, exp_n, exp_base, mult in legs:
                mismatches.append({
                    "kind": "missing", "exchange": str(ex).lower(), "symbol": sym,
                    "expected_qty": exp_n, "actual_qty": act_n, "diff_qty": abs(act_n - exp_n),
                    "threshold": None, "min_lot": None, "position_id": pos.id,
                    "coin": pos.coin, "side": side, "detail": issue,
                })
            return {"issues": issues, "mismatches": mismatches, "residuals": residuals}
        for label, side, ex, sym, act_n, exp_n, exp_base, mult in legs:
            exp_abs_n = abs(exp_n)
            diff_n = abs(act_n - exp_n)
            if diff_n <= eps:
                continue
            client = self.clients.get(str(ex).lower())
            min_lot = float(getattr(settings, "RUNTIME_RECONCILE_MIN_LOT_QTY", 0.0) or 0.0)
            if min_lot <= 0 and client is not None:
                min_lot = self._cached_min_lot(client, sym)
            if min_lot > 0:
                threshold = max(eps, min_lot)
                triggered = diff_n + eps >= threshold
            else:
                threshold = max(eps, exp_abs_n * float(settings.RECONCILE_TOL_PCT) / 100.0)
                triggered = diff_n > threshold
            if not triggered:
                continue
            if exp_abs_n <= eps:
                kind = "orphan"
                issue = (f"{label} {ex} {sym} 发现账本外孤立持仓：实际 {act_n:+g} 张"
                         f"（{act_n * mult:+g} 币），账本应为 0")
            elif abs(act_n) <= eps:
                kind = "missing"
                issue = (f"{label} {ex} {sym} 实际无持仓，账本应为 {exp_n:+g} 张"
                         f"（Δ {diff_n:g} 张 ≥ 阈值 {threshold:g}，疑似强平/ADL/人工平仓）")
            else:
                kind = "mismatch"
                issue = (f"{label} {ex} {sym} 持仓不一致：实际 {act_n:+g} 张 / 账本 {exp_n:+g} 张"
                         f"（Δ {diff_n:g} 张 ≥ 最小变动阈值 {threshold:g}，外部篡改/非预期变动）")
            issues.append(issue)
            rec = {
                "kind": kind, "exchange": str(ex).lower(), "symbol": sym,
                "expected_qty": exp_n, "actual_qty": act_n, "diff_qty": diff_n,
                "threshold": threshold, "min_lot": (min_lot if min_lot > 0 else None),
                "position_id": pos.id, "coin": pos.coin, "side": side, "detail": issue,
                "actual_base": act_n * mult, "expected_base": exp_n * mult,
            }
            mismatches.append(rec)
            if abs(act_n) > eps:
                residuals.append({
                    "exchange": str(ex).lower(), "symbol": sym, "actual_qty": act_n,
                    "expected_qty": exp_n, "side": side, "position_id": pos.id,
                    "coin": pos.coin, "kind": kind,
                })
        if not issues:
            return None
        have = {(r.get("exchange"), r.get("symbol")) for r in residuals}
        for label, side, ex, sym, act_n, exp_n, exp_base, mult in legs:
            exn = str(ex).lower()
            if (exn, sym) not in have and abs(act_n) > eps:
                residuals.append({
                    "exchange": exn, "symbol": sym, "actual_qty": act_n,
                    "expected_qty": exp_n, "side": side, "position_id": pos.id,
                    "coin": pos.coin, "kind": "residual_leg",
                })
                have.add((exn, sym))
        return {"issues": issues, "mismatches": mismatches, "residuals": residuals}

    def _handle_external_tamper(self, issues: list[str], mismatches: list[dict],
                                residuals: list[dict], now: float, *, source: str,
                                closed_reports: list[CloseReport] | None = None) -> None:
        """统一处置外部持仓篡改：审计 + 停机 + 残余孤立持仓 CRITICAL 告警。"""
        closed_reports = list(closed_reports or [])
        res_txt = "；".join(
            f"{r.get('side') or '?'} {r.get('exchange')} {r.get('symbol')} 实际 "
            f"{float(r.get('actual_qty') or 0.0):+g} 张（账本 {float(r.get('expected_qty') or 0.0):+g}）"
            for r in residuals
        ) or "无残余数量（两腿实际均为 0 或未返回）"
        closed_txt = ""
        if closed_reports:
            parts = []
            for rep in closed_reports:
                parts.append(
                    f"{rep.state}（残余 多 {rep.residual_long:+g} / 空 {rep.residual_short:+g} 张）"
                )
            closed_txt = "；已立即市价平掉残余：" + "；".join(parts)
        reason = f"外部持仓篡改/非预期变动（{source}）：{'；'.join(issues)}"
        positions_snap = [{
            "id": p.id, "coin": p.coin, "status": p.status,
            "long_exchange": p.long_exchange, "long_symbol": p.long_symbol,
            "short_exchange": p.short_exchange, "short_symbol": p.short_symbol,
            "qty_long": p.qty_long, "qty_short": p.qty_short, "qty": p.qty,
        } for p in self.store.positions]
        self._audit_event("EXTERNAL_POSITION_TAMPERED", {
            "source": source,
            "reason": reason,
            "issues": list(issues),
            "mismatches": mismatches,
            "residual_orphans": residuals,
            "positions": positions_snap,
            "closed_by_emergency": [{
                "state": rep.state, "closed": rep.closed,
                "residual_long": rep.residual_long, "residual_short": rep.residual_short,
                "detail": rep.detail,
            } for rep in closed_reports],
        }, event_id=f"external-tampered-{int(now * 1000)}-{source}")
        self._set_state(rs.HALTED, reason, now)
        alert = (f"❗检测到外部持仓篡改/非预期变动（{source}），引擎已停机：{'；'.join(issues)}"
                 f" | 残余孤立持仓：{res_txt}{closed_txt}")
        self._notify(alert, key="external-position-tampered", level="CRITICAL", force=True)
        self._log(alert)

    def run_once(self) -> dict:
        now = self._now()
        self._begin_run(now)
        try:
            self._migrate_legacy_hub_tasks(now)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 历史到账任务迁移异常（不影响本轮）：{exc}")
        self._qq_tick(now)
        if self.store.halted:
            self._process_transfers(now)
            self._log(f"[已停机] {self.store.halt_reason or '需人工处理'}（排查后加 --clear-halt 恢复）")
            return {"ts": now, "halted": True, "actions": [], "reports": [], "kept": 0,
                    "state": rs.HALTED}

        if self.emergency_flag:
            why = "Watchdog 最高优先风控已触发：打断主线程常规策略，本轮不拉信号/不开仓/不轮换"
            self._log(why)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "watchdog_interrupted": True,
                    "state": self._runtime_state()}

        # ---------- 0.0 运行期轻量对账（防外部孤立持仓/幽灵仓，发现非预期变动立即停机） ----------
        recon = self.runtime_reconcile(now)
        if self.store.halted:
            self._log_status(now)
            return {"ts": now, "halted": True, "actions": [], "reports": [], "kept": 0,
                    "reconcile": recon, "state": rs.HALTED}

        # ---------- 0. 持仓维护巡检（极端风险优先处理，不等 60s 轮询） ----------
        guard = self.run_guard_once(now)
        if self.store.halted:
            self._log_status(now)
            return {"ts": now, "halted": True, "actions": [], "reports": [], "kept": 0,
                    "guard": guard, "state": rs.HALTED}
        if self.emergency_flag:
            why = "Watchdog 最高优先风控已触发：打断主线程巡检后的常规策略，本轮不拉信号/不开仓/不轮换"
            self._log(why)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard, "watchdog_interrupted": True,
                    "state": self._runtime_state()}
        guard_results = guard.get("results") or []
        guard_incomplete = any(not c.data_ok for c in guard_results)
        if self._data_stale_paused or guard_incomplete:
            why = ("仓位数据连续拉取失败，自动暂停交易决策（不盲目平仓、未停机；数据恢复后自动继续）"
                   if self._data_stale_paused
                   else "本轮仓位数据不完整，暂缓交易决策（等待巡检恢复，不盲目平仓）")
            if self._runtime_state() not in (rs.EMERGENCY, rs.RECOVERING):
                self._set_state(rs.DEGRADED, why, now)
            self._log(f"数据保护：{why}")
            self._log_status(now)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard, "state": self._runtime_state()}

        cur_state = self._runtime_state()
        if cur_state in (rs.RECOVERING, rs.EMERGENCY):
            state_why = self.store.state_reason or "等待巡检/风险处置完成"
            why = f"运行状态 {rs.describe(cur_state)}：{state_why}；暂停常规开仓/轮换"
            self._log(why)
            self._log_status(now)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard, "state": cur_state}

        # 分级减仓恢复 / 直连划转进行中：巡检继续，但本轮不做常规交易决策
        block = self._delever_policy_block()
        if block:
            why = f"分级减仓/划转补保证金进行中：{block}"
            self._log(f"{why}；本轮暂停常规交易决策（5s 巡检继续）")
            if self._runtime_state() not in (rs.EMERGENCY, rs.HALTED):
                self._set_state(rs.EMERGENCY, why, now)
            self._log_status(now)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard, "state": self._runtime_state()}

        # 空仓资金归集：每轮先把 hub 合约可用→hub 现货，并把非中心所可用余额回笼到中心所现货，
        # 到账后由中心所现货统一按动态仓位分配开仓（hub 合约归拢失败/查询失败时本轮禁止开仓）
        if self._skip_sweep_once:
            self._skip_sweep_once = False
        elif not any(p.status == "OPEN" for p in self.store.positions):
            sw = self._maybe_sweep_to_hub(now)
            if sw.get("hard_block"):
                why = (f"中心所资金归拢失败：{sw.get('blocked') or '未知错误'}；"
                       f"本轮禁止分配/开仓（不盲目划转/转账）")
                self._log(why)
                self._log_status(now)
                return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                        "reports": [], "kept": 0, "guard": guard, "state": self._runtime_state()}
            if sw.get("created"):
                why = f"资金归拢到中心所进行中：{sw.get('reason')}；到账后由中心所统一分配开仓"
                self._log(why)
                self._log_status(now)
                return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                        "reports": [], "kept": 0, "guard": guard, "state": self._runtime_state()}
            if sw.get("blocked"):
                self._log_periodic(f"sweep-blocked:{str(sw.get('blocked'))[:48]}",
                                   f"  ! 空仓资金回笼未发起：{sw.get('blocked')}", now)

        # 资金调度划转进行中：巡检/划转继续推进，本轮不做新开仓决策
        rb_block = self._rebalance_active_block()
        if rb_block:
            why = f"资金调度划转进行中：{rb_block}；本轮暂停新开仓，到账后自动重评估"
            self._log_periodic("rebalance-active", why, now)
            self._log_status(now)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard, "state": self._runtime_state()}

        # ---------- 1. 拉信号（资费 + 价差双模式） ----------
        res = self.listener.poll_all(pages=self.pages)
        self._log(f"信号：{res.summary()}")
        if self.emergency_flag:
            why = "Watchdog 最高优先风控已触发：信号拉取后立即中断，本轮不做决策/开仓/轮换"
            self._log(why)
            self._log_status(now)
            return {"ts": now, "halted": False, "actions": [Action("NONE", reason=why)],
                    "reports": [], "kept": 0, "guard": guard, "watchdog_interrupted": True,
                    "state": self._runtime_state()}
        for err in res.errors:
            self._log(f"  ! {err}")
        res.opportunities[:] = self._filter_sandbox_tradable(res.opportunities, now)
        res.opportunities[:] = self._filter_contract_type(res.opportunities, now)
        if res.opportunities:
            self._log(format_opportunities(res.opportunities[: min(5, len(res.opportunities))], self.listener.fee_bps))

        # ---------- 1.5 实时费率档（走交易所接口，拿不到就用配置值） ----------
        self._refresh_fees(res.opportunities, now)

        # ---------- 1.6 价差收敛历史估计（对价差排名前 PRICE_CONV_TOP_N 的候选逐个校验） ----------
        self._estimate_price_convergence(res.opportunities, now)

        # ---------- 1.7 资金费率异常尖峰检测（第一阶段仅记录/告警，不改排序/开仓） ----------
        self._detect_funding_spikes(res.opportunities, now)

        # ---------- 1.75 基差预测收益（决策前：按候选优先级 Top N 按需计算，控制 API 请求） ----------
        self._basis_attach_candidates_for_decision(res.opportunities, now)

        # ---------- 1.8 候选快照进入独立审计账本（原始候选 + 排名 + 费率/价差/期望/风险标记） ----------
        self._audit_candidates(res.opportunities, now)

        # ---------- 2. 持仓盯市 ----------
        self._refresh_positions(now)
        # ---------- 2.5 结算点真实资金费流水同步（仅结算点前进后延迟触发一次；失败保留估算重试） ----------
        self._sync_funding_income(now)

        # ---------- 3. 决策 ----------
        positions = list(self.store.positions)
        actions = self.policy.decide(positions=positions, opps=res.opportunities, store=self.store, now=now)
        if self.maintain_only:
            skipped_opens = [a for a in actions if a.type == "OPEN"]
            if skipped_opens:
                actions = [a for a in actions if a.type != "OPEN"]
                if not actions:
                    actions = [Action("NONE", reason="维护模式：跳过新开仓，仅维护现有持仓")]
                self._log(f"维护模式：跳过 {len(skipped_opens)} 个新开仓动作（只维护现有持仓，不开新仓）")
        if self._qq_paused:
            skipped_qq = [a for a in actions if a.type in ("OPEN", "ROTATE")]
            if skipped_qq:
                actions = [a for a in actions if a.type not in ("OPEN", "ROTATE")]
                if not actions:
                    actions = [Action("NONE", reason="QQ /pause 暂停中：不开新仓/不轮换，仅维护与平仓")]
                self._log(f"QQ /pause 暂停中：跳过 {len(skipped_qq)} 个新开仓/轮换动作（只维护与平仓）")
        self._audit_decisions(actions, positions, now)

        # ---------- 4. 执行 ----------
        reports: list = []
        for act in actions:
            if self.emergency_flag:
                self._log("Watchdog 最高优先风控已触发：中断剩余策略动作执行")
                break
            if act.type in ("HOLD", "NONE"):
                prefix = f"{act.coin} " if act.coin else ""
                self._log(f"决策 {act.type}：{prefix}{act.reason}")
                continue
            self._log(f"决策 {act.type}：{act.reason}")
            if act.type in ("CLOSE", "ROTATE"):
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    if act.bypass_exit_guard:
                        self._log(
                            f"离场保护跳过：{pos.coin} 基差超额止盈，无视结算/TTF 保护直接锁利"
                        )
                    else:
                        ignore_post = bool(
                            act.settle_post_bypass
                            and settings.FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD
                            and funding_both_legs_settled(pos)
                            and float(pos.last_gap_8h_pct or 0.0) <= 0.0
                        )
                        deferred, why, until = settlement_guard_until(
                            pos, now, ignore_post=ignore_post)
                        if not deferred and settings.PROFIT_LEG_TTF_GUARD_S > 0:
                            deferred, why, until = profit_leg_ttf_guard(pos, now)
                        if deferred:
                            self._log(
                                f"离场保护：{pos.coin} {why}；普通/轮换离场延后至 "
                                f"{datetime.fromtimestamp(until):%H:%M:%S} 再评估（紧急风控/分级减仓不受限）"
                            )
                            continue
            if act.type == "OPEN" and act.candidate is not None:
                cands = [act.candidate]
                seen_ids = {opportunity_identity(act.candidate)}
                for c in (act.fallback_candidates or []):
                    key = opportunity_identity(c)
                    if key not in seen_ids:
                        seen_ids.add(key)
                        cands.append(c)
                primary = act.candidate
                attempted_any = False
                final_report = None
                rebalance_started = None
                failures: list[str] = []
                guards: list[tuple[str, str, float]] = []
                skips: list[str] = []
                for cand in cands:
                    if self.store.halted:
                        break
                    open_positions = [p for p in self.store.positions if p.status == "OPEN"]
                    if len(open_positions) >= int(self.policy.max_positions):
                        skips.append(f"持仓已达上限 {self.policy.max_positions}")
                        break
                    if any(p.coin.upper() == cand.coin.upper() for p in open_positions):
                        skips.append(f"{cand.coin} 已持仓")
                        continue
                    if self.store.in_cooldown(cand.coin, now):
                        skips.append(f"{cand.coin} 冷却中")
                        continue
                    if self.store.candidate_in_cooldown(cand.coin, cand.long.exchange,
                                                        cand.short.exchange, now):
                        skips.append(f"{cand.coin} 组合 {cand.long.exchange}/{cand.short.exchange} 冷却中")
                        continue
                    if self.store.opens_today(now) >= self.policy.max_opens_per_day:
                        skips.append(f"单日开仓已达上限 {self.policy.max_opens_per_day}")
                        break
                    if settings.ENTRY_SETTLE_GUARD:
                        deferred, why, until = entry_settlement_guard(cand, now)
                        if deferred:
                            guards.append((cand.coin, why, until))
                            continue
                    deferred, why, until = entry_funding_timing_guard(cand, now)
                    if deferred:
                        guards.append((cand.coin, why, until))
                        continue
                    if cand is not primary or attempted_any:
                        prior = (failures
                                 + [f"{c} 入场保护（{w}）" for c, w, _ in guards]
                                 + skips)
                        self._log(
                            f"开仓备选：首选 {primary.coin}"
                            f"({primary.long.exchange}/{primary.short.exchange}) 不可执行"
                            f"（{'；'.join(prior)}）；改选 {cand.coin}"
                            f"({cand.long.exchange}/{cand.short.exchange}) 尝试开仓"
                        )
                    attempted_any = True
                    # 1) 只读资金规划：动态每腿净本金/名义与 hub 归拢/分配路径（不划转、不创建任务）
                    plan_preview = self._plan_open_funding(cand, now)
                    plan_action = str(plan_preview.get("action") or "")
                    planned_notional = float(plan_preview.get("notional") or 0.0)
                    if plan_action == "blocked":
                        why_pre = str(plan_preview.get("reason") or "资金调度受阻")
                        label_pre = "资金回笼" if "回笼" in why_pre else "资金补足"
                        self._log_periodic(
                            f"rebalance-block:{cand.coin}:{cand.long.exchange}:{cand.short.exchange}",
                            f"  ! {label_pre}未发起：{why_pre}", now)
                        failures.append(f"{cand.coin} 资金调度未完成（{why_pre}）")
                        self.store.set_candidate_cooldown(
                            cand.coin, cand.long.exchange, cand.short.exchange,
                            settings.OPEN_FAIL_COOLDOWN_MIN, now)
                        continue
                    if planned_notional <= 0:
                        planned_notional = self._current_notional()
                    self.policy.live_notional_usd = planned_notional
                    # 2) 候选确认后、任何划转/开仓前：实时拉取两所标记价/资金费率/盘口做只读复验；
                    #    资费翻转、标记价/价差偏离或预期不达标 → 放弃该候选换下一个，绝不先转账
                    why_live = self._verify_live_before_transfer(cand, planned_notional)
                    if why_live:
                        failures.append(f"{cand.coin} 转账前实时复验失败（{why_live}）")
                        self._log(
                            f"  ✗ {cand.coin} 转账前实时复验未通过，放弃该候选并寻找下一个机会"
                            f"（未发起任何划转/转账）：{why_live}"
                        )
                        self.store.set_candidate_cooldown(
                            cand.coin, cand.long.exchange, cand.short.exchange,
                            settings.OPEN_FAIL_COOLDOWN_MIN, now)
                        continue
                    # 3) 复验通过后才执行资金归拢/动态分配（可能发起 hub→现货或提现）
                    rb_pre = self._maybe_rebalance_for_open(
                        cand, now, planned_notional, plan=plan_preview)
                    if rb_pre.get("created"):
                        rebalance_started = rb_pre
                        self._log(
                            f"资金调度：{rb_pre.get('reason')}；本轮不再尝试后续备选，"
                            f"到账后自动按最新信号重新评估开仓"
                        )
                        break
                    if rb_pre.get("needed") and not rb_pre.get("ok"):
                        why_rb = str(rb_pre.get("reason") or "两腿本金未拉平")
                        failures.append(f"{cand.coin} 资金调度未完成（{why_rb}）")
                        self.store.set_candidate_cooldown(
                            cand.coin, cand.long.exchange, cand.short.exchange,
                            settings.OPEN_FAIL_COOLDOWN_MIN, now)
                        continue
                    # 4) 到账（或已到位）后开仓，_open 内 _preflight 仍做 fail-closed 复验
                    rep = self._open(cand, now, notional=planned_notional)
                    reports.append(rep)
                    if rep.ok or rep.state != "REJECTED":
                        final_report = rep
                        break
                    failures.append(f"{cand.coin} 预检失败（{rep.detail or rep.state}）")
                    if self._is_balance_shortfall(rep.detail):
                        plan2 = self._plan_open_funding(cand, now)
                        n2 = float(plan2.get("notional") or 0.0) or self._current_notional()
                        if n2 > 0:
                            self.policy.live_notional_usd = n2
                        rb = self._maybe_rebalance_for_open(cand, now, n2, plan=plan2)
                        if rb.get("created"):
                            rebalance_started = rb
                            self._log(
                                f"资金调度：{rb.get('reason')}；本轮不再尝试后续备选，"
                                f"到账后自动按最新信号重新评估开仓"
                            )
                            break
                        if rb.get("reason"):
                            failures.append(f"{cand.coin} 资金补足未发起（{rb['reason']}）")
                if final_report is None and rebalance_started is None:
                    if failures and (len(cands) > 1 or guards or skips):
                        all_txt = (failures
                                   + [f"{c} 入场保护（{w}）" for c, w, _ in guards]
                                   + skips)
                        self._log(
                            f"空仓开仓未执行：本轮候选均不可执行（{'；'.join(all_txt)}）；"
                            f"继续扫描其它机会"
                        )
                    elif guards and not attempted_any:
                        for coin, why, until in guards:
                            self._log(
                                f"入场保护：{coin} {why}；本轮暂不开仓，"
                                f"待 {datetime.fromtimestamp(until):%H:%M:%S} 后再评估（不冷却）"
                            )
            elif act.type == "CLOSE":
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    reports.append(self._close(pos, now, act.reason))
            elif act.type == "ROTATE" and act.candidate is not None:
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    # 先比较已由 policy 完成；执行前按净时薪顺序逐个确认候选可开
                    # （首选不可执行时自动尝试次优候选），全部不通过则保留原仓，绝不先平旧仓。
                    cands = [act.candidate]
                    seen = {opportunity_identity(act.candidate)}
                    for c in (act.fallback_candidates or []):
                        key = opportunity_identity(c)
                        if key not in seen:
                            seen.add(key)
                            cands.append(c)
                    chosen = None
                    failures: list[str] = []
                    guards: list[tuple[str, str, float]] = []
                    for cand in cands:
                        if settings.ENTRY_SETTLE_GUARD:
                            deferred, why, until = entry_settlement_guard(cand, now)
                            if deferred:
                                guards.append((cand.coin, why, until))
                                continue
                        deferred, why, until = entry_funding_timing_guard(cand, now)
                        if deferred:
                            guards.append((cand.coin, why, until))
                            continue
                        rot_notional = self._current_notional()
                        why_rot = self._preflight(
                            cand, rot_notional,
                            released_margin_usd=self._rotation_release_estimate(pos),
                        )
                        if why_rot:
                            self.store.set_candidate_cooldown(
                                cand.coin, cand.long.exchange, cand.short.exchange,
                                settings.OPEN_FAIL_COOLDOWN_MIN, now)
                            failures.append(f"{cand.coin} 预检失败（{why_rot}）")
                            continue
                        chosen = cand
                        break
                    if chosen is None:
                        tried_txt = "；".join(
                            failures + [f"{coin} 入场保护（{why}）" for coin, why, _ in guards])
                        if act.close_if_rotate_fails:
                            self._log(
                                f"轮换取消：新候选 {tried_txt}；原仓 {pos.coin} 资费已翻转为负 carry，"
                                f"直接平仓而不是继续持有"
                            )
                            reports.append(self._close(
                                pos, now,
                                f"{act.reason}；新候选不可执行（{tried_txt}）→ 直接平仓"))
                            self.store.save()
                            continue
                        if failures:
                            self._log(f"轮换取消：新候选 {tried_txt}；"
                                      f"保留原仓 {pos.coin}，本轮不平仓")
                        else:
                            first_until = guards[0][2]
                            self._log(
                                f"入场保护：新候选 {tried_txt}；暂缓轮换（原仓保留），"
                                f"待 {datetime.fromtimestamp(first_until):%H:%M:%S} 后再评估"
                            )
                        self.store.save()
                        continue
                    if chosen is not act.candidate:
                        hourly = self.policy.expected_hourly_net_usd(chosen, pos.notional_usd, now=now)
                        chosen_desc = f"{chosen.coin}({chosen.long.exchange}/{chosen.short.exchange})"
                        self._log(
                            f"轮换备选：首选 {act.candidate.coin}"
                            f"({act.candidate.long.exchange}/{act.candidate.short.exchange}) 不可执行"
                            f"（{'; '.join(failures + [f'{c} 入场保护（{w}）' for c, w, _ in guards])}）；"
                            f"按净时薪改选 {chosen_desc}（约 ${hourly:.4f}/h），先平 {pos.coin} 再开新仓"
                        )
                    close_reason = act.reason
                    if chosen is not act.candidate:
                        close_reason = (f"{act.reason}；首选 {act.candidate.coin}"
                                        f"({act.candidate.long.exchange}/{act.candidate.short.exchange}) 不可执行，"
                                        f"改换备选 {chosen.coin}({chosen.long.exchange}/{chosen.short.exchange})")
                    rep_close = self._close(pos, now, close_reason)
                    reports.append(rep_close)
                    rot_new_id = ""
                    rep_open = None
                    if not self.store.halted and rep_close.closed:
                        rep_open = self._open(chosen, now, notional=self._current_notional())
                        reports.append(rep_open)
                        if rep_open.ok:
                            self.store.bump("rotations", now)
                            new_pos = self.store.positions[-1] if self.store.positions else None
                            rot_new_id = new_pos.id if new_pos is not None else ""
                    self._audit_event("ROTATION", {
                        "old_position_id": pos.id, "old_coin": pos.coin,
                        "new_position_id": rot_new_id, "new_coin": chosen.coin,
                        "first_choice_coin": act.candidate.coin if act.candidate is not None else "",
                        "reason": act.reason,
                        "hold_value_usd": act.hold_value_usd,
                        "arb_value_usd": act.arb_value_usd,
                        "hold_window_h": act.hold_window_h,
                        "hold_window_usd": act.hold_window_usd,
                        "switch_window_usd": act.switch_window_usd,
                        "advantage_usd": act.advantage_usd,
                        "min_advantage_usd": act.min_advantage_usd,
                        "old_closed": bool(rep_close.closed),
                        "new_opened": bool(rep_open.ok) if rep_open is not None else False,
                        "candidate": self._audit_opp(chosen, include_raw=True),
                    }, trade_id=pos.id)
            self.store.save()
            if self.store.halted:
                break

        self.store.save()
        self._log_status(now)
        return {"ts": now, "halted": self.store.halted, "actions": actions,
                "reports": reports, "kept": res.kept, "guard": guard,
                "state": self._runtime_state()}

    # ------------------------------------------------------------------ 模拟盘可交易性过滤
    def _filter_sandbox_tradable(self, opps: list[Opportunity], now: float) -> list[Opportunity]:
        """模拟盘下验证两腿在 demo/testnet 的 instrument() 可交易性，剔除不支持的候选。

        - 成功结果正缓存 SANDBOX_TRADABLE_CACHE_S；确定性不支持负缓存 SANDBOX_UNTRADABLE_CACHE_S；
        - 网络/限流等瞬时错误仅本轮跳过，不写缓存、不冷却；
        - 已持仓币种始终保留（由持仓维护/平仓流程处理）；
        - 仅模拟盘且存在实时（live）客户端时生效。
        """
        if not settings.SANDBOX or not any(getattr(c, "live", False) for c in self.clients.values()):
            return list(opps)
        if not opps:
            return list(opps)
        held = {p.coin.upper() for p in self.store.positions if p.status == "OPEN"}
        tr_cache_s = max(0.0, float(getattr(settings, "SANDBOX_TRADABLE_CACHE_S", 1800.0)))
        un_cache_s = max(0.0, float(getattr(settings, "SANDBOX_UNTRADABLE_CACHE_S", 1800.0)))
        kept: list[Opportunity] = []
        removed: list[dict[str, Any]] = []
        for o in opps:
            if o.coin.upper() in held:
                kept.append(o)
                continue
            failures: list[dict[str, str]] = []
            for ex, sym in ((o.long.exchange.lower(), o.long.symbol),
                            (o.short.exchange.lower(), o.short.symbol)):
                key = (ex, str(sym))
                cached = self._sandbox_tradability_cache.get(key)
                if cached is not None and cached[1] > now:
                    ok, _exp, _det, reason = cached
                    if not ok:
                        failures.append({"exchange": ex, "symbol": str(sym),
                                         "kind": "unsupported", "reason": reason})
                    continue
                if cached is not None:
                    self._sandbox_tradability_cache.pop(key, None)
                client = self.clients.get(ex)
                if client is None:
                    failures.append({"exchange": ex, "symbol": str(sym),
                                     "kind": "transient", "reason": "无该交易所客户端"})
                    continue
                try:
                    client.instrument(str(sym))
                except Exception as exc:  # noqa: BLE001
                    reason = str(exc) or type(exc).__name__
                    if _is_symbol_unsupported_error(reason):
                        self._sandbox_tradability_cache[key] = (
                            False, now + un_cache_s, True, reason[:300])
                        failures.append({"exchange": ex, "symbol": str(sym),
                                         "kind": "unsupported", "reason": reason[:300]})
                    else:
                        # 瞬时错误不写缓存、不冷却，仅本轮跳过
                        failures.append({"exchange": ex, "symbol": str(sym),
                                         "kind": "transient", "reason": reason[:300]})
                else:
                    self._sandbox_tradability_cache[key] = (True, now + tr_cache_s, True, "")
            if failures:
                first = failures[0]
                kind = ("unsupported" if any(f["kind"] == "unsupported" for f in failures)
                        else "transient")
                removed.append({
                    "coin": o.coin, "mode": o.mode,
                    "long_exchange": o.long.exchange, "long_symbol": o.long.symbol,
                    "short_exchange": o.short.exchange, "short_symbol": o.short.symbol,
                    "leg_exchange": first["exchange"], "leg_symbol": first["symbol"],
                    "kind": kind, "reason": first["reason"], "failures": failures,
                })
            else:
                kept.append(o)

        if removed:
            sig = tuple(sorted(
                (r["coin"], f["exchange"], f["symbol"], f["kind"], f["reason"])
                for r in removed for f in r["failures"]
            ))
            if sig != self._sandbox_filter_sig:
                det = [r for r in removed if r["kind"] == "unsupported"]
                tr = [r for r in removed if r["kind"] == "transient"]
                parts: list[str] = []
                if det:
                    parts.append("模拟盘不支持：" + "、".join(
                        f"{r['coin']}({f['exchange']} {f['symbol']}: {f['reason']})"
                        for r in det for f in r["failures"] if f["kind"] == "unsupported"))
                if tr:
                    parts.append("瞬时校验失败（本轮跳过、不缓存、不冷却）：" + "、".join(
                        f"{r['coin']}({f['exchange']} {f['symbol']}: {f['reason']})"
                        for r in tr for f in r["failures"]))
                self._log(
                    f"模拟盘可交易性过滤：剔除 {len(removed)}/{len(opps)} 个候选；"
                    + "；".join(parts)
                )
                self._audit_event("SANDBOX_TRADABILITY_FILTER", {
                    "total": len(opps), "kept": len(kept), "removed": removed,
                    "removed_coins": sorted({r["coin"] for r in removed}),
                    "cache_entries": len(self._sandbox_tradability_cache),
                })
            self._sandbox_filter_sig = sig
        else:
            if self._sandbox_filter_sig:
                self._log("模拟盘可交易性过滤：本轮无可交易性问题，过滤解除")
                self._audit_event("SANDBOX_TRADABILITY_FILTER", {
                    "total": len(opps), "kept": len(kept), "removed": [],
                    "removed_coins": [], "cleared": True,
                    "cache_entries": len(self._sandbox_tradability_cache),
                })
            self._sandbox_filter_sig = ()
        return kept

    def _filter_contract_type(self, opps: list[Opportunity], now: float) -> list[Opportunity]:
        """实时合约类型过滤：候选阶段即剔除 TradFi/股票/商品等非加密永续。

        - 仅当存在 live 客户端时生效；查询异常按本轮跳过（fail-closed），下轮重试，不写缓存/不冷却；
        - 已持仓币种保留（由持仓维护/平仓流程处理）；
        - 仅在剔除结果变化时写日志与审计（CONTRACT_TYPE_FILTER）。
        """
        if not any(getattr(c, "live", False) for c in self.clients.values()):
            return list(opps)
        if not opps:
            return list(opps)
        held = {p.coin.upper() for p in self.store.positions if p.status == "OPEN"}
        kept: list[Opportunity] = []
        removed: list[dict[str, str]] = []
        for o in opps:
            if o.coin.upper() in held:
                kept.append(o)
                continue
            why = check_contract_type(o, self.clients)
            if why:
                removed.append({
                    "coin": o.coin, "mode": o.mode,
                    "long_exchange": o.long.exchange, "long_symbol": o.long.symbol,
                    "short_exchange": o.short.exchange, "short_symbol": o.short.symbol,
                    "reason": why[:300],
                })
            else:
                kept.append(o)
        if removed:
            sig = tuple(sorted(
                (r["coin"], r["long_exchange"], r["long_symbol"],
                 r["short_exchange"], r["short_symbol"], r["reason"])
                for r in removed
            ))
            if sig != self._contract_type_filter_sig:
                parts = [f"{r['coin']}({r['long_exchange']}/{r['short_exchange']}: {r['reason']})"
                         for r in removed]
                self._log(
                    f"合约类型过滤：剔除 {len(removed)}/{len(opps)} 个非加密/不可校验候选；"
                    + "；".join(parts)
                )
                self._audit_event("CONTRACT_TYPE_FILTER", {
                    "total": len(opps), "kept": len(kept), "removed": removed,
                    "removed_coins": sorted({r["coin"] for r in removed}),
                })
            self._contract_type_filter_sig = sig
        else:
            if self._contract_type_filter_sig:
                self._log("合约类型过滤：本轮无非加密候选，过滤解除")
                self._audit_event("CONTRACT_TYPE_FILTER", {
                    "total": len(opps), "kept": len(kept), "removed": [],
                    "removed_coins": [], "cleared": True,
                })
            self._contract_type_filter_sig = ()
        return kept

    # ------------------------------------------------------------------ 价差收敛估计
    def _estimate_price_convergence(self, opps: list[Opportunity], now: float) -> None:
        """对接口价差排名前 PRICE_CONV_TOP_N 的可交易价差候选逐个做历史收敛估计。

        按跨腿价差降序取前 N 个（按腿缓存复用）；Top N 之外的价差候选保持
        conv_checked=False，策略在收敛模式下不会按未校验假设开仓。
        """
        if self.price_history is None or not getattr(self.policy, "price_convergence_enabled", False):
            return
        held = {p.coin.upper() for p in self.store.positions if p.status == "OPEN"}
        black_coins = {c.upper() for c in settings.ENTRY_BLACKLIST_COINS}
        black_syms = set(settings.ENTRY_BLACKLIST_SYMBOLS)
        pool: list[Opportunity] = []
        for o in opps:
            if o.mode != "price" or o.price_gap_pct is None or o.price_gap_pct <= 0:
                continue
            if (o.note or "").startswith("疑似"):
                continue
            if o.coin.upper() in held or o.coin.upper() in black_coins:
                continue
            if o.long.symbol.lower() in black_syms or o.short.symbol.lower() in black_syms:
                continue
            if self.store.in_cooldown(o.coin, now):
                continue
            if self.store.candidate_in_cooldown(o.coin, o.long.exchange, o.short.exchange, now):
                continue
            if getattr(self.policy, "price_require_positive_funding", False) and o.gap_8h_pct <= 0:
                continue
            pool.append(o)
        if not pool:
            return
        pool.sort(key=lambda o: float(o.price_gap_pct or 0.0), reverse=True)
        for rank, top in enumerate(pool[:self.price_conv_top_n], start=1):
            est = self.price_history.estimate(top)
            top.conv_checked = True
            top.conv_ok = bool(est.ok)
            top.conv_speed_pct_h = est.speed_pct_h
            top.conv_hours = est.hours
            top.conv_samples = int(est.samples or 0)
            top.conv_narrow_freq_pct = est.narrow_freq_pct
            top.conv_note = est.note
            top.conv_median_speed_pct_h = getattr(est, "median_speed_pct_h", None)
            top.conv_speed_std_pct_h = getattr(est, "speed_std_pct_h", None)
            top.conv_max_adverse_pct = getattr(est, "max_adverse_expansion_pct", None)
            top.conv_t_low_h = getattr(est, "t_low_h", None)
            top.conv_t_high_h = getattr(est, "t_high_h", None)
            top.conv_reliability = getattr(est, "reliability", "") or ""
            top.conv_reliability_note = getattr(est, "reliability_note", "") or ""
            legs = f"{top.coin} 多{top.long.exchange}/空{top.short.exchange}"
            pos_txt = f"接口价差第 {rank}/{len(pool)}"
            if est.ok:
                net = self.policy.expected_net_pct(top)
                ann = self.policy.annualized_net_pct(top)
                self._log(
                    f"价差收敛[{legs}] {pos_txt}（价差 {top.price_gap_pct:+.3f}%）：{est.note} | "
                    f"两腿资费 {top.gap_8h_pct:+.4f}%/8h 计入后净收益 {net:+.3f}%（年化 {ann:,.0f}%）"
                )
            else:
                self._log(
                    f"价差收敛[{legs}] {pos_txt}（价差 {top.price_gap_pct:+.3f}%）："
                    f"不达标 — {est.note}（fail-closed，放弃该价差候选；其余 Top N 候选继续校验）"
                )


    # ------------------------------------------------------------------ 资金费率尖峰检测（只记录/告警）
    def _detect_funding_spikes(self, opps: list[Opportunity], now: float) -> None:
        """对候选做 72h 资金费率历史异常检测并打风险标记；不改变排序/开仓规则。"""
        provider = self.funding_history
        if provider is None or not getattr(settings, "FUNDING_SPIKE_ENABLED", True):
            return
        top_n = max(1, int(getattr(settings, "FUNDING_SPIKE_TOP_N", 10)))
        groups: dict[str, list[Opportunity]] = {"funding": [], "price": []}
        for o in opps:
            groups.setdefault(o.mode or "funding", []).append(o)
        picked: list[Opportunity] = []
        for mode, items in groups.items():
            if not items:
                continue
            if mode == "price":
                items = sorted(items, key=lambda o: float(o.price_gap_pct or 0.0), reverse=True)
            else:
                items = sorted(items, key=lambda o: self._safe_annualized(o), reverse=True)
            picked.extend(items[:top_n])
        if not picked:
            return
        alert_on = bool(getattr(settings, "FUNDING_SPIKE_ALERT", True))
        repeat_s = max(0.0, float(getattr(settings, "FUNDING_SPIKE_ALERT_REPEAT_S", 21600.0)))
        rank = {"watch": 1, "spike": 2}
        state = self._spike_alert_state
        seen: set[str] = set()
        notify_items: list[tuple[str, str]] = []
        for o in picked:
            try:
                res = provider.analyze_opportunity(o, now=now)
            except Exception as exc:  # noqa: BLE001
                o.funding_spike_checked = True
                o.funding_spike_level = "insufficient"
                o.funding_spike_flags = [f"检测异常：{str(exc)[:120]}"]
                o.funding_spike_note = f"资金费尖峰检测异常：{str(exc)[:160]}"
                self._log(f"  ! 资金费尖峰检测异常 {o.coin}：{str(exc)[:120]}（仅记录，不影响排序/开仓）")
                continue
            o.funding_spike_checked = True
            o.funding_spike_level = str(res.get("level") or "")
            o.funding_spike_flags = list(res.get("flags") or [])
            z = res.get("robust_z")
            o.funding_spike_z = None if z is None else float(z)
            o.funding_spike_note = str(res.get("note") or "")
            o.funding_spike_legs = dict(res.get("legs") or {})
            level = o.funding_spike_level
            state_key = f"{o.mode}|{o.coin}|{o.long.exchange}|{o.short.exchange}"
            if level in ("watch", "spike"):
                seen.add(state_key)
                flags_txt = "；".join(o.funding_spike_flags) or "风险标记"
                tag = f"{'极端尖峰' if level == 'spike' else '需关注'}"
                text = f"资金费异常[{tag}] {o.coin} 多{o.long.exchange}/空{o.short.exchange}：{flags_txt}"
                self._log(
                    f"⚠ {text}（{o.funding_spike_note}；仅记录/告警，不改变排序与开仓规则）"
                )
                if alert_on:
                    prev = state.get(state_key)
                    escalated = prev is not None and rank[level] > rank.get(str(prev.get("level") or ""), 0)
                    last_ts = float(prev.get("last_ts") or 0.0) if prev is not None else 0.0
                    repeat_due = prev is not None and repeat_s > 0 and (now - last_ts) >= repeat_s
                    if prev is None or escalated or repeat_due:
                        notify_items.append((f"funding-spike-{o.coin}-{level}", text))
                        state[state_key] = {"level": level, "last_ts": now}
                    else:
                        # 持续异常状态未变化：保持首次/上次提醒时间，不刷屏；跨过 repeat_s 才再提醒
                        state[state_key] = {"level": level, "last_ts": last_ts}
                        self._log(f"  ↳ 资金费异常持续（状态未变化），本轮不重复提醒：{o.coin} {tag}")
            else:
                state.pop(state_key, None)
            self._audit_event("FUNDING_SPIKE", {
                "coin": o.coin, "mode": o.mode,
                "long_exchange": o.long.exchange, "short_exchange": o.short.exchange,
                "level": level, "flags": o.funding_spike_flags, "robust_z": o.funding_spike_z,
                "note": o.funding_spike_note, "legs": o.funding_spike_legs,
            }, trade_id="")
        # 清理长期未再进入候选 Top-N 的历史状态（避免字典无限增长，也不因短暂掉出而抖动重报）
        for k in [k for k, v in state.items()
                  if k not in seen and now - float(v.get("last_ts") or 0.0) > 86400.0]:
            state.pop(k, None)
        if notify_items:
            for alert_key, text in notify_items:
                try:
                    self.alerts.notify(text, key=alert_key, level="WARN")
                except Exception:  # noqa: BLE001
                    pass
            self._log(f"  资金费异常 {len(notify_items)} 项已记录告警/审计（QQ 静默）")

    def _safe_expected(self, o: Opportunity) -> float | None:
        try:
            return float(self.policy.expected_net_pct(o))
        except Exception:  # noqa: BLE001
            return None

    def _safe_annualized(self, o: Opportunity) -> float:
        try:
            return float(self.policy.annualized_net_pct(o))
        except Exception:  # noqa: BLE001
            return float(o.apr_pct or 0.0)

    def _audit_opp(self, o: Opportunity, *, include_raw: bool = False,
                   now: float | None = None) -> dict:
        t_ref = self._now() if now is None else float(now)
        try:
            cur_n = self._current_notional()
            cf = self.policy.funding_cashflow_metrics(
                o, now=t_ref, notional_usd=cur_n)
            rank_score = self.policy.ranking_score(
                o, now=t_ref, notional_usd=cur_n)
        except Exception:  # noqa: BLE001
            cf = {}
            rank_score = None
        d = {
            "coin": o.coin, "mode": o.mode, "source": o.source, "key": o.key,
            "long_exchange": o.long.exchange, "long_symbol": o.long.symbol,
            "short_exchange": o.short.exchange, "short_symbol": o.short.symbol,
            "long_price": o.long.price, "short_price": o.short.price,
            "long_mult": o.long.mult, "short_mult": o.short.mult,
            "long_rate_raw": o.long.funding_rate, "short_rate_raw": o.short.funding_rate,
            "long_rate_8h_pct": round(o.long.rate_8h_pct, 6),
            "short_rate_8h_pct": round(o.short.rate_8h_pct, 6),
            "long_interval_h": o.long.funding_interval_h,
            "short_interval_h": o.short.funding_interval_h,
            "long_next_ts": o.long.next_funding_ts, "short_next_ts": o.short.next_funding_ts,
            "gap_8h_pct": round(o.gap_8h_pct, 6), "apr_pct": round(o.apr_pct, 3),
            "price_gap_pct": o.price_gap_pct,
            "expected_net_pct": self._safe_expected(o),
            "annualized_net_pct": self._safe_annualized(o),
            "ranking_score": rank_score,
            "cashflow_ranking_source": cf.get("ranking_source"),
            "cashflow_score_1h_usd": cf.get("score_1h_usd"),
            "cashflow_ttf_s": cf.get("ttf_s"),
            "cashflow_next_funding_usd": cf.get("next_funding_usd"),
            "cashflow_roundtrip_friction_usd": cf.get("roundtrip_friction_usd"),
            "cashflow_effective_horizon_h": cf.get("effective_holding_hours"),
            "cashflow_effective_hourly_usd": cf.get("effective_hourly_cashflow_usd"),
            "cashflow_boost_applied": cf.get("boost_applied"),
            "cashflow_boosted_annualized_pct": cf.get("boosted_annualized_pct"),
            "cashflow_scheduled_funding_usd": cf.get("scheduled_funding_usd"),
            "realized_24h_pct": o.realized_24h_pct, "realized_7d_pct": o.realized_7d_pct,
            "realized_30d_pct": o.realized_30d_pct, "payback_h": o.payback_h,
            "transfer": o.transfer, "signal_ts": o.ts, "note": o.note,
            "conv_checked": o.conv_checked, "conv_ok": o.conv_ok,
            "conv_speed_pct_h": o.conv_speed_pct_h,
            "conv_hours": o.conv_hours, "conv_samples": o.conv_samples,
            "conv_narrow_freq_pct": o.conv_narrow_freq_pct,
            "conv_median_speed_pct_h": o.conv_median_speed_pct_h,
            "conv_speed_std_pct_h": o.conv_speed_std_pct_h,
            "conv_max_adverse_pct": o.conv_max_adverse_pct,
            "conv_t_low_h": o.conv_t_low_h, "conv_t_high_h": o.conv_t_high_h,
            "conv_reliability": o.conv_reliability,
            "conv_reliability_note": o.conv_reliability_note, "conv_note": o.conv_note,
            "funding_spike_checked": o.funding_spike_checked,
            "funding_spike_level": o.funding_spike_level,
            "funding_spike_flags": list(o.funding_spike_flags or []),
            "funding_spike_z": o.funding_spike_z,
            "funding_spike_note": o.funding_spike_note,
        }
        bd = getattr(o, "_basis_decision", None)
        if isinstance(bd, dict) and bd:
            d["basis_decision"] = {
                k: bd.get(k) for k in (
                    "available", "applied", "reason", "fallback", "horizon_key", "horizon_h",
                    "raw_expected_pnl_usd", "raw_forward_pnl_usd", "raw_source",
                    "adjusted_expected_pnl_usd", "credibility", "credibility_score",
                    "credibility_weight", "favorable_probability", "horizon_weight",
                    "tail_penalty_usd", "vol_penalty_usd", "sample_count", "min_samples",
                    "executable_available", "entry_source", "entry_spread", "current_spread",
                    "funding_net_usd", "expected_net_decision_usd", "gate_reason",
                    "target_horizon_h", "prediction_horizon_key", "prediction_horizon_h",
                    "prediction_horizons_used", "prediction_weights", "interpolation",
                    "prediction_plan", "prediction_as_of", "prediction_expires_at",
                    "prediction_age_s", "source_quote_ts", "prediction_stale_reason",
                    "raw_expected_basis_pnl_usd", "adjusted_expected_basis_pnl_usd",
                    "positive_allowed",
                ) if k in bd
            }
        if include_raw:
            d["raw"] = copy.deepcopy(o.raw or {})
        return d

    def _audit_candidates(self, opps: list[Opportunity], now: float) -> None:
        """每轮把原始候选、排序与期望收益写入 trade_events.jsonl。"""
        if self.ledger is None:
            return
        top_n = max(1, int(getattr(settings, "AUDIT_TOP_N", 20)))
        raw_n = max(0, int(getattr(settings, "AUDIT_RAW_TOP_N", 10)))
        funding = sorted([o for o in opps if (o.mode or "funding") == "funding"],
                         key=self._safe_annualized, reverse=True)
        cur_n = self._current_notional()
        funding_cashflow = sorted(
            [o for o in opps if (o.mode or "funding") == "funding"],
            key=lambda o: self.policy.ranking_score(
                o, now=now, notional_usd=cur_n),
            reverse=True)
        price_by_gap = sorted([o for o in opps if o.mode == "price"],
                              key=lambda o: float(o.price_gap_pct or 0.0), reverse=True)
        price_by_annual = sorted([o for o in opps if o.mode == "price"],
                                 key=self._safe_annualized, reverse=True)
        raw_keys: set[tuple] = set()
        for o in funding[:raw_n] + price_by_gap[:raw_n]:
            raw_keys.add((o.mode, o.coin.upper(), o.long.exchange, o.long.symbol,
                          o.short.exchange, o.short.symbol))

        def _ranked(items: list[Opportunity], limit: int) -> list[dict]:
            out = []
            for i, o in enumerate(items[:limit], 1):
                d = self._audit_opp(o, include_raw=(
                    (o.mode, o.coin.upper(), o.long.exchange, o.long.symbol,
                     o.short.exchange, o.short.symbol) in raw_keys), now=now)
                d["rank"] = i
                out.append(d)
            return out

        data = {
            "count": len(opps), "notional_usd": cur_n,
            "horizon_h": self.policy.horizon_h,
            "fee_bps": dict(self.fee_bps),
            "funding_ranked": _ranked(funding, top_n),
            "funding_cashflow_ranked": _ranked(funding_cashflow, top_n),
            "price_gap_ranked": _ranked(price_by_gap, top_n),
            "price_annual_ranked": _ranked(price_by_annual, top_n),
        }
        self._audit_event("CANDIDATE_SNAPSHOT", data)

    def _decision_basis_meta_for_audit(self, act: Action, positions: list[Position],
                                       now: float) -> dict:
        pos = next((p for p in positions if act.position_id and p.id == act.position_id), None)
        if pos is None and act.coin:
            pos = next((p for p in positions if p.coin.upper() == act.coin.upper()), None)
        try:
            if pos is not None:
                return self.policy.basis_action_meta(pos, now=now, opp=act.candidate)
            if act.candidate is not None:
                bd = getattr(act.candidate, "_basis_decision", None)
                if isinstance(bd, dict):
                    return self.policy._basis_decision_meta(bd)
        except Exception:  # noqa: BLE001
            pass
        return {}

    def _audit_decisions(self, actions: list[Action], positions: list[Position], now: float) -> None:
        if self.ledger is None:
            return
        rows = []
        for act in actions:
            rows.append({
                "type": act.type, "reason": act.reason, "coin": act.coin,
                "position_id": act.position_id,
                "live_apr_pct": act.live_apr_pct, "gain_pct": act.gain_pct,
                "cost_pct": act.cost_pct,
                "remaining_spread_usd": act.remaining_spread_usd,
                "next_funding_usd": act.next_funding_usd,
                "hold_value_usd": act.hold_value_usd, "arb_value_usd": act.arb_value_usd,
                "current_hourly_usd": act.current_hourly_usd,
                "best_hourly_usd": act.best_hourly_usd,
                "hold_window_h": act.hold_window_h,
                "hold_window_usd": act.hold_window_usd,
                "switch_window_usd": act.switch_window_usd,
                "advantage_usd": act.advantage_usd, "advantage_pct": act.advantage_pct,
                "min_advantage_usd": act.min_advantage_usd,
                "hold_basis_usd": act.hold_basis_usd, "switch_basis_usd": act.switch_basis_usd,
                "hold_funding_usd": act.hold_funding_usd, "hold_exit_cost_usd": act.hold_exit_cost_usd,
                "basis_meta": (act.basis_meta if isinstance(act.basis_meta, dict) and act.basis_meta
                               else self._decision_basis_meta_for_audit(act, positions, now)),
                "candidate": (self._audit_opp(act.candidate, include_raw=True)
                              if act.candidate is not None else None),
                "fallback_coins": [c.coin for c in (act.fallback_candidates or [])],
            })
        self._audit_event("DECISION", {
            "state": self._runtime_state(),
            "positions": [{"id": p.id, "coin": p.coin, "mode": p.mode} for p in positions],
            "actions": rows,
        })

    # ------------------------------------------------------------------ 结算流水校准
    def _income_sync_retry(self, ev: dict, now: float, why: str, *, exchange: str,
                           symbol: str, position_id: str, context: str = "open") -> None:
        retry_s = max(0.0, float(getattr(settings, "FUNDING_INCOME_SYNC_RETRY_S", 60.0)))
        max_attempts = max(1, int(getattr(settings, "FUNDING_INCOME_SYNC_MAX_ATTEMPTS", 10)))
        attempts = int(ev.get("history_sync_attempts") or 0) + 1
        ev["history_sync_attempts"] = attempts
        ev["history_sync_last_error"] = str(why)[:160]
        if attempts >= max_attempts:
            ev["history_sync_status"] = "failed"
            self._audit_event("FUNDING_INCOME_SYNC", {
                "position_id": position_id, "exchange": exchange, "symbol": symbol,
                "side": ev.get("side"), "settled_ts": ev.get("ts"),
                "status": "failed_keep_estimate", "attempts": attempts,
                "estimated_usd": ev.get("estimated_usd", ev.get("actual_usd")),
                "reason": str(why)[:160], "source": "exchange_income_history",
            }, trade_id=position_id)
            self._log(
                f"  ! 资金费真实流水校准失败（{exchange} {symbol} 结算 {ev.get('ts')}）："
                f"{why}；已重试 {attempts} 次，保留估算值 ${float(ev.get('actual_usd') or 0.0):+.4f}"
            )
            return
        ev["history_sync_next_ts"] = round(float(now) + retry_s, 3)
        self._log(
            f"  ! 资金费真实流水暂不可用（{exchange} {symbol}）：{why}；"
            f"保留估算值，{retry_s:g}s 后重试（{attempts}/{max_attempts}）"
        )

    def _apply_closed_income_calibration(self, item: dict, ev: dict, delta: float) -> None:
        """已平仓仓位的结算事件拿到真实流水后，校准累计账本与该笔成交记录。"""
        trade_id = str(item.get("trade_id") or ev.get("position_id") or "")
        trade = None
        for t in getattr(self.store, "trades", []) or []:
            if str(t.get("id") or "") == trade_id:
                trade = t
                break
        self.store.funding_usd += delta
        self.store.realized_usd += delta
        if trade is not None:
            trade["funding_est_usd"] = round(float(trade.get("funding_est_usd") or 0.0) + delta, 5)
            trade["realized_funding_pnl_usd"] = round(
                float(trade.get("realized_funding_pnl_usd") or 0.0) + delta, 5)
            trade["total_est_usd"] = round(float(trade.get("total_est_usd") or 0.0) + delta, 5)
            trade["final_net_usd"] = round(float(trade.get("final_net_usd") or 0.0) + delta, 5)
            if trade.get("final_net_pct_on_notional") is not None:
                notional = float(trade.get("notional_usd") or 0.0)
                if notional > 0:
                    trade["final_net_pct_on_notional"] = round(
                        float(trade["final_net_usd"]) / notional * 100.0, 5)
            trade["funding_used_in_total_usd"] = round(
                float(trade.get("funding_used_in_total_usd") or 0.0) + delta, 5)
            legs = list(trade.get("funding_settlements") or [])
            settled_ts = float(ev.get("ts") or 0.0)
            for i, leg in enumerate(legs):
                if (isinstance(leg, dict) and leg.get("exchange") == ev.get("exchange")
                        and leg.get("side") == ev.get("side")
                        and abs(float(leg.get("ts") or 0.0) - settled_ts) <= 1.0):
                    legs[i] = dict(ev)
                    break
            else:
                legs.append(dict(ev))
            trade["funding_settlements"] = legs
            summary = summarize_settlements(legs)
            trade["funding_settlements_summary"] = summary
            trade["funding_observed_usd"] = summary.get("actual_usd")
            trade["funding_predicted_usd"] = summary.get("predicted_usd")
            trade["funding_settlements_count"] = summary.get("count")
            trade["actual_funding_income_usd"] = summary.get("income_usd")
            trade["actual_funding_expense_usd"] = summary.get("expense_usd")
            trade["actual_funding_net_usd"] = summary.get("actual_usd")

    def _sync_funding_income(self, now: float) -> list[dict]:
        """结算点前进后延迟 1~2 分钟拉取真实资金费流水，校准估算并写入审计链。

        仅在已登记的 pending 结算事件到期时触发；每个事件成功后标记 synced，不重复校准。
        纸面/不支持接口的客户端直接标记 unsupported 保留估算；查询失败保留估算并有限重试。
        """
        if not bool(getattr(settings, "FUNDING_INCOME_SYNC_ENABLED", True)):
            return []
        tol = max(0.0, float(getattr(settings, "FUNDING_INCOME_SYNC_MATCH_TOL_S", 900.0)))
        done: list[dict] = []
        used: set = set()

        def client_for(exchange: str):
            c = self.clients.get(str(exchange or "").lower())
            if c is None:
                c = self.clients.get(str(exchange or ""))
            return c

        def sync_event(ev: dict, *, exchange: str, symbol: str, position_id: str,
                       context: str, on_applied) -> None:
            if ev.get("history_sync_status") != "pending":
                return
            if now < float(ev.get("history_sync_next_ts") or ev.get("history_sync_due_ts") or 0.0):
                return
            client = client_for(exchange)
            method = getattr(client, "funding_income_history", None)
            if client is None or not getattr(client, "live", False) or method is None:
                ev["history_sync_status"] = "unsupported"
                return
            settled_ts = float(ev.get("ts") or 0.0)
            start_ts = max(0.0, settled_ts - tol)
            end_ts = max(float(now), settled_ts) + 60.0
            try:
                rows = method(symbol, start_ts, end_ts, limit=100)
            except Exception as exc:  # noqa: BLE001
                self._income_sync_retry(ev, now, f"接口异常:{exc}", exchange=exchange,
                                        symbol=symbol, position_id=position_id, context=context)
                return
            if rows is None:
                ev["history_sync_status"] = "unsupported"
                return
            matched = match_income_record(rows, settled_ts=settled_ts, tol_s=tol, used=used)
            if matched is None:
                self._income_sync_retry(ev, now, "流水未出账或未匹配到结算点", exchange=exchange,
                                        symbol=symbol, position_id=position_id, context=context)
                return
            rec, key, diff_s = matched
            used.add(key)
            delta = apply_actual_income(
                ev, float(rec.get("income") or 0.0),
                income_ts=float(rec.get("ts") or 0.0),
                income_id=str(rec.get("income_id") or ""), now=now)
            on_applied(delta)
            payload = {
                "position_id": position_id, "exchange": exchange, "symbol": symbol,
                "side": ev.get("side"), "settled_ts": settled_ts,
                "status": "synced", "basis": "exchange_income_history",
                "source": ev.get("source"),
                "estimated_usd": ev.get("estimated_usd"),
                "actual_usd": ev.get("actual_usd"),
                "predicted_usd": ev.get("predicted_usd"),
                "diff_usd": ev.get("diff_usd"),
                "calibration_delta_usd": round(delta, 6),
                "income_ts": ev.get("income_ts"), "income_id": ev.get("income_id"),
                "match_diff_s": round(float(diff_s), 3),
                "ledger_scope": "position_funding_est" if context == "open" else "closed_store_ledger",
                "attempts": int(ev.get("history_sync_attempts") or 0) + 1,
                "raw_type": str(rec.get("type") or ""),
            }
            self._audit_event("FUNDING_INCOME_SYNC", payload, trade_id=position_id)
            self._log(
                f"  资金费真实流水校准 {position_id} {ev.get('side')}腿 {exchange} {symbol}："
                f"估算 ${float(ev.get('estimated_usd') or 0.0):+.4f} → 实际 "
                f"${float(ev.get('actual_usd') or 0.0):+.4f}（校准差额 ${delta:+.4f}，"
                f"流水时间差 {diff_s:.1f}s，来源 {ev.get('source')}）"
            )
            done.append(payload)

        # 未平仓：事件挂在 pos.cashflow_settlements 上，差额直接校准 pos.funding_est_usd
        for pos in list(getattr(self.store, "positions", []) or []):
            settlements = getattr(pos, "cashflow_settlements", None)
            if not isinstance(settlements, list):
                continue
            for ev in settlements:
                if not isinstance(ev, dict):
                    continue
                side = str(ev.get("side") or "")
                if side == "long":
                    exchange, symbol = pos.long_exchange, pos.long_symbol
                elif side == "short":
                    exchange, symbol = pos.short_exchange, pos.short_symbol
                else:
                    continue

                def _apply_open(delta: float, _pos=pos) -> None:
                    _pos.funding_est_usd += delta

                sync_event(ev, exchange=exchange, symbol=symbol, position_id=pos.id,
                           context="open", on_applied=_apply_open)

        # 已平仓：结算后 1~2 分钟内部位已关闭的，差额直接校准累计账本与成交记录
        pending = getattr(self.store, "pending_income_sync", None)
        if isinstance(pending, list):
            keep: list[dict] = []
            changed = False
            for item in pending:
                if not isinstance(item, dict) or not isinstance(item.get("event"), dict):
                    changed = True
                    continue
                ev = item["event"]
                if ev.get("history_sync_status") != "pending":
                    changed = True
                    continue
                exchange = str(item.get("exchange") or ev.get("exchange") or "")
                symbol = str(item.get("symbol") or "")
                trade_id = str(item.get("trade_id") or "")
                applied = {"done": False}

                def _apply_closed(delta: float, _item=item, _ev=ev, _flag=applied) -> None:
                    self._apply_closed_income_calibration(_item, _ev, delta)
                    _flag["done"] = True

                sync_event(ev, exchange=exchange, symbol=symbol, position_id=trade_id,
                           context="closed", on_applied=_apply_closed)
                if applied["done"] or ev.get("history_sync_status") in ("failed", "unsupported"):
                    changed = True  # 已校准/终态：从待同步队列移除（保留估算）或删除已应用项
                    continue
                keep.append(item)
            if changed:
                self.store.pending_income_sync = keep
        return done

    # ------------------------------------------------------------------ 盯市
    def _refresh_positions(self, now: float) -> None:
        positions = [p for p in self.store.positions if p.status == "OPEN"]
        if not positions:
            return
        fetcher = getattr(self.source, "fetch_pair_quotes", None)
        if fetcher is None:
            self._log("  ! 当前信号源不支持 fetch_pair_quotes，持仓无法盯市（本轮跳过仓位决策）")
            for pos in positions:
                pos.last_quote_ts = 0.0
            return
        coins = sorted({p.coin for p in positions})
        try:
            quotes = fetcher(coins)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 持仓报价拉取失败：{exc}（本轮跳过仓位决策）")
            for pos in positions:
                pos.last_quote_ts = 0.0
            return

        for pos in positions:
            pq = match_pair_quote(quotes.get(pos.coin) or [], pos.long_exchange, pos.short_exchange)
            if pq is None:
                self._log(f"  ! {pos.coin} 未取到 {pos.long_exchange}/{pos.short_exchange} 的实时报价，本轮跳过该仓位")
                pos.last_quote_ts = 0.0
                continue
            ll = pq.legs[pos.long_exchange.lower()]
            sl = pq.legs[pos.short_exchange.lower()]
            if getattr(pos, "cost_model", 1) < 2 or pos.entry_cost_pct <= 0:
                # 旧状态迁移：开仓成本只算交易成本（两腿 taker + 滑点），基差单列不计入成本
                old_cost = pos.entry_cost_pct
                pos.entry_cost_pct = trade_cost_pct(pos.long_exchange, pos.short_exchange,
                                                    self.fee_bps, self.policy.slippage_bps)
                pos.cost_model = 2
                self._log(
                    f"  i {pos.coin} 成本口径迁移：开仓成本 {old_cost:.3f}% → "
                    f"{pos.entry_cost_pct:.3f}%（仅taker+滑点；基差不计入成本，单列浮盈亏）"
                )
            old_iv_l = pos.funding_interval_long_h
            old_iv_s = pos.funding_interval_short_h
            if pos.entry_funding_interval_long_h <= 0:
                pos.entry_funding_interval_long_h = float(old_iv_l or 8.0)
            if pos.entry_funding_interval_short_h <= 0:
                pos.entry_funding_interval_short_h = float(old_iv_s or 8.0)
            new_iv_l = float(ll.funding_interval_h or old_iv_l or 8.0)
            new_iv_s = float(sl.funding_interval_h or old_iv_s or 8.0)
            settled_events: list[dict] = []
            if ll.next_funding_ts:
                new_ts_l = float(ll.next_funding_ts)
                if pos.next_funding_long_ts > 0:
                    if new_ts_l > pos.next_funding_long_ts + 1.0:
                        settled_ts_l = pos.next_funding_long_ts
                        prev_rate_l = (pos.last_long_rate_8h_pct
                                       if pos.last_long_rate_8h_pct is not None else ll.rate_8h_pct)
                        settled_events.append(record_settlement(
                            pos, side="long", exchange=pos.long_exchange,
                            settled_ts=settled_ts_l, interval_h=old_iv_l,
                            rate_8h_pct=float(prev_rate_l), notional_usd=pos.notional_usd,
                            detected_ts=now))
                        pos.last_settlement_long_ts = max(pos.last_settlement_long_ts,
                                                          pos.next_funding_long_ts)
                elif pos.last_settlement_long_ts <= 0:
                    # 旧版状态没有 next_funding_*：按当前周期反推最近一次已发生的结算
                    prev_l = new_ts_l - new_iv_l * 3600.0
                    if pos.entry_ts - 1.0 <= prev_l <= now + 1.0:
                        pos.last_settlement_long_ts = prev_l
                pos.next_funding_long_ts = new_ts_l
            if sl.next_funding_ts:
                new_ts_s = float(sl.next_funding_ts)
                if pos.next_funding_short_ts > 0:
                    if new_ts_s > pos.next_funding_short_ts + 1.0:
                        settled_ts_s = pos.next_funding_short_ts
                        prev_rate_s = (pos.last_short_rate_8h_pct
                                       if pos.last_short_rate_8h_pct is not None else sl.rate_8h_pct)
                        settled_events.append(record_settlement(
                            pos, side="short", exchange=pos.short_exchange,
                            settled_ts=settled_ts_s, interval_h=old_iv_s,
                            rate_8h_pct=float(prev_rate_s), notional_usd=pos.notional_usd,
                            detected_ts=now))
                        pos.last_settlement_short_ts = max(pos.last_settlement_short_ts,
                                                           pos.next_funding_short_ts)
                elif pos.last_settlement_short_ts <= 0:
                    prev_s = new_ts_s - new_iv_s * 3600.0
                    if pos.entry_ts - 1.0 <= prev_s <= now + 1.0:
                        pos.last_settlement_short_ts = prev_s
                pos.next_funding_short_ts = new_ts_s
            pos.funding_interval_long_h = new_iv_l
            pos.funding_interval_short_h = new_iv_s
            iv_changes: list[str] = []
            if abs(new_iv_l - old_iv_l) > 1e-6:
                iv_changes.append(f"多腿 {pos.long_exchange} {old_iv_l:g}h → {new_iv_l:g}h")
            if abs(new_iv_s - old_iv_s) > 1e-6:
                iv_changes.append(f"空腿 {pos.short_exchange} {old_iv_s:g}h → {new_iv_s:g}h")
            if iv_changes:
                note = "；".join(iv_changes)
                if pos.interval_changed_ts <= 0:
                    pos.interval_changed_ts = now
                    pos.interval_change_note = note
                exit_on_iv = bool(getattr(self.policy, "exit_on_interval_change", False))
                tail = "将按规则退出重估" if exit_on_iv else "默认仅记录，继续按实时 APR / 风控评估"
                self._log(f"  ! {pos.coin} 结算周期变化：{note}"
                          f"（APR 已按新周期折算；{tail}）")
            gap = sl.rate_8h_pct - ll.rate_8h_pct
            apr = gap * 3.0 * 365.0

            # 用上一轮的费率差累计本段间隔的预估资费（模拟实收）
            prev_ts = pos.funding_accrued_until or pos.entry_ts
            dt_h = min(max(0.0, now - prev_ts) / 3600.0, 24.0)   # 超过 24h 视为休眠，不补记
            if dt_h > 0:
                pos.funding_est_usd += (pos.last_gap_8h_pct / 100.0) * pos.notional_usd * dt_h / 8.0
            pos.funding_accrued_until = now
            pos.last_gap_8h_pct = gap
            pos.last_apr_pct = apr
            pos.last_long_rate_8h_pct = ll.rate_8h_pct
            pos.last_short_rate_8h_pct = sl.rate_8h_pct
            pos.funding_hourly_usd = funding_hourly_usd(ll.rate_8h_pct, sl.rate_8h_pct,
                                                        pos.notional_usd)
            pos.next_funding_income_usd = next_funding_income_usd(
                long_rate_8h_pct=ll.rate_8h_pct,
                short_rate_8h_pct=sl.rate_8h_pct,
                notional_usd=pos.notional_usd,
                long_next_ts=pos.next_funding_long_ts,
                short_next_ts=pos.next_funding_short_ts,
                long_interval_h=pos.funding_interval_long_h,
                short_interval_h=pos.funding_interval_short_h,
                now=now,
            )
            # 资金费逐笔现金流预测（6/12/24h；仅展示/审计，不参与任何决策）
            forecast = simulate_position_cashflow(pos, now, tuple(settings.CASHFLOW_HORIZONS_H))
            summary = summarize_settlements(pos.cashflow_settlements)
            if summary.get("count"):
                forecast["settlements_summary"] = summary
            pos.cashflow_forecast = forecast
            sig = json.dumps({
                "inputs": forecast.get("inputs"),
                "horizons": {k: {kk: vv for kk, vv in v.items() if kk != "events"}
                             for k, v in (forecast.get("horizons") or {}).items()},
                "n_events": {k: len(v.get("events") or [])
                             for k, v in (forecast.get("horizons") or {}).items()},
                "settlements": summary,
            }, sort_keys=True, ensure_ascii=False, default=str)
            if self._cashflow_sig.get(pos.id) != sig:
                self._cashflow_sig[pos.id] = sig
                self._audit_event("CASHFLOW_FORECAST", {
                    "position_id": pos.id, "coin": pos.coin,
                    "forecast": forecast, "settlements_summary": summary,
                    "note": "第一阶段仅展示/审计，不参与开仓/轮换决策",
                }, trade_id=pos.id)
            income_delay = max(0.0, float(getattr(settings, "FUNDING_INCOME_SYNC_DELAY_S", 90.0)))
            income_sync_on = bool(getattr(settings, "FUNDING_INCOME_SYNC_ENABLED", True))
            for ev in settled_events:
                if income_sync_on:
                    schedule_income_sync(ev, now=now, delay_s=income_delay)
                self._audit_event("FUNDING_SETTLEMENT", {
                    "position_id": pos.id, "coin": pos.coin, **ev,
                }, trade_id=pos.id)
                pred_txt = ("无对应预测" if ev.get("predicted_usd") is None
                            else f"预测 ${ev['predicted_usd']:+.4f}，差异 ${ev['diff_usd']:+.4f}")
                tail = (f"实际流水将于 {income_delay:g}s 后拉取校准" if income_sync_on
                        else "流水同步已关闭，仅保留估算")
                self._log(
                    f"  资金费结算观测 {pos.coin} {'多' if ev['side'] == 'long' else '空'}腿 "
                    f"{ev['exchange']}：{ev['actual_usd']:+.4f} USD（{pred_txt}；"
                    f"来源 {ev['source']}；{tail}）"
                )
            pos.last_quote_ts = now
            if pos.mode == "price":
                pos.low_apr_streak = pos.low_apr_streak + 1 if apr < self.policy.exit_min_apr else 0
                if price_carry_gone(apr, gap, getattr(self.policy, "price_exit_min_apr", 0.0),
                                    entry_gap_8h_pct=pos.entry_gap_8h_pct,
                                    neg_carry_worsen_pct=getattr(
                                        self.policy, "price_neg_carry_worsen_exit_pct", 1.0)):
                    pos.price_low_funding_streak += 1
                else:
                    pos.price_low_funding_streak = 0
            else:
                fwd_net = funding_forward_net_pct(
                    pos, self.policy.horizon_h, self.policy.fee_bps, self.policy.slippage_bps)
                pos.low_apr_streak = (
                    pos.low_apr_streak + 1
                    if funding_carry_gone(apr, gap, self.policy.exit_min_apr, fwd_net) else 0)
                pos.funding_flip_streak = (
                    int(getattr(pos, "funding_flip_streak", 0) or 0) + 1 if gap <= 0.0 else 0)
            price_gap = None
            basis_pnl = None
            if ll.price and sl.price and ll.price > 0 and sl.price > 0:
                lp = ll.price / (ll.mult or 1.0)
                sp = sl.price / (sl.mult or 1.0)
                price_gap = (sp - lp) / lp * 100.0
                pos.last_price_gap_pct = price_gap
                pos.last_spread_profit_usd = (sp - lp) * pos.qty
                base_l_pos = pos.qty_long_base or pos.qty or abs(pos.qty_long)
                base_s_pos = pos.qty_short_base or pos.qty or abs(pos.qty_short)
                if (pos.entry_price_long > 0 and pos.entry_price_short > 0
                        and base_l_pos > 0 and base_s_pos > 0):
                    basis_pnl = ((lp - pos.entry_price_long) * base_l_pos
                                 + (pos.entry_price_short - sp) * base_s_pos)
                    pos.last_basis_pnl_usd = basis_pnl
            if basis_pnl is None and price_gap is not None:
                entry_gap_pos = position_entry_price_gap_pct(pos)
                if entry_gap_pos is not None:
                    basis_pnl = basis_pnl_usd(entry_gap_pos, price_gap, pos.notional_usd)
                    pos.last_basis_pnl_usd = basis_pnl

            if ll.price:
                self._sync_mark(pos.long_exchange, pos.long_symbol, ll.price)
            if sl.price:
                self._sync_mark(pos.short_exchange, pos.short_symbol, sl.price)
            gap_txt = "" if price_gap is None else f" | 盘口价差 {price_gap:+.3f}%"
            basis_txt = ("" if basis_pnl is None
                         else f" | 基差浮盈亏(相对入场) ${basis_pnl:+.3f}（未实现，不计入成本）")
            mode_txt = "价差" if pos.mode == "price" else "资费"
            spread_profit_txt = (f" | 价差剩余面值 ${pos.last_spread_profit_usd:+.2f}"
                                 if pos.mode == "price" and pos.last_spread_profit_usd is not None else "")
            cashflow_txt = ""
            if getattr(settings, "CASHFLOW_LOG", True) and pos.cashflow_forecast:
                cashflow_txt = f" | 现金流预测 {format_cashflow_line(pos.cashflow_forecast)}"
            self._log(
                f"盯市 {pos.coin}[{mode_txt}]：gap {gap:+.4f}%/8h → APR {apr:,.0f}%{gap_txt} | "
                f"多@{pos.long_exchange} {ll.price}（{ll.rate_8h_pct:+.4f}%/8h） "
                f"空@{pos.short_exchange} {sl.price}（{sl.rate_8h_pct:+.4f}%/8h） | "
                f"时薪 ${pos.funding_hourly_usd:+.4f}/h 下一笔资费 ${pos.next_funding_income_usd:+.4f}"
                f"{spread_profit_txt}{basis_txt} | 累计预估资费 ${pos.funding_est_usd:+.4f}{cashflow_txt}"
            )
            try:
                if ll.price and sl.price and ll.price > 0 and sl.price > 0:
                    obs_pm_l = float(pos.price_mult_long or ll.mult or 1.0) or 1.0
                    obs_pm_s = float(pos.price_mult_short or sl.mult or 1.0) or 1.0
                    try:
                        budget = max(1.0, min(5.0, float(getattr(settings, "BASIS_DECISION_BUDGET_S", 8.0))))
                    except Exception:  # noqa: BLE001
                        budget = 5.0
                    self._basis_update_position(
                        pos, now,
                        price_long_coin=float(ll.price) / obs_pm_l,
                        price_short_coin=float(sl.price) / obs_pm_s,
                        source="pair_quote_mark",
                        source_quote_ts=float(getattr(pq, "ts", 0.0) or now),
                        deadline=time.monotonic() + budget,
                    )
                else:
                    self._mark_position_basis_refresh_failed(pos, now, "missing_quote")
            except Exception as exc:  # noqa: BLE001
                self._mark_position_basis_refresh_failed(pos, now, f"exception:{str(exc)[:100]}")

    # ------------------------------------------------------------------ 实时费率档
    def _refresh_fees(self, opps: list[Opportunity], now: float) -> None:
        """走交易所接口拿真实 taker 费率档（bps），失败/不支持则保留配置值；按 TTL 刷新。"""
        if self._fee_ts and (now - self._fee_ts) < settings.FEE_REFRESH_S:
            return
        wanted: dict[str, str] = {}
        for o in opps:
            wanted.setdefault(o.long.exchange.lower(), o.long.symbol)
            wanted.setdefault(o.short.exchange.lower(), o.short.symbol)
        for p in self.store.positions:
            wanted.setdefault(p.long_exchange.lower(), p.long_symbol)
            wanted.setdefault(p.short_exchange.lower(), p.short_symbol)
        if not wanted:
            return
        self._fee_ts = now
        changed: list[str] = []
        for ex, sym in wanted.items():
            client = self.clients.get(ex)
            fn = getattr(client, "fee_bps", None)
            if client is None or fn is None:
                continue
            try:
                bps = fn(sym)
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! {ex} 费率档查询失败：{exc}")
                continue
            if not bps or float(bps) <= 0:
                continue
            bps = round(float(bps), 4)
            old = self.fee_bps.get(ex)
            if old is None or abs(bps - float(old)) > 1e-6:
                self.fee_bps[ex] = bps
                changed.append(f"{ex} {('?' if old is None else f'{old:g}')}→{bps:g}bps")
        if changed:
            self.listener.fee_bps = self.fee_bps
            self.policy.fee_bps = self.fee_bps
            self._log("实时费率档更新：" + "，".join(changed))

    @staticmethod
    def _check_quote_freshness(legs: list[tuple[str, str]], metas: dict[str, dict],
                               now_wall: float | None = None) -> str:
        """盘口数据年龄与两腿交易所时间戳偏差检查；返回空串=通过。"""
        return check_quote_freshness(legs, metas, now_wall)

    # ------------------------------------------------------------------ 开仓前检查
    def _preflight(self, cand: Opportunity, notional: float,
                   released_margin_usd: dict[str, float] | None = None) -> str:
        """开仓前实时复验（fail-closed）：只读市场/数据质量检查 → 固定 6x 余额校验 → 设杠杆。

        released_margin_usd 仅用于轮换前预检：预计平掉旧仓后各交易所会释放的保证金。
        返回空串=通过。
        """
        why, ctx = self._preflight_market(cand, notional)
        if why:
            return why
        if bool(getattr(settings, "ENTRY_LIVE_GATE_ENABLED", True)):
            why_live, _info = self._live_derivatives_gate(cand, notional, ctx)
            if why_live:
                return why_live
        legs = [(cand.long.exchange.lower(), cand.long.symbol),
                (cand.short.exchange.lower(), cand.short.symbol)]
        extra_map = {str(k).lower(): float(v) for k, v in (released_margin_usd or {}).items()}
        exec_lev, lev_err = self._resolve_open_leverage(legs, notional, extra_map)
        if lev_err:
            return lev_err
        for ex, sym in legs:
            try:
                ok = self.clients[ex].set_leverage(sym, exec_lev)
            except Exception as exc:  # noqa: BLE001
                ok = False
                self._log(f"  ! {ex} 设置杠杆异常：{exc}")
            if not ok:
                return f"{ex} 设置 {exec_lev:g}x 杠杆失败"
        self._pending_leverages[cand.coin] = exec_lev
        return ""

    def _preflight_market(self, cand: Opportunity, notional: float) -> tuple[str, dict]:
        """只读盘口/数据质量/实时价差/深度复验；转账前实时 gate 与开仓前 fail-closed 复验共用。"""
        ctx: dict = {"live_spread": None, "live_expected": None, "friction_pct": None}
        if cand.coin.lower() in set(settings.ENTRY_BLACKLIST_COINS):
            return f"{cand.coin} 在手动币种黑名单 ENTRY_BLACKLIST_COINS 中", ctx
        legs = [(cand.long.exchange.lower(), cand.long.symbol),
                (cand.short.exchange.lower(), cand.short.symbol)]
        if any(sym.lower() in settings.ENTRY_BLACKLIST_SYMBOLS for _ex, sym in legs):
            return f"{cand.coin} 合约在手动黑名单 ENTRY_BLACKLIST_SYMBOLS 中", ctx
        for ex, _sym in legs:
            client = self.clients.get(ex)
            if client is None:
                return f"没有 {ex} 的客户端", ctx
            try:
                ok, msg = client.ping()
            except Exception as exc:  # noqa: BLE001
                ok, msg = False, str(exc)
            if not ok:
                return f"{ex} 接口不通：{msg}", ctx

        # ---------- 实时盘口（缺失时按 ENTRY_REQUIRE_BOOK fail-closed） ----------
        books: dict[str, tuple[float, float]] = {}
        quote_metas: dict[str, dict] = {}
        for ex, sym in legs:
            try:
                ba = self.clients[ex].best_bid_ask(sym)
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! {ex} {sym} 盘口查询异常：{exc}")
                ba = None
            bid, ask = (float(ba[0]), float(ba[1])) if ba else (0.0, 0.0)
            if bid > 0 and ask > 0:
                books[ex] = (bid, ask)
                meta_fn = getattr(self.clients[ex], "quote_meta", None)
                if callable(meta_fn):
                    try:
                        meta = meta_fn(sym)
                    except Exception:  # noqa: BLE001
                        meta = None
                    if isinstance(meta, dict):
                        quote_metas[ex] = meta
            elif settings.ENTRY_REQUIRE_BOOK:
                return f"{ex} {sym} 实时盘口不可用（fail-closed，拒绝开仓）", ctx
            else:
                self._log(f"  ! {ex} {sym} 未取到盘口买卖价（ENTRY_REQUIRE_BOOK=false，跳过实时复验）")

        # ---------- 数据质量硬门槛（独立检查，任一失败即拒绝开仓，无综合评分） ----------
        quote_legs = [(ex, sym) for ex, sym in legs if ex in books]
        if quote_legs:
            missing_meta = check_quote_meta_present(quote_legs, quote_metas)
            if missing_meta:
                return missing_meta, ctx
            stale_why = self._check_quote_freshness(quote_legs, quote_metas)
            if stale_why:
                return stale_why, ctx
            for ex, sym in quote_legs:
                book_why = validate_top_of_book(ex, sym, books[ex][0], books[ex][1])
                if book_why:
                    return book_why, ctx
            feed_why = check_feed_status(quote_legs, self.clients)
            if feed_why:
                return feed_why, ctx
        funding_why = check_funding_freshness(cand)
        if funding_why:
            return funding_why, ctx
        contract_why = check_contract_specs(cand, self.clients)
        if contract_why:
            return contract_why, ctx
        type_why = check_contract_type(cand, self.clients)
        if type_why:
            return type_why, ctx

        if settings.MAX_LEG_SPREAD_PCT > 0:
            for ex, sym in legs:
                if ex not in books:
                    continue
                bid, ask = books[ex]
                mid = (bid + ask) / 2.0
                sp = max(0.0, (ask - bid) / mid * 100.0) if mid > 0 else 0.0
                if sp > settings.MAX_LEG_SPREAD_PCT + 1e-9:
                    return (f"{ex} {sym} 盘口价差 {sp:.3f}% > 上限 "
                            f"{settings.MAX_LEG_SPREAD_PCT:g}%（盘口偏薄，拒绝开仓）"), ctx

        if settings.MAX_TICK_RATIO_BPS > 0:
            for ex, sym in quote_legs:
                bid = float(books[ex][0] or 0.0)
                if bid <= 0:
                    continue
                try:
                    rules = self.clients[ex].instrument(sym)
                    tick = float(getattr(rules, "price_tick", 0.0) or 0.0)
                except Exception as exc:  # noqa: BLE001
                    self._log(f"  ! {ex} {sym} 合约最小跳动查询异常：{str(exc)[:120]}（跳过 tick 检查）")
                    tick = 0.0
                if tick > 0:
                    ratio_bps = tick / bid * 10000.0
                    if ratio_bps > settings.MAX_TICK_RATIO_BPS + 1e-9:
                        return (f"{ex} {sym} 最小价格跳动 {tick:g} 占价格 {ratio_bps:.2f}bps > 上限 "
                                f"{settings.MAX_TICK_RATIO_BPS:g}bps（粗 tick 结构性摩擦过大，拒绝开仓）"), ctx

        lx, sx = legs[0][0], legs[1][0]
        basis_order_books: dict[str, Any] = {}
        basis_leg_params: dict[str, tuple[float, float, float]] = {}
        if lx in books and sx in books:
            pm_l = float(cand.long.mult or 1.0) or 1.0
            pm_s = float(cand.short.mult or 1.0) or 1.0
            ask_l_coin = books[lx][1] / pm_l
            bid_s_coin = books[sx][0] / pm_s
            live_spread = spread_pct(ask_l_coin, bid_s_coin)
            ctx["live_spread"] = live_spread
            drift_txt = "信号无价差"
            if cand.price_gap_pct is not None:
                drift = live_spread - float(cand.price_gap_pct)
                drift_txt = f"信号 {cand.price_gap_pct:+.4f}% / 漂移 {drift:+.4f}%"
            mode = cand.mode or "funding"
            live_expected = self.policy.expected_net_pct_with_spread(cand, live_spread)
            ctx["live_expected"] = live_expected
            min_spread = None
            if mode == "price":
                min_spread = self.policy.min_entry_spread_pct(cand)
                self._log(
                    f"  实时复验 {cand.coin}：价差 {live_spread:+.4f}%（{drift_txt}） | "
                    f"保本下限 {min_spread:+.4f}% | 实时净期望 {live_expected:+.4f}%"
                )
            else:
                scen = basis_scenarios_usd(live_spread, notional)
                self._log(
                    f"  实时复验 {cand.coin}：价差 {live_spread:+.4f}%（{drift_txt}） | "
                    f"基差不计入交易成本（不变 $0 / 收敛至0 ${scen['converge']:+.2f} / "
                    f"顺向 ${scen['favorable']:+.2f}，未实现） | "
                    f"实时净期望 {live_expected:+.4f}%（资费−往返交易成本，基差按不变记0）"
                )
            if (cand.price_gap_pct is not None
                    and settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT > 0
                    and abs(live_spread - float(cand.price_gap_pct))
                    > settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT + 1e-9):
                return (f"实时跨腿价差 {live_spread:+.4f}% 与信号价差 {cand.price_gap_pct:+.4f}% "
                        f"漂移 {abs(live_spread - float(cand.price_gap_pct)):.4f}% > 上限 "
                        f"{settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT:g}%（信号过期/盘口变化，拒绝开仓）"), ctx
            if mode == "price":
                if live_spread <= 0:
                    return f"价差模式要求实时多头入场价差 > 0（当前 {live_spread:+.4f}%），拒绝开仓", ctx
                if live_spread <= min_spread + 1e-9 or live_expected <= 0:
                    return (f"实时跨腿价差 {live_spread:+.4f}% 未高于保本下限 {min_spread:+.4f}%"
                            f"（实时净期望 {live_expected:+.4f}% ≤ 0，拒绝开仓）"), ctx
            elif live_expected <= 0:
                return (f"实时净期望 {live_expected:+.4f}% ≤ 0（{self.policy.horizon_h:g}h 资费收益"
                        f"不足以覆盖往返交易成本；基差按中性不计入，拒绝开仓）"), ctx

            if mode != "price":
                if (settings.ENTRY_MAX_NEG_SPREAD_PCT > 0
                        and live_spread < -settings.ENTRY_MAX_NEG_SPREAD_PCT - 1e-9):
                    return (f"资费模式实时可执行交叉价差 {live_spread:+.4f}% 低于 "
                            f"-{settings.ENTRY_MAX_NEG_SPREAD_PCT:g}% 下限（入场负基差过大，拒绝开仓）"), ctx
                if settings.MIN_FUNDING_FRICTION_RATIO > 0:
                    long_spread = leg_spread_pct(*books[lx])
                    short_spread = leg_spread_pct(*books[sx])
                    friction_pct = roundtrip_friction_pct(
                        lx, sx, self.fee_bps, long_spread, short_spread)
                    ctx["friction_pct"] = friction_pct
                    horizon_h = max(float(self.policy.horizon_h or 0.0), 1e-9)
                    expected_funding_pct = horizon_yield_pct(cand.gap_8h_pct, horizon_h)
                    need_pct = friction_pct * settings.MIN_FUNDING_FRICTION_RATIO
                    if expected_funding_pct + 1e-9 < need_pct:
                        return (f"资费收益不足以覆盖往返硬摩擦：{horizon_h:g}h 预期 "
                                f"{expected_funding_pct:+.4f}% < 硬摩擦 {friction_pct:.4f}%"
                                f"（双边 taker 费 + 两腿盘口宽度）× "
                                f"{settings.MIN_FUNDING_FRICTION_RATIO:g} = {need_pct:.4f}%（拒绝开仓）"), ctx
                    self._log(
                        f"  摩擦覆盖 {cand.coin}：{horizon_h:g}h 预期资费 "
                        f"{expected_funding_pct:+.4f}% ≥ 往返硬摩擦 {friction_pct:.4f}% × "
                        f"{settings.MIN_FUNDING_FRICTION_RATIO:g}（门槛 {need_pct:.4f}%）")

            # ---------- 盘口深度 / VWAP 冲击（按整笔目标名义额逐档吃单） ----------
            if settings.ENTRY_DEPTH_CHECK:
                limit = max(1, int(settings.ENTRY_DEPTH_LIMIT))
                max_impact = float(settings.ENTRY_MAX_DEPTH_IMPACT_BPS)
                for (ex, sym, leg), side in (((lx, cand.long.symbol, cand.long), BUY),
                                             ((sx, cand.short.symbol, cand.short), SELL)):
                    try:
                        book = self.clients[ex].order_book(sym, limit=limit)
                    except Exception as exc:  # noqa: BLE001
                        return f"{ex} {sym} 盘口深度查询异常：{str(exc)[:120]}（fail-closed，拒绝开仓）", ctx
                    if not book or not book[0] or not book[1]:
                        return f"{ex} {sym} 盘口深度不可用（fail-closed，拒绝开仓）", ctx
                    top = float(book[1][0][0]) if side == BUY else float(book[0][0][0])
                    if top <= 0:
                        return f"{ex} {sym} 盘口深度最优价无效（拒绝开仓）", ctx
                    pm = float(leg.mult or 1.0) or 1.0
                    client = self.clients[ex]
                    if getattr(client, "live", False):
                        try:
                            client.instrument(sym)
                            qm = float(client.contract_mult(sym) or 1.0)
                        except Exception:  # noqa: BLE001
                            qm = 1.0
                    else:
                        qm = pm
                    qm = qm if qm > 0 else 1.0
                    target_native = notional * pm / (top * qm)
                    enough, impact_bps, filled_qty, vwap = depth_vwap_impact_bps(book, side, target_native)
                    if not enough:
                        return (f"{ex} {sym} 盘口深度不足：需 {target_native:g} 张，"
                                f"前 {limit} 档仅 {filled_qty:g} 张（拒绝开仓）"), ctx
                    if impact_bps > max_impact + 1e-9:
                        return (f"{ex} {sym} 盘口 VWAP 冲击 {impact_bps:.2f}bps > 上限 "
                                f"{max_impact:g}bps（拒绝开仓）"), ctx
                    self._log(f"  深度检查 {ex} {sym}：{side} {target_native:g} 张，"
                              f"VWAP {vwap:.6g}，冲击 {impact_bps:.2f}bps ≤ {max_impact:g}bps")
                    basis_order_books[ex] = book
                    basis_leg_params[ex] = (pm, qm, top)

        if lx in books and sx in books:
            try:
                self._basis_preflight_attach(
                    cand, notional, self._now(), books, basis_order_books, basis_leg_params)
            except Exception:  # noqa: BLE001
                pass
        return "", ctx

    def _live_derivatives_gate(self, cand: Opportunity, notional: float,
                               ctx: dict) -> tuple[str, dict]:
        """转账前实时资金费率/标记价复验（live 客户端 fail-closed；Paper 沿用信号值）。"""
        legs = [(cand.long.exchange.lower(), cand.long), (cand.short.exchange.lower(), cand.short)]
        live_any = False
        snapshots: dict[str, dict] = {}
        probe_legs: list[Any] = []
        for ex, leg in legs:
            client = self.clients.get(ex)
            if client is None or not getattr(client, "live", False):
                probe_legs.append(leg)
                continue
            try:
                snap = client.live_derivatives_snapshot(leg.symbol)
            except Exception as exc:  # noqa: BLE001
                snap = None
                self._log(f"  ! {ex} {leg.symbol} 实时标记价/资金费率快照异常：{str(exc)[:120]}")
            if not isinstance(snap, dict):
                return (f"{ex} {leg.symbol} 实时标记价/资金费率快照不可用"
                        f"（转账前复验 fail-closed，放弃转账）"), {}
            if snap.get("live") is False:
                probe_legs.append(leg)
                continue
            live_any = True
            mark = float(snap.get("mark_price") or 0.0)
            if mark <= 0:
                return f"{ex} {leg.symbol} 实时标记价无效（{snap.get('mark_price')}，放弃转账）", {}
            fr = snap.get("funding_rate")
            if fr is None or str(fr) == "":
                return (f"{ex} {leg.symbol} 实时资金费率不可用"
                        f"（转账前复验 fail-closed，放弃转账）"), {}
            sig_price = float(leg.price or 0.0)
            drift_pct = None
            if sig_price > 0 and settings.ENTRY_LIVE_MARK_DRIFT_PCT > 0:
                drift_pct = abs(mark - sig_price) / sig_price * 100.0
                if drift_pct > settings.ENTRY_LIVE_MARK_DRIFT_PCT + 1e-9:
                    return (f"{ex} {leg.symbol} 实时标记价 {mark:g} 相对信号价 {sig_price:g} 偏离 "
                            f"{drift_pct:.3f}% > 上限 {settings.ENTRY_LIVE_MARK_DRIFT_PCT:g}%"
                            f"（标记价偏离方案，放弃转账）"), {}
            interval = float(snap.get("funding_interval_h") or leg.funding_interval_h or 8.0) or 8.0
            next_ts = snap.get("next_funding_ts") or leg.next_funding_ts
            probe = copy.copy(leg)
            probe.funding_rate = float(fr)
            probe.funding_interval_h = interval
            probe.next_funding_ts = float(next_ts) if next_ts else leg.next_funding_ts
            probe_legs.append(probe)
            snapshots[ex] = dict(snap, _drift_pct=drift_pct)
        if not live_any:
            return "", {"probe": cand, "snapshots": snapshots}
        probe_opp = copy.copy(cand)
        probe_opp.long = probe_legs[0]
        probe_opp.short = probe_legs[1]
        mode = cand.mode or "funding"
        live_gap = probe_opp.gap_8h_pct
        if mode != "price" and live_gap <= 0:
            return (f"实时资金费率差 {live_gap:+.4f}%/8h ≤ 0（信号 {cand.gap_8h_pct:+.4f}%/8h，"
                    f"资费方向已翻转/消失，放弃转账）"), {}
        live_spread = ctx.get("live_spread")
        try:
            live_expected = (self.policy.expected_net_pct_with_spread(probe_opp, float(live_spread))
                             if live_spread is not None else self.policy.expected_net_pct(probe_opp))
        except Exception as exc:  # noqa: BLE001
            return f"实时净期望重算异常：{exc}（fail-closed，放弃转账）", {}
        if live_expected <= 0:
            return (f"实时资金费/价差下净期望 {live_expected:+.4f}% ≤ 0"
                    f"（方案不再达标，放弃转账）"), {}
        friction_pct = ctx.get("friction_pct")
        if (mode != "price" and settings.MIN_FUNDING_FRICTION_RATIO > 0
                and friction_pct is not None):
            horizon_h = max(float(self.policy.horizon_h or 0.0), 1e-9)
            expected_funding_pct = horizon_yield_pct(live_gap, horizon_h)
            need_pct = float(friction_pct) * settings.MIN_FUNDING_FRICTION_RATIO
            if expected_funding_pct + 1e-9 < need_pct:
                return (f"实时资费预期 {expected_funding_pct:+.4f}% < 硬摩擦 {float(friction_pct):.4f}% × "
                        f"{settings.MIN_FUNDING_FRICTION_RATIO:g} = {need_pct:.4f}%"
                        f"（方案不再达标，放弃转账）"), {}
        snap_txt = "，".join(
            f"{ex} 标记价 {float(s.get('mark_price') or 0):g}"
            + (f"（偏离信号 {s.get('_drift_pct'):.3f}%）" if s.get("_drift_pct") is not None else "")
            + f" 资费 {float(s.get('funding_rate') or 0) * 100:+.4f}%/"
              f"{float(s.get('funding_interval_h') or 8.0):g}h"
            for ex, s in snapshots.items()
        )
        self._log(
            f"  转账前实时复验 {cand.coin} 通过：实时费率差 {live_gap:+.4f}%/8h | "
            f"实时净期望 {live_expected:+.4f}% | {snap_txt}"
        )
        return "", {"probe": probe_opp, "snapshots": snapshots, "live_gap": live_gap,
                    "live_expected": live_expected}

    def _verify_live_before_transfer(self, cand: Opportunity, notional: float) -> str:
        """候选确认后、资金划转前的只读实时复验；失败直接放弃该候选（绝不创建划转）。"""
        if not bool(getattr(settings, "ENTRY_LIVE_GATE_ENABLED", True)):
            return ""
        # 纸面模式用信号腿价同步标记价（真实客户端无 set_price，自动跳过）
        self._sync_mark(cand.long.exchange.lower(), cand.long.symbol, cand.long.price)
        self._sync_mark(cand.short.exchange.lower(), cand.short.symbol, cand.short.price)
        why, ctx = self._preflight_market(cand, notional)
        if why:
            return why
        why2, _info = self._live_derivatives_gate(cand, notional, ctx)
        return why2

    def _resolve_open_leverage(self, legs, notional: float, extra_map: dict[str, float]) -> tuple[float, str]:
        """交易所杠杆固定 6x 硬上限：不再自动升杠杆；余额不足覆盖保证金+手续费预留时拒绝并提示需划转。"""
        exec_lev = float(settings.open_exchange_leverage())
        buf = 1.0 + max(0.0, float(settings.MARGIN_BUFFER_PCT)) / 100.0
        margin_need = float(notional) * buf / exec_lev
        for ex, _sym in legs:
            try:
                avail = float(self.clients[ex].available_usd())
            except Exception as exc:  # noqa: BLE001
                return 0.0, f"{ex} 余额查询失败：{exc}"
            extra = max(0.0, float(extra_map.get(ex, 0.0)))
            fee_bps = float(self.fee_bps.get(ex, settings.TAKER_FEE_BPS.get(ex, 6.0)) or 0.0)
            fee_reserve = max(0.0, float(notional) * fee_bps / 10000.0)
            need = margin_need + fee_reserve
            if avail + extra + 1e-9 < need:
                extra_txt = f" + 预计平旧释放 ${extra:.2f}" if extra > 0 else ""
                return 0.0, (
                    f"{ex} 可用余额 ${avail:.2f}{extra_txt} < 需要 ${need:.2f}"
                    f"（保证金 ${margin_need:.2f}+手续费预留 ${fee_reserve:.2f}，固定 {exec_lev:g}x 上限）"
                    f" → 余额不足，需划转"
                )
        return exec_lev, ""

    def _rotation_release_estimate(self, pos: Position) -> dict[str, float]:
        """轮换前估算平旧仓在每条腿交易所释放的保证金，仅用于新候选预检。"""
        lev = max(float(pos.leverage or settings.open_exchange_leverage()), 1e-9)
        notional = float(pos.notional_usd or self._current_notional())
        margin = notional / lev
        out: dict[str, float] = {}
        for ex in (pos.long_exchange.lower(), pos.short_exchange.lower()):
            out[ex] = out.get(ex, 0.0) + margin
        return out

    @staticmethod
    def _order_dict(r) -> dict | None:
        if r is None:
            return None
        return {
            "exchange": r.exchange, "symbol": r.symbol, "side": r.side,
            "ok": bool(r.ok), "filled_qty": r.filled_qty, "avg_price": r.avg_price,
            "order_id": r.order_id, "client_order_id": r.client_order_id,
            "latency_ms": round(float(r.latency_ms or 0.0), 3),
            "reduce_only": bool(r.reduce_only), "uncertain": bool(r.uncertain),
            "error": r.error, "ts": r.ts,
        }

    @staticmethod
    def _leg_exec_brief(r) -> str:
        if r is None:
            return "未发出"
        oid = f" order_id={r.order_id}" if r.order_id else ""
        cid = f" client_id={r.client_order_id}" if r.client_order_id else ""
        if r.ok:
            return (f"{r.exchange}:{r.side} OK filled={r.filled_qty:g} "
                    f"avg={r.avg_price:g}{oid}{cid}")
        tag = " UNCERTAIN" if r.uncertain else ""
        return f"{r.exchange}:{r.side} FAIL{tag} error={r.error or '-'}{oid}{cid}"

    def _open_batches_audit(self, report) -> list[dict]:
        return [
            {
                "index": b.index, "state": b.state, "target_usd": b.target_usd,
                "qty_base": b.qty_base, "filled_base": b.filled_base,
                "filled_base_long": b.filled_base_long, "filled_base_short": b.filled_base_short,
                "avg_price_long": b.avg_price_long, "avg_price_short": b.avg_price_short,
                "spread_pct": b.spread_pct,
                "long": self._order_dict(b.long_result),
                "short": self._order_dict(b.short_result),
                "unwind": [self._order_dict(x) for x in (b.unwind or [])],
                "detail": b.detail,
            }
            for b in (getattr(report, "batches", None) or [])
        ]

    def _log_open_batches(self, report) -> None:
        for b in (getattr(report, "batches", None) or []):
            self._log(
                f"    批{b.index} [{b.state}] 多 {self._leg_exec_brief(b.long_result)} | "
                f"空 {self._leg_exec_brief(b.short_result)}"
                + (f" | {b.detail}" if b.detail else "")
            )

    def _maybe_leave_emergency(self, now: float, reason: str) -> bool:
        """风险处置完成且无减仓/划转残留时退出 EMERGENCY；停机/仍有风险时保持。"""
        if self.store.halted or self._runtime_state() != rs.EMERGENCY:
            return False
        if any(p.delever_active or p.status != "OPEN" for p in self.store.positions):
            return False
        if any(t.get("state") in TRANSFER_ACTIVE_STATES for t in self.store.transfers):
            return False
        if self._delever_policy_block():
            return False
        return self._set_state(rs.NORMAL, reason, now)

    # ------------------------------------------------------------------ 开仓
    def _open(self, cand: Opportunity, now: float, *, notional: float | None = None) -> ScaleInReport:
        with self._exec_lock:
            return self._open_unlocked(cand, now, notional=notional)

    def _open_unlocked(self, cand: Opportunity, now: float, *,
                       notional: float | None = None) -> ScaleInReport:
        lx, sx = cand.long.exchange.lower(), cand.short.exchange.lower()
        mode = cand.mode or "funding"
        mode_txt = "价差" if mode == "price" else "资费"
        self._sync_mark(lx, cand.long.symbol, cand.long.price)
        self._sync_mark(sx, cand.short.symbol, cand.short.price)
        notional = float(notional if notional and notional > 0 else self._current_notional())
        if notional > 0:
            self.policy.live_notional_usd = notional
        ann_pct = self.policy.annualized_net_pct(cand)
        cf_open = self.policy.funding_cashflow_metrics(cand, now=now, notional_usd=notional)
        cf_open_txt = ""
        if cf_open.get("ranking_source") == "cashflow_1h":
            cf_open_txt = (f" | Score_1h ${cf_open['score_1h_usd']:+.3f}"
                           f"（TTF {cf_open['ttf_s'] / 60.0:.1f} 分钟，有效持有期 "
                           f"{cf_open['effective_holding_hours'] * 60.0:.1f} 分钟，有效时薪 "
                           f"${cf_open['effective_hourly_cashflow_usd']:.4f}/h"
                           + (f"，Cashflow Boost ×{cf_open['boost_mult']:g}"
                              if cf_open.get("boost_applied") else "") + "）")
        conv_txt = ""
        if mode == "price" and cand.conv_checked and cand.conv_hours and cand.conv_speed_pct_h:
            conv_txt = (f" | {settings.PRICE_CONV_WINDOW_H:g}h历史收敛：均速 {cand.conv_speed_pct_h:.3f}%/h、"
                        f"缩小频率 {cand.conv_narrow_freq_pct or 0.0:.0f}%、预计 {cand.conv_hours:.1f}h 收敛")
        self._log(
            f"→ 开仓[{mode_txt}] {cand.coin}：多 {lx} {cand.long.symbol} @{cand.long.price}（{cand.long.rate_8h_pct:+.4f}%/8h） / "
            f"空 {sx} {cand.short.symbol} @{cand.short.price}（{cand.short.rate_8h_pct:+.4f}%/8h） | "
            f"费率差 {cand.gap_8h_pct:+.4f}%/8h APR {cand.apr_pct:,.0f}%"
            + (f" 盘口价差 {cand.price_gap_pct:+.3f}%" if cand.price_gap_pct is not None else "")
            + conv_txt
            + f" | 净期望 {self.policy.expected_net_pct(cand):+.3f}% 年化 {ann_pct:,.0f}%"
            + cf_open_txt
            + f" | 每腿目标 ${notional:g}（{settings.ENTRY_BATCHES} 批分批）"
        )
        self._pending_leverages.pop(cand.coin, None)
        why = self._preflight(cand, notional)
        if why:
            cd_min = float(settings.OPEN_FAIL_COOLDOWN_MIN)
            self.store.set_candidate_cooldown(cand.coin, lx, sx, cd_min, now)
            self._log(
                f"  ✗ 开仓前检查未通过（仅冷却 {cand.coin} {lx}/{sx} 组合 {cd_min:g} 分钟，"
                f"同币其他组合不受影响）：{why}"
            )
            self._audit_event("OPEN_REJECTED", {
                "coin": cand.coin, "mode": mode, "stage": "preflight", "reason": why,
                "notional_usd": notional, "candidate": self._audit_opp(cand),
                "long_exchange": lx, "short_exchange": sx,
                "cooldown_scope": "candidate", "cooldown_min": cd_min,
                "retry_not_before_ts": now + cd_min * 60.0,
            }, trade_id="")
            return ScaleInReport(state="REJECTED", symbol=cand.coin, long_exchange=lx, short_exchange=sx,
                                 target_notional_usd=notional, detail=why)
        exec_lev = float(self._pending_leverages.pop(cand.coin, settings.open_exchange_leverage()))
        self._log(
            f"  → 每腿名义 ${notional:g} @ {exec_lev:g}x（交易所杠杆固定 {exec_lev:g}x 上限，"
            f"实际敞口 {settings.LEVERAGE:g}x），保证金≈${notional / exec_lev:.2f}/边"
        )

        qty_mult: dict[str, float] = {}
        price_mult: dict[str, float] = {}
        for ex, leg in ((lx, cand.long), (sx, cand.short)):
            client = self.clients.get(ex)
            pm = float(leg.mult or 1.0)
            price_mult[ex] = pm if pm > 0 else 1.0
            if client is not None and getattr(client, "live", False):
                try:
                    client.instrument(leg.symbol)
                    qm = float(client.contract_mult(leg.symbol) or 1.0)
                except Exception:  # noqa: BLE001
                    qm = 1.0
            else:
                qm = pm if pm > 0 else 1.0
            qty_mult[ex] = qm if qm > 0 else 1.0
        # 资费仓基差不计入成本，不设绝对价差保本下限（仍保留执行器的相对滑点容忍底线）；
        # 价差仓收敛收益依赖入场价差，继续使用绝对保本下限
        min_spread = self.policy.min_entry_spread_pct(cand) if mode == "price" else None
        report = self.scaled.execute(
            cand.coin, lx, sx, notional,
            symbol_map={lx: cand.long.symbol, sx: cand.short.symbol},
            price_map={lx: cand.long.price, sx: cand.short.price},
            mult_map=qty_mult,
            price_mult_map=price_mult,
            min_spread_pct=min_spread,
        )
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.ok:
            qty_long_n = report.qty_long
            qty_short_n = report.qty_short
            px_l_native = report.avg_price_long or cand.long.price or 0.0
            px_s_native = report.avg_price_short or cand.short.price or 0.0
            pm_l, pm_s = price_mult.get(lx, 1.0), price_mult.get(sx, 1.0)
            px_l = px_l_native / pm_l
            px_s = px_s_native / pm_s
            base_l = report.filled_qty_base_long or report.filled_qty_base
            base_s = report.filled_qty_base_short or report.filled_qty_base
            base_qty = report.filled_qty_base or (base_l + base_s) / 2.0
            filled_notional = report.filled_notional_usd or base_qty * (px_l + px_s) / 2.0
            fee_pct = oneway_fee_pct(lx, sx, self.fee_bps)
            entry_fee = filled_notional * fee_pct / 100.0
            entry_gap = report.avg_spread_pct if report.avg_spread_pct is not None else cand.price_gap_pct
            entry_slip_pct = 2.0 * float(self.policy.slippage_bps) / 100.0
            entry_cost_pct_val = fee_pct + entry_slip_pct
            entry_scen = basis_scenarios_usd(entry_gap, filled_notional)
            next_income = next_funding_income_usd(
                long_rate_8h_pct=cand.long.rate_8h_pct,
                short_rate_8h_pct=cand.short.rate_8h_pct,
                notional_usd=filled_notional,
                long_next_ts=float(cand.long.next_funding_ts or 0.0),
                short_next_ts=float(cand.short.next_funding_ts or 0.0),
                long_interval_h=float(cand.long.funding_interval_h or 8.0),
                short_interval_h=float(cand.short.funding_interval_h or 8.0),
                now=now,
            )
            pos = Position(
                id=f"pos-{cand.coin}-{int(now)}",
                coin=cand.coin.upper(),
                mode=mode,
                long_exchange=lx, long_symbol=cand.long.symbol,
                short_exchange=sx, short_symbol=cand.short.symbol,
                qty=base_qty, qty_long=qty_long_n, qty_short=qty_short_n,
                qty_long_base=base_l, qty_short_base=base_s,
                qty_mult_long=qty_mult.get(lx, 1.0), qty_mult_short=qty_mult.get(sx, 1.0),
                next_funding_long_ts=float(cand.long.next_funding_ts or 0.0),
                next_funding_short_ts=float(cand.short.next_funding_ts or 0.0),
                funding_interval_long_h=float(cand.long.funding_interval_h or 8.0),
                funding_interval_short_h=float(cand.short.funding_interval_h or 8.0),
                entry_funding_interval_long_h=float(cand.long.funding_interval_h or 8.0),
                entry_funding_interval_short_h=float(cand.short.funding_interval_h or 8.0),
                notional_usd=filled_notional, entry_ts=now,
                entry_price_long=px_l, entry_price_short=px_s,
                price_mult_long=pm_l, price_mult_short=pm_s,
                entry_gap_8h_pct=cand.gap_8h_pct, entry_apr_pct=cand.apr_pct,
                entry_price_gap_pct=entry_gap,
                entry_fee_usd=entry_fee,
                entry_cost_pct=entry_cost_pct_val,
                cost_model=2,
                leverage=exec_lev,
                entry_batches=report.filled_batches,
                last_gap_8h_pct=cand.gap_8h_pct, last_apr_pct=cand.apr_pct,
                last_long_rate_8h_pct=cand.long.rate_8h_pct,
                last_short_rate_8h_pct=cand.short.rate_8h_pct,
                funding_hourly_usd=funding_hourly_usd(cand.long.rate_8h_pct,
                                                      cand.short.rate_8h_pct, filled_notional),
                next_funding_income_usd=next_income,
                last_spread_profit_usd=(px_s - px_l) * base_qty,
                last_price_gap_pct=report.avg_spread_pct,
                price_low_funding_streak=0,
                last_quote_ts=now, last_monitor_ts=now, funding_accrued_until=now,
                note=f"分批 {report.filled_batches}/{len(report.batches)}",
                orig_qty_base=base_qty,
                orig_notional_usd=filled_notional,
                entry_expected_net_pct=self._safe_expected(cand),
                entry_conv_note=str(getattr(cand, "conv_note", "") or ""),
            )
            try:
                self._basis_open_attach(
                    pos, cand, now, px_l_native=px_l_native, px_s_native=px_s_native,
                    pm_l=pm_l, pm_s=pm_s, qm_l=qty_mult.get(lx, 1.0), qm_s=qty_mult.get(sx, 1.0),
                    base_l=base_l, base_s=base_s, filled_notional=filled_notional,
                )
            except Exception:  # noqa: BLE001
                pass
            init_forecast = simulate_position_cashflow(pos, now, tuple(settings.CASHFLOW_HORIZONS_H))
            pos.cashflow_forecast = init_forecast
            self._cashflow_sig[pos.id] = json.dumps({
                "inputs": init_forecast.get("inputs"),
                "horizons": {k: {kk: vv for kk, vv in v.items() if kk != "events"}
                             for k, v in (init_forecast.get("horizons") or {}).items()},
                "n_events": {k: len(v.get("events") or [])
                             for k, v in (init_forecast.get("horizons") or {}).items()},
                "settlements": summarize_settlements(pos.cashflow_settlements),
            }, sort_keys=True, ensure_ascii=False, default=str)
            self.store.add_position(pos)
            self.store.bump("opens", now)
            usd_l = report.filled_notional_long_usd or filled_notional
            usd_s = report.filled_notional_short_usd or filled_notional
            open_data = {
                "id": pos.id, "coin": pos.coin, "mode": mode, "status": "OPEN",
                "long_exchange": lx, "long_symbol": cand.long.symbol,
                "short_exchange": sx, "short_symbol": cand.short.symbol,
                "qty": base_qty, "qty_long_base": base_l, "qty_short_base": base_s,
                "qty_long_native": qty_long_n, "qty_short_native": qty_short_n,
                "notional_usd": filled_notional,
                "filled_notional_long_usd": usd_l, "filled_notional_short_usd": usd_s,
                "leverage": exec_lev, "opened_at": round(now, 3),
                "entry_price_long": px_l, "entry_price_short": px_s,
                "entry_price_long_native": px_l_native, "entry_price_short_native": px_s_native,
                "entry_funding_gap_8h_pct": round(cand.gap_8h_pct, 6),
                "entry_apr_pct": round(cand.apr_pct, 5),
                "entry_price_gap_pct": (None if entry_gap is None else round(float(entry_gap), 6)),
                "long_rate_8h_pct": cand.long.rate_8h_pct,
                "short_rate_8h_pct": cand.short.rate_8h_pct,
                "long_interval_h": pos.funding_interval_long_h,
                "short_interval_h": pos.funding_interval_short_h,
                "long_next_funding_ts": pos.next_funding_long_ts,
                "short_next_funding_ts": pos.next_funding_short_ts,
                "expected_net_pct": pos.entry_expected_net_pct,
                "expected_annualized_net_pct": self._safe_annualized(cand),
                "ranking_score": self.policy.ranking_score(
                    cand, now=now, notional_usd=notional),
                "cashflow_ranking": {
                    k: cf_open.get(k) for k in (
                        "ranking_source", "ttf_s", "next_funding_ts", "next_funding_usd",
                        "roundtrip_friction_usd", "score_1h_usd", "in_final_window",
                        "covers_friction", "boost_applied", "boost_mult",
                        "effective_holding_hours", "effective_hourly_cashflow_usd",
                        "boosted_hourly_cashflow_usd", "effective_annualized_pct",
                        "boosted_annualized_pct", "scheduled_funding_usd",
                        "scheduled_window_net_usd",
                    )
                },
                "conv_note": pos.entry_conv_note,
                "entry_cost_pct": entry_cost_pct_val,
                "entry_fee_usd": round(entry_fee, 6),
                "fee_source": "taker_fee_bps_estimate",
                "entry_slippage_pct": entry_slip_pct,
                "filled_batches": report.filled_batches, "batches_total": len(report.batches),
                "entry_batches": [
                    {"index": b.index, "state": b.state, "target_usd": b.target_usd,
                     "filled_base": b.filled_base, "avg_price_long": b.avg_price_long,
                     "avg_price_short": b.avg_price_short, "spread_pct": b.spread_pct,
                     "long": self._order_dict(b.long_result),
                     "short": self._order_dict(b.short_result)}
                    for b in report.batches
                ],
                "cashflow_forecast": init_forecast,
                "basis_identity": pos.basis_identity,
                "entry_observation_basis": pos.entry_observation_basis,
                "entry_executable_basis": pos.entry_executable_basis,
                "entry_fill_basis": pos.entry_fill_basis,
                "entry_basis_pct": pos.entry_basis_pct,
                "entry_basis_spread": pos.entry_basis_spread,
                "basis_arrival_refs": pos.basis_arrival_refs,
                "basis_state": pos.last_basis_state,
                "basis_snapshot": pos.last_basis_snapshot,
                "entry_expected_net": pos.entry_expected_net,
                "entry_expected_basis_usd": pos.entry_expected_basis_usd,
                "entry_expected_funding_usd": pos.entry_expected_funding_usd,
                "entry_expected_fees_usd": pos.entry_expected_fees_usd,
                "entry_expected_slippage_usd": pos.entry_expected_slippage_usd,
                "entry_expected_net_usd": pos.entry_expected_net_usd,
                "candidate": self._audit_opp(cand),
                "run_id": self._run_id,
            }
            self._audit_trade("OPEN", open_data, trade_id=pos.id, event_id=f"open-{pos.id}")
            self._qq_open_notice(pos, cand, open_data, now)
            self._audit_event("CASHFLOW_FORECAST", {
                "position_id": pos.id, "coin": pos.coin, "source": "open",
                "forecast": init_forecast,
                "settlements_summary": summarize_settlements(pos.cashflow_settlements),
                "note": "第一阶段仅展示/审计，不参与开仓/轮换决策",
            }, trade_id=pos.id)
            try:
                if isinstance(pos.last_basis_snapshot, dict) and pos.last_basis_snapshot:
                    self._audit_event("BASIS_OPEN_SNAPSHOT", {
                        "position_id": pos.id, "coin": pos.coin, "source": "open",
                        "entry_observation_basis": pos.entry_observation_basis,
                        "entry_executable_basis": pos.entry_executable_basis,
                        "entry_fill_basis": pos.entry_fill_basis,
                        "basis_identity": pos.basis_identity,
                        **pos.last_basis_snapshot,
                        "note": "观察/可执行/成交三口径基差分开记录；仅记录/审计，不影响开仓",
                    }, trade_id=pos.id)
                if isinstance(pos.entry_expected_net, dict) and pos.entry_expected_net:
                    self._audit_event("BASIS_FORECAST", {
                        "position_id": pos.id, "coin": pos.coin, "source": "open",
                        "forecast": pos.entry_expected_net,
                        "note": ("综合预期保留全部分量；决策使用保守调整后的基差预测收益，"
                                 "实际收益仍只按两腿价格盈亏+资金费-费用计算一次"),
                    }, trade_id=pos.id)
            except Exception:  # noqa: BLE001
                pass
            self._log(f"  ✓ 已建仓 {pos.coin} 多 {base_l:g} 币(${usd_l:.2f}) / 空 {base_s:g} 币(${usd_s:.2f}) "
                      f"每腿名义≈${filled_notional:.2f} 均价价差 {entry_gap if entry_gap is not None else 0:+.4f}% "
                      f"入场费≈${entry_fee:.3f}（预估），开仓交易成本≈${filled_notional * entry_cost_pct_val / 100.0:.3f}"
                      f"（{entry_cost_pct_val:.3f}%，仅两腿taker+滑点；基差不计入成本） | "
                      f"基差情景（未实现）：不变 $0 / 收敛至0 ${entry_scen['converge']:+.2f} / "
                      f"顺向 ${entry_scen['favorable']:+.2f}")
            try:
                if isinstance(pos.last_basis_snapshot, dict) and pos.last_basis_snapshot:
                    key = self._basis_expected_horizon()[0]
                    fill_pct = (pos.entry_fill_basis or {}).get("basis_pct")
                    fill_txt = "—" if fill_pct is None else f"{float(fill_pct):+.4f}%"
                    exp = pos.entry_expected_net or {}

                    def _bu(v) -> str:
                        return "—" if v is None else f"${float(v):+.4f}"

                    self._log(
                        f"  基差模型 开仓 {pos.coin}：成交基差 {fill_txt} | "
                        f"{format_basis_line({'stats': pos.last_basis_snapshot.get('stats') or {},
                                              'state': {'state': pos.last_basis_state},
                                              'predictions': pos.last_basis_snapshot.get('predictions') or {},
                                              'current': pos.last_basis_snapshot.get('current') or {}}, key)} | "
                        f"综合预期[{key}] 资金费 {_bu(exp.get('expected_funding_pnl_usd'))} + "
                        f"基差 {_bu(exp.get('expected_basis_pnl_usd'))} − "
                        f"手续费 {_bu(exp.get('expected_fees_usd'))} − "
                        f"滑点 {_bu(exp.get('expected_slippage_usd'))} = "
                        f"{_bu(exp.get('expected_net_pnl_usd'))} | 决策用保守基差 "
                        f"{_bu((exp.get('basis_decision') or {}).get('adjusted_expected_pnl_usd'))}"
                        f"（{((exp.get('basis_decision') or {}).get('reason') or '已计入决策')}）"
                    )
            except Exception:  # noqa: BLE001
                pass
            return report

        if report.state == UNCERTAIN:
            self._set_state(rs.HALTED,
                            f"开仓 {cand.coin} 下单结果不明（禁止自动重试，需人工对账）：{report.detail}", now)
            self._log("  ❗下单结果不明，已停止后续批次且引擎停机，需人工核对交易所实际持仓/挂单后处理")
            self._notify(f"开仓 {cand.coin} 下单结果不明，引擎停机", key=f"open-uncertain-{cand.coin}",
                         level="CRITICAL")
            self._log_open_batches(report)
            self._audit_event("OPEN_UNCERTAIN", {
                "coin": cand.coin, "mode": mode, "state": report.state,
                "detail": report.detail, "notional_usd": notional,
                "candidate": self._audit_opp(cand),
                "cooldown_scope": "none",
                "batches": self._open_batches_audit(report),
            })
            self._qq_open_fail_notice(
                cand, report, mode, notional, now, title="开仓结果不明（UNCERTAIN）",
                action="引擎已停机：禁止自动重试；请到两个交易所核对实际持仓/挂单，人工处理后 --clear-halt 恢复")
            return report

        if report.state == NAKED:
            self._set_state(rs.HALTED, f"开仓 {cand.coin} 出现裸仓：{report.detail}", now)
            self._log("  ❗出现裸仓，引擎停机，需人工处理")
            self._notify(f"开仓 {cand.coin} 出现裸仓，引擎停机：{report.detail}",
                         key=f"open-naked-{cand.coin}", level="CRITICAL")
            self._log_open_batches(report)
            self._audit_event("OPEN_NAKED", {
                "coin": cand.coin, "mode": mode, "state": report.state,
                "detail": report.detail, "notional_usd": notional,
                "candidate": self._audit_opp(cand),
                "cooldown_scope": "none",
                "batches": self._open_batches_audit(report),
            })
            self._qq_open_fail_notice(
                cand, report, mode, notional, now, title="开仓出现裸仓（单腿成交）",
                action="引擎已停机：请人工核对并处理残余单腿仓位后 --clear-halt 恢复")
            return report

        self.store.set_cooldown(cand.coin, settings.OPEN_FAIL_COOLDOWN_MIN, now)
        retry_not_before = now + float(settings.OPEN_FAIL_COOLDOWN_MIN) * 60.0
        self._log(
            f"  ✗ 未建仓（{report.state}），{cand.coin} 冷却 {settings.OPEN_FAIL_COOLDOWN_MIN:g} 分钟；"
            f"空仓继续扫描其它机会，冷却到期后按最新盘口重新评估"
        )
        self._log_open_batches(report)
        self._audit_event("OPEN_FAILED", {
            "coin": cand.coin, "mode": mode, "state": report.state, "detail": report.detail,
            "notional_usd": notional, "candidate": self._audit_opp(cand),
            "cooldown_scope": "coin",
            "cooldown_min": float(settings.OPEN_FAIL_COOLDOWN_MIN),
            "retry_not_before_ts": retry_not_before,
            "batches": self._open_batches_audit(report),
        })
        self._qq_open_fail_notice(
            cand, report, mode, notional, now, title="开仓失败",
            action="已回滚/无持仓，空仓继续扫描下一个机会",
            cooldown_min=float(settings.OPEN_FAIL_COOLDOWN_MIN))
        return report

    # ------------------------------------------------------------------ 平仓
    def _close(self, pos: Position, now: float, reason: str, *,
               limit_first: bool | None = None) -> CloseReport:
        with self._exec_lock:
            return self._close_unlocked(pos, now, reason, limit_first=limit_first)

    def _close_unlocked(self, pos: Position, now: float, reason: str, *,
                        limit_first: bool | None = None) -> CloseReport:
        use_limit = bool(settings.CLOSE_LIMIT_FIRST) if limit_first is None else bool(limit_first)
        mode_txt = ("限价IOC优先/市价兜底" if use_limit else "纯市价")
        self._log(
            f"→ 平仓 {pos.coin}（{mode_txt}）：多 {pos.long_exchange} {pos.long_symbol} / "
            f"空 {pos.short_exchange} {pos.short_symbol} | 原因：{reason}"
        )
        report = self.executor.close_position(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
            prefer_limit=use_limit,
        )
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.closed:
            self._realize(pos, report, now, reason)
            self.store.remove_position(pos.id)
            self.store.set_cooldown(pos.coin, settings.COOLDOWN_MIN, now)
            self.store.bump("closes", now)
            self._log(f"  ✓ {pos.coin} 已平仓，冷却 {settings.COOLDOWN_MIN:g} 分钟")
        elif report.state == CLOSE_NAKED:
            pos.status = "CLOSE_NAKED"
            pos.note = f"平仓残余 多 {report.residual_long:+g} / 空 {report.residual_short:+g}"
            self._set_state(rs.HALTED, f"{pos.coin} 平仓未完成：{report.detail}", now)
            self._log("  ❗平仓未完成有残余仓位，引擎停机，需人工处理")
            self._notify(f"平仓未完成 {pos.coin} 出现残余仓位，引擎停机：{report.detail}",
                         key=f"close-naked-{pos.coin}", level="CRITICAL")
            self._audit_event("CLOSE_NAKED", {
                "position_id": pos.id, "coin": pos.coin, "reason": reason,
                "state": report.state, "detail": report.detail,
                "residual_long": report.residual_long, "residual_short": report.residual_short,
                "long": self._order_dict(report.long_close),
                "short": self._order_dict(report.short_close),
            }, trade_id=pos.id)
            self._qq_close_fail_notice(
                pos, reason, report, now, title="平仓未完成（有残余仓位）",
                action="引擎已停机：请人工核对并处理残余仓位后 --clear-halt 恢复")
        else:
            self._log(f"  ✗ 平仓未执行（{report.state}）：{report.detail}")
            self._audit_event("CLOSE_FAILED", {
                "position_id": pos.id, "coin": pos.coin, "reason": reason,
                "state": report.state, "detail": report.detail,
                "residual_long": report.residual_long, "residual_short": report.residual_short,
            }, trade_id=pos.id)
            self._qq_close_fail_notice(
                pos, reason, report, now, title="平仓失败",
                action="持仓仍在，未平掉；将按常规流程继续尝试平仓/等待下次机会")
        return report

    def _realize(self, pos: Position, report: CloseReport, now: float, reason: str) -> None:
        ql = pos.qty_long or abs(pos.qty)
        qs = pos.qty_short or abs(pos.qty)
        pm_l = pos.price_mult_long or 1.0
        pm_s = pos.price_mult_short or 1.0

        def exit_avg(exchange: str, symbol: str, primary, fallback: float) -> float:
            fills: list[tuple[float, float]] = []
            if primary is not None and primary.filled_qty and primary.avg_price:
                fills.append((float(primary.filled_qty), float(primary.avg_price)))
            for r in report.retries:
                if (r.ok and r.filled_qty and r.avg_price
                        and r.exchange.lower() == exchange.lower() and r.symbol == symbol):
                    fills.append((float(r.filled_qty), float(r.avg_price)))
            total = sum(q for q, _ in fills)
            if total <= 0:
                return fallback
            return sum(q * p for q, p in fills) / total

        exit_l_native = exit_avg(pos.long_exchange, pos.long_symbol, report.long_close, pos.entry_price_long * pm_l)
        exit_s_native = exit_avg(pos.short_exchange, pos.short_symbol, report.short_close, pos.entry_price_short * pm_s)
        exit_l = exit_l_native / pm_l
        exit_s = exit_s_native / pm_s
        base_l = pos.qty_long_base or pos.qty or abs(pos.qty_long)
        base_s = pos.qty_short_base or pos.qty or abs(pos.qty_short)
        price_pnl = (exit_l - pos.entry_price_long) * base_l + (pos.entry_price_short - exit_s) * base_s
        exit_notional = (base_l * exit_l + base_s * exit_s) / 2.0
        exit_fee = exit_notional * oneway_fee_pct(pos.long_exchange, pos.short_exchange, self.fee_bps) / 100.0
        fee_total = pos.entry_fee_usd + exit_fee
        total = price_pnl - fee_total + pos.funding_est_usd
        entry_gap = position_entry_price_gap_pct(pos)
        exit_gap = ((exit_s - exit_l) / exit_l * 100.0) if exit_l > 0 else None
        pnl_long_leg = (exit_l - pos.entry_price_long) * base_l
        pnl_short_leg = (pos.entry_price_short - exit_s) * base_s
        basis_attr: dict = {}
        entry_fill_basis: dict = dict(pos.entry_fill_basis) if isinstance(pos.entry_fill_basis, dict) and pos.entry_fill_basis else {}
        exit_fill_basis: dict = {}
        slippage_attr: dict = {}
        try:
            attr = B.basis_pnl_attribution(
                entry_price_long=pos.entry_price_long, entry_price_short=pos.entry_price_short,
                exit_price_long=exit_l, exit_price_short=exit_s,
                qty_long_base=base_l, qty_short_base=base_s,
            )
            basis_attr = attr if attr.get("available") else {}
            if not entry_fill_basis:
                entry_fill_basis = B.fill_basis(
                    avg_price_long=pos.entry_price_long * pm_l,
                    avg_price_short=pos.entry_price_short * pm_s,
                    long_price_mult=pm_l, short_price_mult=pm_s, ts=pos.entry_ts, phase="entry",
                )
            exit_fill_basis = B.fill_basis(
                avg_price_long=exit_l_native, avg_price_short=exit_s_native,
                long_price_mult=pm_l, short_price_mult=pm_s, ts=now, phase="exit",
            )
            slippage_attr = self._basis_slippage_attribution(
                pos, entry_price_long=pos.entry_price_long, entry_price_short=pos.entry_price_short,
                qty_long_base=base_l, qty_short_base=base_s,
                exit_price_long=exit_l, exit_price_short=exit_s,
                exit_arrival_refs=getattr(report, "_basis_arrival_refs", None),
                notional_usd=pos.notional_usd,
            )
        except Exception:  # noqa: BLE001
            pass
        settlements = list(getattr(pos, "cashflow_settlements", []) or [])
        funding_summary = summarize_settlements(settlements)
        funding_diff = sum(float(e.get("diff_usd") or 0.0) for e in settlements
                           if e.get("diff_usd") is not None)
        has_settlements = bool(funding_summary.get("count"))
        actual_funding_net = funding_summary.get("actual_usd") if has_settlements else None
        actual_funding_income = funding_summary.get("income_usd") if has_settlements else None
        actual_funding_expense = funding_summary.get("expense_usd") if has_settlements else None
        basis_compact = {
            "basis_identity": pos.basis_identity or {},
            "entry_observation_basis": pos.entry_observation_basis or {},
            "entry_executable_basis": pos.entry_executable_basis or {},
            "entry_fill_basis": entry_fill_basis,
            "exit_fill_basis": exit_fill_basis,
            "entry_basis_pct": basis_attr.get("entry_basis_pct", pos.entry_basis_pct),
            "exit_basis_pct": basis_attr.get("exit_basis_pct"),
            "entry_basis_spread": pos.entry_basis_spread,
            "exit_basis_spread": basis_attr.get("exit_spread"),
            "basis_pct_change": basis_attr.get("basis_pct_change"),
            "basis_spread_change": basis_attr.get("spread_change"),
            "price_pnl_long_usd": round(pnl_long_leg, 5),
            "price_pnl_short_usd": round(pnl_short_leg, 5),
            "basis_pnl_usd": round(price_pnl, 5),
            "basis_pnl_attribution_only": True,
            "basis_pnl_included_in_price_pnl": True,
            "matched_basis_qty_base": basis_attr.get("matched_basis_qty_base"),
            "matched_basis_pnl_usd": (round(float(basis_attr["matched_basis_pnl_usd"]), 5)
                                      if basis_attr.get("matched_basis_pnl_usd") is not None else None),
            "residual_base_qty": basis_attr.get("residual_base_qty"),
            "residual_leg": basis_attr.get("residual_leg"),
            "residual_price_pnl_usd": (round(float(basis_attr["residual_price_pnl_usd"]), 5)
                                       if basis_attr.get("residual_price_pnl_usd") is not None else None),
            "actual_funding_income_usd": actual_funding_income,
            "actual_funding_expense_usd": actual_funding_expense,
            "actual_funding_net_usd": actual_funding_net,
            "funding_used_in_total_usd": round(pos.funding_est_usd, 5),
            "actual_slippage_usd": slippage_attr.get("actual_slippage_usd"),
            "actual_slippage_status": slippage_attr.get("actual_slippage_status"),
            "actual_slippage_entry_usd": slippage_attr.get("actual_slippage_entry_usd"),
            "actual_slippage_exit_usd": slippage_attr.get("actual_slippage_exit_usd"),
            "entry_expected_basis_usd": pos.entry_expected_basis_usd,
            "entry_expected_funding_usd": pos.entry_expected_funding_usd,
            "entry_expected_fees_usd": pos.entry_expected_fees_usd,
            "entry_expected_slippage_usd": pos.entry_expected_slippage_usd,
            "entry_expected_net_usd": pos.entry_expected_net_usd,
            "entry_expected_horizon_h": pos.entry_expected_horizon_h,
            "basis_attribution_vs_expected_usd": (
                round(price_pnl - float(pos.entry_expected_basis_usd), 5)
                if pos.entry_expected_basis_usd is not None else None),
        }
        trade = {
            "id": pos.id,
            "coin": pos.coin,
            "mode": pos.mode,
            "long_exchange": pos.long_exchange,
            "short_exchange": pos.short_exchange,
            "opened_at": round(pos.entry_ts, 1),
            "closed_at": round(now, 1),
            "held_min": round((now - pos.entry_ts) / 60.0, 2),
            "entry_gap_8h_pct": round(pos.entry_gap_8h_pct, 5),
            "last_gap_8h_pct": round(pos.last_gap_8h_pct, 5),
            "entry_apr_pct": round(pos.entry_apr_pct, 1),
            "live_apr_pct": round(pos.last_apr_pct, 1),
            "entry_price_gap_pct": (None if entry_gap is None else round(entry_gap, 5)),
            "entry_cost_pct": round(float(pos.entry_cost_pct or 0.0), 5),
            "cost_model": int(getattr(pos, "cost_model", 1)),
            "exit_price_gap_pct": (None if exit_gap is None else round(exit_gap, 5)),
            "entry_price_long": pos.entry_price_long,
            "exit_price_long": exit_l,
            "entry_price_short": pos.entry_price_short,
            "exit_price_short": exit_s,
            "price_pnl_usd": round(price_pnl, 5),
            "fee_usd": round(fee_total, 5),
            "funding_est_usd": round(pos.funding_est_usd, 5),
            "total_est_usd": round(total, 5),
            "realized_basis_pnl_usd": round(price_pnl, 5),
            "realized_funding_pnl_usd": round(pos.funding_est_usd, 5),
            "realized_fee_usd": round(fee_total, 5),
            "unrealized_pnl_usd": 0.0,
            "realized_basis_attribution_only": True,
            "realized_basis_included_in_price_pnl": True,
            "realized_total_formula": ("total_est_usd = price_pnl_usd - fee_usd + funding_est_usd; "
                                       "realized_basis_pnl_usd == price_pnl_usd attribution only, not added again"),
            **basis_compact,
            "reason": reason,
        }
        pending_sync = getattr(self.store, "pending_income_sync", None)
        if isinstance(pending_sync, list) and settlements:
            for ev in settlements:
                if isinstance(ev, dict) and ev.get("history_sync_status") == "pending":
                    symbol = (pos.long_symbol if ev.get("side") == "long"
                              else pos.short_symbol)
                    pending_sync.append({
                        "trade_id": pos.id, "coin": pos.coin,
                        "exchange": ev.get("exchange") or (pos.long_exchange if ev.get("side") == "long"
                                                           else pos.short_exchange),
                        "symbol": symbol, "settled_ts": ev.get("ts"),
                        "side": ev.get("side"), "event": dict(ev),
                    })
        self.store.record_trade(trade)
        ledger_close = dict(trade)
        ledger_close.update({
            "status": "CLOSED",
            "long_symbol": pos.long_symbol, "short_symbol": pos.short_symbol,
            "qty": pos.qty, "qty_long_base": base_l, "qty_short_base": base_s,
            "qty_long_native": pos.qty_long, "qty_short_native": pos.qty_short,
            "notional_usd": pos.notional_usd,
            "entry_price_long_native": pos.entry_price_long * pm_l,
            "entry_price_short_native": pos.entry_price_short * pm_s,
            "exit_price_long_native": exit_l_native, "exit_price_short_native": exit_s_native,
            "entry_fee_usd": round(pos.entry_fee_usd, 6),
            "exit_fee_usd": round(exit_fee, 6),
            "fee_source": "taker_fee_bps_estimate",
            "basis_pnl_usd": round(price_pnl, 5),
            "funding_est_usd": round(pos.funding_est_usd, 5),
            "funding_observed_usd": funding_summary.get("actual_usd"),
            "funding_predicted_usd": funding_summary.get("predicted_usd"),
            "funding_settlements_count": funding_summary.get("count"),
            "funding_settlements": settlements,
            "funding_settlements_summary": funding_summary,
            "funding_prediction_diff_usd": round(funding_diff, 6),
            "entry_expected_net_pct": pos.entry_expected_net_pct,
            "entry_conv_note": pos.entry_conv_note or "",
            "final_net_usd": round(total, 5),
            "final_net_pct_on_notional": (
                round(total / pos.notional_usd * 100.0, 5) if pos.notional_usd > 0 else None),
            "realized_basis_pnl_usd": round(price_pnl, 5),
            "realized_funding_pnl_usd": round(pos.funding_est_usd, 5),
            "realized_fee_usd": round(fee_total, 5),
            "unrealized_pnl_usd": 0.0,
            "realized_basis_attribution_only": True,
            "realized_basis_included_in_price_pnl": True,
            "realized_total_formula": ("final_net_usd = realized_basis_pnl_usd - realized_fee_usd + "
                                       "realized_funding_pnl_usd; basis is attribution only, not added again"),
            "rotation_reason": reason,
            "basis_pnl_formula": basis_attr.get("formula") or (
                "BasisPnL = Q_long*(P_long_exit-P_long_entry) + Q_short*(P_short_entry-P_short_exit); "
                "attribution only, already included in price_pnl_usd"),
            "basis_pnl_double_counted": False,
            "net_formula": ("final_net_usd = price_pnl_usd - entry_fee_usd - exit_fee_usd + "
                            "funding_used_in_total_usd; basis_pnl_usd == price_pnl_usd is attribution only "
                            "and is NOT added again"),
            "basis_arrival_refs": pos.basis_arrival_refs or {},
            "actual_slippage_detail": slippage_attr.get("actual_slippage_detail") or {},
            "actual_slippage_pct_of_notional": slippage_attr.get("actual_slippage_pct_of_notional"),
            "actual_slippage_attribution_only": True,
            "actual_slippage_included_in_price_pnl": True,
            "actual_slippage_note": slippage_attr.get("actual_slippage_note") or "",
            "entry_expected_net": pos.entry_expected_net or {},
            "basis_state_last": pos.last_basis_state or "",
            "basis_snapshot_last": pos.last_basis_snapshot or {},
            "basis_decision_last": pos.last_basis_decision or {},
            "entry_basis_decision": (pos.entry_expected_net or {}).get("basis_decision") or {},
            "predicted_basis_not_realized": True,
            "exit_orders": {
                "long": self._order_dict(report.long_close),
                "short": self._order_dict(report.short_close),
                "retries": [self._order_dict(r) for r in report.retries],
                "mode": report.close_mode,
                "long_limit_price": report.long_limit_price,
                "short_limit_price": report.short_limit_price,
                "limit_retries": report.limit_retry_count,
                "market_fallbacks": report.market_fallback_count,
            },
        })
        self._audit_trade("CLOSE", ledger_close, trade_id=pos.id, event_id=f"close-{pos.id}")
        self._qq_close_notice(pos, ledger_close, now, slippage_attr.get("actual_slippage_usd"))
        self._log(
            f"  $ 已实现（预估）{pos.coin}：基差/价差 {price_pnl:+.4f} + 资费 {pos.funding_est_usd:+.4f} "
            f"− 手续费 {fee_total:.4f} = {total:+.4f} USD | 持有 {(now - pos.entry_ts) / 60.0:.1f} 分钟"
        )
        try:
            slp_txt = ("基准不足(未计算)" if slippage_attr.get("actual_slippage_usd") is None
                       else f"${float(slippage_attr['actual_slippage_usd']):+.4f}")
            self._log(
                f"  $ 基差归因 {pos.coin}：多腿 ${pnl_long_leg:+.4f} + 空腿 ${pnl_short_leg:+.4f} = "
                f"基差收益 ${price_pnl:+.4f}（与两腿价格盈亏同源，已含在总收益中，不重复计入） | "
                f"成交基差 {basis_compact.get('entry_basis_pct') if basis_compact.get('entry_basis_pct') is not None else 0:+.4f}%"
                f"→{basis_compact.get('exit_basis_pct') if basis_compact.get('exit_basis_pct') is not None else 0:+.4f}% | "
                f"实际滑点 {slp_txt}（{slippage_attr.get('actual_slippage_status') or 'n/a'}，仅归因）"
            )
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------------ 强平预防：分级减仓 / 划转 / 恢复
    def _log_periodic(self, key: str, msg: str, now: float) -> None:
        prev = self._restore_log.get(key)
        every = max(1.0, float(settings.MONITOR_LOG_EVERY_S))
        if prev is not None and (now - prev[1]) < every:
            return
        self._restore_log[key] = (msg, now)
        self._log(msg)

    def _migrate_legacy_hub_tasks(self, now: float) -> int:
        """历史目标所为中心所的 FAILED 任务若已确认到账（deposited=True 且无歧义），按新口径迁移为 COMPLETED。
        不重复提现、不发起任何资金动作，仅消除旧口径下对自动分配的永久阻塞。"""
        hub = (self._rebalance_hub()
               or str(getattr(settings, "REBALANCE_HUB_EXCHANGE", "binance") or "binance").strip().lower())
        moved = 0
        for t in self.store.transfers:
            if str(t.get("state") or "") != TRANSFER_FAILED:
                continue
            dest = str(t.get("dest_exchange") or "").lower()
            if not (t.get("dest_hub") is True or dest == hub):
                continue
            if not bool(t.get("deposited")):
                continue
            if bool(t.get("ambiguous")) or bool(t.get("withdraw_inflight")):
                continue
            old_err = str(t.get("last_error") or "")
            t["state"] = TRANSFER_COMPLETED
            t["completed_ts"] = float(t.get("completed_ts") or now)
            t["updated_ts"] = float(now)
            t["legacy_migrated"] = True
            if old_err:
                t["migrated_from_error"] = old_err
            t["last_error"] = ""
            t.setdefault("events", []).append(
                f"{now:.0f} MIGRATED: 目标所中心现货已到账（deposited=True），"
                f"按新中心现货口径标记 COMPLETED（保留中心所现货统一分配，不重复提现）"
                + (f"；原失败原因：{old_err[:120]}" if old_err else "")
            )
            moved += 1
            tid = str(t.get("id") or "")
            net = float(t.get("net_amount") or t.get("net_est_usd") or 0.0)
            self._log(
                f"  ↺ 迁移历史到账任务 {tid}：{t.get('source_exchange')}→{dest} "
                f"${float(t.get('amount_usd') or 0.0):.2f}（已到账 ${net:.2f}，原 FAILED：{old_err[:80] or '-'}）"
                f" → COMPLETED，保留 {dest} 中心现货"
            )
            self._audit_event("TRANSFER_UPDATE", {
                "task_id": tid, "position_id": t.get("position_id"), "coin": t.get("coin"),
                "from_state": TRANSFER_FAILED, "to_state": TRANSFER_COMPLETED,
                "source_exchange": t.get("source_exchange"), "dest_exchange": dest,
                "amount_usd": float(t.get("amount_usd") or 0.0), "net_usd": net,
                "network": t.get("network"), "ambiguous": False,
                "legacy_migrated": True, "migrated_from_error": old_err,
            }, trade_id=str(t.get("position_id") or ""))
        if moved:
            try:
                self.store.save()
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! 保存历史任务迁移状态失败：{exc}")
        return moved

    def _process_transfers(self, now: float) -> bool:
        """推进所有进行中的直连划转任务；任何异常都不影响 5s 风控巡检。"""
        try:
            self._migrate_legacy_hub_tasks(now)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 历史到账任务迁移异常（不影响本轮）：{exc}")
        changed = False
        for task in list(self.store.transfers):
            state = task.get("state")
            if state not in TRANSFER_ACTIVE_STATES:
                continue
            before = state
            was_ambiguous = bool(task.get("ambiguous"))
            try:
                did = self.funding.process_task(task, now, persist=self.store.save)
            except Exception as exc:  # noqa: BLE001
                task["last_error"] = f"状态机异常：{exc}"
                self._log(f"  ! 划转任务 {task.get('id')} 处理异常（不影响风控，下轮重试）：{exc}")
                did = False
            after = task.get("state")
            is_ambiguous = bool(task.get("ambiguous"))
            if did or after != before:
                changed = True
                amt = float(task.get("amount_usd") or 0.0)
                net = float(task.get("net_amount") or task.get("net_est_usd") or 0.0)
                msg = (f"划转 {task.get('id')} [{before}→{after}] "
                       f"{task.get('source_exchange')}→{task.get('dest_exchange')} "
                       f"${amt:.2f}（净≈${net:.2f}，网络 {task.get('network')}）")
                if task.get("last_error"):
                    msg += f" | {task['last_error']}"
                self._log("  " + msg)
                self._audit_event("TRANSFER_UPDATE", {
                    "task_id": task.get("id"), "position_id": task.get("position_id"),
                    "coin": task.get("coin"), "from_state": before, "to_state": after,
                    "source_exchange": task.get("source_exchange"),
                    "dest_exchange": task.get("dest_exchange"),
                    "amount_usd": amt, "net_usd": net,
                    "network": task.get("network"), "ambiguous": is_ambiguous,
                    "last_error": task.get("last_error") or "",
                }, trade_id=str(task.get("position_id") or ""))
            tid = task.get("id")
            route = f"{task.get('source_exchange')}→{task.get('dest_exchange')} ${float(task.get('amount_usd') or 0.0):.2f}"
            if is_ambiguous and not was_ambiguous:
                self._notify(
                    f"划转结果不明 {tid}（{route}）：{task.get('last_error') or '提现结果无法确认'}；"
                    f"禁止自动重试，需人工核对提现记录/余额",
                    key=f"transfer-ambiguous-{tid}", level="CRITICAL",
                )
            elif after in (TRANSFER_FAILED, TRANSFER_SKIPPED) and after != before:
                lvl = "CRITICAL" if after == TRANSFER_FAILED else "WARN"
                self._notify(
                    f"划转 {after} {tid}（{route}）：{task.get('last_error') or '未执行'}",
                    key=f"transfer-{after}-{tid}", level=lvl,
                )
            elif (after == TRANSFER_COMPLETED and after != before
                  and str(task.get("position_id") or "").startswith(self.REBALANCE_POSITION_PREFIX)):
                net_done = float(task.get("net_amount") or task.get("net_est_usd") or 0.0)
                if str(task.get("rebalance_kind") or "") != "sweep":
                    self._skip_sweep_once = True
                dest_ex = str(task.get("dest_exchange") or "").lower()
                dest_is_hub = bool(task.get("dest_hub")) or dest_ex == self._rebalance_hub()
                if str(task.get("rebalance_kind") or "") == "sweep":
                    done_txt = (
                        f"✅ 资金回笼到账：{task.get('source_exchange')}→{dest_ex} "
                        f"净 ${net_done:.2f} 已回笼到 {dest_ex} 中心现货，"
                        f"下一步由 {dest_ex} 统一分配开仓"
                    )
                elif dest_is_hub:
                    done_txt = (
                        f"✅ 资金补足到账：{task.get('source_exchange')}→{dest_ex} "
                        f"净 ${net_done:.2f} 已到中心所现货，立即重新评估开仓"
                    )
                else:
                    done_txt = (
                        f"✅ 资金补足到账：{task.get('source_exchange')}→{dest_ex} "
                        f"净 ${net_done:.2f} 已到期货账户，立即重新评估开仓"
                    )
                self._notify(done_txt, key=f"rebalance-done-{tid}", level="INFO")
        if changed:
            try:
                self.store.save()
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ! 保存划转状态失败：{exc}")
        return changed

    # ------------------------------------------------------------------ 开仓前按需补足资金
    REBALANCE_POSITION_PREFIX = "rebalance"

    @staticmethod
    def _is_balance_shortfall(detail: object) -> bool:
        return "余额不足，需划转" in str(detail or "")

    def _rebalance_tasks(self) -> list[dict]:
        return [t for t in self.store.transfers
                if str(t.get("position_id") or "").startswith(self.REBALANCE_POSITION_PREFIX)]

    def _rebalance_active_tasks(self) -> list[dict]:
        return [t for t in self._rebalance_tasks() if t.get("state") in TRANSFER_ACTIVE_STATES]

    @staticmethod
    def _is_transient_rebalance_error(err: str) -> bool:
        txt = str(err or "").lower()
        return ("rw00441" in txt or "still being confirmed on the blockchain" in txt
                or "链上确认" in str(err or ""))

    def _rebalance_recent_block(self, target: str, now: float) -> str:
        """返回当前不可自动补足的原因（空串=可发起）。"""
        tasks = self._rebalance_tasks()
        for t in tasks:
            if t.get("state") in TRANSFER_ACTIVE_STATES:
                return (f"补足划转进行中（{t.get('source_exchange')}→{t.get('dest_exchange')} "
                        f"{t.get('state')}）")
            if t.get("ambiguous") or (t.get("state") == TRANSFER_FAILED and t.get("withdraw_id")):
                return (f"历史补足任务 {t.get('id')} 结果不明/提现提交后失败，"
                        f"禁止自动重试，需人工核对提现记录")
        cut = now - max(0.0, float(settings.REBALANCE_FAIL_COOLDOWN_S))
        cut_transient = now - max(0.0, float(settings.REBALANCE_TRANSIENT_COOLDOWN_S))
        for t in reversed(tasks):
            if str(t.get("dest_exchange") or "").lower() != target:
                continue
            if t.get("state") not in (TRANSFER_FAILED, TRANSFER_SKIPPED):
                continue
            upd = float(t.get("updated_ts") or 0.0)
            err = str(t.get("last_error") or "")
            if self._is_transient_rebalance_error(err):
                # 链上确认中(RW00441)等瞬时错误：短冷却后自动重试，不占用 30 分钟失败冷却
                if upd >= cut_transient:
                    return (f"{target} 上次补足 {t.get('state')}（{err[:80]}），"
                            f"{float(settings.REBALANCE_TRANSIENT_COOLDOWN_S):g} 秒冷却中")
                continue
            if upd >= cut:
                return (f"{target} 上次补足 {t.get('state')}（{err[:80]}），"
                        f"{float(settings.REBALANCE_FAIL_COOLDOWN_S) / 60.0:g} 分钟冷却中")
        day = time.strftime("%Y-%m-%d", time.localtime(now))
        cnt = sum(1 for t in tasks
                  if time.strftime("%Y-%m-%d", time.localtime(float(t.get("created_ts") or 0.0))) == day)
        if cnt >= int(settings.REBALANCE_MAX_PER_DAY):
            return f"今日自动补足已达上限 {int(settings.REBALANCE_MAX_PER_DAY)} 笔"
        return ""

    def _rebalance_active_block(self) -> str:
        active = self._rebalance_active_tasks()
        if not active:
            return ""
        t = active[-1]
        label = "资金回笼" if str(t.get("rebalance_kind") or "") == "sweep" else "资金补足"
        return (f"{label} {t.get('source_exchange')}→{t.get('dest_exchange')} 提现 "
                f"${float(t.get('amount_usd') or 0.0):.2f}（净≈${float(t.get('net_est_usd') or 0.0):.2f}）"
                f"状态 {t.get('state')}")

    def _rebalance_hub(self) -> str:
        hub = str(getattr(settings, "REBALANCE_HUB_EXCHANGE", "binance") or "binance").strip().lower()
        return hub if hub in self.clients else ""

    @staticmethod
    def _floor2(v: float) -> float:
        return math.floor(max(0.0, float(v)) * 100.0 + 1e-9) / 100.0

    @staticmethod
    def _ceil2(v: float) -> float:
        return math.ceil(max(0.0, float(v)) * 100.0 - 1e-9) / 100.0

    def _current_notional(self) -> float:
        """当前每腿名义仓位：优先本行动态规划值，其次 settings fallback（测试/未启用分配时）。"""
        live = getattr(self.policy, "live_notional_usd", None)
        if live is not None and float(live) > 0:
            return float(live)
        return float(settings.per_leg_notional_usd())

    def _open_req_min(self, ex: str, notional: float) -> float:
        """单腿开仓最低可用余额：保证金(6x 硬上限)+手续费预留+安全垫。"""
        lev = float(settings.open_exchange_leverage())
        buf = 1.0 + max(0.0, float(settings.MARGIN_BUFFER_PCT)) / 100.0
        pad = max(0.0, float(settings.REBALANCE_TOPUP_BUFFER_USDT))
        fee_bps = float(self.fee_bps.get(ex, settings.TAKER_FEE_BPS.get(ex, 6.0)) or 0.0)
        fee_reserve = max(0.0, float(notional) * fee_bps / 10000.0)
        return float(notional) * buf / lev + fee_reserve + pad

    def _exchange_min_notional(self, ex: str, leg) -> float:
        """交易所最小下单名义额（min_notional 与 min_qty×乘数×价格取大；无法读取返回 0）。"""
        client = self.clients.get(ex)
        if client is None:
            return 0.0
        try:
            rules = client.instrument(leg.symbol)
        except Exception:  # noqa: BLE001
            return 0.0
        if rules is None:
            return 0.0
        need = max(0.0, float(getattr(rules, "min_notional", 0.0) or 0.0))
        min_qty = max(0.0, float(getattr(rules, "min_qty", 0.0) or 0.0))
        step = max(0.0, float(getattr(rules, "qty_step", 0.0) or 0.0))
        qty_floor = max(min_qty, step)
        mult = max(0.0, float(getattr(leg, "mult", 1.0) or 1.0))
        price = max(0.0, float(getattr(leg, "price", 0.0) or 0.0))
        if qty_floor > 0 and price > 0:
            need = max(need, qty_floor * mult * price)
        return need

    def _min_order_block(self, notional: float, leg_map: dict[str, Any]) -> str:
        """动态每腿名义低于任一腿交易所最小下单/名义额时的拒绝原因。"""
        for ex, leg in leg_map.items():
            need = self._exchange_min_notional(ex, leg)
            if need > 0 and float(notional) + 1e-9 < need:
                return (f"动态仓位不足：每腿名义 ${float(notional):g} 低于 {ex} "
                        f"{getattr(leg, 'symbol', '')} 交易所最小下单名义 ${need:g}"
                        f"（min_notional/min_qty×乘数×价格，拒绝分配/开仓）")
        return ""

    def _plan_open_funding(self, cand: Opportunity, now: float) -> dict:
        """只读规划开仓前资金调度（不划转、不创建任务、不落盘）：

        中心所（hub）口径：中心所以现货为资金池（合约可用先归拢到现货），所有非中心所可用余额
        先回笼到中心所现货；再由中心所现货按 B 动态计算 M = floor((B - F)/2)，向两腿分配整数净额，
        每腿名义 = M × LEVERAGE（实际敞口），交易所杠杆固定 6x 硬上限。
        已到位且两腿基本一致（funded）时无需划转，直接用两腿实际余额确定动态 notional。
        """
        hub = self._rebalance_hub()
        base: dict = {
            "ok": True, "needed": False, "action": "noop", "reason": "", "notional": 0.0,
            "principal": 0.0, "hub": hub, "balances": {}, "hub_spot": 0.0, "hub_futures": 0.0,
            "hub_futures_to_spot": 0.0, "hub_internal_spot_to_futures": 0.0,
            "req_min": {}, "plan": [], "kind": "shortfall", "goal": 0.0, "fee_h": 0.0, "pool": 0.0,
        }
        if not bool(getattr(settings, "REBALANCE_ENABLED", True)):
            base["action"] = "disabled"
            base["reason"] = "自动补足未启用（REBALANCE_ENABLED=false）"
            base["notional"] = float(settings.per_leg_notional_usd())
            base["principal"] = base["notional"] / max(float(settings.LEVERAGE or 5.0), 1e-9)
            return base
        if any(p.status == "OPEN" for p in self.store.positions):
            base["reason"] = "当前有持仓，不自动补足（仅空仓等待开仓时触发）"
            return base
        lx, sx = cand.long.exchange.lower(), cand.short.exchange.lower()
        leg_ex = [lx, sx]
        if lx == sx:
            base["reason"] = "两腿为同一交易所"
            return base
        if not hub:
            base.update(ok=False, needed=True, action="blocked",
                        reason=(f"中心交易所未配置客户端"
                                f"（{getattr(settings, 'REBALANCE_HUB_EXCHANGE', 'binance')}）"))
            return base
        base["hub"] = hub
        avail: dict[str, float] = {}
        hub_spot = 0.0
        for ex in self.clients:
            try:
                if ex == hub:
                    hv = max(0.0, float(self.clients[ex].available_usd() or 0.0))
                    hub_spot = max(0.0, float(self.clients[ex].spot_available_usd() or 0.0))
                    avail[ex] = hv
                else:
                    avail[ex] = max(0.0, float(self.clients[ex].available_usd() or 0.0))
            except Exception as exc:  # noqa: BLE001
                base.update(ok=False, needed=True, action="blocked",
                            reason=f"{ex} 可用余额查询失败（{type(exc).__name__}: {exc}）")
                return base
        base["balances"] = avail
        base["hub_spot"] = hub_spot
        base["hub_futures"] = avail.get(hub, 0.0)
        parity_pct = max(0.0, float(getattr(settings, "REBALANCE_PARITY_PCT", 10.0)))
        parity_min = max(0.0, float(getattr(settings, "REBALANCE_PARITY_MIN_USDT", 2.0)))
        min_wd = max(max(0.0, float(settings.REBALANCE_MIN_TRANSFER_USDT)),
                     float(settings.TRANSFER_MIN_WITHDRAW_USDT))
        lev_real = max(float(settings.LEVERAGE or 5.0), 1e-9)

        # 1) 已到位且两腿本金基本一致：无需任何划转，按两腿实际可用余额确定动态名义
        #    hub 作为候选腿时，中心所现货可视同该腿本金（免费内部划入期货，_maybe_rebalance_for_open 执行）
        leg_funds = {ex: avail.get(ex, 0.0) + (hub_spot if ex == hub else 0.0) for ex in leg_ex}
        a_lx, a_sx = leg_funds[lx], leg_funds[sx]
        m_funded = float(math.floor(min(a_lx, a_sx) + 1e-9))
        if m_funded > 0:
            notional_f = m_funded * lev_real
            req_f = {ex: self._open_req_min(ex, notional_f) for ex in leg_ex}
            tol_f = max(parity_min, parity_pct / 100.0 * max(a_lx, a_sx))
            if (all(leg_funds.get(ex, 0.0) + 1e-9 >= req_f[ex] for ex in leg_ex)
                    and abs(a_lx - a_sx) <= tol_f + 1e-9):
                leg_map_f = {lx: cand.long, sx: cand.short}
                why_min_f = self._min_order_block(notional_f, leg_map_f)
                if why_min_f:
                    base.update(ok=False, needed=True, action="blocked",
                                principal=m_funded, notional=notional_f, req_min=req_f,
                                goal=m_funded, reason=why_min_f)
                    return base
                s2f_f = (max(0.0, m_funded - avail.get(hub, 0.0)) if hub in leg_ex else 0.0)
                base.update(
                    ok=True, needed=False, action="funded", principal=m_funded,
                    notional=notional_f, req_min=req_f, goal=m_funded,
                    hub_internal_spot_to_futures=round(s2f_f, 6),
                    reason=(f"两腿本金已基本一致（{lx} ${a_lx:.2f} / {sx} ${a_sx:.2f}，"
                            f"差 ${abs(a_lx - a_sx):.2f} ≤ 容忍 ${tol_f:.2f}），"
                            f"动态每腿净本金 ${m_funded:.0f} → 名义 ${notional_f:g}"),
                )
                return base

        base["needed"] = True
        base["ok"] = False
        if not bool(getattr(settings, "TRANSFER_ENABLED", True)):
            base.update(action="blocked", reason="直连划转未启用（TRANSFER_ENABLED=false）")
            return base

        def route(src: str) -> tuple[str, float] | None:
            client = self.clients.get(src)
            if client is None:
                return None
            network, _blocked = self.funding._pick_network(
                client, dest_client=self.clients.get(hub), source_exchange=src)
            if not network:
                return None
            return network, float(settings.transfer_fee_for(src, network))

        # 2) 非中心所仍有可用余额（≥最低提现额）：先全部回笼到中心所现货，下一轮到账后再统一分配
        sweepers = [ex for ex in self.clients if ex != hub and avail.get(ex, 0.0) + 1e-9 >= min_wd]
        if sweepers:
            if not bool(getattr(settings, "REBALANCE_SWEEP_ENABLED", True)):
                base.update(action="blocked",
                            reason=("非中心所仍有资金且自动回笼已关闭（REBALANCE_SWEEP_ENABLED=false）："
                                    + "、".join(f"{ex} ${avail.get(ex, 0.0):.2f}" for ex in sweepers)))
                return base
            sweep_plan: list[tuple[str, str, float, str, float]] = []
            unroutable: list[str] = []
            for ex in sweepers:
                a = avail.get(ex, 0.0)
                r = route(ex)
                if r is None:
                    unroutable.append(f"{ex} ${a:.2f}")
                    continue
                network, fee = r
                gross = self._floor2(a)
                if gross + 1e-9 < min_wd or gross <= fee + 1e-9:
                    unroutable.append(f"{ex} ${a:.2f}")
                    continue
                sweep_plan.append((ex, hub, gross, network, fee))
            if not sweep_plan:
                base.update(action="blocked",
                            reason=(f"{'/'.join(unroutable)} 暂无法提现回笼到 {hub}"
                                    f"（提现网络不可用或余额不足付手续费）"))
                return base
            block = self._rebalance_recent_block(hub, now)
            if block:
                base.update(action="blocked", reason=block)
                return base
            h_fut_s = avail.get(hub, 0.0)
            h_fut_move_s = self._floor2(h_fut_s) if h_fut_s >= 0.01 else 0.0
            r_hub_s = route(hub)
            fee_h_s = float(r_hub_s[1]) if r_hub_s is not None else 0.0
            pool_after = (hub_spot + h_fut_move_s
                          + sum(max(0.0, gross - fee) for _s, _d, gross, _n, fee in sweep_plan))
            legs_non_hub_n = len([e for e in leg_ex if e != hub])
            m_est = float(settings.dynamic_per_leg_principal(pool_after, fee_h_s * legs_non_hub_n))
            base.update(
                action="sweep", kind="sweep", plan=sweep_plan,
                hub_futures_to_spot=h_fut_move_s, pool=pool_after, fee_h=fee_h_s,
                principal=m_est, notional=m_est * lev_real,
                reason=(f"资金尚未归拢到中心所 {hub}：先回笼 "
                        + "、".join(f"{src} ${avail.get(src, 0.0):.2f}" for src, *_r in sweep_plan)
                        + f"（当前 {hub} 现货 ${hub_spot:.2f} / 合约 ${h_fut_s:.2f}；"
                        f"回笼后预计每腿净本金 ${m_est:.0f} → 名义 ${m_est * lev_real:g}）"),
            )
            return base

        # 3) 干净的中心所现货分配：B = 中心所现货 + 可内部归拢的合约余额
        h_fut = avail.get(hub, 0.0)
        h_fut_move = self._floor2(h_fut) if h_fut >= 0.01 else 0.0
        dust_h = max(0.0, h_fut - h_fut_move)
        pool = hub_spot + h_fut_move
        base["pool"] = pool
        base["hub_futures_to_spot"] = h_fut_move
        legs_non_hub = [e for e in leg_ex if e != hub]
        r_hub = route(hub)
        if r_hub is None:
            base.update(action="blocked",
                        reason=f"中心交易所 {hub} 提现网络暂不可用，无法向两腿分配资金")
            return base
        network_h, fee_h = r_hub
        base["fee_h"] = fee_h
        fees_total = fee_h * len(legs_non_hub)
        m = float(settings.dynamic_per_leg_principal(pool, fees_total))
        while m > 0:
            notional = m * lev_real
            gross_each = self._ceil2(m + fee_h)
            used = (m if hub in leg_ex else 0.0) + gross_each * len(legs_non_hub)
            if used <= pool + 1e-9:
                break
            m -= 1.0
        if m <= 0:
            base.update(action="blocked",
                        reason=(f"动态仓位不足：中心所 {hub} 现货 ${pool:.2f} 扣除提现分配费 "
                                f"${fees_total:.2f} 后无法为每腿分配至少 $1 净本金"))
            return base
        notional = m * lev_real
        gross_each = self._ceil2(m + fee_h)
        why_min = self._min_order_block(notional, {lx: cand.long, sx: cand.short})
        if why_min:
            base.update(ok=False, needed=True, action="blocked", principal=m,
                        notional=notional, goal=m, reason=why_min)
            return base
        req = {ex: self._open_req_min(ex, notional) for ex in leg_ex}
        post_fut: dict[str, float] = {}
        for ex in leg_ex:
            if ex == hub:
                post_fut[ex] = dust_h + (m if hub in leg_ex else 0.0)
            else:
                post_fut[ex] = avail.get(ex, 0.0) + max(0.0, gross_each - fee_h)
        p_lx, p_sx = post_fut.get(lx, 0.0), post_fut.get(sx, 0.0)
        post_tol = max(parity_min, parity_pct / 100.0 * max(p_lx, p_sx))
        if (p_lx + 1e-9 < req[lx] or p_sx + 1e-9 < req[sx]
                or abs(p_lx - p_sx) > post_tol + 1e-9):
            need_floor = max(req[lx], req[sx])
            base.update(
                action="blocked", req_min=req, notional=notional, principal=m, goal=m,
                reason=(f"动态仓位不足：每腿净本金 ${m:.0f}（{lx} ${p_lx:.2f} / {sx} ${p_sx:.2f}）"
                        f" < 最低可用 ${need_floor:.2f}（保证金+手续费预留+安全垫；"
                        f"名义 ${notional:g} @{lev_real:g}x，交易所杠杆 "
                        f"{settings.open_exchange_leverage():g}x，中心所现货 ${pool:.2f}，"
                        f"分配费 ${fees_total:.2f}）或两腿不一致（容忍 ${post_tol:.2f}）"),
            )
            return base
        plan = [(hub, e, gross_each, network_h, fee_h) for e in legs_non_hub]
        for dst in legs_non_hub:
            block = self._rebalance_recent_block(dst, now)
            if block:
                base.update(action="blocked", reason=block, req_min=req,
                            notional=notional, principal=m, goal=m)
                return base
        short_any = any(avail.get(ex, 0.0) + 1e-9 < req[ex] for ex in leg_ex)
        base.update(
            ok=False, needed=True, action="allocate",
            kind=("shortfall" if short_any else "parity"),
            principal=m, notional=notional, req_min=req, goal=m, plan=plan,
            hub_internal_spot_to_futures=(m if hub in leg_ex else 0.0),
            reason=(f"中心所 {hub} 现货 ${hub_spot:.2f}"
                    + (f" + 合约归拢 ${h_fut_move:.2f}" if h_fut_move > 0 else "")
                    + f" = 资金池 ${pool:.2f}，分配费 ${fees_total:.2f} → 每腿净本金 ${m:.0f}"
                    f"（名义 ${notional:g} @ {lev_real:g}x 实际敞口 / 交易所杠杆 "
                    f"{settings.open_exchange_leverage():g}x）："
                    + "、".join(f"{hub}→{e} 提现 ${gross_each:.2f}（净≈${gross_each - fee_h:.2f}）"
                                for e in legs_non_hub)),
        )
        return base

    def _create_rebalance_tasks(self, plan: list[tuple[str, str, float, str, float]], *,
                                now: float, kind: str, cand: Opportunity | None = None,
                                avail: dict[str, float] | None = None,
                                req_min: dict[str, float] | None = None,
                                goal: float = 0.0,
                                plan_principal_usd: float | None = None,
                                plan_notional_usd: float | None = None) -> tuple[list[dict], list[str], list[dict]]:
        """创建资金调度任务并落盘/审计/通知；返回 (成功创建, 文案行, 失败任务)。"""
        created: list[dict] = []
        lines: list[str] = []
        failed: list[dict] = []
        avail = avail or {}
        min_wd = max(max(0.0, float(settings.REBALANCE_MIN_TRANSFER_USDT)),
                     float(settings.TRANSFER_MIN_WITHDRAW_USDT))
        for src, dst, gross, network, fee in plan:
            gross = round(float(gross), 6)
            if gross + 1e-9 < min_wd or gross <= float(fee) + 1e-9:
                continue
            if kind == "sweep":
                prefix = "开仓前资金归集" if cand is not None else "平仓后资金回笼"
                reason = f"{prefix}到 {dst}：{src} 可用 ${avail.get(src, 0.0):.2f}"
            else:
                label_txt = "本金拉平" if kind == "parity" else "分配"
                reason = (f"开仓前{label_txt} {cand.coin if cand is not None else ''} "
                          f"{dst} 可用 ${avail.get(dst, 0.0):.2f}，目标 ${goal:.2f}"
                          + (f"（最低 ${req_min[dst]:.2f}）" if req_min and dst in req_min else "")).strip()
            task = self.funding.create_task(
                position_id="rebalance", coin="USDT", source_exchange=src, dest_exchange=dst,
                amount_usd=gross, now=now, reason=reason)
            task["rebalance_kind"] = kind
            if plan_principal_usd is not None:
                task["plan_principal_usd"] = round(max(0.0, float(plan_principal_usd)), 6)
            if plan_notional_usd is not None:
                task["plan_notional_usd"] = round(max(0.0, float(plan_notional_usd)), 6)
            if cand is not None:
                task["rebalance_candidate"] = {
                    "coin": cand.coin, "long_exchange": cand.long.exchange.lower(),
                    "short_exchange": cand.short.exchange.lower(),
                }
            self.store.transfers.append(task)
            self.store.save()
            state = task.get("state")
            if state in (TRANSFER_FAILED, TRANSFER_SKIPPED):
                kind_txt = "资金回笼" if kind == "sweep" else "资金补足"
                self._log(f"  ✗ {kind_txt}未发起：{src}→{dst} 提现 ${gross:.2f} | "
                          f"{task.get('last_error') or state}")
                self._audit_event("REBALANCE_FAILED", {
                    "task_id": task.get("id"), "kind": kind, "target": dst,
                    "source_exchange": src, "amount_usd": gross, "state": state,
                    "last_error": task.get("last_error") or "",
                    **({"coin": cand.coin} if cand is not None else {}),
                }, trade_id=str(task.get("id") or ""))
                failed.append(task)
                continue
            created.append(task)
            fee_real = float(task.get("fee_est_usd") or fee)
            net_est = float(task.get("net_est_usd") or 0.0)
            line = (f"{src}→{dst} 提现 ${gross:.2f}（净≈${net_est:.2f}，费≈${fee_real:.2f}，"
                    f"{task.get('network')}）")
            lines.append(line)
            if kind == "sweep":
                label = "开仓前资金归集" if cand is not None else "平仓后资金回笼"
                self._log(f"  💸 {label}已发起：{line}，状态 {state}；回笼到 {dst} 后统一分配开仓")
                ntext = (f"💸 {label}已发起：{src}→{dst} 提现 ${gross:.2f}（预计净 ${net_est:.2f}，"
                         f"手续费≈${fee_real:.2f}，{task.get('network')}）；回笼到 {dst} 后统一分配开仓")
            else:
                label2 = "本金拉平" if kind == "parity" else "余额不足"
                self._log(f"  💸 资金补足已发起：{line}，状态 {state}；到账后自动重新评估开仓")
                ntext = (f"💸 开仓资金补足已发起（{label2}）：{src}→{dst} 提现 ${gross:.2f}"
                         f"（预计净 ${net_est:.2f}，手续费≈${fee_real:.2f}，{task.get('network')}）；"
                         f"到账后自动重新评估 {cand.coin if cand is not None else ''} 开仓")
            audit_data = {
                "task_id": task.get("id"), "kind": kind, "target": dst,
                "source_exchange": src, "amount_usd": gross,
                "net_est_usd": task.get("net_est_usd"), "fee_est_usd": task.get("fee_est_usd"),
                "network": task.get("network"), "reason": task.get("reason"),
                "balances": {ex: round(v, 4) for ex, v in avail.items()},
            }
            if cand is not None:
                audit_data.update({"coin": cand.coin, "long_exchange": cand.long.exchange.lower(),
                                   "short_exchange": cand.short.exchange.lower()})
            if req_min:
                audit_data["required_min"] = {ex: round(v, 4) for ex, v in req_min.items()}
                audit_data["goal_usd"] = round(goal, 4)
            if plan_principal_usd is not None:
                audit_data["plan_principal_usd"] = round(float(plan_principal_usd), 4)
            if plan_notional_usd is not None:
                audit_data["plan_notional_usd"] = round(float(plan_notional_usd), 4)
            self._audit_event("REBALANCE_START", audit_data, trade_id=str(task.get("id") or ""))
            self._notify(ntext, key=f"rebalance-start-{task.get('id')}", level="INFO")
        return created, lines, failed

    def _maybe_sweep_to_hub(self, now: float) -> dict:
        """空仓资金归拢到中心所现货：hub 合约可用→hub 现货；非 hub 可用余额整笔提现回 hub 现货。
        返回 created/tasks/reason/blocked/hard_block/hub_spot/hub_futures/hub_futures_moved。"""
        res: dict = {
            "created": False, "tasks": [], "reason": "", "blocked": "", "hard_block": False,
            "hub_spot": 0.0, "hub_futures": 0.0, "hub_futures_moved": 0.0,
        }
        if not bool(getattr(settings, "REBALANCE_ENABLED", True)):
            return res
        if not bool(getattr(settings, "REBALANCE_SWEEP_ENABLED", True)):
            return res
        if not bool(getattr(settings, "TRANSFER_ENABLED", True)):
            res["blocked"] = "直连划转未启用（TRANSFER_ENABLED=false）"
            return res
        if any(p.status == "OPEN" for p in self.store.positions):
            return res
        if self._rebalance_active_tasks():
            return res
        hub = self._rebalance_hub()
        if not hub:
            res["blocked"] = (f"中心交易所未配置客户端"
                              f"（{getattr(settings, 'REBALANCE_HUB_EXCHANGE', 'binance')}）")
            return res
        hub_client = self.clients.get(hub)
        try:
            hf = max(0.0, float(hub_client.available_usd() or 0.0))
            hs0 = max(0.0, float(hub_client.spot_available_usd() or 0.0))
        except Exception as exc:  # noqa: BLE001
            res["blocked"] = f"中心所 {hub} 余额查询失败（{type(exc).__name__}: {exc}）"
            res["hard_block"] = True
            return res
        res["hub_futures"] = hf
        res["hub_spot"] = hs0
        hf_move = self._floor2(hf) if hf >= 0.01 else 0.0
        hf_now = hf
        if hf_move > 0.0:
            err = ""
            try:
                ok, err = self._transfer_ok(hub_client.transfer_futures_to_spot(hf_move))
            except Exception as exc:  # noqa: BLE001
                ok = False
                err = f"{type(exc).__name__}: {exc}"
            if not ok:
                res["blocked"] = (f"中心所 {hub} 合约→现货划转失败（${hf_move:.2f}）"
                                  + (f"：{err}" if err else ""))
                res["hard_block"] = True
                self._log_periodic(f"hub-sweep-fail:{hub}",
                                   f"  ! 中心所资金归拢失败（本轮禁止分配/开仓）：{res['blocked']}", now)
                self._audit_event("HUB_FUTURES_TO_SPOT_FAILED", {
                    "hub": hub, "amount_usd": hf_move, "error": err or "transfer_futures_to_spot=false",
                }, trade_id="")
                return res
            self._log(f"  🔄 中心所 {hub} 合约→现货归拢 ${hf_move:.2f}"
                      f"（合约可用 ${hf - hf_move:.2f} 保留）")
            self._audit_event("HUB_FUTURES_TO_SPOT", {
                "hub": hub, "amount_usd": hf_move, "before_futures": round(hf, 6),
                "before_spot": round(hs0, 6), "note": "每轮空仓先归拢中心所合约资金到现货资金池",
            }, trade_id="")
            try:
                hs1 = max(0.0, float(hub_client.spot_available_usd() or 0.0))
            except Exception:  # noqa: BLE001
                hs1 = hs0 + hf_move
            hf_now = max(0.0, hf - hf_move)
            res["hub_spot"] = hs1
            res["hub_futures"] = hf_now
            res["hub_futures_moved"] = hf_move
        avail: dict[str, float] = {}
        for ex in self.clients:
            if ex == hub:
                continue
            try:
                avail[ex] = max(0.0, float(self.clients[ex].available_usd() or 0.0))
            except Exception as exc:  # noqa: BLE001
                res["blocked"] = f"{ex} 可用余额查询失败（{type(exc).__name__}: {exc}）"
                res["hard_block"] = True
                return res
        min_wd = max(max(0.0, float(settings.REBALANCE_MIN_TRANSFER_USDT)),
                     float(settings.TRANSFER_MIN_WITHDRAW_USDT))
        plan: list[tuple[str, str, float, str, float]] = []
        unroutable: list[str] = []
        for ex in self.clients:
            if ex == hub:
                continue
            a = avail.get(ex, 0.0)
            if a + 1e-9 < min_wd:
                continue
            client = self.clients.get(ex)
            network, _blocked = (self.funding._pick_network(
                client, dest_client=self.clients.get(hub), source_exchange=ex) if client is not None
                else ("", []))
            fee = float(settings.transfer_fee_for(ex, network)) if network else 0.0
            gross = self._floor2(a)
            if not network or gross + 1e-9 < min_wd or gross <= fee + 1e-9:
                unroutable.append(f"{ex} ${a:.2f}")
                continue
            plan.append((ex, hub, gross, network, fee))
        if not plan:
            if unroutable:
                res["blocked"] = (f"{'/'.join(unroutable)} 暂无法提现回笼到 {hub}"
                                  f"（提现网络不可用或余额不足付手续费）")
            return res
        block = self._rebalance_recent_block(hub, now)
        if block:
            res["blocked"] = block
            self._log_periodic(f"rebalance-sweep-block:{hub}",
                               f"  ! 平仓后资金回笼未发起：{block}", now)
            return res
        created, lines, _failed = self._create_rebalance_tasks(
            plan, now=now, kind="sweep", avail=avail)
        if created:
            res["created"] = True
            res["tasks"] = created
            res["reason"] = "；".join(lines)
        else:
            res["blocked"] = "资金回笼任务均未成功创建"
        return res

    @staticmethod
    def _transfer_ok(res: Any) -> tuple[bool, str]:
        ok = bool(getattr(res, "ok", res))
        err = "" if ok else str(getattr(res, "error", "") or "")
        return ok, err

    def _move_hub_spot_to_futures(self, hub: str, amount: float, label: str) -> tuple[bool, str]:
        hc = self.clients.get(hub)
        if hc is None:
            return False, f"缺少中心所客户端 {hub}"
        err = ""
        try:
            ok, err = self._transfer_ok(hc.transfer_spot_to_futures(amount))
        except Exception as exc:  # noqa: BLE001
            ok = False
            err = f"{type(exc).__name__}: {exc}"
        if not ok:
            reason = (f"中心所 {hub} 现货→期货划转失败（${amount:.2f}）"
                      + (f"：{err}" if err else ""))
            self._log(f"  ! {label}未发起：{reason}")
            self._audit_event("HUB_SPOT_TO_FUTURES_FAILED", {
                "hub": hub, "amount_usd": amount,
                "error": err or "transfer_spot_to_futures=false",
            }, trade_id="")
            return False, reason
        self._log(f"  🔄 中心所 {hub} 现货→期货划转 ${amount:.2f}（{label}）")
        self._audit_event("HUB_SPOT_TO_FUTURES", {
            "hub": hub, "amount_usd": amount,
            "note": "中心所作为候选腿：先划入期货账户作为该腿本金",
        }, trade_id="")
        return True, ""

    def _maybe_rebalance_for_open(self, cand: Opportunity, now: float,
                                  notional: float | None = None, *,
                                  plan: dict | None = None) -> dict:
        """开仓前中心所资金归拢/动态分配：先把资金归拢到中心所现货，再由中心所按
        M = floor((B-F)/2) 向两腿分配整数净本金（实际敞口 M×LEVERAGE，交易所杠杆固定 6x）。
        plan 为只读 _plan_open_funding 预览结果时可透传以避免重复读余额。
        返回 needed/ok/created/action/principal/notional：ok=True 才允许继续开仓。
        """
        res: dict = {"created": False, "tasks": [], "reason": "", "target": "", "needed": False,
                     "ok": True, "action": "", "principal": 0.0, "notional": 0.0, "plan": plan or {}}
        if not bool(getattr(settings, "REBALANCE_ENABLED", True)):
            res["reason"] = "自动补足未启用（REBALANCE_ENABLED=false）"
            res["action"] = "disabled"
            res["notional"] = float(notional or settings.per_leg_notional_usd())
            return res
        if any(p.status == "OPEN" for p in self.store.positions):
            res["reason"] = "当前有持仓，不自动补足（仅空仓等待开仓时触发）"
            res["action"] = "noop"
            return res
        lx, sx = cand.long.exchange.lower(), cand.short.exchange.lower()
        if lx == sx:
            res["reason"] = "两腿为同一交易所"
            res["action"] = "noop"
            return res
        plan = plan if plan is not None else self._plan_open_funding(cand, now)
        action = str(plan.get("action") or "")
        res["action"] = action
        res["target"] = str(plan.get("hub") or self._rebalance_hub() or "")
        res["needed"] = bool(plan.get("needed"))
        res["ok"] = bool(plan.get("ok"))
        res["principal"] = float(plan.get("principal") or 0.0)
        res["notional"] = float(plan.get("notional") or 0.0)
        res["plan"] = plan
        if res["notional"] > 0:
            self.policy.live_notional_usd = res["notional"]
        if action in ("funded", "disabled", "noop") and res["ok"]:
            if action == "funded":
                s2f_funded = float(plan.get("hub_internal_spot_to_futures") or 0.0)
                if s2f_funded > 0.005:
                    ok_mv, why_mv = self._move_hub_spot_to_futures(
                        str(plan.get("hub") or res["target"]), s2f_funded,
                        "中心所腿每腿净本金")
                    if not ok_mv:
                        res["ok"] = False
                        res["needed"] = True
                        res["reason"] = why_mv
                        return res
            res["reason"] = str(plan.get("reason") or "")
            return res
        if action == "blocked" or (not res["ok"] and action not in ("sweep", "allocate")):
            res["ok"] = False
            res["needed"] = True
            res["reason"] = str(plan.get("reason") or "资金分配受阻")
            label = "资金回笼" if action == "sweep" else "资金补足"
            self._log_periodic(f"rebalance-block:{lx}:{sx}:{action}",
                               f"  ! {label}未发起：{res['reason']}", now)
            return res
        if action == "sweep":
            hub = res["target"]
            block = self._rebalance_recent_block(hub, now)
            if block:
                res["ok"] = False
                res["reason"] = block
                self._log_periodic(f"rebalance-block:{hub}",
                                   f"  ! 资金回笼未发起（目标 {hub}）：{block}", now)
                return res
            move_spot = float(plan.get("hub_futures_to_spot") or 0.0)
            if move_spot > 0.005:
                hc = self.clients.get(hub)
                err = ""
                try:
                    ok, err = (self._transfer_ok(hc.transfer_futures_to_spot(move_spot))
                               if hc is not None else (False, ""))
                except Exception as exc:  # noqa: BLE001
                    ok = False
                    err = f"{type(exc).__name__}: {exc}"
                if not ok:
                    res["ok"] = False
                    res["reason"] = (f"中心所 {hub} 合约→现货划转失败（${move_spot:.2f}）"
                                     + (f"：{err}" if err else ""))
                    self._log(f"  ! 资金回笼未发起：{res['reason']}")
                    self._audit_event("HUB_FUTURES_TO_SPOT_FAILED", {
                        "hub": hub, "amount_usd": move_spot,
                        "error": err or "transfer_futures_to_spot=false",
                    }, trade_id="")
                    return res
                self._log(f"  🔄 中心所 {hub} 合约→现货归拢 ${move_spot:.2f}")
                self._audit_event("HUB_FUTURES_TO_SPOT", {
                    "hub": hub, "amount_usd": move_spot,
                    "note": "开仓前中心所合约资金并入现货资金池",
                }, trade_id="")
            created, lines, failed = self._create_rebalance_tasks(
                plan.get("plan") or [], now=now, kind="sweep", cand=cand,
                avail=plan.get("balances") or {}, req_min=plan.get("req_min") or None,
                goal=float(plan.get("goal") or 0.0),
            )
            if created:
                res["created"] = True
                res["tasks"] = created
                res["reason"] = "；".join(lines)
                self.store.cooldowns.pop(StateStore.candidate_key(cand.coin, lx, sx), None)
                self.store.save()
            else:
                res["reason"] = "资金回笼任务均未成功创建" + (
                    f"：{failed[0].get('last_error')}" if failed else "")
            return res
        if action == "allocate":
            hub = res["target"]
            hc = self.clients.get(hub)
            if hc is None:
                res["ok"] = False
                res["reason"] = f"缺少中心所客户端 {hub}"
                return res
            move_spot = float(plan.get("hub_futures_to_spot") or 0.0)
            if move_spot > 0.005:
                err = ""
                try:
                    ok, err = self._transfer_ok(hc.transfer_futures_to_spot(move_spot))
                except Exception as exc:  # noqa: BLE001
                    ok = False
                    err = f"{type(exc).__name__}: {exc}"
                if not ok:
                    res["ok"] = False
                    res["reason"] = (f"中心所 {hub} 合约→现货划转失败（${move_spot:.2f}）"
                                     + (f"：{err}" if err else ""))
                    self._log(f"  ! 资金补足未发起：{res['reason']}")
                    self._audit_event("HUB_FUTURES_TO_SPOT_FAILED", {
                        "hub": hub, "amount_usd": move_spot,
                        "error": err or "transfer_futures_to_spot=false",
                    }, trade_id="")
                    return res
                self._log(f"  🔄 中心所 {hub} 合约→现货归拢 ${move_spot:.2f}")
                self._audit_event("HUB_FUTURES_TO_SPOT", {
                    "hub": hub, "amount_usd": move_spot,
                    "note": "开仓前中心所合约资金并入现货资金池",
                }, trade_id="")
            s2f = float(plan.get("hub_internal_spot_to_futures") or 0.0)
            if s2f > 0.005:
                ok_mv, why_mv = self._move_hub_spot_to_futures(
                    hub, s2f, "中心所腿每腿净本金")
                if not ok_mv:
                    res["ok"] = False
                    res["reason"] = why_mv
                    return res
            for dst in dict.fromkeys(p[1] for p in (plan.get("plan") or [])):
                block = self._rebalance_recent_block(dst, now)
                if block:
                    res["ok"] = False
                    res["reason"] = block
                    self._log_periodic(f"rebalance-block:{dst}",
                                       f"  ! 资金补足未发起（目标 {dst}）：{block}", now)
                    return res
            avail_for_log = dict(plan.get("balances") or {})
            avail_for_log[hub] = round(float(plan.get("pool") or 0.0), 6)
            created, lines, failed = self._create_rebalance_tasks(
                plan.get("plan") or [], now=now,
                kind=str(plan.get("kind") or "shortfall"), cand=cand,
                avail=avail_for_log, req_min=plan.get("req_min") or None,
                goal=float(plan.get("goal") or 0.0),
                plan_principal_usd=plan.get("principal"),
                plan_notional_usd=plan.get("notional"),
            )
            if created:
                res["created"] = True
                res["tasks"] = created
                res["reason"] = "；".join(lines)
                self.store.cooldowns.pop(StateStore.candidate_key(cand.coin, lx, sx), None)
                self.store.save()
            else:
                res["reason"] = "补足任务均未成功创建" + (
                    f"：{failed[0].get('last_error')}" if failed else "")
            return res
        res["ok"] = False
        res["reason"] = str(plan.get("reason") or "未知资金调度动作")
        return res

    def _delever_policy_block(self) -> str:
        """减仓/划转/等待恢复期间暂停常规交易决策；划转明确失败或跳过时允许策略管理剩余仓位。"""
        parts: list[str] = []
        for pos in self.store.positions:
            tasks = [t for t in self.store.transfers if t.get("position_id") == pos.id]
            active = [t for t in tasks if t.get("state") in TRANSFER_ACTIVE_STATES]
            if active:
                t = active[-1]
                parts.append(
                    f"{pos.coin} 直连划转 {t.get('state')}（{t.get('source_exchange')}→"
                    f"{t.get('dest_exchange')}）"
                )
            elif pos.delever_active:
                hazard = [t for t in tasks
                          if t.get("ambiguous")
                          or (t.get("state") == TRANSFER_FAILED and t.get("withdraw_id"))]
                if hazard:
                    t = hazard[-1]
                    parts.append(
                        f"{pos.coin} 划转结果不明/提现已提交后失败（{t.get('state')}），"
                        f"需人工核对，禁止自动恢复与常规调仓"
                    )
                elif tasks and all(t.get("state") == TRANSFER_COMPLETED for t in tasks):
                    parts.append(f"{pos.coin} 分级减仓后等待风险稳定/恢复仓位")
                elif not tasks:
                    parts.append(f"{pos.coin} 分级减仓恢复待处理")
        return "；".join(parts)

    @staticmethod
    def _set_liq_baseline(pos: Position, chk: HedgeCheck | None, *, force: bool = False) -> bool:
        changed = False
        if pos.orig_qty_base <= 0:
            pos.orig_qty_base = float(pos.qty or (pos.qty_long_base + pos.qty_short_base) / 2.0 or 0.0)
            changed = True
        if pos.orig_notional_usd <= 0:
            pos.orig_notional_usd = float(pos.notional_usd or 0.0)
            changed = True
        if force:
            new_l = (float(chk.liq_dist_long_pct)
                     if chk is not None and chk.liq_dist_long_pct is not None and chk.liq_dist_long_pct > 0
                     else 0.0)
            new_s = (float(chk.liq_dist_short_pct)
                     if chk is not None and chk.liq_dist_short_pct is not None and chk.liq_dist_short_pct > 0
                     else 0.0)
            if (abs(new_l - pos.init_liq_dist_long_pct) > 1e-9
                    or abs(new_s - pos.init_liq_dist_short_pct) > 1e-9):
                changed = True
            pos.init_liq_dist_long_pct = new_l
            pos.init_liq_dist_short_pct = new_s
        else:
            if (pos.init_liq_dist_long_pct <= 0 and chk is not None
                    and chk.liq_dist_long_pct is not None and chk.liq_dist_long_pct > 0):
                pos.init_liq_dist_long_pct = float(chk.liq_dist_long_pct)
                changed = True
            if (pos.init_liq_dist_short_pct <= 0 and chk is not None
                    and chk.liq_dist_short_pct is not None and chk.liq_dist_short_pct > 0):
                pos.init_liq_dist_short_pct = float(chk.liq_dist_short_pct)
                changed = True
        return changed

    @staticmethod
    def _liq_consumed(pos: Position, chk: HedgeCheck) -> tuple[float | None, float | None, float | None, str]:
        """每腿强平缓冲消耗比例（%）= (1 - 当前强平距离/初始强平距离) × 100。"""
        cl = cs = None
        if pos.init_liq_dist_long_pct > 0 and chk.liq_dist_long_pct is not None:
            cl = (1.0 - float(chk.liq_dist_long_pct) / pos.init_liq_dist_long_pct) * 100.0
        if pos.init_liq_dist_short_pct > 0 and chk.liq_dist_short_pct is not None:
            cs = (1.0 - float(chk.liq_dist_short_pct) / pos.init_liq_dist_short_pct) * 100.0
        max_cons: float | None = None
        leg = ""
        for val, label in ((cl, "多腿"), (cs, "空腿")):
            if val is not None and (max_cons is None or val > max_cons):
                max_cons, leg = val, label
        return cl, cs, max_cons, leg

    def _apply_partial_close(self, pos: Position, rep: PartialCloseReport, now: float,
                             reason: str, step: int, chk: HedgeCheck) -> dict:
        """把一次双腿部分平仓落账：已平部分记入交易，剩余仓位按比例拆分手继费/资费。"""
        pm_l = pos.price_mult_long or 1.0
        pm_s = pos.price_mult_short or 1.0
        lx, sx = pos.long_exchange.lower(), pos.short_exchange.lower()
        closed_l = max(0.0, float(rep.closed_base_long))
        closed_s = max(0.0, float(rep.closed_base_short))
        rem_l = max(0.0, float(rep.remaining_base_long))
        rem_s = max(0.0, float(rep.remaining_base_short))
        before_l, before_s = rem_l + closed_l, rem_s + closed_s
        ref_before = (before_l + before_s) / 2.0
        closed_ref = (closed_l + closed_s) / 2.0
        frac = min(1.0, closed_ref / ref_before) if ref_before > 0 else 0.0

        exit_l = (float(rep.avg_price_long) / pm_l if rep.avg_price_long > 0
                  else (pos.entry_price_long or 0.0))
        exit_s = (float(rep.avg_price_short) / pm_s if rep.avg_price_short > 0
                  else (pos.entry_price_short or 0.0))
        if exit_l <= 0:
            exit_l = pos.entry_price_long or 0.0
        if exit_s <= 0:
            exit_s = pos.entry_price_short or 0.0
        pnl_l = (exit_l - pos.entry_price_long) * closed_l
        pnl_s = (pos.entry_price_short - exit_s) * closed_s

        fee_l_bps = float(self.fee_bps.get(lx, settings.TAKER_FEE_BPS.get(lx, 6.0)))
        fee_s_bps = float(self.fee_bps.get(sx, settings.TAKER_FEE_BPS.get(sx, 6.0)))
        exit_fee_l = closed_l * exit_l * fee_l_bps / 1e4
        exit_fee_s = closed_s * exit_s * fee_s_bps / 1e4
        entry_fee_alloc = max(0.0, pos.entry_fee_usd) * frac
        funding_alloc = pos.funding_est_usd * frac
        usd_l, usd_s = closed_l * exit_l, closed_s * exit_s
        share_l = usd_l / (usd_l + usd_s) if (usd_l + usd_s) > 0 else 0.5
        entry_fee_l = entry_fee_alloc * share_l
        entry_fee_s = entry_fee_alloc * (1.0 - share_l)
        net_l = pnl_l - exit_fee_l - entry_fee_l
        net_s = pnl_s - exit_fee_s - entry_fee_s
        fee_total = entry_fee_alloc + exit_fee_l + exit_fee_s
        price_pnl = pnl_l + pnl_s
        total = price_pnl - fee_total + funding_alloc
        basis_attr: dict = {}
        entry_fill_basis: dict = dict(pos.entry_fill_basis) if isinstance(pos.entry_fill_basis, dict) and pos.entry_fill_basis else {}
        exit_fill_basis: dict = {}
        slippage_attr: dict = {}
        try:
            attr = B.basis_pnl_attribution(
                entry_price_long=pos.entry_price_long, entry_price_short=pos.entry_price_short,
                exit_price_long=exit_l, exit_price_short=exit_s,
                qty_long_base=closed_l, qty_short_base=closed_s,
            )
            basis_attr = attr if attr.get("available") else {}
            if not entry_fill_basis:
                entry_fill_basis = B.fill_basis(
                    avg_price_long=pos.entry_price_long * pm_l,
                    avg_price_short=pos.entry_price_short * pm_s,
                    long_price_mult=pm_l, short_price_mult=pm_s, ts=pos.entry_ts, phase="entry",
                )
            exit_l_native = float(rep.avg_price_long) if rep.avg_price_long > 0 else exit_l * pm_l
            exit_s_native = float(rep.avg_price_short) if rep.avg_price_short > 0 else exit_s * pm_s
            exit_fill_basis = B.fill_basis(
                avg_price_long=exit_l_native, avg_price_short=exit_s_native,
                long_price_mult=pm_l, short_price_mult=pm_s, ts=now, phase="exit",
            )
            slippage_attr = self._basis_slippage_attribution(
                pos, entry_price_long=pos.entry_price_long, entry_price_short=pos.entry_price_short,
                qty_long_base=closed_l, qty_short_base=closed_s,
                exit_price_long=exit_l, exit_price_short=exit_s,
                exit_arrival_refs=getattr(rep, "_basis_arrival_refs", None),
                notional_usd=(pos.notional_usd * frac if pos.notional_usd else None),
            )
        except Exception:  # noqa: BLE001
            pass
        settlements = list(getattr(pos, "cashflow_settlements", []) or [])
        funding_summary = summarize_settlements(settlements)
        has_settlements = bool(funding_summary.get("count"))
        actual_funding_alloc = (funding_summary.get("actual_usd", 0.0) * frac) if has_settlements else None
        actual_funding_income_alloc = (funding_summary.get("income_usd", 0.0) * frac) if has_settlements else None
        actual_funding_expense_alloc = (funding_summary.get("expense_usd", 0.0) * frac) if has_settlements else None
        basis_compact = {
            "basis_identity": pos.basis_identity or {},
            "entry_observation_basis": pos.entry_observation_basis or {},
            "entry_executable_basis": pos.entry_executable_basis or {},
            "entry_fill_basis": entry_fill_basis,
            "exit_fill_basis": exit_fill_basis,
            "entry_basis_pct": basis_attr.get("entry_basis_pct", pos.entry_basis_pct),
            "exit_basis_pct": basis_attr.get("exit_basis_pct"),
            "entry_basis_spread": pos.entry_basis_spread,
            "exit_basis_spread": basis_attr.get("exit_spread"),
            "basis_pct_change": basis_attr.get("basis_pct_change"),
            "basis_spread_change": basis_attr.get("spread_change"),
            "basis_pnl_usd": round(price_pnl, 5),
            "basis_pnl_attribution_only": True,
            "basis_pnl_included_in_price_pnl": True,
            "matched_basis_qty_base": basis_attr.get("matched_basis_qty_base"),
            "matched_basis_pnl_usd": (round(float(basis_attr["matched_basis_pnl_usd"]), 5)
                                      if basis_attr.get("matched_basis_pnl_usd") is not None else None),
            "residual_base_qty": basis_attr.get("residual_base_qty"),
            "residual_leg": basis_attr.get("residual_leg"),
            "residual_price_pnl_usd": (round(float(basis_attr["residual_price_pnl_usd"]), 5)
                                       if basis_attr.get("residual_price_pnl_usd") is not None else None),
            "actual_funding_income_usd": actual_funding_income_alloc,
            "actual_funding_expense_usd": actual_funding_expense_alloc,
            "actual_funding_net_usd": actual_funding_alloc,
            "funding_used_in_total_usd": round(funding_alloc, 5),
            "actual_slippage_usd": slippage_attr.get("actual_slippage_usd"),
            "actual_slippage_status": slippage_attr.get("actual_slippage_status"),
            "actual_slippage_entry_usd": slippage_attr.get("actual_slippage_entry_usd"),
            "actual_slippage_exit_usd": slippage_attr.get("actual_slippage_exit_usd"),
            "entry_expected_basis_usd": pos.entry_expected_basis_usd,
            "entry_expected_funding_usd": pos.entry_expected_funding_usd,
            "entry_expected_fees_usd": pos.entry_expected_fees_usd,
            "entry_expected_slippage_usd": pos.entry_expected_slippage_usd,
            "entry_expected_net_usd": pos.entry_expected_net_usd,
            "entry_expected_horizon_h": pos.entry_expected_horizon_h,
        }
        trace = {
            "id": pos.id, "kind": "partial_delever", "delever_step": step,
            "coin": pos.coin, "mode": pos.mode,
            "long_exchange": pos.long_exchange, "short_exchange": pos.short_exchange,
            "opened_at": round(pos.entry_ts, 1), "closed_at": round(now, 1),
            "held_min": round((now - pos.entry_ts) / 60.0, 2),
            "closed_base": round(closed_ref, 12),
            "closed_base_long": round(closed_l, 12), "closed_base_short": round(closed_s, 12),
            "remaining_base": round((rem_l + rem_s) / 2.0, 12),
            "entry_price_long": pos.entry_price_long, "exit_price_long": exit_l,
            "entry_price_short": pos.entry_price_short, "exit_price_short": exit_s,
            "price_pnl_long_usd": round(pnl_l, 5), "price_pnl_short_usd": round(pnl_s, 5),
            "price_pnl_usd": round(price_pnl, 5),
            "fee_usd": round(fee_total, 5),
            "funding_est_usd": round(funding_alloc, 5),
            "net_leg_pnl_long_usd": round(net_l, 5),
            "net_leg_pnl_short_usd": round(net_s, 5),
            "total_est_usd": round(total, 5),
            "realized_basis_pnl_usd": round(price_pnl, 5),
            "realized_funding_pnl_usd": round(funding_alloc, 5),
            "realized_fee_usd": round(fee_total, 5),
            "unrealized_pnl_usd": None,
            "realized_basis_attribution_only": True,
            "realized_basis_included_in_price_pnl": True,
            **basis_compact,
            "reason": f"分级减仓第{step}次：{reason}",
        }
        self.store.record_trade(trace)
        partial_ledger = dict(trace)
        partial_ledger.update({
            "partial_state": rep.state, "target_base": rep.target_base,
            "close_fraction": rep.close_fraction,
            "entry_fee_alloc_usd": round(entry_fee_alloc, 6),
            "entry_fee_long_usd": round(entry_fee_l, 6),
            "entry_fee_short_usd": round(entry_fee_s, 6),
            "exit_fee_long_usd": round(exit_fee_l, 6),
            "exit_fee_short_usd": round(exit_fee_s, 6),
            "fee_source": "taker_fee_bps_estimate",
            "basis_pnl_usd": round(price_pnl, 5),
            "basis_pnl_formula": basis_attr.get("formula") or (
                "BasisPnL = Q_long*(P_long_exit-P_long_entry) + Q_short*(P_short_entry-P_short_exit); "
                "attribution only, already included in price_pnl_usd"),
            "basis_pnl_double_counted": False,
            "net_formula": ("final_net_usd = price_pnl_usd - entry_fee_alloc_usd - exit_fee_long_usd - "
                            "exit_fee_short_usd + funding_used_in_total_usd; basis_pnl_usd is attribution only "
                            "and is NOT added again"),
            "basis_arrival_refs": pos.basis_arrival_refs or {},
            "actual_slippage_detail": slippage_attr.get("actual_slippage_detail") or {},
            "actual_slippage_pct_of_notional": slippage_attr.get("actual_slippage_pct_of_notional"),
            "actual_slippage_attribution_only": True,
            "actual_slippage_included_in_price_pnl": True,
            "actual_slippage_note": slippage_attr.get("actual_slippage_note") or "",
            "entry_expected_net": pos.entry_expected_net or {},
            "basis_state_last": pos.last_basis_state or "",
            "funding_settlements_summary": funding_summary,
            "entry_expected_net_pct": pos.entry_expected_net_pct,
            "entry_conv_note": pos.entry_conv_note or "",
            "exit_price_long_native": rep.avg_price_long,
            "exit_price_short_native": rep.avg_price_short,
            "exit_orders": {
                "limits": [self._order_dict(r) for r in rep.limit_results],
                "fallbacks": [self._order_dict(r) for r in rep.fallback_results],
                "retries": [self._order_dict(r) for r in rep.retries],
            },
            "final_net_usd": round(total, 5),
        })
        self._audit_trade("PARTIAL_CLOSE", partial_ledger, trade_id=pos.id,
                          event_id=f"partial-{pos.id}-{step}-{int(now * 1000)}")

        # 选择盈利腿 → 亏损腿直连划转
        if net_l > 0 and net_s < 0:
            source_ex, dest_ex, amount = lx, sx, net_l
        elif net_s > 0 and net_l < 0:
            source_ex, dest_ex, amount = sx, lx, net_s
        else:
            source_ex, dest_ex = (lx, sx) if net_l >= net_s else (sx, lx)
            amount = 0.0

        # 更新剩余仓位（入场均价不变；手续费/已计资费按已平比例拆分）
        pos.entry_fee_usd = max(0.0, pos.entry_fee_usd - entry_fee_alloc)
        pos.funding_est_usd = pos.funding_est_usd - funding_alloc
        pos.qty_long = rep.remaining_base_long / (pos.qty_mult_long or pm_l or 1.0)
        pos.qty_short = rep.remaining_base_short / (pos.qty_mult_short or pm_s or 1.0)
        pos.qty_long_base = rem_l
        pos.qty_short_base = rem_s
        pos.qty = (rem_l + rem_s) / 2.0
        mark_l_coin = (float(chk.mark_long) / pm_l) if chk.mark_long else None
        mark_s_coin = (float(chk.mark_short) / pm_s) if chk.mark_short else None
        ref_price = ((mark_l_coin + mark_s_coin) / 2.0
                     if mark_l_coin and mark_s_coin else (exit_l + exit_s) / 2.0)
        if ref_price > 0:
            pos.notional_usd = pos.qty * ref_price
        if mark_l_coin and mark_s_coin:
            pos.last_spread_profit_usd = (mark_s_coin - mark_l_coin) * pos.qty
        pos.delever_active = True
        pos.delever_steps = step
        pos.last_delever_ts = now
        pos.last_restore_attempt_ts = 0.0
        pos.status = "OPEN"
        pos.note = f"分级减仓 {step} 次：已平 {closed_ref:g} 币/腿，剩余 {pos.qty:g} 币/腿"

        return {
            "closed_l": closed_l, "closed_s": closed_s,
            "remaining_l": rem_l, "remaining_s": rem_s,
            "exit_l": exit_l, "exit_s": exit_s,
            "pnl_l": pnl_l, "pnl_s": pnl_s,
            "net_l": net_l, "net_s": net_s,
            "price_pnl": price_pnl, "fee_total": fee_total,
            "funding_alloc": funding_alloc, "total": total,
            "source_exchange": source_ex, "dest_exchange": dest_ex,
            "amount": max(0.0, amount), "frac": frac,
        }

    def _create_delever_transfer(self, pos: Position, now: float, info: dict,
                                 step: int, trigger_consumed_pct: float | None) -> dict | None:
        for t in self.store.transfers:
            if t.get("position_id") == pos.id and t.get("delever_step") == step:
                return t
        for t in self.store.transfers:
            if t.get("position_id") != pos.id:
                continue
            if t.get("ambiguous") or (t.get("withdraw_id") and t.get("state") == TRANSFER_FAILED):
                self._log_periodic(
                    f"{pos.id}:trblock",
                    f"  ! {pos.coin} 存在状态不明/已提交后失败的提现任务，禁止重复提现与自动恢复"
                    f"（需人工核对）；保持当前减仓仓位",
                    now,
                )
                return None
        task = self.funding.create_task(
            position_id=pos.id, coin=pos.coin,
            source_exchange=info["source_exchange"], dest_exchange=info["dest_exchange"],
            amount_usd=info["amount"], now=now,
            reason=(f"分级减仓第{step}次：{info['source_exchange']} 盈利腿净利 "
                    f"${info['amount']:.4f} → {info['dest_exchange']} 补保证金"),
        )
        task["delever_step"] = step
        task["trigger_consumed_pct"] = float(trigger_consumed_pct or 0.0)
        self.store.transfers.append(task)
        self.store.save()
        msg = (f"→ 直连划转[{pos.coin} 第{step}次]：{task.get('source_exchange')}→{task.get('dest_exchange')} "
               f"${float(task.get('amount_usd') or 0):.4f}（预估费 ${float(task.get('fee_est_usd') or 0):.2f}，"
               f"净 ${float(task.get('net_est_usd') or 0):.2f}，网络 {task.get('network')}）状态 {task.get('state')}")
        if task.get("last_error"):
            msg += f" | {task['last_error']}"
        self._log(msg)
        return task

    def _delever_partial(self, pos: Position, chk: HedgeCheck, now: float,
                         *args, **kwargs) -> dict:
        with self._exec_lock:
            return self._delever_partial_unlocked(pos, chk, now, *args, **kwargs)

    def _delever_partial_unlocked(self, pos: Position, chk: HedgeCheck, now: float,
                         consumed_info: tuple[float | None, float | None, float | None, str]):
        max_cons = consumed_info[2] or 0.0
        leg = consumed_info[3]
        step = pos.delever_steps + 1
        lx, sx = pos.long_exchange.lower(), pos.short_exchange.lower()
        pm_l, pm_s = pos.price_mult_long or 1.0, pos.price_mult_short or 1.0
        m_l = pos.qty_mult_long or pm_l
        m_s = pos.qty_mult_short or pm_s
        self._log(
            f"⚠ 强平预防触发 {pos.coin}：{leg}强平缓冲消耗 {max_cons:.1f}% ≥ "
            f"{settings.DELEVER_TRIGGER_CONSUMED_PCT:g}%（初始距离 多 {pos.init_liq_dist_long_pct:.2f}%/"
            f"空 {pos.init_liq_dist_short_pct:.2f}%，当前 多 {chk.liq_dist_long_pct if chk.liq_dist_long_pct is not None else float('nan'):.2f}%/"
            f"空 {chk.liq_dist_short_pct if chk.liq_dist_short_pct is not None else float('nan'):.2f}%）"
            f" → 两腿同步 reduce-only 减仓 {settings.DELEVER_CLOSE_PCT:g}%（第 {step}/{settings.DELEVER_MAX_STEPS} 次）"
        )
        self._notify(
            f"分级减仓触发 {pos.coin}：{leg}强平缓冲消耗 {max_cons:.1f}%（第 {step}/"
            f"{settings.DELEVER_MAX_STEPS} 次，两腿同步减 {settings.DELEVER_CLOSE_PCT:g}%）",
            key=f"delever-{pos.coin}-{step}", level="CRITICAL",
        )
        self._set_state(rs.EMERGENCY,
                        f"{pos.coin} 强平缓冲消耗 {max_cons:.1f}% ≥ "
                        f"{settings.DELEVER_TRIGGER_CONSUMED_PCT:g}%，触发分级减仓第 {step} 次", now)
        self._audit_event("DELEVER_TRIGGER", {
            "position_id": pos.id, "coin": pos.coin, "step": step,
            "step_max": settings.DELEVER_MAX_STEPS,
            "leg": leg, "consumed_pct": max_cons,
            "consumed_long_pct": consumed_info[0], "consumed_short_pct": consumed_info[1],
            "trigger_pct": settings.DELEVER_TRIGGER_CONSUMED_PCT,
            "close_pct": settings.DELEVER_CLOSE_PCT,
            "init_liq_dist_long_pct": pos.init_liq_dist_long_pct,
            "init_liq_dist_short_pct": pos.init_liq_dist_short_pct,
            "liq_dist_long_pct": chk.liq_dist_long_pct,
            "liq_dist_short_pct": chk.liq_dist_short_pct,
            "reason": "强平缓冲消耗触发",
        }, trade_id=pos.id)
        try:
            rep = self.executor.close_partial(
                pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol,
                close_fraction=settings.DELEVER_CLOSE_PCT / 100.0,
                qty_mult_long=m_l, qty_mult_short=m_s,
                fallback_price_long=chk.mark_long, fallback_price_short=chk.mark_short,
            )
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 分级减仓执行异常：{exc}（保留原仓，风控继续）")
            pos.last_delever_ts = now
            return "failed", None, None
        self._log("  " + rep.summary().replace("\n", "\n  "))

        if rep.state == PARTIAL_CLOSED:
            info = self._apply_partial_close(pos, rep, now, "强平缓冲消耗", step, chk)
            fresh = self.monitor.check(pos, now)
            self._set_liq_baseline(pos, fresh, force=True)
            self._log(
                f"  减仓后剩余 多 {info['remaining_l']:g}/空 {info['remaining_s']:g} 币，"
                f"每腿名义≈${pos.notional_usd:.2f}；本步预估 价差 ${info['price_pnl']:+.4f} − 费 "
                f"${info['fee_total']:.4f} + 资费 ${info['funding_alloc']:+.4f} = ${info['total']:+.4f} USD | "
                f"两腿净利 多 ${info['net_l']:+.4f} / 空 ${info['net_s']:+.4f}"
            )
            self._log(
                f"  强平基线已按减仓后重置：多 {pos.init_liq_dist_long_pct:.2f}% / "
                f"空 {pos.init_liq_dist_short_pct:.2f}%"
            )
            task = self._create_delever_transfer(pos, now, info, step, max_cons)
            self._process_transfers(now)
            self._audit_event("DELEVER_DONE", {
                "position_id": pos.id, "coin": pos.coin, "step": step,
                "remaining_base_long": info["remaining_l"], "remaining_base_short": info["remaining_s"],
                "remaining_notional_usd": pos.notional_usd,
                "closed_base": (info["closed_l"] + info["closed_s"]) / 2.0,
                "closed_base_long": info["closed_l"], "closed_base_short": info["closed_s"],
                "price_pnl_usd": round(info["price_pnl"], 6),
                "fee_usd": round(info["fee_total"], 6),
                "funding_alloc_usd": round(info["funding_alloc"], 6),
                "final_step_net_usd": round(info["total"], 6),
                "transfer_id": (task.get("id") if isinstance(task, dict) else None),
            }, trade_id=pos.id)
            self.store.save()
            return "delevered", rep, None

        if rep.state == PARTIAL_UNCERTAIN:
            self._apply_partial_close(pos, rep, now, "强平缓冲消耗（下单结果不明）", step, chk)
            pos.last_delever_ts = now
            pos.status = "PARTIAL_NAKED"
            self._set_state(rs.HALTED,
                            f"{pos.coin} 分级减仓下单结果不明（禁止自动补单，需人工核对）：{rep.detail}", now)
            self._log("  ❗分级减仓下单结果不明，已停止自动补单，引擎停机，需人工核对交易所持仓/挂单")
            self._notify(
                f"分级减仓 {pos.coin} 下单结果不明，引擎停机：{rep.detail}",
                key=f"delever-partial-uncertain-{pos.coin}-{step}", level="CRITICAL",
            )
            self._audit_event("DELEVER_PARTIAL_UNCERTAIN", {
                "position_id": pos.id, "coin": pos.coin, "step": step,
                "detail": rep.detail, "closed_base_long": rep.closed_base_long,
                "closed_base_short": rep.closed_base_short,
            }, trade_id=pos.id)
            return "partial_uncertain", rep, None

        if rep.state == PARTIAL_NAKED:
            self._apply_partial_close(pos, rep, now, "强平缓冲消耗（两腿成交不齐）", step, chk)
            pos.last_delever_ts = now
            pos.status = "PARTIAL_NAKED"
            self._log(
                f"  ❗分级减仓两腿成交不齐（多平 {rep.closed_base_long:g}/空平 {rep.closed_base_short:g} 币，"
                f"剩余 多 {rep.remaining_base_long:g}/空 {rep.remaining_base_short:g} 币），立即全平残余"
            )
            self._notify(
                f"分级减仓两腿成交不齐 {pos.coin}（多平 {rep.closed_base_long:g}/空平 "
                f"{rep.closed_base_short:g} 币，剩余 多 {rep.remaining_base_long:g}/空 "
                f"{rep.remaining_base_short:g} 币），立即全平残余",
                key=f"delever-partial-naked-{pos.coin}-{step}", level="CRITICAL",
            )
            self._audit_event("DELEVER_PARTIAL_NAKED", {
                "position_id": pos.id, "coin": pos.coin, "step": step,
                "detail": rep.detail, "closed_base_long": rep.closed_base_long,
                "closed_base_short": rep.closed_base_short,
                "remaining_base_long": rep.remaining_base_long,
                "remaining_base_short": rep.remaining_base_short,
            }, trade_id=pos.id)
            crep = self._emergency_close(
                pos, now,
                f"分级减仓成交不齐（残余 多 {rep.remaining_base_long:g}/空 {rep.remaining_base_short:g} 币）",
                chk,
            )
            return "partial_naked", rep, crep

        pos.last_delever_ts = now
        if rep.state == PARTIAL_FAILED:
            self._log(
                f"  ! 分级减仓未成交：{rep.detail}；原仓保留，"
                f"{settings.DELEVER_RETRY_S:g}s 后重试（风控继续）"
            )
        else:
            self._log(f"  ! 分级减仓未执行（{rep.state}）：{rep.detail}")
        self._audit_event("DELEVER_FAILED", {
            "position_id": pos.id, "coin": pos.coin, "step": step,
            "state": rep.state, "detail": rep.detail,
            "consumed_pct": max_cons, "leg": leg,
        }, trade_id=pos.id)
        return "failed", rep, None

    def _maybe_restore(self, pos: Position, now: float, chk: HedgeCheck,
                       consumed_pct: float | None):
        if not settings.DELEVER_RESTORE_ENABLED:
            self._log_periodic(f"{pos.id}:restore_off",
                               f"分级减仓恢复已关闭：{pos.coin} 保持当前减仓仓位", now)
            return None
        tasks = [t for t in self.store.transfers if t.get("position_id") == pos.id]
        if not tasks:
            self._log_periodic(f"{pos.id}:restore_notask",
                               f"分级减仓恢复等待：{pos.coin} 尚无对应划转任务记录，暂不恢复", now)
            return None
        if any(t.get("state") in TRANSFER_ACTIVE_STATES for t in tasks):
            return None   # 进行中的任务由 _process_transfers 推进并记录状态变化
        bad = [t for t in tasks if t.get("state") != TRANSFER_COMPLETED]
        if bad:
            last = bad[-1]
            self._log_periodic(
                f"{pos.id}:restore_block",
                f"分级减仓恢复搁置：{pos.coin} 存在未完成的划转任务"
                f"（{last.get('state')}：{last.get('last_error')}）；保持当前减仓仓位，"
                f"不强行恢复（需人工处理）",
                now,
            )
            return None
        if consumed_pct is None:
            self._log_periodic(f"{pos.id}:restore_nobase",
                               f"分级减仓恢复等待：{pos.coin} 缺少强平距离基线，暂不恢复", now)
            return None
        if consumed_pct > settings.DELEVER_RESTORE_MAX_CONSUMED_PCT:
            self._log_periodic(
                f"{pos.id}:restore_risk",
                f"分级减仓恢复等待：{pos.coin} 强平缓冲仍消耗 {consumed_pct:.1f}% > "
                f"{settings.DELEVER_RESTORE_MAX_CONSUMED_PCT:g}%（风险未稳定），暂不恢复",
                now,
            )
            return None
        completed_ts = max(float(t.get("completed_ts") or 0.0) for t in tasks)
        ref_ts = max(float(pos.last_delever_ts or 0.0), completed_ts)
        wait_left = settings.DELEVER_RESTORE_STABLE_S - (now - ref_ts)
        if wait_left > 0:
            self._log_periodic(
                f"{pos.id}:restore_wait",
                f"分级减仓恢复等待：{pos.coin} 资金已到账，风险稳定观察中（约 {wait_left:.0f}s 后恢复）",
                now,
            )
            return None
        if (pos.last_restore_attempt_ts > 0
                and now - pos.last_restore_attempt_ts < settings.DELEVER_RESTORE_RETRY_S):
            return None
        return self._restore_position(pos, chk, now)

    def _restore_position(self, pos: Position, chk: HedgeCheck, now: float):
        with self._exec_lock:
            return self._restore_position_unlocked(pos, chk, now)

    def _restore_position_unlocked(self, pos: Position, chk: HedgeCheck, now: float):
        """资金到账且风险稳定后，按 5x/可用保证金恢复原目标名义，保持两腿币数一致。"""
        lx, sx = pos.long_exchange.lower(), pos.short_exchange.lower()
        c_l, c_s = self.clients.get(lx), self.clients.get(sx)
        if c_l is None or c_s is None:
            self._log_periodic(f"{pos.id}:restore_noclient",
                               f"分级减仓恢复跳过：{pos.coin} 缺少客户端 {lx}/{sx}", now)
            return None
        pm_l, pm_s = pos.price_mult_long or 1.0, pos.price_mult_short or 1.0
        m_l = pos.qty_mult_long or pm_l
        m_s = pos.qty_mult_short or pm_s
        mark_l_coin = (float(chk.mark_long) / pm_l) if chk.mark_long else (pos.entry_price_long or 0.0)
        mark_s_coin = (float(chk.mark_short) / pm_s) if chk.mark_short else (pos.entry_price_short or 0.0)
        if mark_l_coin <= 0 or mark_s_coin <= 0:
            self._log_periodic(f"{pos.id}:restore_nomark",
                               f"分级减仓恢复跳过：{pos.coin} 缺少有效标记价", now)
            pos.last_restore_attempt_ts = now
            return None
        ref_price = (mark_l_coin + mark_s_coin) / 2.0
        try:
            ql_before = abs(float(c_l.position_qty(pos.long_symbol)))
            qs_before = abs(float(c_s.position_qty(pos.short_symbol)))
        except Exception as exc:  # noqa: BLE001
            self._log_periodic(f"{pos.id}:restore_qtyerr",
                               f"分级减仓恢复跳过：{pos.coin} 持仓查询失败：{exc}", now)
            pos.last_restore_attempt_ts = now
            return None
        cur_base_l, cur_base_s = ql_before * m_l, qs_before * m_s
        cur_base = (cur_base_l + cur_base_s) / 2.0
        if cur_base <= 0:
            self._log_periodic(f"{pos.id}:restore_zero",
                               f"分级减仓恢复跳过：{pos.coin} 当前两腿持仓为 0，需人工对账", now)
            return None
        orig_base = pos.orig_qty_base if pos.orig_qty_base > 0 else cur_base
        orig_notional = pos.orig_notional_usd if pos.orig_notional_usd > 0 else pos.notional_usd
        cur_notional = cur_base * ref_price
        cap_notional = max(0.0, orig_notional - cur_notional)
        lev = max(float(pos.leverage or settings.open_exchange_leverage()), 1e-9)
        buf = 1.0 + max(0.0, float(settings.MARGIN_BUFFER_PCT)) / 100.0

        def _avail(client) -> float:
            try:
                return max(0.0, float(client.available_usd()))
            except Exception:  # noqa: BLE001
                return 0.0

        avail_l, avail_s = _avail(c_l), _avail(c_s)
        cap_avail = min(avail_l, avail_s) * lev / buf
        if cur_notional + 1e-9 >= orig_notional:
            # 价格反向上涨后剩余名义已达到/超过原目标，无需再加仓，直接结束本轮减仓恢复
            pos.delever_active = False
            pos.delever_steps = 0
            pos.last_delever_restore_ts = now
            pos.last_restore_attempt_ts = 0.0
            pos.note = f"分级减仓结束：剩余名义 ${cur_notional:.2f} 已达原目标 ${orig_notional:.2f}，无需加仓"
            try:
                fresh = self.monitor.check(pos, now)
            except Exception:  # noqa: BLE001
                fresh = None
            self._set_liq_baseline(pos, fresh, force=True)
            pos.last_monitor_ts = now
            self.store.save()
            self._log(
                f"  ✓ 分级减仓恢复完成（无需加仓）：{pos.coin} 剩余 多 {cur_base_l:g}/空 {cur_base_s:g} 币，"
                f"每腿名义≈${cur_notional:.2f} 已达原目标 ${orig_notional:.2f}；强平基线已重置"
            )
            self._notify(f"分级减仓恢复完成 {pos.coin}：剩余名义 ${cur_notional:.2f} 已达原目标，"
                         f"无需加仓，持仓恢复正常", key=f"restore-done-{pos.coin}", level="INFO")
            self._audit_event("RESTORE", {
                "position_id": pos.id, "coin": pos.coin, "action": "no_add_needed",
                "remaining_notional_usd": cur_notional, "orig_notional_usd": orig_notional,
                "remaining_base_long": cur_base_l, "remaining_base_short": cur_base_s,
            }, trade_id=pos.id)
            self._maybe_leave_emergency(now, f"{pos.coin} 分级减仓恢复完成（无需加仓），退出 EMERGENCY")
            return None
        budget = min(cap_notional, cap_avail)
        if budget < settings.DELEVER_RESTORE_MIN_USD or budget <= 0:
            self._log_periodic(
                f"{pos.id}:restore_small",
                f"分级减仓恢复跳过：{pos.coin} 可恢复名义额 ${budget:.2f} < 最小 "
                f"${settings.DELEVER_RESTORE_MIN_USD:g}（名义剩余 ${cap_notional:.2f}/"
                f"可用保证金上限 ${cap_avail:.2f}）；保持减仓状态",
                now,
            )
            pos.last_restore_attempt_ts = now
            return None
        for ex, sym in ((lx, pos.long_symbol), (sx, pos.short_symbol)):
            try:
                ok = bool(self.clients[ex].set_leverage(sym, lev))
            except Exception as exc:  # noqa: BLE001
                ok = False
                self._log(f"  ! {ex} 设置 {lev:g}x 杠杆异常：{exc}")
            if not ok:
                self._log(f"  ! 分级减仓恢复跳过：{ex} 设置 {lev:g}x 杠杆失败")
                pos.last_restore_attempt_ts = now
                return None

        pos.last_restore_attempt_ts = now
        self._log(
            f"→ 分级减仓恢复：{pos.coin} 划转已到账且风险稳定，按 {lev:g}x 恢复原目标"
            f"（每腿可恢复名义 ${budget:.2f}；当前 ${cur_notional:.2f} → 目标~${orig_notional:.2f}，"
            f"币数 {cur_base:g} → 原 {orig_base:g}，可用保证金 多 ${avail_l:.2f}/空 ${avail_s:.2f}）"
        )
        self._set_state(rs.EMERGENCY, f"{pos.coin} 分级减仓恢复加仓执行中", now)
        self._audit_event("RESTORE", {
            "position_id": pos.id, "coin": pos.coin, "action": "add_position_start",
            "budget_usd": budget, "cur_notional_usd": cur_notional,
            "orig_notional_usd": orig_notional, "cur_base": cur_base, "orig_base": orig_base,
            "avail_long_usd": avail_l, "avail_short_usd": avail_s,
        }, trade_id=pos.id)
        try:
            report = self.scaled.execute(
                pos.coin, lx, sx, budget,
                symbol_map={lx: pos.long_symbol, sx: pos.short_symbol},
                price_map={lx: float(chk.mark_long or mark_l_coin * pm_l),
                           sx: float(chk.mark_short or mark_s_coin * pm_s)},
                mult_map={lx: m_l, sx: m_s},
                price_mult_map={lx: pm_l, sx: pm_s},
                batches=settings.DELEVER_RESTORE_BATCHES,
                slip_tol_pct=100.0,
            )
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 分级减仓恢复执行异常：{exc}（保持减仓仓位，稍后重试）")
            return None
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.state == UNCERTAIN:
            self._set_state(rs.HALTED,
                            f"分级减仓恢复 {pos.coin} 下单结果不明（禁止自动重试，需人工对账）：{report.detail}", now)
            self._log("  ❗恢复加仓下单结果不明，已停止后续批次且引擎停机，需人工核对实际持仓/挂单")
            self._notify(f"分级减仓恢复 {pos.coin} 下单结果不明，引擎停机：{report.detail}",
                         key=f"restore-uncertain-{pos.coin}", level="CRITICAL")
            self._audit_event("RESTORE_UNCERTAIN", {
                "position_id": pos.id, "coin": pos.coin, "detail": report.detail,
                "budget_usd": budget,
            }, trade_id=pos.id)
            return report
        if report.state == NAKED:
            self._set_state(rs.HALTED, f"分级减仓恢复 {pos.coin} 出现裸仓：{report.detail}", now)
            self._log("  ❗恢复加仓出现裸仓，引擎停机，需人工处理")
            self._notify(f"分级减仓恢复 {pos.coin} 出现裸仓，引擎停机：{report.detail}",
                         key=f"restore-naked-{pos.coin}", level="CRITICAL")
            self._audit_event("RESTORE_NAKED", {
                "position_id": pos.id, "coin": pos.coin, "detail": report.detail,
                "budget_usd": budget,
            }, trade_id=pos.id)
            return report
        if not report.ok:
            self._log(
                f"  ✗ 分级减仓恢复未完成（{report.state}），保持当前减仓仓位，"
                f"{settings.DELEVER_RESTORE_RETRY_S:g}s 后重试"
            )
            return report

        try:
            ql_after = abs(float(c_l.position_qty(pos.long_symbol)))
            qs_after = abs(float(c_s.position_qty(pos.short_symbol)))
        except Exception:  # noqa: BLE001
            add_l = float(report.filled_qty_base_long or report.filled_qty_base)
            add_s = float(report.filled_qty_base_short or report.filled_qty_base)
            ql_after, qs_after = ql_before + add_l / m_l, qs_before + add_s / m_s
        new_base_l, new_base_s = ql_after * m_l, qs_after * m_s
        add_l = max(0.0, new_base_l - cur_base_l)
        add_s = max(0.0, new_base_s - cur_base_s)
        avg_add_l_coin = (float(report.avg_price_long) / pm_l
                          if report.avg_price_long > 0 else mark_l_coin)
        avg_add_s_coin = (float(report.avg_price_short) / pm_s
                          if report.avg_price_short > 0 else mark_s_coin)
        old_entry_l = pos.entry_price_long or mark_l_coin
        old_entry_s = pos.entry_price_short or mark_s_coin
        if new_base_l > 0:
            pos.entry_price_long = (cur_base_l * old_entry_l + add_l * avg_add_l_coin) / new_base_l
        if new_base_s > 0:
            pos.entry_price_short = (cur_base_s * old_entry_s + add_s * avg_add_s_coin) / new_base_s
        pos.qty_long = ql_after
        pos.qty_short = qs_after
        pos.qty_long_base = new_base_l
        pos.qty_short_base = new_base_s
        pos.qty = (new_base_l + new_base_s) / 2.0
        add_notional = (float(report.filled_notional_usd)
                        or ((add_l * avg_add_l_coin + add_s * avg_add_s_coin) / 2.0))
        add_fee = add_notional * oneway_fee_pct(lx, sx, self.fee_bps) / 100.0
        pos.entry_fee_usd += add_fee
        pos.notional_usd = pos.qty * ref_price
        if pos.entry_price_long > 0 and pos.entry_price_short > 0:
            pos.entry_price_gap_pct = (
                (pos.entry_price_short - pos.entry_price_long) / pos.entry_price_long * 100.0
            )
            # 恢复加仓后按加权入场重算开仓成本：只含两腿 taker + 滑点，基差单列
            pos.entry_cost_pct = trade_cost_pct(lx, sx, self.fee_bps, self.policy.slippage_bps)
            pos.cost_model = 2
        pos.delever_active = False
        pos.delever_steps = 0
        pos.last_delever_restore_ts = now
        pos.last_restore_attempt_ts = 0.0
        pos.status = "OPEN"
        pos.note = f"分级减仓恢复完成：{pos.qty:g} 币/腿，每腿名义≈${pos.notional_usd:.2f}"
        try:
            fresh = self.monitor.check(pos, now)
        except Exception:  # noqa: BLE001
            fresh = None
        self._set_liq_baseline(pos, fresh, force=True)
        pos.last_monitor_ts = now
        self.store.save()
        for k in [k for k in self._restore_log if k.startswith(f"{pos.id}:")]:
            self._restore_log.pop(k, None)
        self._log(
            f"  ✓ 分级减仓恢复完成：{pos.coin} 多 {new_base_l:g}/空 {new_base_s:g} 币，"
            f"每腿名义≈${pos.notional_usd:.2f}（{lev:g}x 保证金≈${pos.notional_usd / lev:.2f}/边），"
            f"加权入场 多 {pos.entry_price_long:.6g}/空 {pos.entry_price_short:.6g}，"
            f"新增入场费≈${add_fee:.4f}；强平基线已重置 多 {pos.init_liq_dist_long_pct:.2f}%/"
            f"空 {pos.init_liq_dist_short_pct:.2f}%"
        )
        self._notify(
            f"分级减仓恢复完成 {pos.coin}：多 {new_base_l:g}/空 {new_base_s:g} 币，"
            f"每腿名义≈${pos.notional_usd:.2f}，持仓恢复正常",
            key=f"restore-done-{pos.coin}", level="INFO",
        )
        self._audit_event("RESTORE", {
            "position_id": pos.id, "coin": pos.coin, "action": "add_position_done",
            "add_base_long": add_l, "add_base_short": add_s,
            "add_notional_usd": add_notional, "add_fee_usd": round(add_fee, 6),
            "new_base_long": new_base_l, "new_base_short": new_base_s,
            "new_notional_usd": pos.notional_usd,
            "avg_add_price_long": avg_add_l_coin, "avg_add_price_short": avg_add_s_coin,
            "entry_batches": [
                {"index": b.index, "state": b.state, "filled_base": b.filled_base,
                 "avg_price_long": b.avg_price_long, "avg_price_short": b.avg_price_short,
                 "long": self._order_dict(b.long_result),
                 "short": self._order_dict(b.short_result)}
                for b in report.batches
            ],
        }, trade_id=pos.id)
        self._maybe_leave_emergency(now, f"{pos.coin} 分级减仓恢复完成，退出 EMERGENCY")
        return report

    # ------------------------------------------------------------------ 仓位维护 / 紧急风控
    def run_guard_once(self, now: float | None = None) -> dict:
        """拉取真实持仓/标记价做对冲巡检；极端风险立即双腿市价平仓，数据失败不盲目平仓。

        额外执行强平预防：缓冲消耗≥阈值 → 双腿同步减仓 30% → 盈利腿直连划转补保证金 →
        资金到账且风险稳定后按原目标恢复；划转状态机异步推进，任何失败都不阻断风险巡检。
        """
        now = self._now() if now is None else float(now)
        self._process_transfers(now)
        if self.store.halted:
            return {"ts": now, "halted": True, "checked": 0, "results": [], "closed": [],
                    "state": rs.HALTED}
        positions = [p for p in self.store.positions if p.status == "OPEN"]
        if not positions:
            self._guard_stale_cycles = 0
            if self._data_stale_paused:
                self._data_stale_paused = False
                self._log("  ✓ 当前无持仓，解除数据暂停")
                self._notify("仓位数据暂停已解除：当前无持仓，恢复交易决策", key="data-stale-recovered",
                             level="INFO")
            cur = self._runtime_state()
            if cur == rs.EMERGENCY:
                self._maybe_leave_emergency(now, "当前无持仓且无减仓/划转残留，退出 EMERGENCY")
            elif cur in (rs.RECOVERING, rs.DEGRADED):
                self._set_state(rs.NORMAL, f"当前无持仓，{cur} 确认无风险后恢复 NORMAL", now)
            return {"ts": now, "halted": False, "checked": 0, "results": [], "closed": [],
                    "stale_paused": False, "state": self._runtime_state()}

        results: list[HedgeCheck] = []
        closed: list[dict] = []
        delevered: list[dict] = []
        restored: list[dict] = []
        any_state_changed = False
        risk_pending = False
        for pos in positions:
            chk = self.monitor.check(pos, now)
            results.append(chk)
            pos.last_monitor_ts = now
            if chk.current_gap_pct is not None:
                pos.last_price_gap_pct = chk.current_gap_pct
            if chk.price_pnl_usd is not None:
                pos.last_basis_pnl_usd = chk.price_pnl_usd
            if chk.basis_risk_warn:
                until = now + max(30.0, 2.0 * float(settings.MONITOR_INTERVAL_S))
                if pos.basis_warn_until < until:
                    pos.basis_warn_until = until
                    any_state_changed = True
            elif chk.data_ok and pos.basis_warn_until > 0:
                pos.basis_warn_until = 0.0
                any_state_changed = True

            tamper = self._external_tamper_evidence(pos, chk)
            if tamper is not None:
                closed_reports: list[CloseReport] = []
                if tamper["residuals"]:
                    rep = self._emergency_close(
                        pos, now,
                        f"巡检发现外部持仓变动，立即市价平掉残余仓位：{'；'.join(tamper['issues'])[:300]}",
                        chk,
                    )
                    closed.append({"coin": pos.coin, "report": rep})
                    closed_reports.append(rep)
                    self._guard_log.pop(pos.id, None)
                self._handle_external_tamper(
                    tamper["issues"], tamper["mismatches"], tamper["residuals"], now,
                    source="guard_monitor", closed_reports=closed_reports,
                )
                any_state_changed = True
                break

            if chk.level == LEVEL_EMERGENCY:
                reason = "；".join(chk.issues)
                rep = self._emergency_close(pos, now, reason, chk)
                closed.append({"coin": pos.coin, "report": rep})
                self._guard_log.pop(pos.id, None)
                any_state_changed = True
                if not rep.closed and not self.store.halted:
                    risk_pending = True
                if self.store.halted:
                    break
                continue

            if chk.level == LEVEL_HALT:
                reason = "；".join(chk.issues)
                self._log(f"❗仓位巡检异常 {pos.coin}：{reason}")
                self._set_state(rs.HALTED, f"仓位巡检异常（{pos.coin}）：{reason}", now)
                self._guard_log[pos.id] = (LEVEL_HALT, now, reason)
                self._notify(f"仓位巡检异常 {pos.coin}，引擎停机：{reason}",
                             key=f"guard-halt-{pos.coin}", level="CRITICAL")
                any_state_changed = True
                break

            if self._set_liq_baseline(pos, chk):
                any_state_changed = True
            consumed_l, consumed_s, max_cons, cons_leg = self._liq_consumed(pos, chk)
            self._log_guard_check(pos, chk, now)

            triggered = (settings.DELEVER_ENABLED and max_cons is not None
                         and max_cons >= settings.DELEVER_TRIGGER_CONSUMED_PCT)
            if triggered:
                if pos.delever_steps >= settings.DELEVER_MAX_STEPS:
                    reason = (f"分级减仓已达 {pos.delever_steps} 次上限，强平缓冲仍消耗 "
                              f"{max_cons:.1f}% ≥ {settings.DELEVER_TRIGGER_CONSUMED_PCT:g}%"
                              f"（{cons_leg}；初始 多 {pos.init_liq_dist_long_pct:.2f}%/"
                              f"空 {pos.init_liq_dist_short_pct:.2f}%）")
                    rep = self._emergency_close(pos, now, reason, chk)
                    closed.append({"coin": pos.coin, "report": rep})
                    self._guard_log.pop(pos.id, None)
                    any_state_changed = True
                    if not rep.closed and not self.store.halted:
                        risk_pending = True
                    if self.store.halted:
                        break
                    continue
                if pos.last_delever_ts > 0 and now - pos.last_delever_ts < settings.DELEVER_RETRY_S:
                    self._log_periodic(
                        f"{pos.id}:delever_retry",
                        f"分级减仓等待重试 {pos.coin}：缓冲消耗 {max_cons:.1f}%（上次减仓/尝试 "
                        f"{now - pos.last_delever_ts:.0f}s 前，间隔 {settings.DELEVER_RETRY_S:g}s）",
                        now,
                    )
                    continue
                outcome, rep_d, crep = self._delever_partial(
                    pos, chk, now, (consumed_l, consumed_s, max_cons, cons_leg)
                )
                any_state_changed = True
                if outcome == "delevered":
                    delevered.append({"coin": pos.coin, "step": pos.delever_steps, "report": rep_d})
                elif outcome == "partial_naked":
                    if crep is not None:
                        closed.append({"coin": pos.coin, "report": crep})
                    self._guard_log.pop(pos.id, None)
                    if crep is not None and not crep.closed and not self.store.halted:
                        risk_pending = True
                elif outcome in ("failed", "partial_uncertain"):
                    risk_pending = True
                if self.store.halted:
                    break
                continue

            if pos.delever_active:
                rep_r = self._maybe_restore(pos, now, chk, max_cons)
                if rep_r is not None:
                    any_state_changed = True
                    if rep_r.ok:
                        restored.append({"coin": pos.coin, "report": rep_r})
                    if self.store.halted:
                        break

        # 只按仍存续的持仓判定数据完整性：紧急平掉一仓不能掩盖其余持仓的数据缺失
        remaining_positions = [p for p in self.store.positions if p.status == "OPEN"]
        remaining_ids = {p.id for p in remaining_positions}
        active_results = [c for c in results if c.position_id in remaining_ids]
        all_data_ok = all(c.data_ok for c in active_results)
        if not self.store.halted:
            if all_data_ok:
                self._guard_stale_cycles = 0
                if self._data_stale_paused:
                    self._data_stale_paused = False
                    self._log("  ✓ 仓位数据恢复完整，解除数据暂停（未停机），下一轮自动继续交易决策")
                    self._notify("仓位数据暂停已解除：持仓/标记价恢复完整，下一轮自动继续交易决策",
                                 key="data-stale-recovered", level="INFO")
            else:
                self._guard_stale_cycles += 1
                n = self._guard_stale_cycles
                warn_at = max(1, int(settings.MONITOR_STALE_WARN_CYCLES))
                pause_at = max(1, int(settings.MONITOR_STALE_PAUSE_CYCLES))
                if n == warn_at:
                    self._log(f"  ! 仓位巡检连续 {n} 轮未取到完整持仓/标记价"
                              f"（约 {n * settings.MONITOR_INTERVAL_S:g}s），暂不盲目平仓")
                if n >= pause_at and not self._data_stale_paused:
                    self._data_stale_paused = True
                    self._log(
                        f"  ! 仓位巡检连续 {n} 轮无法确认持仓/标记价（API/网络异常），"
                        f"自动暂停交易决策（不盲目平仓、不永久停机；数据恢复后自动继续）"
                    )
                    self._notify(
                        f"仓位数据连续 {n} 轮拉取失败（API/网络异常），已自动暂停交易决策"
                        f"（不盲目平仓、不永久停机；数据恢复后自动继续）",
                        key="data-stale-pause", level="CRITICAL",
                    )

            # 状态机收敛：数据恢复解除 DEGRADED；恢复对账确认后退出 RECOVERING；
            # 风险处置完成且无减仓/划转残留时退出 EMERGENCY。
            if all_data_ok:
                cur = self._runtime_state()
                if cur == rs.DEGRADED:
                    self._set_state(rs.NORMAL, "仓位巡检数据恢复完整，解除 DEGRADED", now)
                elif cur == rs.RECOVERING:
                    if self._delever_policy_block() or any(p.delever_active for p in remaining_positions):
                        self._set_state(rs.EMERGENCY, "恢复期发现减仓/划转/未完成风险处置，转 EMERGENCY", now)
                    else:
                        self._set_state(rs.NORMAL, "启动/恢复对账后首轮巡检确认持仓完整，退出 RECOVERING", now)
                elif cur == rs.EMERGENCY and not risk_pending:
                    self._maybe_leave_emergency(now, "巡检确认风险处置完成且无减仓/划转残留，退出 EMERGENCY")

        if any_state_changed and not self.store.halted:
            self.store.save()
        return {"ts": now, "halted": self.store.halted, "checked": len(positions),
                "results": results, "closed": closed, "stale_paused": self._data_stale_paused,
                "delevered": delevered, "restored": restored, "state": self._runtime_state()}

    def _log_guard_check(self, pos: Position, chk: HedgeCheck, now: float) -> None:
        prev = self._guard_log.get(pos.id)
        last_level, last_ts, last_sig = prev if prev is not None else ("", 0.0, "")
        issues_sig = "；".join(chk.issues)
        if (prev is not None and chk.level == last_level and issues_sig == last_sig
                and (now - last_ts) < settings.MONITOR_LOG_EVERY_S):
            return
        icon = "✓" if chk.level == LEVEL_OK else ("⚠" if chk.level == LEVEL_WARN else "❗")
        issues = f" | 异常：{issues_sig}" if issues_sig else ""
        self._log(f"巡检 {pos.coin} {icon} {chk.level}：{chk.summary()}{issues}")
        self._guard_log[pos.id] = (chk.level, now, issues_sig)

    def _emergency_close(self, pos: Position, now: float, reason: str,
                         check: HedgeCheck | None = None) -> CloseReport:
        with self._exec_lock:
            return self._emergency_close_unlocked(pos, now, reason, check)

    def _emergency_close_unlocked(self, pos: Position, now: float, reason: str,
                                  check: HedgeCheck | None = None) -> CloseReport:
        self._log(f"❗紧急风控触发 {pos.coin}：{reason}")
        self._notify(f"紧急风控触发 {pos.coin}，立即双腿市价平仓：{reason}",
                     key=f"emergency-{pos.coin}", level="CRITICAL")
        if check is not None and check.summary():
            self._log(f"  巡检快照：{check.summary()}")
        self._set_state(rs.EMERGENCY, f"紧急风控 {pos.coin}：{reason}", now)
        rep = self._close(pos, now, f"紧急风控：{reason}", limit_first=False)
        if rep.closed:
            self.store.set_cooldown(pos.coin, settings.EMERGENCY_COOLDOWN_MIN, now)
            pause_until = now + settings.EMERGENCY_PAUSE_MIN * 60.0
            self.store.risk_pause_until = max(self.store.risk_pause_until, pause_until)
            self._log(
                f"  ⚠ 紧急平仓完成：{pos.coin} 冷却 {settings.EMERGENCY_COOLDOWN_MIN:g} 分钟；"
                f"全局暂停开新仓至 {datetime.fromtimestamp(pause_until):%H:%M:%S}"
                f"（{settings.EMERGENCY_PAUSE_MIN:g} 分钟）"
            )
            self.store.save()
            self._audit_event("EMERGENCY_CLOSE", {
                "position_id": pos.id, "coin": pos.coin, "reason": reason,
                "closed": True, "state": rep.state,
                "cooldown_until": self.store.cooldowns.get(pos.coin),
                "risk_pause_until": pause_until,
            }, trade_id=pos.id)
            self._maybe_leave_emergency(now, f"{pos.coin} 紧急平仓完成且无残留风险，退出 EMERGENCY")
        else:
            self._audit_event("EMERGENCY_CLOSE", {
                "position_id": pos.id, "coin": pos.coin, "reason": reason,
                "closed": False, "state": rep.state, "detail": rep.detail,
                "residual_long": rep.residual_long, "residual_short": rep.residual_short,
            }, trade_id=pos.id)
        return rep

    # ------------------------------------------------------------------ 状态
    def _log_status(self, now: float) -> None:
        cur = self._runtime_state()
        extra = f" | 运行状态：{rs.describe(cur)}"
        if self.store.state_reason:
            extra += f"（{self.store.state_reason}）"
        if self.store.halted:
            extra += f" | 停机：{self.store.halt_reason}"
        if self._data_stale_paused:
            extra += " | 数据暂停（等待数据恢复，不盲目平仓）"
        self._log(
            f"状态：持仓 {len(self.store.positions)} | 今日开仓 {self.store.opens_today(now)}/{self.policy.max_opens_per_day}"
            f" | 已平仓 {len(self.store.trades)} 笔 | 累计预估 {self.store.realized_usd:+.4f} USD"
            f"（资费 {self.store.funding_usd:+.4f}）{extra}"
        )

    # ------------------------------------------------------------------ QQ 群通知 / 命令 / 8h 战报 / pause
    QQ_PAUSE_REASON = "QQ /pause 人工暂停"

    def _qq_tz(self) -> float:
        return float(getattr(settings, "QQ_REPORT_TZ_OFFSET_H", 8.0))

    def _qq_send_delay(self) -> float:
        return max(0.0, float(getattr(settings, "QQ_SEND_DELAY_S", 60.0)))

    def _qq_capital(self, exchanges: list[str] | None = None) -> dict:
        """按交易所估算期货账户权益 = 可用 + 保证金 + 浮动（只读；查询失败标记 ok=False）。"""
        names: list[str] = []
        for e in (exchanges if exchanges is not None else list(self.clients.keys())):
            ex = str(e).lower()
            if ex and ex not in names:
                names.append(ex)
        by: dict[str, dict] = {}
        total = 0.0
        for ex in names:
            bad = {"ok": False, "available": 0.0, "margin": 0.0, "unrealized": 0.0, "equity": 0.0}
            client = self.clients.get(ex)
            if client is None:
                by[ex] = dict(bad)
                continue
            try:
                avail = float(client.available_usd() or 0.0)
            except Exception:  # noqa: BLE001
                by[ex] = dict(bad)
                continue
            margin = 0.0
            unreal = 0.0
            try:
                for sym, qty in (client.open_positions() or {}).items():
                    if abs(float(qty)) < 1e-12:
                        continue
                    risk = client.position_risk(sym)
                    if risk is None:
                        continue
                    margin += float(risk.margin_usd or 0.0)
                    mark = float(risk.mark_price or 0.0)
                    if mark <= 0:
                        continue
                    for pos in self.store.positions:
                        if pos.status != "OPEN":
                            continue
                        if pos.long_exchange == ex and pos.long_symbol == sym:
                            unreal += (mark - pos.entry_price_long) * (pos.qty_long_base or 0.0)
                        if pos.short_exchange == ex and pos.short_symbol == sym:
                            unreal += (pos.entry_price_short - mark) * (pos.qty_short_base or 0.0)
            except Exception:  # noqa: BLE001
                pass
            equity = avail + margin + unreal
            by[ex] = {"ok": True, "available": round(avail, 4), "margin": round(margin, 4),
                      "unrealized": round(unreal, 4), "equity": round(equity, 4)}
            total += equity
        return {"by_exchange": by, "total": round(total, 4)}

    def _qq_open_notice(self, pos: Position, cand: Opportunity, open_data: dict, now: float) -> None:
        if self.qq is None:
            return
        try:
            lx, sx = pos.long_exchange, pos.short_exchange
            notional = float(pos.notional_usd or 0.0)
            fee = float(pos.entry_fee_usd or 0.0)
            slip_usd = notional * float(open_data.get("entry_slippage_pct") or 0.0) / 100.0
            text = build_open_message({
                "coin": pos.coin, "mode": pos.mode, "position_id": pos.id,
                "long_exchange": lx, "short_exchange": sx, "notional_usd": notional,
                "qty_long_base": pos.qty_long_base, "qty_short_base": pos.qty_short_base,
                "leverage": pos.leverage,
                "entry_price_long": open_data.get("entry_price_long"),
                "entry_price_short": open_data.get("entry_price_short"),
                "entry_price_gap_pct": open_data.get("entry_price_gap_pct"),
                "long_rate_8h_pct": cand.long.rate_8h_pct,
                "short_rate_8h_pct": cand.short.rate_8h_pct,
                "funding_gap_8h_pct": cand.gap_8h_pct, "entry_apr_pct": cand.apr_pct,
                "long_next_ts": pos.next_funding_long_ts,
                "short_next_ts": pos.next_funding_short_ts,
                "funding_hourly_usd": pos.funding_hourly_usd,
                "expected_net_pct": pos.entry_expected_net_pct,
                "expected_annualized_pct": open_data.get("expected_annualized_net_pct"),
                "entry_fee_usd": fee, "entry_slippage_usd": slip_usd,
                "entry_cost_usd": fee + slip_usd,
                "entry_cost_pct": open_data.get("entry_cost_pct"),
                "capital": self._qq_capital([lx, sx]), "opened_at": now,
                "state": self._runtime_state(), "tz_offset_h": self._qq_tz(),
            })
            self._qq_push(text, kind="open", delay_s=self._qq_send_delay(),
                          dedup_key=f"open-{pos.id}")
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ 开仓通知生成失败（已忽略）：{exc}")

    def _qq_close_notice(self, pos: Position, ledger_close: dict, now: float,
                         slippage_usd: float | None) -> None:
        if self.qq is None:
            return
        try:
            p = dict(ledger_close)
            entry_fee = float(p.get("entry_fee_usd") or 0.0)
            exit_fee = float(p.get("exit_fee_usd") or 0.0)
            wear = entry_fee + exit_fee + (float(slippage_usd) if slippage_usd is not None else 0.0)
            p.update({
                "position_id": pos.id,
                "actual_slippage_usd": slippage_usd,
                "wear_usd": wear,
                "capital": self._qq_capital([pos.long_exchange, pos.short_exchange]),
                "tz_offset_h": self._qq_tz(),
            })
            text = build_close_message(p)
            self._qq_push(text, kind="close", delay_s=self._qq_send_delay(),
                          dedup_key=f"close-{pos.id}")
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ 平仓通知生成失败（已忽略）：{exc}")

    def _qq_open_fail_notice(self, cand: Opportunity, report: ScaleInReport, mode: str,
                             notional: float, now: float, *, title: str, action: str = "",
                             cooldown_min: float = 0.0) -> None:
        if self.qq is None:
            return
        try:
            lx, sx = cand.long.exchange.lower(), cand.short.exchange.lower()
            filled_l = float(getattr(report, "filled_notional_long_usd", 0.0) or 0.0)
            filled_s = float(getattr(report, "filled_notional_short_usd", 0.0) or 0.0)
            if filled_l <= 0 and getattr(report, "filled_qty_base_long", 0):
                filled_l = float(report.filled_qty_base_long) * float(cand.long.price or 0.0)
            if filled_s <= 0 and getattr(report, "filled_qty_base_short", 0):
                filled_s = float(report.filled_qty_base_short) * float(cand.short.price or 0.0)
            text = build_fail_message({
                "title": title, "coin": cand.coin, "mode": mode,
                "long_exchange": lx, "short_exchange": sx, "notional_usd": notional,
                "state": report.state, "detail": report.detail,
                "filled_long_usd": filled_l, "filled_short_usd": filled_s,
                "action": action, "cooldown_min": cooldown_min, "ts": now,
                "engine_state": self._runtime_state(), "tz_offset_h": self._qq_tz(),
            })
            self._qq_push(text, kind="open_fail",
                          level="CRITICAL" if report.state in (UNCERTAIN, NAKED) else "WARN",
                          delay_s=0.0, dedup_key=f"open-fail-{cand.coin}-{int(now)}")
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ 开仓失败通知生成失败（已忽略）：{exc}")

    def _qq_close_fail_notice(self, pos: Position, reason: str, report: CloseReport,
                              now: float, *, title: str, action: str = "") -> None:
        if self.qq is None:
            return
        try:
            text = build_fail_message({
                "title": title, "coin": pos.coin, "mode": pos.mode,
                "long_exchange": pos.long_exchange, "short_exchange": pos.short_exchange,
                "notional_usd": float(pos.notional_usd or 0.0), "state": report.state,
                "detail": f"原因：{reason}；{report.detail}", "filled_long_usd": 0.0,
                "filled_short_usd": 0.0, "action": action, "ts": now,
                "position_id": pos.id, "engine_state": self._runtime_state(),
                "tz_offset_h": self._qq_tz(),
            })
            self._qq_push(text, kind="close_fail", level="CRITICAL", delay_s=0.0,
                          dedup_key=f"close-fail-{pos.id}-{int(now) // 300}")
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ 平仓失败通知生成失败（已忽略）：{exc}")

    def _qq_help_text(self) -> str:
        tz = self._qq_tz()
        return ("🤖 套利哨兵命令（@机器人 后发送）：\n"
                "/help 查看本帮助\n"
                "/status 引擎/持仓/本金/划转状态\n"
                "/report 立即生成最近一个 8h 战报\n"
                "/pause 暂停交易：自动平掉全部持仓并把各所 USDT 归拢到币安\n"
                "/gather 空仓时把各所 USDT 归拢到币安（不改变暂停状态）\n"
                "/resume 恢复交易（需空仓且归拢结束）\n"
                f"每 {','.join(str(h) for h in settings.qq_report_hours())} 点（UTC+{tz:g}）自动战报；"
                "开/平仓成功 1 分钟后提醒；开仓失败即时播报。")

    # ---- 周期入口：run_once 开头与 run_forever 每拍调用 ----
    def _qq_tick(self, now: float | None = None) -> None:
        if self.qq is None:
            return
        now = self._now() if now is None else float(now)
        try:
            self._qq_pump_commands(now)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ 命令处理异常（已忽略）：{exc}")
        try:
            self._qq_pause_step(now)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ pause 流程异常（下拍重试）：{exc}")
        try:
            self._qq_maybe_report(now)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! QQ 战报生成异常（已忽略）：{exc}")

    def _qq_pump_commands(self, now: float) -> None:
        qq = self.qq
        if qq is None:
            return
        for cmd in qq.pop_commands():
            cid = str(cmd.get("id") or "")
            st = qq.load_state()
            if cid and cid in (st.get("cmd_done_ids") or []):
                qq.finish_command(cmd)
                continue
            name = str(cmd.get("cmd") or "").strip().lower()
            msg_id = str(cmd.get("msg_id") or "")
            sender = str(cmd.get("member_openid") or "")
            self._audit_event("QQ_COMMAND", {"id": cid, "cmd": name, "member_openid": sender,
                                             "group_openid": str(cmd.get("group_openid") or "")})
            self._log(f"QQ 命令 /{name}（成员 {sender[:10]}…）")
            try:
                if name == "pause":
                    text = self._qq_cmd_pause(now, cmd)
                elif name == "resume":
                    text = self._qq_cmd_resume(now)
                elif name == "status":
                    text = self._qq_cmd_status(now)
                elif name == "gather":
                    text = self._qq_cmd_gather(now)
                elif name == "report":
                    text = self._qq_cmd_report(now)
                elif name == "help":
                    text = self._qq_help_text()
                else:
                    text = f"未知命令 /{name}；发送 /help 查看可用命令"
            except Exception as exc:  # noqa: BLE001
                text = f"命令 /{name} 执行异常：{type(exc).__name__}: {str(exc)[:160]}"
                self._log(f"  ! QQ 命令 /{name} 异常：{exc}")
            if text:
                self._qq_push(text, kind="command_reply", delay_s=0.0, reply_to=msg_id,
                              dedup_key=f"cmd-{cid}")
            qq.finish_command(cmd, done_id=cid)

    def _qq_cmd_pause(self, now: float, cmd: dict) -> str:
        qq = self.qq
        if qq is None:
            return ""
        if self.store.halted:
            return (f"引擎已停机（{self.store.halt_reason or '需人工处理'}），无法执行 /pause；"
                    f"请先人工排查后用 --clear-halt 恢复")
        if self._qq_paused:
            pos = [p.coin for p in self.store.positions if p.status == "OPEN"]
            g = qq.load_state().get("gather") or {}
            tail = (f"，仍有持仓 {','.join(pos)} 正在平仓" if pos
                    else ("，资金归拢进行中" if g.get("active") else "，无持仓"))
            return f"已处于暂停状态（/pause）{tail}；恢复交易请发 /resume"
        self._qq_paused = True
        qq.update_state(paused=True, paused_at=now, paused_by=str(cmd.get("member_openid") or ""),
                        paused_reason=self.QQ_PAUSE_REASON, gather={}, pause_warned={})
        self._audit_event("QQ_PAUSE", {
            "paused_at": now, "by": str(cmd.get("member_openid") or ""),
            "positions": [{"id": p.id, "coin": p.coin} for p in self.store.positions],
        })
        self._log("QQ /pause：已暂停新开仓/轮换，开始自动平仓并归拢资金到币安")
        pos_csv = ",".join(p.coin for p in self.store.positions if p.status == "OPEN")
        head = ("⏸ 已收到 /pause：停止开新仓与轮换；"
                + (f"开始平仓 {pos_csv}，随后把各所 USDT 归拢到币安。" if pos_csv
                   else "当前无持仓，直接把各所 USDT 归拢到币安。")
                + "过程会在群里继续播报。")
        return head

    def _qq_cmd_resume(self, now: float) -> str:
        qq = self.qq
        if qq is None:
            return ""
        if not self._qq_paused:
            return "当前未处于暂停状态。"
        if self.store.halted:
            return (f"引擎已停机（{self.store.halt_reason or '需人工处理'}），不能 /resume；"
                    f"请人工排查后 --clear-halt 恢复")
        pos = [p.coin for p in self.store.positions if p.status == "OPEN"]
        if pos:
            return f"仍有持仓 {','.join(pos)} 未平完，暂不能恢复交易；请等待平仓播报。"
        active = [t for t in self.store.transfers if t.get("state") in TRANSFER_ACTIVE_STATES]
        if active:
            return f"资金归拢仍有 {len(active)} 笔进行中，暂不能恢复；完成后会播报，再发 /resume。"
        self._qq_paused = False
        qq.update_state(paused=False, resumed_at=now, gather={}, pause_warned={})
        self._audit_event("QQ_RESUME", {"resumed_at": now})
        self._log("QQ /resume：解除暂停，恢复正常交易")
        return "▶ 已恢复交易：解除暂停，恢复正常扫描/开仓。"

    def _qq_cmd_status(self, now: float) -> str:
        state = self._runtime_state()
        lines = [f"📡 套利哨兵状态｜{fmt_ts(now, self._qq_tz())}（北京时间）",
                 f"引擎：{rs.describe(state)}"
                 + (f"｜已停机 {self.store.halt_reason or ''}" if self.store.halted else "")
                 + ("｜已 /pause 暂停" if self._qq_paused else "")
                 + ("｜维护模式" if self.maintain_only else ""),
                 f"持仓 {len(self.store.positions)}/{self.policy.max_positions}｜今日开仓 "
                 f"{self.store.opens_today(now)}/{self.policy.max_opens_per_day}｜已平仓 "
                 f"{len(self.store.trades)} 笔｜累计已实现 {self.store.realized_usd:+.4f} USDT"
                 f"（资费 {self.store.funding_usd:+.4f}）"]
        for p in self.store.positions:
            lines.append(f"  · {p.coin} {MODE_TXT.get(p.mode, p.mode)} 多 {p.long_exchange} / 空 "
                         f"{p.short_exchange} 名义 ${float(p.notional_usd or 0.0):.2f} 状态 {p.status}")
        cap = self._qq_capital()
        parts = [f"{ex} {float(info.get('equity') or 0.0):.2f}"
                 for ex, info in cap["by_exchange"].items() if info.get("ok")]
        bad = [ex for ex, info in cap["by_exchange"].items() if not info.get("ok")]
        lines.append("本金（期货权益）：" + " | ".join(parts) + f" → 合计 {float(cap.get('total') or 0.0):.2f} USDT"
                     + (f"（{','.join(bad)} 查询失败）" if bad else ""))
        active = [t for t in self.store.transfers if t.get("state") in TRANSFER_ACTIVE_STATES]
        if active:
            lines.append("划转进行中：" + "；".join(
                f"{t.get('source_exchange')}→{t.get('dest_exchange')} ${float(t.get('amount_usd') or 0.0):.2f} "
                f"[{t.get('state')}]" for t in active))
        return "\n".join(lines)

    def _qq_cmd_gather(self, now: float) -> str:
        qq = self.qq
        if qq is None:
            return ""
        if self.store.halted:
            return "引擎已停机，无法发起归拢；请先人工排查。"
        pos = [p.coin for p in self.store.positions if p.status == "OPEN"]
        if pos:
            return f"仍有持仓 {','.join(pos)}，请先 /pause（自动平仓+归拢）或等平仓后再 /gather。"
        g = qq.load_state().get("gather") or {}
        if g.get("active"):
            return "资金归拢已在进行中，完成后会播报。"
        return self._qq_start_gather(now, reason="QQ /gather") or "没有可归拢的资金。"

    def _qq_cmd_report(self, now: float) -> str:
        hours = settings.qq_report_hours()
        start, end, _key = report_window(now, hours, self._qq_tz())
        data = self._qq_build_report(start, end, now)
        return format_report(data)

    def _qq_start_gather(self, now: float, *, reason: str) -> str:
        qq = self.qq
        if qq is None:
            return ""
        min_wd = float(settings.TRANSFER_MIN_WITHDRAW_USDT)
        task_ids: list[str] = []
        skipped: list[str] = []
        active_src = {str(t.get("source_exchange") or "").lower() for t in self.store.transfers
                      if t.get("state") in TRANSFER_ACTIVE_STATES}
        for ex in [e for e in self.clients if e.lower() != "binance"]:
            client = self.clients.get(ex)
            if client is None:
                continue
            if ex in active_src:
                skipped.append(f"{ex} 已有划转进行中")
                continue
            try:
                avail = float(client.available_usd() or 0.0)
            except Exception as exc:  # noqa: BLE001
                skipped.append(f"{ex} 余额查询失败（{type(exc).__name__}）")
                continue
            nets = settings.transfer_networks(ex)
            primary = nets[0] if nets else ""
            network, _blocked = self.funding._pick_network(
                client, dest_client=self.clients.get("binance"), source_exchange=ex)
            fee_est = float(settings.transfer_fee_for(ex, network or primary or None))
            if avail < min_wd or avail <= fee_est + 1e-9:
                skipped.append(f"{ex} 可用 ${avail:.2f} 不足（最低提现 ${min_wd:g}，手续费≈${fee_est:.2f}）")
                continue
            task = self.funding.create_task(
                position_id="qq-pause", coin="USDT", source_exchange=ex, dest_exchange="binance",
                amount_usd=avail, now=now, reason=reason)
            if task.get("state") in (TRANSFER_FAILED, TRANSFER_SKIPPED):
                skipped.append(f"{ex} 未发起（{task.get('last_error') or task.get('state')}）")
                continue
            self.store.transfers.append(task)
            task_ids.append(str(task.get("id")))
            try:
                self.store.save()
            except Exception:  # noqa: BLE001
                pass
        lines: list[str] = []
        if task_ids:
            lines.append(f"💸 资金归拢已发起（{reason}）：目标币安（默认 {settings.transfer_networks()[0]}，主网络暂停按源所自动回退）")
            for t in self.store.transfers:
                if t.get("id") in task_ids:
                    lines.append(f"  {t.get('source_exchange')}→binance ${float(t.get('amount_usd') or 0.0):.2f}"
                                 f"（预计净 ${float(t.get('net_est_usd') or 0.0):.2f}，{t.get('network')}，"
                                 f"手续费≈${float(t.get('fee_est_usd') or 0.0):.2f}）")
        if skipped:
            lines.append("未归拢：" + "；".join(skipped))
        if not task_ids:
            lines.append("本次没有可归拢的资金（各所均低于最低提现额/手续费，或已有划转进行中）。")
            qq.update_state(gather={"active": False, "task_ids": [], "started_ts": now, "done_ts": now,
                                    "reason": reason})
            return "\n".join(lines)
        qq.update_state(gather={"active": True, "task_ids": task_ids, "started_ts": now, "done_ts": 0.0,
                                "reason": reason})
        self._audit_event("QQ_GATHER_START", {
            "reason": reason, "task_ids": task_ids,
            "tasks": [{"id": t.get("id"), "source": t.get("source_exchange"), "amount_usd": t.get("amount_usd"),
                       "network": t.get("network"), "net_est_usd": t.get("net_est_usd")}
                      for t in self.store.transfers if t.get("id") in task_ids],
        })
        return "\n".join(lines)

    def _qq_warn_once(self, key: str, msg: str, now: float) -> None:
        qq = self.qq
        if qq is None:
            return
        st = qq.load_state()
        warned = dict(st.get("pause_warned") or {})
        if key in warned:
            return
        warned[key] = now
        qq.update_state(pause_warned=warned)
        self._qq_push(msg, kind="pause", level="WARN", delay_s=0.0, dedup_key=f"qq-warn-{key}", force=True)

    def _qq_pause_step(self, now: float) -> None:
        """暂停流程：先平掉全部持仓并核验无持仓，再把各所 USDT 归拢到币安；结果不明立即告警不重试。"""
        qq = self.qq
        if qq is None or not self._qq_paused or self.store.halted:
            return
        for pos in [p for p in list(self.store.positions) if p.status == "OPEN"]:
            if self.store.halted:
                return
            rep = self._close(pos, now, self.QQ_PAUSE_REASON)
            if not rep.closed:
                self._log(f"QQ /pause：{pos.coin} 平仓未完成（{rep.state}），下拍继续尝试")
                return
        try:
            self.store.save()
        except Exception:  # noqa: BLE001
            pass
        if [p for p in self.store.positions if p.status == "OPEN"]:
            return
        open_ex: list[str] = []
        for ex, client in self.clients.items():
            try:
                op = client.open_positions() or {}
            except Exception:  # noqa: BLE001
                open_ex.append(f"{ex} 查询失败")
                continue
            for sym, qty in op.items():
                if abs(float(qty)) > 1e-12:
                    open_ex.append(f"{ex} {sym} {float(qty):g}")
        if open_ex:
            self._qq_warn_once("pause-open-check",
                               "QQ /pause：账本已空仓，但交易所仍有持仓/查询失败（" + "，".join(open_ex[:5])
                               + "）；为安全不发起归拢，下拍重试，请人工核对", now)
            return
        g = qq.load_state().get("gather") or {}
        if not g.get("active"):
            if g.get("done_ts"):
                return
            text = self._qq_start_gather(now, reason=self.QQ_PAUSE_REASON)
            if text:
                self._qq_push(text, kind="pause", delay_s=0.0)
            g = qq.load_state().get("gather") or {}
            if not g.get("active"):
                return
        self._process_transfers(now)
        task_ids = list(g.get("task_ids") or [])
        tasks = [t for t in self.store.transfers if t.get("id") in task_ids]
        if any(t.get("state") in TRANSFER_ACTIVE_STATES for t in tasks):
            return
        lines = ["🧾 资金归拢结果（/pause）："]
        net_total = 0.0
        bad = False
        for t in tasks:
            stt = t.get("state")
            amt = float(t.get("amount_usd") or 0.0)
            net = float(t.get("net_amount") or 0.0)
            ok = stt == TRANSFER_COMPLETED
            if ok:
                net_total += net
            else:
                bad = True
            lines.append(f"  {t.get('source_exchange')}→binance ${amt:.2f}：{stt}"
                         + (f"，到账净 ${net:.2f}（{t.get('network')}，费 ${float(t.get('fee_usd') or 0.0):.2f}）"
                            if ok else
                            f"｜{t.get('last_error') or '未完成'}"
                            + ("｜结果不明，禁止自动重试，请人工核对" if t.get("ambiguous") else "")))
        cap = self._qq_capital()
        parts = [f"{ex} {float(info.get('equity') or 0.0):.2f}"
                 for ex, info in cap["by_exchange"].items() if info.get("ok")]
        lines.append("当前本金（期货权益）：" + " | ".join(parts)
                     + f" → 合计 {float(cap.get('total') or 0.0):.2f} USDT；归拢到账净额 ${net_total:.2f}")
        lines.append("⏸ 引擎保持暂停（不开新仓）；核对后可发 /resume 恢复交易。")
        if bad:
            lines.append("⚠ 有归拢未完成/结果不明，请按 /status 与交易所记录人工核对。")
        qq.update_state(gather={**g, "active": False, "done_ts": now, "net_total": round(net_total, 4),
                                "result": [{"id": t.get("id"), "state": t.get("state")} for t in tasks]})
        self._qq_push("\n".join(lines), kind="pause", delay_s=0.0, dedup_key=f"pause-done-{int(g.get('started_ts') or 0)}")
        self._audit_event("QQ_PAUSE_GATHER_DONE", {
            "net_total": round(net_total, 4),
            "tasks": [{"id": t.get("id"), "source": t.get("source_exchange"), "state": t.get("state"),
                       "amount_usd": t.get("amount_usd"), "net_amount": t.get("net_amount"),
                       "network": t.get("network"), "ambiguous": bool(t.get("ambiguous"))} for t in tasks],
        })

    def _qq_maybe_report(self, now: float) -> None:
        qq = self.qq
        if qq is None or not getattr(settings, "QQ_ENABLED", True):
            return
        hours = settings.qq_report_hours()
        start, end, key = report_window(now, hours, self._qq_tz())
        st = qq.load_state()
        last_key = str(st.get("last_report_key") or "")
        if last_key == key:
            return
        if last_key:
            missed = count_boundaries_between(last_key, key, hours) - 1
            if missed > 1:
                self._qq_push(f"ℹ 引擎离线期间跳过了 {missed} 个战报窗口（{last_key} → {key}），"
                              f"以下只补发最近一个窗口。", kind="report", delay_s=0.0)
        data = self._qq_build_report(start, end, now)
        self._qq_push(format_report(data), kind="report", delay_s=0.0, dedup_key=f"report-{key}")
        st = qq.load_state()
        st["last_report_key"] = key
        st["last_equity"] = {
            "ts": now, "total": data["capital"].get("total"),
            "by_exchange": {ex: (info.get("equity") if info.get("ok") else None)
                            for ex, info in data["capital"].get("by_exchange", {}).items()},
        }
        qq.save_state(st)
        self._audit_event("QQ_REPORT", {
            "window_key": key, "window_start": start, "window_end": end,
            "realized_total": data["realized"].get("total"),
            "funding_count": data["realized"].get("funding_count"),
            "price_count": data["realized"].get("price_count"),
            "floating_total": data["floating"].get("price_pnl_total"),
            "capital_total": data["capital"].get("total"),
            "equity_delta": (data.get("equity_delta") or {}).get("delta"),
        })

    def _qq_build_report(self, start: float, end: float, now: float) -> dict:
        """8h 战报数据：已实现=本地账本（按资费/价差分开）；浮动/本金=交易所实时；资金费流水=交易所。"""
        # ---- 已实现（平仓终态记录） ----
        trades: list[dict] = []
        source_label = "本地账本"
        tp = Path(self.ledger.trade_path) if self.ledger is not None else None
        if tp is not None and tp.exists():
            try:
                with tp.open("r", encoding="utf-8") as fh:
                    for raw in fh:
                        raw = raw.strip()
                        if not raw:
                            continue
                        try:
                            rec = json.loads(raw)
                        except Exception:  # noqa: BLE001
                            continue
                        if rec.get("type") != "CLOSE":
                            continue
                        d = rec.get("data") or {}
                        ct = float(d.get("closed_at") or rec.get("ts") or 0.0)
                        if start <= ct < end:
                            trades.append(d)
            except Exception:  # noqa: BLE001
                trades = []
        elif self.ledger is None:
            source_label = "本地状态文件"
            for t in self.store.trades:
                ct = float(t.get("closed_at") or 0.0)
                if start <= ct < end:
                    trades.append(t)
        rz = {"total": 0.0, "funding_count": 0, "funding_net": 0.0, "price_count": 0,
              "price_net": 0.0, "price_pnl": 0.0, "funding_pnl": 0.0, "fee": 0.0,
              "source_label": source_label}
        for d in trades:
            total = float(d.get("final_net_usd", d.get("total_est_usd", 0.0)) or 0.0)
            mode = str(d.get("mode") or "funding")
            rz["total"] += total
            rz["price_pnl"] += float(d.get("price_pnl_usd") or 0.0)
            rz["fee"] += float(d.get("fee_usd") or 0.0)
            rz["funding_pnl"] += float(d.get("funding_used_in_total_usd",
                                             d.get("funding_est_usd", 0.0)) or 0.0)
            if mode == "price":
                rz["price_count"] += 1
                rz["price_net"] += total
            else:
                rz["funding_count"] += 1
                rz["funding_net"] += total
        # ---- 浮动（交易所实时标记价） ----
        def _mark(ex: str, sym: str, fallback: float) -> float:
            client = self.clients.get(ex)
            if client is None:
                return fallback
            try:
                risk = client.position_risk(sym)
                if risk is not None and risk.mark_price and float(risk.mark_price) > 0:
                    return float(risk.mark_price)
            except Exception:  # noqa: BLE001
                pass
            try:
                ba = client.best_bid_ask(sym)
                if ba and float(ba[0]) > 0 and float(ba[1]) > 0:
                    return (float(ba[0]) + float(ba[1])) / 2.0
            except Exception:  # noqa: BLE001
                pass
            return fallback
        pos_fl: list[dict] = []
        for pos in self.store.positions:
            if pos.status != "OPEN":
                continue
            ml = _mark(pos.long_exchange, pos.long_symbol, pos.entry_price_long)
            ms = _mark(pos.short_exchange, pos.short_symbol, pos.entry_price_short)
            pnl = ((ml - pos.entry_price_long) * (pos.qty_long_base or 0.0)
                   + (pos.entry_price_short - ms) * (pos.qty_short_base or 0.0))
            pos_fl.append({"coin": pos.coin, "mode": pos.mode,
                           "long_exchange": pos.long_exchange, "short_exchange": pos.short_exchange,
                           "price_pnl": round(pnl, 4),
                           "funding_accrued": round(float(pos.funding_est_usd or 0.0), 4)})
        floating = {"count": len(pos_fl), "positions": pos_fl,
                    "price_pnl_total": round(sum(p["price_pnl"] for p in pos_fl), 4),
                    "funding_accrued_total": round(sum(p["funding_accrued"] for p in pos_fl), 4)}
        # ---- 本金（交易所权益） ----
        all_ex = list(self.clients.keys())
        for pos in self.store.positions:
            for ex in (pos.long_exchange, pos.short_exchange):
                if ex not in all_ex:
                    all_ex.append(ex)
        capital = self._qq_capital(all_ex)
        st = self.qq.load_state() if self.qq is not None else {}
        prev_eq = st.get("last_equity") or {}
        delta = None
        span_h = None
        if prev_eq.get("total") is not None and prev_eq.get("ts"):
            delta = round(float(capital.get("total") or 0.0) - float(prev_eq["total"]), 4)
            span_h = round(max(0.0, (now - float(prev_eq["ts"])) / 3600.0), 2)
        # ---- 交易所资金费流水（区间内实际到账；拿不到则退回本地结算记录） ----
        flow_items: list[dict] = []
        flow_avail = False
        for pos in self.store.positions:
            if pos.status != "OPEN":
                continue
            for side_cn, side_en, ex, sym in (("多", "long", pos.long_exchange, pos.long_symbol),
                                              ("空", "short", pos.short_exchange, pos.short_symbol)):
                client = self.clients.get(ex)
                hist = None
                if client is not None:
                    try:
                        hist = client.funding_income_history(sym, start, end)
                    except Exception:  # noqa: BLE001
                        hist = None
                if hist is not None:
                    flow_avail = True
                    s = sum(float(h.get("income") or 0.0) for h in (hist or [])
                            if start <= float(h.get("ts") or 0.0) < end)
                    flow_items.append({"exchange": ex, "symbol": sym, "side": side_cn,
                                       "usd": round(s, 4)})
                else:
                    for ev in (pos.cashflow_settlements or []):
                        if not isinstance(ev, dict) or ev.get("side") != side_en:
                            continue
                        if str(ev.get("exchange") or ex) != ex:
                            continue
                        if not (start <= float(ev.get("ts") or 0.0) < end):
                            continue
                        v = ev.get("actual_usd") if ev.get("actual_usd") is not None else ev.get("predicted_usd")
                        if v is None:
                            continue
                        flow_items.append({"exchange": ex, "symbol": sym, "side": side_cn + "(本地)",
                                           "usd": round(float(v), 4)})
        funding_flow = {"available": bool(flow_avail or flow_items),
                        "source_label": "交易所流水" if flow_avail else "本地结算记录（交易所流水不可用）",
                        "items": flow_items, "total": round(sum(i["usd"] for i in flow_items), 4)}
        # ---- 开仓失败复盘（审计事件计数 + 原因 Top3） ----
        counts = {"OPEN_FAILED": 0, "OPEN_REJECTED": 0, "OPEN_UNCERTAIN": 0, "OPEN_NAKED": 0,
                  "CLOSE_FAILED": 0, "CLOSE_NAKED": 0}
        reasons: dict[str, int] = {}
        ep = Path(self.ledger.event_path) if self.ledger is not None else None
        if ep is not None and ep.exists():
            try:
                with ep.open("r", encoding="utf-8") as fh:
                    for raw in fh:
                        raw = raw.strip()
                        if not raw:
                            continue
                        try:
                            rec = json.loads(raw)
                        except Exception:  # noqa: BLE001
                            continue
                        etype = str(rec.get("type") or "")
                        if etype not in counts:
                            continue
                        ts = float(rec.get("ts") or 0.0)
                        if not (start <= ts < end):
                            continue
                        counts[etype] += 1
                        d = rec.get("data") or {}
                        coin = str(d.get("coin") or "")
                        why = str(d.get("reason") or d.get("detail") or d.get("state") or "").strip()
                        key_r = (f"{coin} {why}" if coin else why)[:36]
                        if key_r:
                            reasons[key_r] = reasons.get(key_r, 0) + 1
            except Exception:  # noqa: BLE001
                pass
        top = [f"{k} ×{v}" for k, v in sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))[:3]]
        failures = {"open_failed": counts["OPEN_FAILED"], "open_rejected": counts["OPEN_REJECTED"],
                    "open_uncertain": counts["OPEN_UNCERTAIN"], "open_naked": counts["OPEN_NAKED"],
                    "close_failed": counts["CLOSE_FAILED"], "close_naked": counts["CLOSE_NAKED"],
                    "top_reasons": top}
        return {
            "window_start": start, "window_end": end, "tz_offset_h": self._qq_tz(),
            "realized": rz, "floating": floating, "capital": capital,
            "equity_delta": {"prev_total": prev_eq.get("total"), "prev_ts": prev_eq.get("ts"),
                             "delta": delta, "span_h": span_h},
            "funding_flow": funding_flow, "failures": failures,
            "state": self._runtime_state(), "paused": bool(self._qq_paused),
            "generated_ts": now,
        }

    # ------------------------------------------------------------------ 常驻 / 工作流维护
    def run_forever(self, iterations: int | None = None, interval: float | None = None) -> None:
        """常驻循环：异常隔离 + 心跳 + 维护模式。

        - run_once / run_guard_once 异常均被隔离（记录/告警/审计），不退出进程，下一拍继续维护
        - 维护模式（maintain_only / 有限轮次用完仍有持仓自动转入）：只维护现有持仓，跳过新开空仓
        - 只有停机（halted）或显式退出（--exit-after-iterations / 维护模式持仓清零）才结束
        """
        interval = settings.POLL_INTERVAL if interval is None else float(interval)
        guard_interval = max(0.1, float(settings.MONITOR_INTERVAL_S))
        n = 0
        next_cycle = time.monotonic()
        exit_reason = "finished"
        self._hb_started_wall = time.time()
        self._hb_cycle = 0
        self._hb_errors = 0
        self._hb_last_error = ""
        self._hb_last_error_ts = 0.0
        self._hb_last_cycle_ts = 0.0
        self._hb_last_guard_ts = 0.0
        maintain_only = bool(self.maintain_only)
        if maintain_only and not self.store.positions:
            self._log("维护模式：当前无持仓，无需维护，退出")
            exit_reason = "maintain_flat"
            self._heartbeat_write(running=False, mode="stopped", exit_reason=exit_reason)
            return
        if maintain_only:
            self._log(f"维护模式：仅维护 {len(self.store.positions)} 个现有持仓（每 {guard_interval:g}s 巡检 + "
                      f"每 {interval:g}s 盯市/离场策略，禁止新开空仓；持仓清零或停机后退出）")
        self._heartbeat_write(mode="start")
        self.start_watchdog()
        try:
            while iterations is None or n < iterations or maintain_only:
                try:
                    self._qq_tick()
                except Exception as exc:  # noqa: BLE001
                    self._log(f"  ! QQ 周期任务异常（已忽略）：{exc}")
                now_m = time.monotonic()
                if n == 0 or now_m >= next_cycle:
                    try:
                        clock_sync.maybe_resync(log_fn=self._log)
                    except Exception as exc:  # noqa: BLE001
                        self._log(f"  ! 时钟重同步异常（已忽略，沿用当前进程时钟）：{type(exc).__name__}: {exc}")
                    if maintain_only and not self.store.positions:
                        self._log("维护模式：持仓已清零，退出")
                        exit_reason = "maintain_flat"
                        break
                    n += 1
                    self._hb_cycle = n
                    self._log(f"===== 第 {n} 轮 =====")
                    self._heartbeat_write(mode="cycle_start")
                    try:
                        out = self.run_once()
                    except Exception as exc:  # noqa: BLE001
                        n = max(0, n - 1)
                        self._hb_errors += 1
                        err_txt = f"run_once: {type(exc).__name__}: {exc}"
                        self._hb_last_error = err_txt
                        self._hb_last_error_ts = self._now()
                        self._log(f"  ! 第 {n + 1} 轮执行异常（已隔离，引擎不退出，继续维护；"
                                  f"连续异常 {self._hb_errors} 次）：{err_txt}")
                        self._audit_event("ENGINE_ERROR", {
                            "phase": "run_once", "cycle": n + 1, "error": err_txt,
                            "consecutive_errors": self._hb_errors,
                            "open_positions": len(self.store.positions),
                            "note": "异常已隔离，下一拍重试并保持持仓巡检维护",
                        })
                        if self._hb_errors == 1 or self._hb_errors % 10 == 0:
                            self._notify(
                                f"引擎执行异常（已隔离继续维护，连续 {self._hb_errors} 次）：{err_txt}",
                                key="engine-error-run-once", level="CRITICAL", force=self._hb_errors == 1,
                            )
                        try:
                            self.store.save()
                        except Exception:  # noqa: BLE001
                            pass
                        self._heartbeat_write(mode="cycle_error")
                        if self.emergency_flag:
                            self._log("主线程响应 Watchdog 紧急标志（run_once 异常路径）：已中断本轮")
                            self._audit_event("WATCHDOG_ACK", {
                                "context": "run_once_error", "trigger_count": self._watchdog_trigger_count,
                            })
                            self.acknowledge_watchdog()
                        if maintain_only and not self.store.positions:
                            self._log("维护模式：持仓已清零，退出")
                            exit_reason = "maintain_flat"
                            break
                        next_cycle = time.monotonic() + interval
                        continue
                    self._hb_errors = 0
                    self._hb_last_cycle_ts = self._now()
                    self._heartbeat_write(mode="cycle_done")
                    if self.emergency_flag:
                        self._log("主线程响应 Watchdog 紧急标志（run_once）：本轮策略已中断；"
                                  "清除标志后按冷却/风险暂停状态继续下一轮巡检")
                        self._audit_event("WATCHDOG_ACK", {
                            "context": "run_once", "trigger_count": self._watchdog_trigger_count,
                        })
                        self.acknowledge_watchdog()
                    if out.get("halted") or self.store.halted:
                        self._log("引擎已停机：人工排查后加 --clear-halt 再启动")
                        exit_reason = "halted"
                        break
                    if maintain_only and not self.store.positions:
                        self._log("维护模式：持仓已清零，退出")
                        exit_reason = "maintain_flat"
                        break
                    if iterations is not None and n >= iterations and not maintain_only:
                        if self.store.positions:
                            if (bool(getattr(settings, "MAINTAIN_AFTER_ITERATIONS", True))
                                    and not bool(self.exit_after_iterations)):
                                maintain_only = True
                                self.maintain_only = True
                                msg = (f"迭代轮数 {iterations} 已到，但仍有 {len(self.store.positions)} 个持仓 "
                                       f"→ 自动进入维护模式（每 {guard_interval:g}s 巡检 + 每 {interval:g}s "
                                       f"盯市/离场策略，禁止新开空仓；持仓清零或停机后退出）")
                                self._log(msg)
                                self._audit_event("MAINTAIN_MODE", {
                                    "reason": "iterations_done_with_positions",
                                    "iterations": int(iterations),
                                    "positions": [{"id": p.id, "coin": p.coin}
                                                  for p in self.store.positions],
                                })
                                self._notify(msg, key="maintain-mode", level="WARN")
                                self._heartbeat_write(mode="maintain_start")
                            else:
                                self._report_stop_with_positions("exit_after_iterations")
                                exit_reason = "exit_after_iterations"
                                break
                        else:
                            exit_reason = "iterations_done"
                            break
                    next_cycle = time.monotonic() + interval
                    continue

                if self.store.positions:
                    try:
                        guard = self.run_guard_once()
                    except Exception as exc:  # noqa: BLE001
                        self._hb_errors += 1
                        err_txt = f"guard_once: {type(exc).__name__}: {exc}"
                        self._hb_last_error = err_txt
                        self._hb_last_error_ts = self._now()
                        self._log(f"  ! 持仓巡检异常（已隔离，下一拍继续巡检维护；"
                                  f"连续异常 {self._hb_errors} 次）：{err_txt}")
                        self._audit_event("ENGINE_ERROR", {
                            "phase": "guard_once", "cycle": n, "error": err_txt,
                            "consecutive_errors": self._hb_errors,
                            "open_positions": len(self.store.positions),
                            "note": "巡检异常已隔离，下一拍继续巡检持仓",
                        })
                        if self._hb_errors == 1 or self._hb_errors % 10 == 0:
                            self._notify(
                                f"持仓巡检异常（已隔离并继续重试，连续 {self._hb_errors} 次）：{err_txt}",
                                key="engine-error-guard-once", level="CRITICAL",
                                force=self._hb_errors == 1,
                            )
                    else:
                        self._hb_errors = 0
                        self._hb_last_guard_ts = self._now()
                        if self.emergency_flag:
                            self._log("主线程响应 Watchdog 紧急标志（guard_once）：本轮巡检后停止策略")
                            self._audit_event("WATCHDOG_ACK", {
                                "context": "guard_once", "trigger_count": self._watchdog_trigger_count,
                            })
                            self.acknowledge_watchdog()
                        if guard.get("halted") or self.store.halted:
                            self._log("引擎已停机：人工排查后加 --clear-halt 再启动")
                            exit_reason = "halted"
                            break
                    self._heartbeat_write(mode="guard")
                else:
                    if self._rebalance_active_tasks():
                        try:
                            self._process_transfers(self._now())
                        except Exception as exc:  # noqa: BLE001
                            self._log(f"  ! 资金补足划转推进异常（下一拍重试）：{exc}")
                        if not self._rebalance_active_tasks():
                            next_cycle = time.monotonic()
                    self._heartbeat_write(mode="idle")
                remaining = max(0.0, next_cycle - time.monotonic())
                time.sleep(min(guard_interval, remaining) if remaining > 0 else 0.05)
        finally:
            self.stop_watchdog()
            self._heartbeat_write(running=False, mode="stopped", exit_reason=exit_reason)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="CEX 跨所资费套利 24/7 引擎（默认 DRY_RUN 纸面）")
    ap.add_argument("--iterations", type=int, default=0,
                    help="运行轮数，0=常驻；有限轮次结束后若仍有持仓将自动进入维护模式（见 --exit-after-iterations）")
    ap.add_argument("--maintain-only", action="store_true",
                    help="维护模式：只维护现有持仓（5s 巡检+盯市/离场策略，禁止新开空仓）；无持仓直接退出，持仓清零或停机后退出")
    ap.add_argument("--exit-after-iterations", action="store_true",
                    help="--iterations 用完后即使仍有持仓也立即退出（默认自动进入维护模式；退出会显著告警）")
    ap.add_argument("--interval", type=float, default=settings.POLL_INTERVAL, help="轮询间隔秒")
    ap.add_argument("--pages", type=int, default=settings.PAGES, help="每轮信号拉取页数")
    ap.add_argument("--min-apr", type=float, default=None, help="覆盖 MIN_APR")
    ap.add_argument("--max-positions", type=int, default=None, help="覆盖 MAX_POSITIONS")
    ap.add_argument("--exit-min-apr", type=float, default=None, help="覆盖 EXIT_MIN_APR")
    ap.add_argument("--state", default="", help="状态文件路径（默认 data/state.json）")
    ap.add_argument("--reset-state", action="store_true", help="启动前清空状态文件（仅纸面用）")
    ap.add_argument("--clear-halt", action="store_true", help="清除停机标志后启动")
    ap.add_argument("--reconcile", action="store_true",
                    help="仅执行启动对账并退出：核对账本与交易所实际持仓（不自动改账本/仓位）")
    ap.add_argument("--status", action="store_true",
                    help="仅打印运行状态/持仓/账本概览并退出（停机状态也可查询）")
    ap.add_argument("--ledger-verify", action="store_true",
                    help="仅校验独立审计账本哈希链/校验和并退出")
    ap.add_argument("--backup-ledger", action="store_true",
                    help="立即备份独立审计账本并退出")
    ap.add_argument("--no-log-file", action="store_true", help="不写 logs/engine_*.log")
    return ap.parse_args(argv)


def reset_state_allowed() -> bool:
    """仅纸面 DRY_RUN 或模拟盘 SANDBOX 允许 --reset-state；实盘禁止自动重置。"""
    return bool(settings.DRY_RUN or settings.SANDBOX)


def main(argv: list[str] | None = None) -> int:
    ensure_utf8_stdout()
    args = _parse_args(argv)
    state_path = Path(args.state) if args.state else settings.DATA_DIR / "state.json"

    # 实盘 --reset-state fail-fast（不触网、不删状态文件）
    if args.reset_state and state_path.exists() and not reset_state_allowed():
        print("拒绝 --reset-state：仅 DRY_RUN(纸面) 或 SANDBOX(模拟盘) 允许重置状态；"
              "实盘状态请人工备份核对后处理", file=sys.stderr)
        return 2

    # 账本离线维护命令不依赖交易客户端/停机状态，人工随时可执行
    if args.ledger_verify or args.backup_ledger:
        led = AuditLedger(state_path.parent)
        if args.backup_ledger:
            res = led.backup_now()
            out = res if res is not None else {"error": "backup failed", "errors": led.errors[-5:]}
            print(json.dumps(out, ensure_ascii=False, indent=2, default=str))
            return 0 if res is not None else 1
        ver = led.verify()
        print(json.dumps(ver, ensure_ascii=False, indent=2, default=str))
        return 0 if ver.get("ok") else 2

    # 实时/模拟盘启动前做进程内交易所时钟校准（不修改系统时钟、不放宽质量门槛）；
    # 纸面 DRY_RUN 不发送签名请求，保持离线/可复现，不做外部时间同步。
    if not settings.DRY_RUN:
        clock_sync.bootstrap_from_settings(settings, log_fn=print)

    if args.reset_state and state_path.exists():
        state_path.unlink()

    store = StateStore(state_path)
    clear_next = ""
    if args.clear_halt:
        clear_next = rs.RECOVERING if store.positions else rs.NORMAL
        store.clear_halt(next_state=clear_next, reason="人工清除停机")
        store.save()

    listener = SignalListener(min_apr=args.min_apr)
    clients = build_clients()
    executor = AtomicHedgeExecutor(clients)
    policy = RotationPolicy(fee_bps=listener.fee_bps, max_positions=args.max_positions,
                            exit_min_apr=args.exit_min_apr)
    price_history = SpreadHistoryProvider() if settings.PRICE_CONV_ENABLED else None
    ledger = AuditLedger(state_path.parent)
    funding_history = FundingHistoryProvider() if settings.FUNDING_SPIKE_ENABLED else None
    basis_service = None
    try:
        basis_enabled = bool(getattr(settings, "BASIS_MODEL_ENABLED", True))
        basis_backfill = bool(getattr(settings, "BASIS_BACKFILL_ENABLED", True))
        basis_store = BasisHistoryStore(state_path.parent / "basis_history")
        basis_provider = BasisHistoryProvider() if (basis_enabled and basis_backfill) else None
        basis_service = BasisHistoryService(
            store=basis_store, provider=basis_provider,
            enabled=basis_enabled, backfill_enabled=basis_backfill,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"基差模型初始化失败（已禁用，不影响交易）：{exc}")
        basis_service = BasisHistoryService(enabled=False, backfill_enabled=False)
    log_file = None if args.no_log_file else settings.LOG_DIR / f"engine_{clock_sync.local_now():%Y%m%d}.log"
    qq_notifier = None
    if settings.qq_configured() and (not settings.SANDBOX or settings.QQ_BRIDGE_SANDBOX_NOTIFY):
        qq_notifier = QQNotifier(settings.QQ_OUTBOX_DIR, send_delay_s=settings.QQ_SEND_DELAY_S,
                                 max_chars=settings.QQ_MAX_MESSAGE_CHARS,
                                 dedup_s=max(30.0, float(settings.ALERT_DEDUP_S)), log_fn=print)
    engine = ArbEngine(listener, executor, clients, store, policy,
                       log_fn=print, log_file=log_file, pages=args.pages,
                       price_history=price_history, ledger=ledger,
                       funding_history=funding_history, basis_service=basis_service,
                       heartbeat_path=state_path.parent / f"{state_path.stem}_heartbeat.json",
                       qq=qq_notifier)
    engine.maintain_only = bool(args.maintain_only)
    engine.exit_after_iterations = bool(args.exit_after_iterations)
    if args.clear_halt:
        engine._audit_event("STATE_TRANSITION", {
            "from": rs.HALTED, "to": clear_next, "reason": "人工清除停机",
            "state_snapshot": store.state_snapshot(),
        })
    if args.status:
        print(json.dumps(engine.status_report(), ensure_ascii=False, indent=2, default=str))
        engine.alerts.close(timeout=2.0)
        return 0

    # 启动强制对账：纸面跳过；实盘/模拟盘不一致、孤立持仓或查询失败 → fail-closed 停机
    rec = reconcile_state_on_startup(store, clients, log_fn=engine._log)
    if args.reconcile:
        for issue in rec.issues:
            engine._log(f"  - {issue}")
        if not rec.ok:
            engine._log("对账未通过：未自动修改账本或交易所仓位；请人工核对后修正 state 文件/手动处理"
                        "孤立持仓，再运行 --reconcile 复检")
        engine._audit_event("RECONCILE", {"ok": bool(rec.ok), "issues": list(rec.issues)})
        engine.alerts.close(timeout=2.0)
        return 0 if rec.ok else 2
    if not rec.ok:
        msg = "启动对账失败（fail-closed，未自动改账本/仓位）：" + "；".join(rec.issues)
        engine._audit_event("RECONCILE", {"ok": False, "issues": list(rec.issues)})
        if not store.halted:
            engine._set_state(rs.HALTED, msg, engine._now())
        engine._notify(msg + "；请人工核对后处理，再运行 --clear-halt", key="startup-reconcile-failed",
                       level="CRITICAL", force=True)
    else:
        engine._audit_event("RECONCILE", {"ok": True, "issues": list(rec.issues)})
        cur = engine._runtime_state()
        if store.positions and cur == rs.NORMAL:
            engine._set_state(rs.RECOVERING,
                              "启动对账通过，存在持仓，等待首轮巡检确认后恢复 NORMAL", engine._now())
        elif not store.positions and cur == rs.RECOVERING:
            engine._set_state(rs.NORMAL, "启动对账通过且无持仓，恢复 NORMAL", engine._now())

    if rec.ok:
        engine.check_stale_maintenance_on_start()

    live = any(c.live for c in clients.values())
    if live and settings.SANDBOX:
        mode = "模拟盘 DEMO（SANDBOX=true，不碰真钱）"
        if getattr(settings, "SANDBOX_MAINNET_MARKET_DATA", True) and any(
                getattr(c, "market_data_source", "") == "mainnet_public" for c in clients.values()):
            mode += "；行情=主网公开只读接口，下单/账户/持仓=模拟盘"
    elif live:
        mode = "真实下单 LIVE"
    else:
        mode = "纸面 DRY_RUN（不碰真钱）"
    print("=" * 100)
    print(f"CEX 跨所资费套利引擎  {clock_sync.local_now():%Y-%m-%d %H:%M:%S}  |  {mode}")
    print(f"客户端：{describe(clients)} | 交易所：{','.join(settings.TRADING_EXCHANGES)}")
    entry_extras: list[str] = []
    if listener.min_realized_7d_apr_pct > 0:
        entry_extras.append(f"已实现7d APR≥{listener.min_realized_7d_apr_pct:g}%")
    if listener.avoid_fast_pay_leg:
        entry_extras.append("拒1h付/8h收")
    if listener.price_require_positive_funding:
        entry_extras.append("价差仓仅正资费")
    else:
        entry_extras.append("价差仓负资费计入成本按年化比较")
    entry_extras.append("资费仓基差不计入成本")
    entry_extras.append(f"价差收敛按{listener.price_spread_haircut:g}折算")
    if price_history is not None:
        entry_extras.append(
            f"价差前{engine.price_conv_top_n}名做{settings.PRICE_CONV_WINDOW_H:g}h/5m收敛校验"
            f"(样本≥{settings.PRICE_CONV_MIN_SAMPLES} 缩小频率≥{settings.PRICE_CONV_MIN_FREQ_PCT:g}% "
            f"均速>{settings.PRICE_CONV_MIN_SPEED_PCT_H:g}%/h，失败放弃)")
    entry_extras.append(f"价差疑似>{listener.price_suspect_gap_pct:g}%")
    entry_suffix = (" " + " ".join(entry_extras)) if entry_extras else ""
    print(f"入场：APR≥{listener.min_apr:.0f}% 成交额≥${listener.min_vol_usd:,.0f} "
          f"费率差≥{listener.min_gap_8h:g}%/8h{entry_suffix}")
    decay_rule_txt = (
        f"资费衰减但仍为正(gap>0 且 APR<{policy.exit_min_apr:g}% 或未来{policy.horizon_h:g}h"
        f"净收益≤0)→先吃完一次资费再与市场比较"
        if policy.funding_decay_wait_settlement
        else f"资费衰减×{policy.exit_confirm_cycles}轮确认退出"
    )
    print(f"退出：资费仓 资费翻转为亏损(gap≤0)→直接找机会平仓/轮换（确认 "
          f"{max(1, int(policy.funding_flip_confirm_cycles))} 轮）；{decay_rule_txt}；"
          f"价差仓资费转负×{policy.price_exit_confirm_cycles}轮确认"
          f"（负资费入场需再恶化>{policy.price_neg_carry_worsen_exit_pct:g}%/8h） | "
          f"轮换：按年化净收益比较（资费仓两腿结算后比{policy.horizon_h:g}h共同窗口增量净收益，"
          f"需≥max(${policy.rotate_min_advantage_usd:g}, {policy.rotate_min_advantage_pct:g}%名义)；"
          f"价差仓剩余价差+下一笔资费比套利） | "
          f"最短持有 {policy.min_hold_min:g}min | 最多持仓 {policy.max_positions} | "
          f"单日开仓上限 {policy.max_opens_per_day}")
    spread_guard = (f" | 单腿盘口价差≤{settings.MAX_LEG_SPREAD_PCT:g}%"
                    if settings.MAX_LEG_SPREAD_PCT > 0 else "")
    print(f"下单：动态每腿净本金 M=floor((B-F)/2)（B=中心所现货资金池，F=分配提现费估算）→ 每腿名义 M×{settings.LEVERAGE:g}x"
          f"（实际敞口；交易所杠杆固定 {settings.open_exchange_leverage():g}x 硬上限，不自动升杠杆） | "
          f"分批 {settings.ENTRY_BATCHES} 批，单批让价≤{settings.ENTRY_BATCH_TOL_BPS:g}bps，"
          f"合并价差最多让 {settings.ENTRY_SLIP_TOL_PCT:g}%{spread_guard}")
    settle_scope = "开仓+普通离场" if settings.ENTRY_SETTLE_GUARD else "普通离场"
    final_entry_txt = (
        f"；资费套利>1h结算腿仅最后 {settings.FUNDING_ENTRY_FINAL_WINDOW_S / 60.0:g} 分钟允许新开/轮换（1h/价差模式不受限）"
        if settings.FUNDING_ENTRY_FINAL_WINDOW_S > 0 else "")
    close_rule_txt = (
        f"限价IOC优先（执行侧盘口±{settings.CLOSE_LIMIT_SLIPPAGE_BPS:g}bps，限价重试"
        f"{settings.CLOSE_LIMIT_RETRIES}次后市价兜底）" if settings.CLOSE_LIMIT_FIRST else "纯市价")
    basis_risk_txt = (
        f"；基差告警(浮亏≤-{settings.HEDGE_BASIS_WARN_PCT:g}% 或 "
        f"{settings.HEDGE_BASIS_EXPANSION_WINDOW_S:g}s 内不利扩大速度>"
        f"{settings.HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN:g}%/min)期间禁止新开/轮换"
        if settings.HEDGE_BASIS_RISK_ENABLED else "")
    print(f"维护：每 {settings.MONITOR_INTERVAL_S:g}s 巡检真实持仓 | "
          f"单腿缺失/净敞口≥{settings.HEDGE_DELTA_CLOSE_PCT:g}%/价差浮亏≤-{settings.HEDGE_BASIS_STOP_LOSS_PCT:g}%/"
          f"价差极端变动≥{settings.HEDGE_GAP_EXTREME_PCT:g}%/强平距离≤{settings.HEDGE_LIQ_DIST_CLOSE_PCT:g}% → 立即市价平仓"
          f"{basis_risk_txt} | "
          f"结算前 {settings.EXIT_SETTLE_PRE_S:g}s / 后 {settings.EXIT_SETTLE_POST_S:g}s 保护{settle_scope}"
          f"{final_entry_txt} | 普通平仓：{close_rule_txt}（紧急风控始终纯市价） | "
          f"数据连续失败≥{settings.MONITOR_STALE_PAUSE_CYCLES}轮自动暂停决策（恢复后自动继续） | "
          f"心跳 {engine.heartbeat_path}（过期阈值 {settings.HEARTBEAT_STALE_S:g}s） | "
          f"轮次用完仍有持仓→{'自动进入维护模式' if settings.MAINTAIN_AFTER_ITERATIONS else '退出并告警'}"
          f"{'（本次 --exit-after-iterations 强制退出）' if args.exit_after_iterations else ''}"
          f"{'；本次 --maintain-only 仅维护现有持仓' if args.maintain_only else ''}")
    if settings.DELEVER_ENABLED:
        xfer = (f"盈利腿直连划转（{settings.TRANSFER_NETWORK}，最低提现 ${settings.TRANSFER_MIN_WITHDRAW_USDT:g}）"
                if settings.TRANSFER_ENABLED else "直连划转已关闭")
        restore_txt = (f"到账且消耗≤{settings.DELEVER_RESTORE_MAX_CONSUMED_PCT:g}% 连续稳定 "
                       f"{settings.DELEVER_RESTORE_STABLE_S:g}s 后按 {settings.LEVERAGE:g}x/原目标恢复"
                       if settings.DELEVER_RESTORE_ENABLED else "自动恢复已关闭")
        print(f"强平预防：单腿强平缓冲消耗≥{settings.DELEVER_TRIGGER_CONSUMED_PCT:g}% → 两腿同步减当前仓位 "
              f"{settings.DELEVER_CLOSE_PCT:g}%（最多 {settings.DELEVER_MAX_STEPS} 次，仍恶化则紧急全平）| "
              f"{xfer} | {restore_txt}")
    else:
        print("强平预防：分级减仓已关闭（保留原有强平距离告警/紧急全平）")
    print(f"复验：成交前实时盘口{f'（缺失即拒绝）' if settings.ENTRY_REQUIRE_BOOK else ''}、"
          f"价差漂移≤{settings.ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT:g}%、实时净期望>0（"
          f"资费仓无价差保本下限、基差不计入成本；价差仓需高于保本下限） | "
          f"深度VWAP冲击≤{settings.ENTRY_MAX_DEPTH_IMPACT_BPS:g}bps（{'开' if settings.ENTRY_DEPTH_CHECK else '关'}） | "
          f"收益腿TTF保护 {settings.PROFIT_LEG_TTF_GUARD_S:g}s | {engine.alerts.describe()}")
    print(f"基差模型：{'开启' if basis_service.enabled else '关闭'}（保守预测收益已接入候选排序/开仓/持仓/轮换决策；实际收益不重复记账） | "
          f"按需拉取交易所公开 {settings.BASIS_BAR_MIN:g}m K 线 "
          f"{settings.BASIS_HISTORY_DAYS:g}d（不落全市场） | 缓存 {settings.BASIS_CACHE_S:g}s | "
          f"持仓留痕间隔 {settings.BASIS_LIVE_RECORD_INTERVAL_S:g}s | "
          f"历史目录 {state_path.parent / 'basis_history'} | 综合预期窗口 {engine._basis_expected_horizon()[0]}")
    print(f"状态文件 {store.path} | 间隔 {args.interval:g}s")
    if qq_notifier is not None:
        print(f"QQ 通知：已接入 outbox {settings.QQ_OUTBOX_DIR}（由 qq_bridge.py 常驻进程发送；开/平仓提醒延迟 "
              f"{settings.QQ_SEND_DELAY_S:g}s；战报 {','.join(str(h) for h in settings.qq_report_hours())} 点 UTC+"
              f"{settings.QQ_REPORT_TZ_OFFSET_H:g}；{'已 /pause 暂停（重启续跑平仓+归拢）' if engine._qq_paused else '未暂停'}）")
    else:
        print("QQ 通知：未启用（未配置 QQ_APP_ID/QQ_APP_SECRET，或模拟盘默认不推 QQ）")
    print("=" * 100)
    if store.halted:
        engine._log(f"[已停机] {store.halt_reason} —— 排查后加 --clear-halt 恢复")

    stop_reason = "process_exit"
    rc = 0
    try:
        engine.run_forever(iterations=args.iterations or None, interval=args.interval)
        if store.halted:
            stop_reason = "halted"
        elif store.positions:
            stop_reason = ("exit_after_iterations" if engine.exit_after_iterations
                           else "stopped_with_open_positions")
        else:
            stop_reason = ("maintain_flat" if engine.maintain_only else "iterations_done")
        engine._report_stop_with_positions(stop_reason)
    except KeyboardInterrupt:
        stop_reason = "keyboard_interrupt"
        engine._log("收到 Ctrl+C，保存状态退出")
        engine._report_stop_with_positions(stop_reason)
    except Exception as exc:  # noqa: BLE001
        stop_reason = f"fatal_error: {type(exc).__name__}: {exc}"
        rc = 1
        err_txt = f"{type(exc).__name__}: {exc}"
        engine._log(f"! 引擎主循环异常退出：{err_txt}")
        engine._audit_event("ENGINE_FATAL", {"error": err_txt, "reason": stop_reason})
        engine._notify(f"引擎主循环异常退出：{err_txt}", key="engine-fatal", level="CRITICAL", force=True)
        engine._report_stop_with_positions(stop_reason)
    finally:
        try:
            store.save()
        except Exception:  # noqa: BLE001
            pass
        try:
            engine._heartbeat_write(running=False, mode="stopped", exit_reason=stop_reason)
        except Exception:  # noqa: BLE001
            pass
        engine.alerts.close(timeout=2.0)
    return rc


if __name__ == "__main__":
    sys.exit(main())
