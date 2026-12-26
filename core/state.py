"""仓位 / 账本 / 冷却 / 停机标志的落盘（JSON，原子写）。

data/state.json 是引擎唯一的事实来源：
  - positions  当前持有的对冲仓位（引擎启动时从这里恢复）
  - trades     已平仓记录（含预估资费/价差/手续费）
  - cooldowns  平仓或开仓失败后的同币冷却
  - daily      当日开仓/平仓/轮换次数
  - halted     出现裸仓等严重故障后置 True，必须人工 --clear-halt 才能恢复
"""
from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from typing import Any

from config import settings
from core import runtime_state as rs


@dataclass
class Position:
    id: str
    coin: str
    long_exchange: str
    long_symbol: str
    short_exchange: str
    short_symbol: str
    qty: float
    notional_usd: float
    entry_ts: float
    entry_price_long: float
    entry_price_short: float
    entry_gap_8h_pct: float
    entry_apr_pct: float
    price_mult_long: float = 1.0   # 报价单位覆盖的币数（如 bybit 1000TOSHI=1000，其余通常 1）
    price_mult_short: float = 1.0
    qty_long: float = 0.0        # 多头腿原生张数（绝对值）
    qty_short: float = 0.0       # 空头腿原生张数（绝对值）
    qty_long_base: float = 0.0   # 多头腿币本位数量（等币数对冲时两腿相同；旧仓可能略不同）
    qty_short_base: float = 0.0  # 空头腿币本位数量
    qty_mult_long: float = 0.0   # 原生张数 → 币数乘数（live=contract_mult；0=旧仓回退 price_mult）
    qty_mult_short: float = 0.0
    next_funding_long_ts: float = 0.0
    next_funding_short_ts: float = 0.0
    funding_interval_long_h: float = 8.0
    funding_interval_short_h: float = 8.0
    entry_funding_interval_long_h: float = 0.0   # 开仓时的结算周期（用于检测中途周期切换）
    entry_funding_interval_short_h: float = 0.0
    interval_changed_ts: float = 0.0             # 持仓期间结算周期变化时间；是否强平由 EXIT_ON_INTERVAL_CHANGE 控制
    interval_change_note: str = ""
    entry_price_gap_pct: float | None = None
    entry_fee_usd: float = 0.0
    entry_cost_pct: float = 0.0     # 开仓交易成本%（两腿taker+滑点，不含基差），不含平仓成本
    cost_model: int = 1             # 成本口径版本：1=旧（含不利价差），2=基差单列不计入成本
    leverage: float = 1.0
    entry_batches: int = 0
    mode: str = "funding"         # funding=资费套利 / price=价差+资费
    last_gap_8h_pct: float = 0.0
    last_apr_pct: float = 0.0
    last_price_gap_pct: float | None = None
    last_long_rate_8h_pct: float | None = None
    last_short_rate_8h_pct: float | None = None
    last_spread_profit_usd: float | None = None   # 当前价差收敛剩余潜在收益（按面值）
    next_funding_income_usd: float | None = None  # 最近一次资费触发的预估净现金流
    funding_hourly_usd: float = 0.0               # 按结算周期平均到每小时的资费净收益
    last_settlement_long_ts: float = 0.0          # 开仓后多腿已完成的最近结算时间
    last_settlement_short_ts: float = 0.0
    price_low_funding_streak: int = 0
    last_quote_ts: float = 0.0
    last_monitor_ts: float = 0.0
    last_basis_pnl_usd: float = 0.0
    basis_warn_until: float = 0.0  # 基差风险告警截止时间；期间禁止新开/轮换
    funding_est_usd: float = 0.0
    funding_accrued_until: float = 0.0
    low_apr_streak: int = 0
    funding_flip_streak: int = 0   # 连续资费翻转为亏损(gap≤0)的刷新轮数；默认 1 轮即直接找机会平仓/轮换
    # 强平预防 / 分级减仓 / 补保证金 / 恢复
    orig_qty_base: float = 0.0
    orig_notional_usd: float = 0.0
    init_liq_dist_long_pct: float = 0.0
    init_liq_dist_short_pct: float = 0.0
    delever_active: bool = False
    delever_steps: int = 0
    last_delever_ts: float = 0.0
    last_delever_restore_ts: float = 0.0
    last_restore_attempt_ts: float = 0.0
    status: str = "OPEN"          # OPEN / CLOSE_NAKED / PARTIAL_NAKED
    note: str = ""
    # 资金费逐笔现金流预测 / 已观测结算（仅展示与审计，不参与决策）
    cashflow_forecast: dict[str, Any] = field(default_factory=dict)
    cashflow_settlements: list[dict[str, Any]] = field(default_factory=list)
    entry_expected_net_pct: float | None = None
    entry_conv_note: str = ""
    # 基差收益模型（第一阶段仅记录/展示/审计，不参与任何交易决策）；全部带默认值兼容旧仓位
    basis_identity: dict[str, Any] = field(default_factory=dict)
    entry_observation_basis: dict[str, Any] = field(default_factory=dict)
    entry_executable_basis: dict[str, Any] = field(default_factory=dict)
    entry_fill_basis: dict[str, Any] = field(default_factory=dict)
    entry_basis_pct: float | None = None
    entry_basis_spread: float | None = None
    basis_arrival_refs: dict[str, Any] = field(default_factory=dict)
    last_observation_basis: dict[str, Any] = field(default_factory=dict)
    last_executable_basis: dict[str, Any] = field(default_factory=dict)
    last_basis_snapshot: dict[str, Any] = field(default_factory=dict)
    last_basis_state: str = ""
    last_basis_update_ts: float = 0.0
    entry_expected_basis_usd: float | None = None
    entry_expected_funding_usd: float | None = None
    entry_expected_fees_usd: float | None = None
    entry_expected_slippage_usd: float | None = None
    entry_expected_net_usd: float | None = None
    entry_expected_horizon_h: float = 24.0
    entry_expected_net: dict[str, Any] = field(default_factory=dict)
    # 决策用保守基差预测收益（相对当前观察的前瞻变化，不含已发生的历史浮盈；带默认值兼容旧仓位）
    last_basis_decision: dict[str, Any] = field(default_factory=dict)

    @property
    def pairs(self) -> frozenset[str]:
        return frozenset((self.long_exchange, self.short_exchange))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Position":
        known = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in d.items() if k in known})


class StateStore:
    def __init__(self, path: str | Path | None = None) -> None:
        self.path = Path(path) if path else settings.DATA_DIR / "state.json"
        self.positions: list[Position] = []
        self.trades: list[dict[str, Any]] = []
        self.transfers: list[dict[str, Any]] = []  # 直连白名单划转任务（持久化防重复提现）
        self.cooldowns: dict[str, float] = {}       # coin -> 解除冷却的时间戳
        self.daily: dict[str, Any] = {"date": "", "opens": 0, "closes": 0, "rotations": 0}
        self.halted: bool = False
        self.halt_reason: str = ""
        self.realized_usd: float = 0.0               # 已实现（预估）累计盈亏
        self.funding_usd: float = 0.0                # 已实现（预估）累计资费
        self.risk_pause_until: float = 0.0           # 紧急风控后全局暂停开新仓截止时间
        self.pending_income_sync: list[dict[str, Any]] = []  # 已平仓但尚未用交易所流水校准的结算事件
        # 运行状态机（NORMAL/DEGRADED/RECOVERING/EMERGENCY/HALTED）
        self.runtime_state: str = rs.NORMAL
        self.state_reason: str = ""
        self.state_changed_ts: float = 0.0
        self.state_history: list[dict[str, Any]] = []
        self.load()

    # ---------------- 持久化 ----------------
    def load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"状态文件损坏，拒绝启动以免误操作：{self.path} ({exc})") from exc
        self.positions = [Position.from_dict(d) for d in data.get("positions") or []]
        self.trades = list(data.get("trades") or [])
        self.transfers = [dict(t) for t in (data.get("transfers") or []) if isinstance(t, dict)]
        self.cooldowns = {str(k): float(v) for k, v in (data.get("cooldowns") or {}).items()}
        self.daily = dict(data.get("daily") or self.daily)
        self.halted = bool(data.get("halted", False))
        self.halt_reason = str(data.get("halt_reason", ""))
        self.realized_usd = float(data.get("realized_usd", 0.0))
        self.funding_usd = float(data.get("funding_usd", 0.0))
        self.risk_pause_until = float(data.get("risk_pause_until", 0.0))
        self.pending_income_sync = [dict(x) for x in (data.get("pending_income_sync") or [])
                                    if isinstance(x, dict)]
        self.state_reason = str(data.get("state_reason", ""))
        self.state_changed_ts = float(data.get("state_changed_ts", 0.0))
        self.state_history = [dict(h) for h in (data.get("state_history") or []) if isinstance(h, dict)][-100:]
        state = rs.normalize_state(data.get("runtime_state"))
        if self.halted:
            state = rs.HALTED
            if not self.state_reason:
                self.state_reason = self.halt_reason
        elif state == rs.HALTED:
            self.halted = True
            self.halt_reason = self.halt_reason or self.state_reason or "persisted HALTED"
            if not self.state_reason:
                self.state_reason = self.halt_reason
        self.runtime_state = state

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 2,
            "saved_at": time.time(),
            "positions": [p.to_dict() for p in self.positions],
            "trades": self.trades,
            "transfers": self.transfers,
            "cooldowns": self.cooldowns,
            "daily": self.daily,
            "halted": self.halted,
            "halt_reason": self.halt_reason,
            "realized_usd": round(self.realized_usd, 6),
            "funding_usd": round(self.funding_usd, 6),
            "risk_pause_until": round(self.risk_pause_until, 3),
            "pending_income_sync": self.pending_income_sync[-200:],
            "runtime_state": self.runtime_state,
            "state_reason": self.state_reason,
            "state_changed_ts": round(self.state_changed_ts, 3),
            "state_history": self.state_history[-100:],
        }
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        try:
            with open(tmp, "r+b") as fh:
                fh.flush()
                os.fsync(fh.fileno())
        except OSError:
            pass
        if self.path.exists():
            try:
                old = self.path.read_bytes()
                if old.lstrip().startswith(b"{"):
                    bak = self.path.with_suffix(self.path.suffix + ".bak")
                    btmp = bak.with_suffix(bak.suffix + ".tmp")
                    btmp.write_bytes(old)
                    os.replace(btmp, bak)
            except OSError:
                pass
        os.replace(tmp, self.path)

    # ---------------- 日内计数 ----------------
    def _roll_day(self, now: float) -> None:
        day = time.strftime("%Y-%m-%d", time.localtime(now))
        if self.daily.get("date") != day:
            self.daily = {"date": day, "opens": 0, "closes": 0, "rotations": 0}

    def bump(self, key: str, now: float, n: int = 1) -> int:
        self._roll_day(now)
        self.daily[key] = int(self.daily.get(key, 0)) + n
        return self.daily[key]

    def opens_today(self, now: float) -> int:
        self._roll_day(now)
        return int(self.daily.get("opens", 0))

    # ---------------- 仓位 ----------------
    def add_position(self, pos: Position) -> None:
        self.positions.append(pos)

    def get_position(self, pos_id: str) -> Position | None:
        for p in self.positions:
            if p.id == pos_id:
                return p
        return None

    def remove_position(self, pos_id: str) -> Position | None:
        for i, p in enumerate(self.positions):
            if p.id == pos_id:
                return self.positions.pop(i)
        return None

    # ---------------- 成交记录 ----------------
    def record_trade(self, trade: dict[str, Any]) -> None:
        self.trades.append(trade)
        self.realized_usd += float(trade.get("total_est_usd") or 0.0)
        self.funding_usd += float(trade.get("funding_est_usd") or 0.0)

    # ---------------- 冷却 ----------------
    def set_cooldown(self, coin: str, minutes: float, now: float) -> None:
        self.cooldowns[coin.upper()] = now + minutes * 60.0

    def in_cooldown(self, coin: str, now: float) -> bool:
        until = self.cooldowns.get(coin.upper())
        return until is not None and until > now

    @staticmethod
    def candidate_key(coin: str, long_exchange: str, short_exchange: str) -> str:
        return f"CAND|{str(coin).upper()}|{str(long_exchange).lower()}|{str(short_exchange).lower()}"

    def set_candidate_cooldown(self, coin: str, long_exchange: str, short_exchange: str,
                               minutes: float, now: float) -> None:
        """候选级冷却：仅冷却该币的指定交易所组合，不影响同币其他组合。"""
        self.cooldowns[self.candidate_key(coin, long_exchange, short_exchange)] = now + minutes * 60.0

    def candidate_in_cooldown(self, coin: str, long_exchange: str, short_exchange: str, now: float) -> bool:
        until = self.cooldowns.get(self.candidate_key(coin, long_exchange, short_exchange))
        return until is not None and until > now

    def risk_paused(self, now: float) -> bool:
        return self.risk_pause_until > now

    # ---------------- 运行状态机 ----------------
    def set_runtime_state(self, state: str, reason: str = "", now: float | None = None, *,
                          manual: bool = False, force: bool = False) -> bool:
        """状态转换；非法转换返回 False（不改变现状）。HALTED → 其它状态必须 manual=True。"""
        dst = rs.normalize_state(state)
        src = rs.normalize_state(self.runtime_state, halted=self.halted)
        ts = float(time.time() if now is None else now)
        if dst == src:
            if reason:
                self.state_reason = str(reason)
            return True
        if not rs.can_transition(src, dst):
            return False
        if src == rs.HALTED and not manual and not force:
            return False   # HALTED 只允许人工恢复路径离开
        rec = rs.make_record(src, dst, reason, ts)
        self.runtime_state = dst
        self.state_reason = str(reason or "")
        self.state_changed_ts = ts
        self.state_history.append(rec)
        if len(self.state_history) > 100:
            del self.state_history[:-100]
        if dst == rs.HALTED:
            self.halted = True
            self.halt_reason = str(reason or self.halt_reason or "runtime HALTED")
        return True

    def state_snapshot(self) -> dict[str, Any]:
        return {
            "state": rs.normalize_state(self.runtime_state, halted=self.halted),
            "description": rs.describe(self.runtime_state if not self.halted else rs.HALTED),
            "reason": self.state_reason,
            "changed_ts": self.state_changed_ts,
            "halted": self.halted,
            "halt_reason": self.halt_reason,
            "recent_transitions": self.state_history[-10:],
        }

    # ---------------- 停机 ----------------
    def halt(self, reason: str, now: float | None = None) -> None:
        self.halted = True
        self.halt_reason = reason
        src = rs.normalize_state(self.runtime_state)
        ts = float(time.time() if now is None else now)
        if src != rs.HALTED:
            self.runtime_state = rs.HALTED
            self.state_reason = str(reason or "")
            self.state_changed_ts = ts
            self.state_history.append(rs.make_record(src, rs.HALTED, str(reason or ""), ts))
            if len(self.state_history) > 100:
                del self.state_history[:-100]
        else:
            self.state_reason = str(reason or self.state_reason)

    def clear_halt(self, next_state: str = rs.NORMAL, reason: str = "人工清除停机",
                   now: float | None = None) -> bool:
        dst = rs.normalize_state(next_state)
        if dst == rs.HALTED:
            dst = rs.NORMAL
        ts = float(time.time() if now is None else now)
        src = rs.HALTED if self.halted else rs.normalize_state(self.runtime_state)
        self.halted = False
        self.halt_reason = ""
        if src == rs.HALTED and not rs.can_transition(src, dst):
            # HALTED 可人工进入任意非停机状态（如直接回 RECOVERING/NORMAL）
            pass
        if src != dst:
            self.runtime_state = dst
            self.state_reason = str(reason or "")
            self.state_changed_ts = ts
            self.state_history.append(rs.make_record(src, dst, reason, ts))
            if len(self.state_history) > 100:
                del self.state_history[:-100]
        else:
            self.runtime_state = dst
            self.state_reason = str(reason or "")
        return True
