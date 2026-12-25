"""运行状态机（第一阶段：定义 / 转换条件 / 持久化；不做整体架构重构）。

五状态：
  NORMAL      正常交易
  DEGRADED    数据异常（行情/持仓数据过期或不完整）→ 禁止新开仓/轮换，巡检与风险处置继续；
              不代表已有裸仓
  RECOVERING  对账 / 恢复订单状态中 → 禁止盲目重新下单与常规开仓，等待首轮巡检确认
  EMERGENCY   处理裸仓 / 紧急风险（紧急平仓、分级减仓、补保证金恢复）→ 允许必要风险处置，
              暂停常规交易决策
  HALTED      停止自动交易，等待人工处理；不阻止人工查询（--status）、对账（--reconcile）与
              人工清除停机（--clear-halt）等必要恢复操作

所有转换都落盘到 state.json（runtime_state / state_reason / state_changed_ts / state_history）。
"""
from __future__ import annotations

import time

NORMAL = "NORMAL"
DEGRADED = "DEGRADED"
RECOVERING = "RECOVERING"
EMERGENCY = "EMERGENCY"
HALTED = "HALTED"

STATES = (NORMAL, DEGRADED, RECOVERING, EMERGENCY, HALTED)

ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    NORMAL: frozenset({DEGRADED, RECOVERING, EMERGENCY, HALTED}),
    DEGRADED: frozenset({NORMAL, RECOVERING, EMERGENCY, HALTED}),
    RECOVERING: frozenset({NORMAL, DEGRADED, EMERGENCY, HALTED}),
    EMERGENCY: frozenset({NORMAL, DEGRADED, RECOVERING, HALTED}),
    HALTED: frozenset({NORMAL, RECOVERING, DEGRADED}),  # 仅人工恢复/清除停机路径
}

STATE_DESCRIPTIONS = {
    NORMAL: "正常交易",
    DEGRADED: "数据异常，禁止新开仓/轮换（巡检与风险处置继续，非裸仓）",
    RECOVERING: "对账/恢复订单状态中，禁止盲目重新下单与常规开仓",
    EMERGENCY: "紧急风险处置中（允许必要平仓/减仓/恢复，暂停常规开仓）",
    HALTED: "已停机，停止自动交易；允许人工查询/对账/恢复操作",
}

# 禁止新开仓 / 轮换的状态
NO_ENTRY_STATES = frozenset({DEGRADED, RECOVERING, EMERGENCY, HALTED})
# 允许继续执行常规交易决策的状态
TRADING_STATES = frozenset({NORMAL})


def normalize_state(value: str | None, *, halted: bool = False) -> str:
    if halted:
        return HALTED
    state = str(value or "").upper().strip()
    return state if state in STATES else NORMAL


def can_transition(src: str, dst: str) -> bool:
    src_n = normalize_state(src)
    dst_n = normalize_state(dst)
    return dst_n == src_n or dst_n in ALLOWED_TRANSITIONS.get(src_n, frozenset())


def describe(state: str) -> str:
    s = normalize_state(state)
    return f"{s}（{STATE_DESCRIPTIONS.get(s, '')}）"


def make_record(src: str, dst: str, reason: str, ts: float | None = None,
                meta: dict | None = None) -> dict:
    return {
        "ts": round(float(time.time() if ts is None else ts), 3),
        "from": normalize_state(src),
        "to": normalize_state(dst),
        "reason": str(reason or ""),
        "meta": dict(meta or {}),
    }
