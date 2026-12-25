"""资金费逐笔现金流模拟（6h / 12h / 24h；第一阶段只展示与审计，不参与开仓/轮换决策）。

规则：
  - 按两腿真实下次结算时间 next_funding_ts 与结算周期 funding_interval_h 逐笔展开；
  - 每次结算分别计算多腿/空腿现金流：多头费率>0 付出（负），空头费率>0 收入（正），
    负费率自动反向；
  - 金额 = 方向 × 费率(周期原始%) / 100 × (周期小时/8) × 名义 USD
    （与 8h 归一化费率差口径一致：rate_8h_pct × 周期/8 / 100 = rate_pct / 100）；
  - 费率或结算周期变化时：引擎每轮用最新费率/周期重算预测，并在检测到已发生结算时
    记录「预测值 vs 实际到账观测值」；结算观测默认按结算前最后已知费率估算（纸面/模拟盘
    无法拉取真实资金费账单，字段 source 标明来源，后续可接交易所收入流水替换）。
"""
from __future__ import annotations

import math
from typing import Any

DEFAULT_HORIZONS_H = (6.0, 12.0, 24.0)


def _horizon_key(h: float) -> str:
    return f"{h:g}h"


def _next_future_ts(next_ts: float, interval_h: float, now: float) -> float:
    iv_s = max(float(interval_h or 8.0), 1e-6) * 3600.0
    ts = float(next_ts or 0.0)
    if ts <= now:
        if ts > 0:
            steps = math.floor((now - ts) / iv_s) + 1
            ts += steps * iv_s
        else:
            ts = now + iv_s
    return ts


def leg_settlement_events(
    *,
    exchange: str,
    side: str,
    rate_8h_pct: float,
    interval_h: float,
    next_ts: float,
    notional_usd: float,
    now: float,
    horizon_h: float,
) -> list[dict]:
    """生成单腿在 (now, now+horizon] 内的逐笔资金费事件（按结算时间升序）。"""
    iv = float(interval_h or 8.0)
    if iv <= 0 or not math.isfinite(iv):
        iv = 8.0
    notional = float(notional_usd or 0.0)
    rate = float(rate_8h_pct or 0.0)
    sign = -1.0 if side == "long" else 1.0
    amount = sign * (rate / 100.0) * (iv / 8.0) * notional
    ts = _next_future_ts(float(next_ts or 0.0), iv, now)
    end = now + float(horizon_h) * 3600.0 + 1e-6
    events: list[dict] = []
    max_events = min(500, int(math.ceil(float(horizon_h) / iv)) + 3)
    for _ in range(max_events):
        if ts > end:
            break
        events.append({
            "ts": round(ts, 3),
            "exchange": str(exchange),
            "side": side,
            "interval_h": iv,
            "rate_8h_pct": round(rate, 8),
            "amount_usd": round(amount, 6),
            "kind": "income" if amount >= 0 else "expense",
        })
        ts += iv * 3600.0
    return events


def simulate_funding_cashflow(
    *,
    long_exchange: str,
    long_rate_8h_pct: float,
    short_exchange: str,
    short_rate_8h_pct: float,
    notional_usd: float,
    long_next_ts: float,
    short_next_ts: float,
    long_interval_h: float,
    short_interval_h: float,
    now: float,
    horizons: tuple[float, ...] = DEFAULT_HORIZONS_H,
) -> dict:
    """返回 {inputs, horizons: {"6h": {net/income/expense/events}, ...}}。"""
    notional = float(notional_usd or 0.0)
    long_events_all: list[dict] = []
    short_events_all: list[dict] = []
    max_h = max(horizons) if horizons else 24.0
    # 先生成到最大窗口，再按各窗口截断，保证同一结算事件在各窗口金额一致
    long_events_all = leg_settlement_events(
        exchange=long_exchange, side="long", rate_8h_pct=long_rate_8h_pct,
        interval_h=long_interval_h, next_ts=long_next_ts, notional_usd=notional,
        now=now, horizon_h=max_h)
    short_events_all = leg_settlement_events(
        exchange=short_exchange, side="short", rate_8h_pct=short_rate_8h_pct,
        interval_h=short_interval_h, next_ts=short_next_ts, notional_usd=notional,
        now=now, horizon_h=max_h)
    all_events = sorted(long_events_all + short_events_all, key=lambda e: (e["ts"], e["side"]))
    out_h: dict[str, dict] = {}
    for h in horizons:
        end = now + float(h) * 3600.0 + 1e-6
        events = [dict(e) for e in all_events if e["ts"] <= end]
        income = sum(e["amount_usd"] for e in events if e["amount_usd"] > 0)
        expense = sum(-e["amount_usd"] for e in events if e["amount_usd"] < 0)
        net = sum(e["amount_usd"] for e in events)
        out_h[_horizon_key(h)] = {
            "horizon_h": float(h),
            "net_usd": round(net, 6),
            "income_usd": round(income, 6),
            "expense_usd": round(expense, 6),
            "events": events,
        }
    return {
        "generated_ts": round(float(now), 3),
        "notional_usd": round(notional, 6),
        "inputs": {
            "long_exchange": long_exchange, "long_rate_8h_pct": round(float(long_rate_8h_pct or 0.0), 8),
            "short_exchange": short_exchange, "short_rate_8h_pct": round(float(short_rate_8h_pct or 0.0), 8),
            "long_next_ts": float(long_next_ts or 0.0), "short_next_ts": float(short_next_ts or 0.0),
            "long_interval_h": float(long_interval_h or 8.0),
            "short_interval_h": float(short_interval_h or 8.0),
        },
        "horizons": out_h,
    }


def simulate_candidate_cashflow(opp, notional_usd: float, now: float,
                                horizons: tuple[float, ...] = DEFAULT_HORIZONS_H) -> dict:
    return simulate_funding_cashflow(
        long_exchange=opp.long.exchange,
        long_rate_8h_pct=opp.long.rate_8h_pct,
        short_exchange=opp.short.exchange,
        short_rate_8h_pct=opp.short.rate_8h_pct,
        notional_usd=notional_usd,
        long_next_ts=float(opp.long.next_funding_ts or 0.0),
        short_next_ts=float(opp.short.next_funding_ts or 0.0),
        long_interval_h=float(opp.long.funding_interval_h or 8.0),
        short_interval_h=float(opp.short.funding_interval_h or 8.0),
        now=now, horizons=horizons,
    )


def simulate_position_cashflow(pos, now: float,
                               horizons: tuple[float, ...] = DEFAULT_HORIZONS_H) -> dict:
    lr = pos.last_long_rate_8h_pct
    sr = pos.last_short_rate_8h_pct
    return simulate_funding_cashflow(
        long_exchange=pos.long_exchange,
        long_rate_8h_pct=float(lr if lr is not None else 0.0),
        short_exchange=pos.short_exchange,
        short_rate_8h_pct=float(sr if sr is not None else 0.0),
        notional_usd=float(pos.notional_usd or 0.0),
        long_next_ts=float(pos.next_funding_long_ts or 0.0),
        short_next_ts=float(pos.next_funding_short_ts or 0.0),
        long_interval_h=float(pos.funding_interval_long_h or 8.0),
        short_interval_h=float(pos.funding_interval_short_h or 8.0),
        now=now, horizons=horizons,
    )


def format_cashflow_line(forecast: dict) -> str:
    """把预测摘要压成一行中文展示：6h/12h：净额（收入-支出）。"""
    parts: list[str] = []
    for key, h in (forecast or {}).get("horizons", {}).items():
        parts.append(
            f"{key} 净 ${h.get('net_usd', 0.0):+.4f}"
            f"（收 ${h.get('income_usd', 0.0):.4f} - 支 ${h.get('expense_usd', 0.0):.4f}）"
        )
    return " | ".join(parts)


def record_settlement(
    pos,
    *,
    side: str,
    exchange: str,
    settled_ts: float,
    interval_h: float,
    rate_8h_pct: float,
    notional_usd: float,
    detected_ts: float,
    actual_usd: float | None = None,
    source: str = "settlement_observed_rate",
) -> dict:
    """记录一次已发生的资金费结算（默认用结算前最后已知费率估算，并对比最近一次预测）。

    返回事件 dict（同时追加到 pos.cashflow_settlements，只保留最近 200 条）。
    """
    sign = -1.0 if side == "long" else 1.0
    iv = float(interval_h or 8.0)
    calc = sign * (float(rate_8h_pct or 0.0) / 100.0) * (iv / 8.0) * float(notional_usd or 0.0)
    actual = float(actual_usd) if actual_usd is not None else calc
    predicted: float | None = None
    # 从最近预测里找同腿同时间的结算事件（容忍 10 分钟或 5% 周期误差）
    tol = max(600.0, iv * 3600.0 * 0.05)
    forecast = getattr(pos, "cashflow_forecast", None) or {}
    for horizon in (forecast.get("horizons") or {}).values():
        for ev in horizon.get("events") or []:
            if (ev.get("exchange") == exchange and ev.get("side") == side
                    and abs(float(ev.get("ts") or 0.0) - float(settled_ts)) <= tol):
                predicted = float(ev.get("amount_usd"))
                break
        if predicted is not None:
            break
    event = {
        "ts": round(float(settled_ts), 3),
        "detected_ts": round(float(detected_ts), 3),
        "exchange": str(exchange),
        "side": side,
        "interval_h": iv,
        "rate_8h_pct": round(float(rate_8h_pct or 0.0), 8),
        "predicted_usd": (None if predicted is None else round(predicted, 6)),
        "actual_usd": round(actual, 6),
        "diff_usd": (None if predicted is None else round(actual - predicted, 6)),
        "kind": "income" if actual >= 0 else "expense",
        "source": source,
    }
    settlements = getattr(pos, "cashflow_settlements", None)
    if not isinstance(settlements, list):
        settlements = []
        pos.cashflow_settlements = settlements
    settlements.append(event)
    if len(settlements) > 200:
        del settlements[:-200]
    return event


def schedule_income_sync(event: dict, *, now: float, delay_s: float) -> dict:
    """给刚观测到的结算事件登记「待拉取交易所真实流水」状态（延迟 delay_s 后到期一次）。"""
    if event.get("history_sync_status") in ("pending", "synced"):
        return event
    est = event.get("actual_usd")
    event["estimated_usd"] = (None if est is None else round(float(est), 6))
    settled_ts = float(event.get("ts") or 0.0)
    due = max(float(now), settled_ts) + max(0.0, float(delay_s))
    event["history_sync_status"] = "pending"
    event["history_sync_attempts"] = 0
    event["history_sync_due_ts"] = round(due, 3)
    event["history_sync_next_ts"] = round(due, 3)
    return event


def match_income_record(records: list[dict] | None, *, settled_ts: float,
                        tol_s: float = 900.0, used: set | None = None):
    """从交易所资金费流水中找最接近结算点的记录；返回 (record, key, diff_s) 或 None。"""
    best = None
    best_diff = None
    used = used if used is not None else set()
    for r in records or []:
        if not isinstance(r, dict):
            continue
        try:
            ts = float(r.get("ts") or 0.0)
            inc = float(r.get("income") or 0.0)
        except (TypeError, ValueError):
            continue
        if ts <= 0:
            continue
        key = (round(ts, 3), str(r.get("income_id") or ""), round(inc, 6),
               str(r.get("symbol") or ""))
        if key in used:
            continue
        diff = abs(ts - float(settled_ts))
        if diff > max(0.0, float(tol_s)):
            continue
        if best_diff is None or diff < best_diff:
            best = (r, key, diff)
            best_diff = diff
    return best


def apply_actual_income(event: dict, actual_usd: float, *, income_ts: float = 0.0,
                        income_id: str = "", now: float = 0.0,
                        source: str = "exchange_income_history") -> float:
    """用交易所真实资金费流水替换估算结算；返回需校准进累计盈亏的差额（actual - estimated）。

    幂等：已 synced 的事件直接返回 0，不会重复校准。
    """
    if event.get("history_sync_status") == "synced":
        return 0.0
    estimate = event.get("estimated_usd")
    if estimate is None:
        estimate = event.get("actual_usd")
    estimate = float(estimate or 0.0)
    actual = float(actual_usd)
    delta = actual - estimate
    pred = event.get("predicted_usd")
    event["estimated_usd"] = round(estimate, 6)
    event["actual_usd"] = round(actual, 6)
    event["diff_usd"] = (None if pred is None else round(actual - float(pred), 6))
    event["kind"] = "income" if actual >= 0 else "expense"
    event["source"] = source
    event["income_ts"] = round(float(income_ts or 0.0), 3)
    event["income_id"] = str(income_id or "")
    event["calibration_delta_usd"] = round(delta, 6)
    event["synced_ts"] = round(float(now or 0.0), 3)
    event["history_sync_status"] = "synced"
    return delta


def summarize_settlements(settlements: list[dict]) -> dict[str, Any]:
    """汇总已观测结算：实际合计 / 预测合计 / 收入 / 支出。"""
    items = list(settlements or [])
    actual = sum(float(e.get("actual_usd") or 0.0) for e in items)
    predicted = sum(float(e.get("predicted_usd") or 0.0) for e in items
                    if e.get("predicted_usd") is not None)
    income = sum(float(e.get("actual_usd") or 0.0) for e in items if float(e.get("actual_usd") or 0.0) > 0)
    expense = sum(-float(e.get("actual_usd") or 0.0) for e in items if float(e.get("actual_usd") or 0.0) < 0)
    return {"count": len(items), "actual_usd": round(actual, 6),
            "predicted_usd": round(predicted, 6),
            "income_usd": round(income, 6), "expense_usd": round(expense, 6)}
