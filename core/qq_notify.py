"""QQ 群通知发布端（引擎侧）：只写本地 outbox 文件，由 qq_bridge.py 常驻进程负责真正发送。

目录（默认 data/qq_bridge/）：
  outbox/     引擎 → 桥接：每条待发消息一个 JSON（原子写），桥接发送成功后移走
  commands/   桥接 → 引擎：群内 /命令，引擎处理后移入 commands/processed/
  engine_state.json  引擎侧持久化：暂停标志 / 资金归拢任务 / 上次战报窗口 / 上次权益快照

安全边界：本模块只产出「通知文案」，不提供任何远程下单/提现入口；真正会动钱的只有
引擎里 /pause（平仓 + 白名单地址归拢）与 /gather，且都必须通过管理员校验后才能到这里。
任何写盘/格式化异常都被吞掉，绝不阻塞交易与风控。
"""
from __future__ import annotations

import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

MODE_TXT = {"funding": "资费套利", "price": "价差套利"}

# QQ 群只播报「结果」与「需人工处理的异常」；下列告警 key 属于内部过程，
# 只走日志/webhook 通道，不再转发到 QQ（避免分级减仓/紧急风控/数据抖动刷屏）。
QQ_ALERT_SILENT_KEYS = {
    "stale-maintenance", "maintain-mode",
}
QQ_ALERT_SILENT_PREFIXES = (
    "emergency-", "restore-done-", "data-stale-", "engine-error-",
)
QQ_ALERT_KEEP_PREFIXES = ("delever-partial-",)


def should_push_alert(key: str) -> bool:
    k = str(key or "")
    if not k:
        return True
    if k in QQ_ALERT_SILENT_KEYS:
        return False
    if k.startswith(QQ_ALERT_KEEP_PREFIXES):
        return True
    if k.startswith("delever-"):
        return False
    return not k.startswith(QQ_ALERT_SILENT_PREFIXES)
STATE_CN = {
    "HEDGED": "双腿成交", "RECOVERED": "单腿后已补齐", "NO_FILL": "两腿均未成交",
    "FAILED": "执行失败", "REJECTED": "预检未通过", "UNCERTAIN": "下单结果不明",
    "NAKED": "单腿成交（裸仓）", "CLOSE_NAKED": "平仓后有残余仓位",
}
_HAS_URL = re.compile(r"https?://", re.IGNORECASE)


def clean_text(text: str, max_chars: int = 1800) -> str:
    """QQ 群不允许 URL（错误码 40054010），统一去掉协议头并截断。"""
    s = _HAS_URL.sub("", str(text or "")).strip()
    if max_chars > 0 and len(s) > max_chars:
        s = s[: max(0, max_chars - 20)] + "\n…（已截断）"
    return s


def tzinfo(offset_h: float):
    return timezone(timedelta(hours=float(offset_h)))


def fmt_ts(ts: float | None, offset_h: float = 8.0, with_date: bool = True) -> str:
    if not ts:
        return "—"
    dt = datetime.fromtimestamp(float(ts), tz=tzinfo(offset_h))
    return dt.strftime("%m-%d %H:%M" if with_date else "%H:%M")


def fmt_usd(v: Any, digits: int = 4) -> str:
    if v is None:
        return "—"
    try:
        return f"{float(v):+,.{digits}f}"
    except (TypeError, ValueError):
        return "—"


def fmt_pct(v: Any, digits: int = 4) -> str:
    if v is None:
        return "—"
    try:
        return f"{float(v):+.{digits}f}%"
    except (TypeError, ValueError):
        return "—"


def _sign_word(v: Any) -> str:
    if v is None:
        return ""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return ""
    if f > 1e-9:
        return "（盈）"
    if f < -1e-9:
        return "（亏）"
    return "（平）"


def boundary_key(ts: float, offset_h: float) -> str:
    return datetime.fromtimestamp(float(ts), tz=tzinfo(offset_h)).strftime("%Y-%m-%dT%H:%M")


def report_window(now: float, hours: list[int], offset_h: float) -> tuple[float, float, str]:
    """返回 (窗口起点, 窗口终点, 窗口键)；窗口终点为 ≤ now 的最近一个整点边界（本地时区）。"""
    tz = tzinfo(offset_h)
    local = datetime.fromtimestamp(float(now), tz=tz)
    hs = sorted({int(h) % 24 for h in hours} or {0, 8, 16})
    day_start = local.replace(hour=0, minute=0, second=0, microsecond=0)
    marks: list[datetime] = []
    for d in (-1, 0):
        base = day_start + timedelta(days=d)
        for h in hs:
            marks.append(base + timedelta(hours=h))
    marks = sorted(m for m in marks if m <= local)
    end_dt = marks[-1] if marks else day_start
    prev = [m for m in marks if m < end_dt]
    start_dt = prev[-1] if prev else end_dt - timedelta(hours=24)
    return start_dt.timestamp(), end_dt.timestamp(), boundary_key(end_dt.timestamp(), offset_h)


def count_boundaries_between(key_a: str, key_b: str, hours: list[int]) -> int:
    """两个窗口键之间隔了几个边界（用于补发时提示离线跳过的窗口数）。"""
    try:
        a = datetime.strptime(key_a, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
        b = datetime.strptime(key_b, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
    except Exception:  # noqa: BLE001
        return 0
    hs = sorted({int(h) % 24 for h in hours} or {0, 8, 16})
    cur = a
    n = 0
    guard = 0
    while cur < b and guard < 1000:
        guard += 1
        nxt = None
        for step in range(1, 25 * 8):
            cand = cur + timedelta(minutes=30 * step)
            if cand.hour in hs and cand.minute == 0:
                nxt = cand
                break
        if nxt is None:
            break
        cur = nxt
        n += 1
    return n


class QQNotifier:
    """引擎侧 QQ outbox 写入器；任何方法都不抛异常。"""

    def __init__(
        self,
        outbox_dir: str | Path,
        *,
        now_fn=None,
        send_delay_s: float = 60.0,
        max_chars: int = 1800,
        max_queue: int = 300,
        dedup_s: float = 30.0,
        log_fn=None,
    ) -> None:
        self.base = Path(outbox_dir)
        self.outbox = self.base / "outbox"
        self.commands = self.base / "commands"
        self.processed = self.commands / "processed"
        self.sent = self.base / "sent"
        self.dead = self.base / "dead"
        self.state_path = self.base / "engine_state.json"
        self._now = now_fn or time.time
        self.send_delay_s = max(0.0, float(send_delay_s))
        self.max_chars = max(100, int(max_chars))
        self.max_queue = max(10, int(max_queue))
        self.dedup_s = max(0.0, float(dedup_s))
        self._log = log_fn
        self._recent: dict[str, float] = {}
        self._state_lock = None
        try:
            for d in (self.outbox, self.commands, self.processed, self.sent, self.dead):
                d.mkdir(parents=True, exist_ok=True)
        except Exception as exc:  # noqa: BLE001
            self._say(f"QQ outbox 目录初始化失败：{exc}")

    def _say(self, msg: str) -> None:
        if self._log is not None:
            try:
                self._log(msg)
            except Exception:  # noqa: BLE001
                pass

    # ---------------- 状态 ----------------
    def load_state(self) -> dict:
        try:
            if self.state_path.exists():
                data = json.loads(self.state_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
        except Exception:  # noqa: BLE001
            pass
        return {}

    def save_state(self, state: dict) -> bool:
        try:
            self.base.mkdir(parents=True, exist_ok=True)
            tmp = self.state_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self.state_path)
            return True
        except Exception as exc:  # noqa: BLE001
            self._say(f"QQ 引擎状态写入失败：{exc}")
            return False

    def update_state(self, **fields) -> dict:
        st = self.load_state()
        st.update(fields)
        self.save_state(st)
        return st

    # ---------------- 消息写入 ----------------
    def pending_count(self) -> int:
        try:
            return sum(1 for _ in self.outbox.glob("*.json"))
        except Exception:  # noqa: BLE001
            return 0

    def push(
        self,
        text: str,
        *,
        kind: str = "notice",
        level: str = "INFO",
        delay_s: float | None = None,
        reply_to: str = "",
        dedup_key: str = "",
        force: bool = False,
        now: float | None = None,
    ) -> str | None:
        """写一条待发消息；返回消息 id，失败/去重/队列满返回 None。"""
        try:
            body = clean_text(text, self.max_chars)
            if not body:
                return None
            ts = float(self._now() if now is None else now)
            if dedup_key and not force and self.dedup_s > 0:
                last = self._recent.get(dedup_key)
                if last is not None and 0.0 <= ts - last < self.dedup_s:
                    return None
                self._recent[dedup_key] = ts
                if len(self._recent) > 500:
                    cutoff = ts - self.dedup_s
                    self._recent = {k: v for k, v in self._recent.items() if v >= cutoff}
            if self.pending_count() >= self.max_queue:
                self._say(f"QQ outbox 队列已满（{self.max_queue}），丢弃消息 kind={kind}")
                return None
            delay = self.send_delay_s if delay_s is None else max(0.0, float(delay_s))
            mid = f"qqm-{int(ts * 1000)}-{uuid.uuid4().hex[:8]}"
            payload = {
                "id": mid,
                "created_ts": ts,
                "due_ts": ts + delay,
                "kind": str(kind),
                "level": str(level),
                "text": body,
                "reply_to": str(reply_to or ""),
                "dedup_key": str(dedup_key or ""),
                "attempts": 0,
                "next_try_ts": 0.0,
                "last_error": "",
            }
            self.outbox.mkdir(parents=True, exist_ok=True)
            tmp = self.outbox / (mid + ".tmp")
            dst = self.outbox / (mid + ".json")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, dst)
            return mid
        except Exception as exc:  # noqa: BLE001
            self._say(f"QQ 消息入队失败（已忽略）：{exc}")
            return None

    # ---------------- 命令读取 ----------------
    def pop_commands(self, limit: int = 20) -> list[dict]:
        out: list[dict] = []
        try:
            files = sorted(self.commands.glob("*.json"), key=lambda p: p.name)
        except Exception:  # noqa: BLE001
            return out
        for path in files[:limit]:
            try:
                cmd = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(cmd, dict):
                    cmd["_path"] = str(path)
                    out.append(cmd)
            except Exception as exc:  # noqa: BLE001
                self._say(f"QQ 命令文件损坏，已跳过 {path.name}：{exc}")
                try:
                    path.unlink()
                except Exception:  # noqa: BLE001
                    pass
        return out

    def finish_command(self, cmd: dict, done_id: str = "") -> None:
        path = cmd.get("_path")
        try:
            if path and Path(path).exists():
                self.processed.mkdir(parents=True, exist_ok=True)
                os.replace(path, self.processed / Path(path).name)
        except Exception:  # noqa: BLE001
            try:
                Path(str(path)).unlink()
            except Exception:  # noqa: BLE001
                pass
        if done_id:
            st = self.load_state()
            done = list(st.get("cmd_done_ids") or [])
            done.append(str(done_id))
            st["cmd_done_ids"] = done[-300:]
            self.save_state(st)


# ====================================================================== 文案构造（纯函数）
def _capital_lines(capital: dict | None, digits: int = 2) -> list[str]:
    if not capital:
        return []
    by = capital.get("by_exchange") or {}
    lines: list[str] = []
    parts: list[str] = []
    for ex, info in by.items():
        if not isinstance(info, dict) or not info.get("ok", True):
            parts.append(f"{ex} 查询失败")
            continue
        parts.append(f"{ex} {float(info.get('equity') or 0.0):.{digits}f}")
    if parts:
        lines.append("剩余本金（两所合计 " + f"{float(capital.get('total') or 0.0):.{digits}f} USDT）："
                     + " ｜ ".join(parts))
    return lines


def _held_text(held_min: Any) -> str:
    try:
        m = float(held_min or 0.0)
    except (TypeError, ValueError):
        m = 0.0
    return f"{m / 60.0:.1f} 小时" if m >= 60.0 else f"{m:.0f} 分钟"


def build_open_message(p: dict) -> str:
    tz = float(p.get("tz_offset_h", 8.0))
    mode = MODE_TXT.get(str(p.get("mode") or "funding"), str(p.get("mode") or ""))
    lines = [
        f"✅ 双腿开仓成功｜{p.get('coin')}（{mode}）",
        "────────────",
        f"💼 多 {p.get('long_exchange')} ↔ 空 {p.get('short_exchange')}",
        f"　每腿 ${float(p.get('notional_usd') or 0.0):.2f}（多 {float(p.get('qty_long_base') or 0.0):g} / "
        f"空 {float(p.get('qty_short_base') or 0.0):g} 币，{p.get('leverage', '—')}x）",
        f"　成交：多 {p.get('entry_price_long')} ｜ 空 {p.get('entry_price_short')}"
        f" ｜ 价差 {fmt_pct(p.get('entry_price_gap_pct'), 3)}",
        "",
        f"📊 资金费：多腿 {fmt_pct(p.get('long_rate_8h_pct'), 4)}/8h ｜ 空腿 {fmt_pct(p.get('short_rate_8h_pct'), 4)}/8h",
        f"　组合 {fmt_pct(p.get('funding_gap_8h_pct'), 4)}/8h（APR {float(p.get('entry_apr_pct') or 0.0):,.0f}%）"
        f" ｜ 每小时约 ${float(p.get('funding_hourly_usd') or 0.0):+.4f}",
        f"　下次结算：多 {fmt_ts(p.get('long_next_ts'), tz)} ｜ 空 {fmt_ts(p.get('short_next_ts'), tz)}",
        "",
        f"🎯 预期：持有期净期望 {fmt_pct(p.get('expected_net_pct'), 3)} ｜ 年化 {fmt_pct(p.get('expected_annualized_pct'), 0)}",
        f"　开仓磨损：${float(p.get('entry_cost_usd') or 0.0):.4f}（手续费 ${float(p.get('entry_fee_usd') or 0.0):.4f}"
        f" + 滑点 ${float(p.get('entry_slippage_usd') or 0.0):.4f}，{float(p.get('entry_cost_pct') or 0.0):.3f}% 名义）",
    ]
    cap_lines = _capital_lines(p.get("capital"))
    if cap_lines:
        lines += [""] + cap_lines
    lines.append(f"🆔 {p.get('position_id', '—')} ｜ {fmt_ts(p.get('opened_at'), tz, with_date=False)} 开仓"
                 f" ｜ 状态 {p.get('state', '—')}")
    return "\n".join(lines)


def build_close_message(p: dict) -> str:
    tz = float(p.get("tz_offset_h", 8.0))
    mode = MODE_TXT.get(str(p.get("mode") or "funding"), str(p.get("mode") or ""))
    total = float(p.get("final_net_usd", p.get("total_est_usd", 0.0)) or 0.0)
    wear = p.get("wear_usd")
    if wear is None:
        wear = (float(p.get("entry_fee_usd") or 0.0) + float(p.get("exit_fee_usd") or 0.0)
                + float(p.get("actual_slippage_usd") or 0.0))
    wear_parts = [f"开仓费 {float(p.get('entry_fee_usd') or 0.0):.4f}",
                  f"平仓费 {float(p.get('exit_fee_usd') or 0.0):.4f}"]
    if p.get("actual_slippage_usd") is not None:
        wear_parts.append(f"滑点 {float(p['actual_slippage_usd']):.4f}")
    lines = [
        f"🏁 双腿平仓成功｜{p.get('coin')}（{mode}）{_sign_word(total)}",
        "────────────",
        f"💰 已实现净盈亏：{fmt_usd(total)} USDT（{fmt_pct(p.get('final_net_pct_on_notional'), 3)} 名义，"
        f"持有 {_held_text(p.get('held_min'))}）",
        f"　构成：价差/基差 ${float(p.get('price_pnl_usd') or 0.0):+.4f} ｜ 资金费 "
        f"${float(p.get('funding_est_usd') or 0.0):+.4f} ｜ 手续费 −${float(p.get('fee_usd') or 0.0):.4f}",
        f"　磨损：${float(wear or 0.0):.4f}（" + " ｜ ".join(wear_parts) + "）",
        "",
        f"📈 多 {p.get('long_exchange')} ↔ 空 {p.get('short_exchange')}",
        f"　价格：多 {p.get('entry_price_long')} → {p.get('exit_price_long')} ｜ "
        f"空 {p.get('entry_price_short')} → {p.get('exit_price_short')}",
        f"　价差：{fmt_pct(p.get('entry_price_gap_pct'), 3)} → {fmt_pct(p.get('exit_price_gap_pct'), 3)}",
    ]
    cap_lines = _capital_lines(p.get("capital"))
    if cap_lines:
        lines += [""] + cap_lines
    lines.append(f"📌 平仓原因：{str(p.get('reason') or '—')[:300]} ｜ 🆔 {p.get('position_id', '—')}")
    return "\n".join(lines)


def build_fail_message(p: dict) -> str:
    tz = float(p.get("tz_offset_h", 8.0))
    mode = MODE_TXT.get(str(p.get("mode") or "funding"), str(p.get("mode") or ""))
    state = str(p.get("state") or "")
    state_cn = STATE_CN.get(state, state or "未知")
    filled_l = float(p.get("filled_long_usd") or 0.0)
    filled_s = float(p.get("filled_short_usd") or 0.0)
    if state in ("UNCERTAIN", "NAKED", "CLOSE_NAKED") or (filled_l > 0) != (filled_s > 0):
        kind = "单腿成交（另一腿失败/未成）" if (filled_l > 0) != (filled_s > 0) else state_cn
    elif filled_l == 0 and filled_s == 0:
        kind = "两腿均未成交"
    else:
        kind = state_cn
    lines = [
        f"❌ {p.get('title', '开仓失败')}｜{p.get('coin')}（{mode}）",
        "────────────",
        f"多 {p.get('long_exchange')} ↔ 空 {p.get('short_exchange')} ｜ 判定：{kind}"
        + (f"（{state}）" if state and state not in kind and state != state_cn else ""),
        f"成交：多腿 ${filled_l:.2f} / 空腿 ${filled_s:.2f}（目标每腿 ${float(p.get('notional_usd') or 0.0):.2f}）",
        "",
        f"📌 原因：{str(p.get('detail') or '—')[:300]}",
    ]
    if p.get("action"):
        lines.append(f"🛠 处置：{p['action']}")
    if p.get("cooldown_min"):
        lines.append(f"⏳ 冷却：{float(p['cooldown_min']):g} 分钟后按最新盘口重新评估（自动继续寻找下一个机会）")
    tail = [f"时间 {fmt_ts(p.get('ts'), tz)}", f"状态 {p.get('engine_state', '—')}"]
    if p.get("position_id"):
        tail.insert(0, f"🆔 {p['position_id']}")
    lines.append(" ｜ ".join(tail))
    return "\n".join(lines)


def format_report(d: dict) -> str:
    tz = float(d.get("tz_offset_h", 8.0))
    ws, we = d.get("window_start"), d.get("window_end")
    span_h = ((float(we) - float(ws)) / 3600.0) if (ws and we) else 0.0
    lines = [f"📊 套利战报｜{fmt_ts(we, tz)}（北京时间）",
             f"区间：{fmt_ts(ws, tz)} ~ {fmt_ts(we, tz)}（{span_h:.1f} 小时）"]
    rz = d.get("realized") or {}
    total = rz.get("total")
    lines.append(f"── 已实现（{rz.get('source_label') or '本地账本'}）──")
    lines.append(f"合计 {fmt_usd(total, 4)} USDT{_sign_word(total)}："
                 f"资费套利 {int(rz.get('funding_count') or 0)} 笔 {fmt_usd(rz.get('funding_net'), 4)}｜"
                 f"价差套利 {int(rz.get('price_count') or 0)} 笔 {fmt_usd(rz.get('price_net'), 4)}")
    lines.append(f"构成：价差/基差 ${float(rz.get('price_pnl') or 0.0):+.4f} + 资金费 "
                 f"${float(rz.get('funding_pnl') or 0.0):+.4f} − 手续费 ${float(rz.get('fee') or 0.0):.4f}")
    fl = d.get("floating") or {}
    pos_txt = "无持仓"
    if int(fl.get("count") or 0) > 0:
        parts = []
        for p in fl.get("positions") or []:
            parts.append(f"{p.get('coin')} {MODE_TXT.get(str(p.get('mode')), p.get('mode') or '')}"
                         f"（多{p.get('long_exchange')}/空{p.get('short_exchange')}）"
                         f"浮动 {float(p.get('price_pnl') or 0.0):+.4f}")
        pos_txt = "；".join(parts)
    lines.append("── 浮动（交易所实时，未实现）──")
    lines.append(f"持仓 {int(fl.get('count') or 0)} 个：{pos_txt}")
    lines.append(f"价差浮动 {fmt_usd(fl.get('price_pnl_total'), 4)} ＋ 已计提未收资金费 "
                 f"{fmt_usd(fl.get('funding_accrued_total'), 4)}")
    cap = d.get("capital") or {}
    lines.append("── 本金（期货账户：可用+保证金+浮动）──")
    for ex, info in (cap.get("by_exchange") or {}).items():
        if not isinstance(info, dict) or not info.get("ok", True):
            lines.append(f"{ex}：查询失败")
            continue
        lines.append(f"{ex}：权益 {float(info.get('equity') or 0.0):.2f} = 可用 {float(info.get('available') or 0.0):.2f}"
                     f" + 保证金 {float(info.get('margin') or 0.0):.2f} + 浮动 {float(info.get('unrealized') or 0.0):+.2f}")
    lines.append(f"合计：{float(cap.get('total') or 0.0):.2f} USDT")
    eqd = d.get("equity_delta") or {}
    if eqd.get("delta") is not None:
        lines.append(f"权益对账：较上次战报 {fmt_usd(eqd.get('delta'), 4)}（间隔约 "
                     f"{float(eqd.get('span_h') or 0.0):.1f}h，含浮动变化）")
    lines.append("── 交易所资金费流水（区间内实际到账）──")
    ff = d.get("funding_flow") or {}
    if ff.get("available"):
        lines.append(f"合计 {fmt_usd(ff.get('total'), 4)} USDT（来源：{ff.get('source_label')}）")
        for it in (ff.get("items") or [])[:6]:
            lines.append(f"  {it.get('exchange')} {it.get('symbol')} {it.get('side')} {fmt_usd(it.get('usd'), 4)}")
    else:
        lines.append("暂无法核对（交易所流水接口不可用）")
    f = d.get("failures") or {}
    lines.append("── 开仓失败复盘（区间内）──")
    lines.append(f"预检拒绝 {int(f.get('open_rejected') or 0)} 次｜执行失败 {int(f.get('open_failed') or 0)} 次"
                 f"｜结果不明/裸仓 {int(f.get('open_uncertain') or 0) + int(f.get('open_naked') or 0)} 次"
                 f"｜平仓失败/残余 {int(f.get('close_failed') or 0) + int(f.get('close_naked') or 0)} 次")
    for r in (f.get("top_reasons") or [])[:3]:
        lines.append(f"  · {r}")
    lines.append(f"当前状态：{d.get('state') or '—'}{'｜已 /pause 暂停' if d.get('paused') else ''}"
                 f"｜北京时间 {fmt_ts(we, tz)} 生成")
    return "\n".join(lines)
