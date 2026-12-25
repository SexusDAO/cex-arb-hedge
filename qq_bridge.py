"""QQ 官方群机器人桥接常驻进程（只做「通知收发 + 命令转发」，不直接下单/提现）。

职责：
  1. 取/刷新 Access Token，连 QQ WebSocket 网关收 GROUP_AT_MESSAGE_CREATE 事件；
  2. 群内 @机器人 + /命令：校验群与管理员后写入 data/qq_bridge/commands/ 交给引擎执行
     （/help 直接回复；引擎离线时直接回复「引擎离线，命令未执行」）；
  3. 轮询 data/qq_bridge/outbox/ 中引擎写好的消息：到点（开/平仓延迟 60s）发送、被动回复优先、
     主动消息频控、失败退避/死信；发送成功后移入 sent/；
  4. 监控引擎心跳：离线/恢复提醒；8h 战报窗口过期未生成时提醒。

安全：
  - AppSecret 只从 .env 读，绝不打印/落盘；Access Token 只存内存；
  - 群与管理员白名单绑定后只认该群、该成员；未绑定时仅允许 /bind 与 /help；
  - 本进程不包含任何交易/提现代码路径。

用法：
  python qq_bridge.py            # 常驻：WebSocket 收事件 + 每秒泵 outbox/心跳
  python qq_bridge.py --check    # 打印非敏感配置与状态后退出
  python qq_bridge.py --once     # 仅执行一轮 outbox/心跳泵送后退出（联调用）
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import uuid
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.qq_notify import clean_text, count_boundaries_between, report_window

EVENT_GROUP_AT_MESSAGE_CREATE = "GROUP_AT_MESSAGE_CREATE"
INTENT_GROUP_AND_C2C = 1 << 25
OP_DISPATCH = 0
OP_HEARTBEAT = 1
OP_IDENTIFY = 2
OP_RESUME = 6
OP_RECONNECT = 7
OP_INVALID_SESSION = 9
OP_HELLO = 10
OP_HEARTBEAT_ACK = 11
MAX_PASSIVE_REPLIES = 5          # 保守上限（群主/管理员为 50，但我们不依赖更高配额）
PASSIVE_WINDOW_S = 50 * 60.0     # msg_id 60 分钟内有效，留 10 分钟安全余量
MAX_SEND_ATTEMPTS = 6
SENT_KEEP = 300
SEEN_KEEP = 500

# 发送结果分类
SEND_OK = "ok"
SEND_RATE = "rate"              # 频控/瞬时：延后重试
SEND_TRANSIENT = "transient"    # 网络/未知：退避重试
SEND_PERMANENT = "permanent"    # 明确不可发：进死信
SEND_FALLBACK = "fallback"      # 被动回复超限/失效：改主动消息重发

PERMANENT_CODES = {
    40034105: "主动消息无权限（未认证/未开通）",
    40034101: "机器人不在该群/非群成员",
    40054007: "消息长度超限",
    40054010: "消息包含不允许的 URL",
    40054005: "消息去重（相同内容重复）",
    40054002: "群内禁言/被限制",
    40034005: "群不存在或已解散",
}
RATE_CODES = {40034100: "发送超频", 22009: "消息频控"}
FALLBACK_CODES = {40034128: "被动回复次数超限"}
AUTH_CODES = {100007: "AppID/AppSecret 无效", 100016: "AppID/AppSecret 无效", 10004: "不存在",
              100001: "Token 获取频控"}


class QQApiError(Exception):
    def __init__(self, message: str, code: int | None = None, http_status: int | None = None):
        super().__init__(message)
        self.code = code
        self.http_status = http_status


class QQApi:
    """QQ 开放平台 HTTP API 客户端（token 仅存内存，绝不落盘/打印）。"""

    def __init__(self, app_id: str, app_secret: str, *, base_url: str = "", now_fn=None,
                 http_post=None, use_proxy: bool = False, timeout: float = 10.0, log_fn=None):
        self.app_id = str(app_id or "")
        self._secret = str(app_secret or "")
        self.base = (base_url or "https://api.bot.qq.com").rstrip("/")
        self._now = now_fn or time.time
        self._post = http_post if http_post is not None else self._requests_post
        self.proxies = settings.PROXIES if use_proxy and settings.PROXIES else None
        self.timeout = float(timeout)
        self._log = log_fn or (lambda *_a, **_k: None)
        self._token = ""
        self._token_exp = 0.0

    def _requests_post(self, url: str, payload: dict, headers: dict | None = None) -> tuple[int, dict]:
        import requests
        resp = requests.post(url, json=payload, headers=headers or {}, timeout=self.timeout,
                             proxies=self.proxies)
        try:
            data = resp.json()
        except Exception:  # noqa: BLE001
            data = {"message": (resp.text or "")[:200]}
        return int(resp.status_code), data if isinstance(data, dict) else {"data": data}

    def _error_text(self, data: dict, status: int) -> str:
        code = data.get("code")
        msg = data.get("message") or data.get("msg") or ""
        return f"HTTP {status} code={code} {str(msg)[:160]}"

    def refresh_token(self) -> str:
        url = f"{self.base}/app/getAppAccessToken"
        status, data = self._post(url, {"appId": self.app_id, "clientSecret": self._secret},
                                  {"Content-Type": "application/json"})
        token = str(data.get("access_token") or "")
        if status != 200 or not token:
            code = data.get("code")
            try:
                code_i = int(code) if code is not None else None
            except (TypeError, ValueError):
                code_i = None
            raise QQApiError("获取 Access Token 失败：" + self._error_text(data, status),
                             code=code_i, http_status=status)
        try:
            expires = float(data.get("expires_in") or 7200)
        except (TypeError, ValueError):
            expires = 7200.0
        self._token = token
        self._token_exp = self._now() + max(120.0, expires)
        self._log(f"QQ Access Token 已刷新（有效期 {expires:.0f}s）")
        return token

    def token(self, *, force: bool = False) -> str:
        if force or not self._token or self._now() >= self._token_exp - 60.0:
            return self.refresh_token()
        return self._token

    @staticmethod
    def classify(code, message: str = "") -> tuple[str, str]:
        """按 QQ 错误码归类发送结果，返回 (类别, 说明)。"""
        try:
            c = int(code) if code is not None else None
        except (TypeError, ValueError):
            c = None
        if c in PERMANENT_CODES:
            return SEND_PERMANENT, PERMANENT_CODES[c]
        if c in FALLBACK_CODES:
            return SEND_FALLBACK, FALLBACK_CODES[c]
        if c in RATE_CODES:
            return SEND_RATE, RATE_CODES[c]
        if c in AUTH_CODES:
            return SEND_TRANSIENT, AUTH_CODES[c]
        text = str(message or "")
        if any(k in text for k in ("URL", "url", "链接")):
            return SEND_PERMANENT, "消息包含不允许的 URL"
        return SEND_TRANSIENT, f"code={c} {text[:120]}"

    def send_group_message(self, group_openid: str, content: str, *, msg_id: str = "",
                           msg_seq: int = 0) -> tuple[str, str]:
        """发群消息；返回 (类别, 说明)。被动回复传 msg_id+msg_seq，主动消息都不传。"""
        token = self.token()
        url = f"{self.base}/v2/groups/{group_openid}/messages"
        payload: dict = {"content": content, "msg_type": 0}
        if msg_id:
            payload["msg_id"] = msg_id
            payload["msg_seq"] = int(msg_seq) if msg_seq else 1
        headers = {"Authorization": f"QQBot {token}", "Content-Type": "application/json"}
        try:
            status, data = self._post(url, payload, headers)
        except Exception as exc:  # noqa: BLE001
            return SEND_TRANSIENT, f"网络异常：{type(exc).__name__}: {str(exc)[:120]}"
        body_code = data.get("code")
        if status == 200 and (body_code in (None, 0) or str(body_code) == "0"):
            return SEND_OK, ""
        try:
            code_i = int(body_code) if body_code is not None else None
        except (TypeError, ValueError):
            code_i = None
        # Token 失效类：强制刷新后重试一次（仍失败按错误码归类）
        if status in (401, 403) or code_i in AUTH_CODES or code_i in (11244, 11241):
            try:
                token = self.token(force=True)
                headers["Authorization"] = f"QQBot {token}"
                status, data = self._post(url, payload, headers)
                body_code = data.get("code")
                if status == 200 and (body_code in (None, 0) or str(body_code) == "0"):
                    return SEND_OK, ""
            except QQApiError as exc:
                return SEND_TRANSIENT, str(exc)
            except Exception as exc:  # noqa: BLE001
                return SEND_TRANSIENT, f"网络异常：{type(exc).__name__}: {str(exc)[:120]}"
        return self.classify(body_code, data.get("message") or data.get("msg") or f"HTTP {status}")


# ====================================================================== 桥接核心（可离线测试）
class QQBridge:
    def __init__(
        self,
        api: QQApi,
        base_dir: str | Path | None = None,
        *,
        outbox_dir: str | Path | None = None,
        commands_dir: str | Path | None = None,
        state_path: str | Path | None = None,
        engine_heartbeat: str | Path | None = None,
        engine_state_path: str | Path | None = None,
        group_openid: str = "",
        admins: list[str] | tuple[str, ...] = (),
        now_fn=None,
        log_fn=None,
        max_chars: int | None = None,
        proactive_qpm: int | None = None,
        heartbeat_stale_s: float | None = None,
        report_grace_s: float = 600.0,
        report_hours: list[int] | None = None,
        report_tz_h: float | None = None,
    ) -> None:
        self.api = api
        self.base = Path(base_dir if base_dir is not None else settings.QQ_OUTBOX_DIR)
        self.outbox = Path(outbox_dir) if outbox_dir is not None else self.base / "outbox"
        self.commands = Path(commands_dir) if commands_dir is not None else self.base / "commands"
        self.sent = self.base / "sent"
        self.dead = self.base / "dead"
        self.state_path = Path(state_path) if state_path is not None else self.base / "bridge_state.json"
        if engine_state_path is not None:
            self.engine_state_path = Path(engine_state_path)
        else:
            self.engine_state_path = (self.base / "engine_state.json")
        self.heartbeat_path = Path(engine_heartbeat) if engine_heartbeat is not None else settings.QQ_ENGINE_HEARTBEAT
        self._now = now_fn or time.time
        self._log = log_fn or (lambda *_a, **_k: None)
        self.max_chars = int(max_chars if max_chars is not None else settings.QQ_MAX_MESSAGE_CHARS)
        self.proactive_qpm = max(1, int(proactive_qpm if proactive_qpm is not None else settings.QQ_PROACTIVE_QPM))
        self.heartbeat_stale_s = float(heartbeat_stale_s if heartbeat_stale_s is not None
                                       else settings.QQ_HEARTBEAT_STALE_S)
        self.report_grace_s = max(0.0, float(report_grace_s))
        self.report_hours = list(report_hours) if report_hours is not None else settings.qq_report_hours()
        self.report_tz_h = float(report_tz_h if report_tz_h is not None else settings.QQ_REPORT_TZ_OFFSET_H)
        self._state = self._load_state()
        if group_openid and not self._state.get("group_openid"):
            self._state["group_openid"] = str(group_openid).strip()
        for a in admins or ():
            if a and a not in self._state.setdefault("admins", []):
                self._state["admins"].append(str(a))
        for d in (self.outbox, self.commands, self.sent, self.dead):
            try:
                d.mkdir(parents=True, exist_ok=True)
            except Exception:  # noqa: BLE001
                pass

    # ---------------- 状态 ----------------
    def _load_state(self) -> dict:
        default = {"group_openid": str(settings.QQ_GROUP_OPENID or ""), "admins": list(settings.QQ_ADMIN_MEMBER_OPENIDS),
                   "msg_seq": {}, "seen_msg_ids": [], "recent_sends": [], "sent_ids": [],
                   "offline_alerted": False, "report_alert_key": ""}
        try:
            if self.state_path.exists():
                data = json.loads(self.state_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    default.update(data)
        except Exception as exc:  # noqa: BLE001
            self._log(f"桥接状态读取失败（用默认值）：{exc}")
        return default

    def _save_state(self) -> None:
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.state_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(self._state, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self.state_path)
        except Exception as exc:  # noqa: BLE001
            self._log(f"桥接状态写入失败：{exc}")

    def _group(self) -> str:
        return str(self._state.get("group_openid") or settings.QQ_GROUP_OPENID or "")

    def _admins(self) -> list[str]:
        return [str(x) for x in (self._state.get("admins") or [])]

    # ---------------- 事件处理（纯逻辑，返回待发列表） ----------------
    def _reply_item(self, group: str, content: str, msg_id: str) -> dict:
        text = clean_text(content, self.max_chars)
        item = {"group_openid": group, "content": text, "msg_id": "", "msg_seq": 0}
        if msg_id:
            seq = int((self._state.get("msg_seq") or {}).get(msg_id, 0)) + 1
            if seq <= MAX_PASSIVE_REPLIES:
                self._state.setdefault("msg_seq", {})[msg_id] = seq
                item["msg_id"] = msg_id
                item["msg_seq"] = seq
            else:
                item["msg_id"] = ""
        return item

    def handle_event(self, event: dict) -> list[dict]:
        """处理网关分发事件，返回需要发送的消息列表（由调用方发送；测试可直接检查）。"""
        if not isinstance(event, dict):
            return []
        t = str(event.get("t") or "")
        d = event.get("d") if isinstance(event.get("d"), dict) else {}
        if t == EVENT_GROUP_AT_MESSAGE_CREATE:
            return self.handle_at_message(d)
        return []

    def handle_at_message(self, d: dict) -> list[dict]:
        now = float(self._now())
        group = str(d.get("group_openid") or "")
        author = d.get("author") if isinstance(d.get("author"), dict) else {}
        member = str(author.get("member_openid") or author.get("id") or "")
        role = str(author.get("member_role") or "")
        msg_id = str(d.get("id") or "")
        content = str(d.get("content") or "")
        if not group or not member:
            return []
        seen = list(self._state.get("seen_msg_ids") or [])
        if msg_id and msg_id in seen:
            return []                      # 同 msg_id 重复推送：去重
        if msg_id:
            seen.append(msg_id)
            self._state["seen_msg_ids"] = seen[-SEEN_KEEP:]
        bound_group = self._group()
        if bound_group and group != bound_group:
            self._log(f"忽略非绑定群消息（group={group[:8]}… ≠ {bound_group[:8]}…）")
            self._save_state()
            return []
        text = content.strip()
        m = re.match(r"^/\s*([A-Za-z_]+)\s*(.*)$", text)
        if not m:
            self._save_state()
            return []
        cmd = m.group(1).strip().lower()
        args = m.group(2).strip()
        self._log(f"收到群命令 /{cmd}（成员 {member[:8]}…，角色 {role or '-'}）")
        if cmd == "help":
            self._save_state()
            return [self._reply_item(group, self._help_text(), msg_id)]
        admins = self._admins()
        if cmd == "bind":
            if not admins:
                self._state["admins"] = [member]
                if not self._state.get("group_openid"):
                    self._state["group_openid"] = group
                self._save_state()
                self._log("已绑定首个管理员与目标群")
                return [self._reply_item(
                    group, "✅ 已绑定：你是管理员，本群为目标通知群。\n发送 /status 查看引擎状态；"
                           "/pause 暂停并平仓归拢；/help 查看全部命令。", msg_id)]
            if member in admins:
                if not self._state.get("group_openid"):
                    self._state["group_openid"] = group
                self._save_state()
                return [self._reply_item(group, "你已是管理员。", msg_id)]
            self._save_state()
            return [self._reply_item(group, "管理员已绑定，无权限 /bind。", msg_id)]
        if member not in admins:
            self._save_state()
            return [self._reply_item(group, "无权限：仅管理员可操作；首次使用请先发送 /bind 绑定管理员。", msg_id)]
        if cmd not in ("pause", "resume", "status", "gather", "report"):
            self._save_state()
            return [self._reply_item(group, f"未知命令 /{cmd}；发送 /help 查看可用命令。", msg_id)]
        if not self._state.get("group_openid"):
            self._state["group_openid"] = group
        hb = self.engine_status(now)
        if not hb.get("alive"):
            self._save_state()
            return [self._reply_item(group, f"⚠ 引擎当前离线（{hb.get('reason') or '心跳超时'}），"
                                            f"/{cmd} 未执行；请先启动引擎（python engine.py）。", msg_id)]
        cid = f"qqc-{int(now * 1000)}-{uuid.uuid4().hex[:6]}"
        payload = {"id": cid, "cmd": cmd, "args": args, "msg_id": msg_id, "group_openid": group,
                   "member_openid": member, "member_role": role, "ts": now}
        try:
            self.commands.mkdir(parents=True, exist_ok=True)
            tmp = self.commands / (cid + ".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self.commands / (cid + ".json"))
        except Exception as exc:  # noqa: BLE001
            self._log(f"写入命令文件失败：{exc}")
            self._save_state()
            return [self._reply_item(group, f"命令转发失败（本地写盘异常：{type(exc).__name__}），请稍后重试。", msg_id)]
        self._save_state()
        return []

    def _help_text(self) -> str:
        return ("🤖 套利哨兵命令（@机器人 后发送）：\n"
                "/bind 首次绑定管理员与目标群\n"
                "/help 查看本帮助\n"
                "/status 引擎/持仓/本金/划转状态\n"
                "/report 立即生成最近的 8h 战报\n"
                "/pause 暂停交易：自动平掉全部持仓，并把各所 USDT 归拢到币安\n"
                "/gather 空仓时把各所 USDT 归拢到币安\n"
                "/resume 恢复交易（需空仓且归拢结束）")

    # ---------------- 引擎心跳 / 战报监控 ----------------
    def engine_status(self, now: float | None = None) -> dict:
        now = float(self._now() if now is None else now)
        try:
            if not self.heartbeat_path.exists():
                return {"alive": False, "reason": "未找到引擎心跳文件", "age_s": None, "running": False}
            data = json.loads(self.heartbeat_path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            return {"alive": False, "reason": f"心跳文件读取失败：{type(exc).__name__}", "age_s": None,
                    "running": False}
        wall = float(data.get("wall_ts") or 0.0)
        age = max(0.0, now - wall) if wall > 0 else None
        running = bool(data.get("running"))
        stale = (not running) or age is None or age > self.heartbeat_stale_s
        reason = ""
        if not running:
            reason = f"上次进程已退出（{data.get('exit_reason') or '未知'}）"
        elif stale:
            reason = f"心跳已停止 {age:.0f}s（阈值 {self.heartbeat_stale_s:g}s）" if age is not None else "心跳时间缺失"
        return {"alive": not stale, "reason": reason, "age_s": age, "running": running,
                "open_positions": int(data.get("open_positions") or 0), "mode": data.get("mode", ""),
                "state": data.get("state", ""), "halted": bool(data.get("halted"))}

    def _engine_last_report_key(self) -> str:
        try:
            if self.engine_state_path.exists():
                st = json.loads(self.engine_state_path.read_text(encoding="utf-8"))
                if isinstance(st, dict):
                    return str(st.get("last_report_key") or "")
        except Exception:  # noqa: BLE001
            pass
        return ""

    def _direct_message(self, content: str, now: float, *, state_key: str = "") -> bool:
        """发送一条主动系统消息（心跳/战报提醒），受主动消息频控；成功记入 recent_sends。"""
        self._last_direct_failed = False
        group = self._group()
        if not group:
            return False
        if not self._proactive_allowed(now):
            return False
        text = clean_text(content, self.max_chars)
        kind, detail = self.api.send_group_message(group, text)
        if kind == SEND_OK:
            self._record_send(now)
            self._log(f"已发送系统消息（{state_key or 'alert'}）：{text.splitlines()[0][:40]}")
            return True
        self._last_direct_failed = True
        self._log(f"系统消息发送失败（{state_key or 'alert'}）：{detail}")
        return False

    def _sys_alert_fail(self, now: float) -> None:
        """系统消息发送失败（如未认证机器人无主动消息权限）：退避 5 分钟再试，避免刷屏/耗频控。"""
        self._state["sys_alert_next_ts"] = now + 300.0
        self._save_state()

    def _sys_alert_blocked(self, now: float) -> bool:
        return now < float(self._state.get("sys_alert_next_ts") or 0.0)

    def pump_heartbeat(self, now: float | None = None) -> None:
        now = float(self._now() if now is None else now)
        hb = self.engine_status(now)
        alerted = bool(self._state.get("offline_alerted"))
        attempted = False
        if not hb.get("alive"):
            if not alerted and self._group() and not self._sys_alert_blocked(now):
                attempted = True
                if self._direct_message(
                        f"⚠ 套利引擎离线：{hb.get('reason') or '心跳超时'}。\n"
                        f"交易与风控巡检可能已停止，请检查引擎进程（python engine.py）。", now,
                        state_key="engine-offline"):
                    self._state["offline_alerted"] = True
                    self._save_state()
        elif alerted:
            if self._group() and not self._sys_alert_blocked(now):
                attempted = True
                if self._direct_message("✅ 套利引擎已恢复在线（心跳正常）。", now, state_key="engine-online"):
                    self._state["offline_alerted"] = False
                    self._save_state()
        # 8h 战报缺失提醒（仅引擎在线时；避免与离线告警重复）
        if hb.get("alive") and self._group() and not attempted and not self._sys_alert_blocked(now):
            try:
                _ws, we, key = report_window(now, self.report_hours, self.report_tz_h)
                if now >= we + self.report_grace_s:
                    last_key = self._engine_last_report_key()
                    if last_key != key and self._state.get("report_alert_key") != key:
                        note = ""
                        if last_key:
                            missed = count_boundaries_between(last_key, key, self.report_hours)
                            if missed > 1:
                                note = f"\n（已连续缺失 {missed} 个窗口：{last_key} → {key}）"
                        attempted = True
                        if self._direct_message(
                                f"⚠ 8h 战报缺失：{key} 窗口应已生成但引擎未写出战报；"
                                f"请检查引擎日志（logs/）与 data/qq_bridge/outbox。{note}", now,
                                state_key="report-missing"):
                            self._state["report_alert_key"] = key
                            self._save_state()
            except Exception as exc:  # noqa: BLE001
                self._log(f"战报缺失检查异常（已忽略）：{exc}")
        if attempted and getattr(self, "_last_direct_failed", False):
            self._sys_alert_fail(now)

    # ---------------- outbox 发送 ----------------
    def _proactive_allowed(self, now: float) -> bool:
        recent = [float(t) for t in (self._state.get("recent_sends") or []) if now - float(t) < 60.0]
        self._state["recent_sends"] = recent
        return len(recent) < self.proactive_qpm

    def _record_send(self, now: float) -> None:
        recent = [float(t) for t in (self._state.get("recent_sends") or []) if now - float(t) < 60.0]
        recent.append(now)
        self._state["recent_sends"] = recent[-100:]

    def _move(self, path: Path, payload: dict, folder: Path, suffix: str = "") -> None:
        try:
            folder.mkdir(parents=True, exist_ok=True)
            dst = folder / (path.stem + suffix + ".json")
            tmp = dst.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, dst)
            if path.exists():
                path.unlink()
        except Exception as exc:  # noqa: BLE001
            self._log(f"移动 outbox 文件失败 {path.name}：{exc}")

    def _deliver(self, path: Path, payload: dict, now: float) -> str:
        group = self._group()
        if not group:
            return "defer"          # 群尚未绑定：保留消息等待 /bind
        text = clean_text(str(payload.get("text") or ""), self.max_chars)
        if not text:
            self._move(path, payload, self.dead, "-empty")
            return "dead"
        reply_to = str(payload.get("reply_to") or "")
        created = float(payload.get("created_ts") or now)
        passive_ok = bool(reply_to) and (now - created) <= PASSIVE_WINDOW_S
        if passive_ok:
            seq = int((self._state.get("msg_seq") or {}).get(reply_to, 0)) + 1
            if seq > MAX_PASSIVE_REPLIES:
                passive_ok = False
        attempts = int(payload.get("attempts") or 0)
        if passive_ok:
            kind, detail = self.api.send_group_message(group, text, msg_id=reply_to, msg_seq=seq)
            if kind == SEND_OK:
                self._state.setdefault("msg_seq", {})[reply_to] = seq
                self._mark_sent(path, payload, now, count_qpm=False)
                return SEND_OK
            if kind == SEND_FALLBACK:
                self._state.setdefault("msg_seq", {})[reply_to] = MAX_PASSIVE_REPLIES
                passive_ok = False
            elif kind == SEND_PERMANENT:
                self._mark_dead(path, payload, now, detail)
                return SEND_PERMANENT
            elif kind == SEND_TRANSIENT and attempts < 2:
                # 先退避重试被动回复；多次失败后再转主动
                return self._defer(path, payload, now, detail)
            else:
                passive_ok = False
        if not passive_ok:
            if not self._proactive_allowed(now):
                return "defer"
            kind, detail = self.api.send_group_message(group, text)
            if kind == SEND_OK:
                self._mark_sent(path, payload, now)
                return SEND_OK
            if kind == SEND_PERMANENT:
                self._mark_dead(path, payload, now, detail)
                return SEND_PERMANENT
            if kind == SEND_RATE:
                payload["next_try_ts"] = now + 20.0
                payload["last_error"] = detail
                self._rewrite(path, payload)
                return SEND_RATE
            return self._defer(path, payload, now, detail)
        return "defer"

    def _rewrite(self, path: Path, payload: dict) -> None:
        try:
            tmp = path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, path)
        except Exception as exc:  # noqa: BLE001
            self._log(f"更新 outbox 文件失败 {path.name}：{exc}")

    def _defer(self, path: Path, payload: dict, now: float, detail: str) -> str:
        attempts = int(payload.get("attempts") or 0) + 1
        payload["attempts"] = attempts
        payload["last_error"] = str(detail)[:200]
        payload["next_try_ts"] = now + min(300.0, 5.0 * (2 ** min(attempts, 5)))
        if attempts >= MAX_SEND_ATTEMPTS:
            self._mark_dead(path, payload, now, f"重试 {attempts} 次仍失败：{detail}")
            return SEND_PERMANENT
        self._rewrite(path, payload)
        return SEND_TRANSIENT

    def _mark_sent(self, path: Path, payload: dict, now: float, *, count_qpm: bool = True) -> None:
        payload["sent_ts"] = now
        self._move(path, payload, self.sent)
        sent_ids = list(self._state.get("sent_ids") or [])
        sent_ids.append(str(payload.get("id") or path.stem))
        self._state["sent_ids"] = sent_ids[-SENT_KEEP:]
        if count_qpm:
            self._record_send(now)
        self._save_state()

    def _mark_dead(self, path: Path, payload: dict, now: float, detail: str) -> None:
        payload["failed_ts"] = now
        payload["last_error"] = str(detail)[:300]
        self._move(path, payload, self.dead)
        self._save_state()
        self._log(f"QQ 消息进入死信（{payload.get('kind')}，{payload.get('id')}）：{detail}")

    def pump_outbox(self, now: float | None = None, limit: int = 20) -> dict:
        now = float(self._now() if now is None else now)
        stats = {"sent": 0, "deferred": 0, "dead": 0, "failed": 0}
        try:
            files = sorted(self.outbox.glob("*.json"))
        except Exception:  # noqa: BLE001
            return stats
        due: list[tuple[float, Path, dict]] = []
        for path in files:
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("不是对象")
            except Exception as exc:  # noqa: BLE001
                self._log(f"outbox 文件损坏，移入死信 {path.name}：{exc}")
                try:
                    self._move(path, {"error": str(exc)}, self.dead, "-corrupt")
                except Exception:  # noqa: BLE001
                    pass
                stats["dead"] += 1
                continue
            due_ts = float(payload.get("due_ts") or payload.get("created_ts") or 0.0)
            if due_ts > now:
                continue
            if float(payload.get("next_try_ts") or 0.0) > now:
                continue
            due.append((float(payload.get("created_ts") or 0.0), path, payload))
        due.sort(key=lambda x: x[0])
        for _cts, path, payload in due[:limit]:
            if not path.exists():
                continue
            try:
                res = self._deliver(path, payload, now)
            except Exception as exc:  # noqa: BLE001
                self._log(f"发送 outbox 消息异常 {path.name}：{type(exc).__name__}: {exc}")
                try:
                    self._defer(path, payload, now, f"{type(exc).__name__}: {exc}")
                except Exception:  # noqa: BLE001
                    pass
                res = SEND_TRANSIENT
            if res == SEND_OK:
                stats["sent"] += 1
            elif res == SEND_PERMANENT:
                stats["dead"] += 1
            elif res in (SEND_TRANSIENT, SEND_RATE):
                stats["failed"] += 1
            else:
                stats["deferred"] += 1
        return stats

    def tick(self, now: float | None = None) -> dict:
        now = float(self._now() if now is None else now)
        stats = self.pump_outbox(now)
        try:
            self.pump_heartbeat(now)
        except Exception as exc:  # noqa: BLE001
            self._log(f"心跳/战报监控异常（已忽略）：{exc}")
        return stats


# ====================================================================== WebSocket 网关
class QQGateway:
    """WebSocket 网关客户端：Hello/Identify/心跳/Resume/事件分发（websocket-client 延迟导入）。"""

    def __init__(self, api: QQApi, bridge: QQBridge, *, ws_url: str = "", log_fn=None,
                 use_proxy: bool = False, max_backoff_s: float = 30.0):
        self.api = api
        self.bridge = bridge
        self.ws_url = ws_url or settings.QQ_WS_URL
        self._log = log_fn or (lambda *_a, **_k: None)
        self.use_proxy = bool(use_proxy and settings.PROXIES)
        self.max_backoff_s = float(max_backoff_s)
        self.session_id = ""
        self.last_seq: int | None = None
        self._stop = False

    def _connect(self):
        import websocket  # websocket-client
        kwargs: dict = {"timeout": 10}
        if self.use_proxy:
            from urllib.parse import urlparse
            p = urlparse(settings.PROXY_URL)
            kwargs.update({"http_proxy_host": p.hostname, "http_proxy_port": p.port or 80,
                           "proxy_type": "http"})
        return websocket.create_connection(self.ws_url, **kwargs)

    def _send_json(self, ws, obj: dict) -> None:
        import websocket
        ws.send(json.dumps(obj, ensure_ascii=False, separators=(",", ":")))

    def _identify(self, ws) -> None:
        token = self.api.token()
        if self.session_id and self.last_seq is not None:
            self._log(f"QQ 网关 Resume（session={self.session_id[:8]}… seq={self.last_seq}）")
            self._send_json(ws, {"op": OP_RESUME, "d": {
                "token": f"QQBot {token}", "session_id": self.session_id, "seq": self.last_seq}})
        else:
            self._log("QQ 网关 Identify")
            self._send_json(ws, {"op": OP_IDENTIFY, "d": {
                "token": f"QQBot {token}", "intents": INTENT_GROUP_AND_C2C, "shard": [0, 1],
                "properties": {"$os": os.name, "$browser": "cex-arb-qq-bridge",
                               "$device": "cex-arb-qq-bridge"}}})

    def _send_replies(self, replies: list[dict]) -> None:
        for item in replies or []:
            kind, detail = self.api.send_group_message(
                item["group_openid"], item["content"], msg_id=item.get("msg_id", ""),
                msg_seq=int(item.get("msg_seq") or 0))
            if kind != SEND_OK:
                self._log(f"命令回复发送失败：{detail}")
            elif not item.get("msg_id"):
                self.bridge._record_send(float(self.bridge._now()))

    def run_once_connection(self) -> str:
        """建立一次连接并处理直到断开；返回断开原因描述（由外层重连）。"""
        ws = self._connect()
        try:
            hb_interval = 30.0
            last_hb = time.monotonic()
            last_recv = time.monotonic()
            self._log(f"QQ 网关已连接：{self.ws_url}")
            while not self._stop:
                mono = time.monotonic()
                if mono - last_recv > hb_interval * 2.5:
                    return "心跳无响应（超过 2.5 个周期）"
                if mono - last_hb >= hb_interval:
                    self._send_json(ws, {"op": OP_HEARTBEAT, "d": self.last_seq})
                    last_hb = mono
                try:
                    raw = ws.recv()
                except Exception as exc:  # noqa: BLE001
                    name = type(exc).__name__
                    if "Timeout" in name or "timeout" in str(exc).lower():
                        self.bridge.tick()
                        continue
                    raise
                last_recv = time.monotonic()
                if not raw:
                    continue
                try:
                    ev = json.loads(raw)
                except Exception:  # noqa: BLE001
                    continue
                if not isinstance(ev, dict):
                    continue
                op = ev.get("op")
                if ev.get("s") is not None:
                    self.last_seq = ev.get("s")
                if op == OP_HELLO:
                    d = ev.get("d") or {}
                    hb_interval = max(5.0, float(d.get("heartbeat_interval") or 30000) / 1000.0)
                    last_hb = time.monotonic()
                    self._identify(ws)
                elif op == OP_DISPATCH:
                    t = str(ev.get("t") or "")
                    d = ev.get("d") or {}
                    if t == "READY":
                        self.session_id = str(d.get("session_id") or "")
                        self._log("QQ 网关 READY（已就绪，开始接收群 @ 事件）")
                    elif t == "RESUMED":
                        self._log("QQ 网关 RESUMED")
                    else:
                        replies = self.bridge.handle_event(ev)
                        if replies:
                            self._send_replies(replies)
                elif op == OP_HEARTBEAT_ACK:
                    pass
                elif op == OP_RECONNECT:
                    return "服务端要求重连（op=7）"
                elif op == OP_INVALID_SESSION:
                    self.session_id = ""
                    self.last_seq = None
                    self._log("QQ 网关会话失效（op=9），将重新 Identify")
                    return "invalid_session"
                self.bridge.tick()
        finally:
            try:
                ws.close()
            except Exception:  # noqa: BLE001
                pass

    def run_forever(self) -> None:
        backoff = 2.0
        while not self._stop:
            t0 = time.monotonic()
            try:
                reason = self.run_once_connection()
                self._log(f"QQ 网关连接结束：{reason}")
            except Exception as exc:  # noqa: BLE001
                self._log(f"QQ 网关异常：{type(exc).__name__}: {str(exc)[:160]}")
            if time.monotonic() - t0 > 60.0:
                backoff = 2.0
            # 先泵一次 outbox/心跳，断线期间通知仍尽量发出
            try:
                self.bridge.tick()
            except Exception:  # noqa: BLE001
                pass
            time.sleep(backoff)
            backoff = min(self.max_backoff_s, backoff * 1.6)

    def stop(self) -> None:
        self._stop = True


# ====================================================================== CLI
def _build_api() -> QQApi:
    return QQApi(settings.QQ_APP_ID, settings.QQ_APP_SECRET, base_url=settings.QQ_API_BASE,
                 use_proxy=settings.QQ_USE_PROXY, log_fn=print)


def _build_bridge(api: QQApi) -> QQBridge:
    return QQBridge(api, settings.QQ_OUTBOX_DIR, log_fn=print)


def _check_text(bridge: QQBridge) -> str:
    hb = bridge.engine_status()
    st = bridge._state
    lines = [
        "QQ 桥接配置检查（不显示任何 secret/token）",
        f"  QQ_ENABLED={settings.QQ_ENABLED}  AppID={'已配置' if settings.QQ_APP_ID else '缺失'}  "
        f"AppSecret={'已配置' if settings.QQ_APP_SECRET else '缺失'}",
        f"  API={settings.QQ_API_BASE}  WS={settings.QQ_WS_URL}  proxy={settings.QQ_USE_PROXY}",
        f"  outbox={bridge.outbox}（待发 {sum(1 for _ in bridge.outbox.glob('*.json'))}）",
        f"  目标群={'已绑定' if bridge._group() else '未绑定（群内发 /bind）'}  "
        f"管理员数={len(bridge._admins())}",
        f"  引擎心跳：{'在线' if hb.get('alive') else '离线'} {hb.get('reason') or ''} "
        f"（{bridge.heartbeat_path}）",
        f"  战报时区=UTC+{bridge.report_tz_h:g} 小时={bridge.report_hours}  "
        f"延迟={settings.QQ_SEND_DELAY_S:g}s  主动频控={bridge.proactive_qpm}/min",
        f"  引擎已生成最近战报窗口={bridge._engine_last_report_key() or '（无）'}",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ensure_utf8_stdout()
    ap = argparse.ArgumentParser(description="QQ 官方群机器人桥接（通知发送 + 命令转发）")
    ap.add_argument("--check", action="store_true", help="打印非敏感配置与状态后退出")
    ap.add_argument("--once", action="store_true", help="仅泵送一轮 outbox/心跳后退出（联调用）")
    args = ap.parse_args(argv)
    api = _build_api()
    bridge = _build_bridge(api)
    if args.check:
        print(_check_text(bridge))
        return 0
    if not settings.qq_configured():
        print("拒绝启动：未配置 QQ_APP_ID / QQ_APP_SECRET（或 QQ_ENABLED=false）", file=sys.stderr)
        return 2
    if args.once:
        stats = bridge.tick()
        print(json.dumps(stats, ensure_ascii=False))
        return 0
    print("=" * 92)
    print(_check_text(bridge))
    print("=" * 92)
    gateway = QQGateway(api, bridge, ws_url=settings.QQ_WS_URL, log_fn=print, use_proxy=settings.QQ_USE_PROXY)
    try:
        gateway.run_forever()
    except KeyboardInterrupt:
        print("收到 Ctrl+C，QQ 桥接退出")
        gateway.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
