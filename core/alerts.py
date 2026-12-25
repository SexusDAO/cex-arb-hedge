"""单向 Webhook 告警：只推送，不提供任何远程控制/停机指令入口。

- 全部渠道未配置时完全禁用（不建线程、不发请求、notify 直接返回 False）
- 支持通用 JSON Webhook、Telegram Bot、Discord Webhook、企业微信机器人
- 发送在后台 daemon 线程按队列执行，不阻塞交易/风控主循环
- 同 key 在 ALERT_DEDUP_S 内去重；日志只记录渠道名与异常类型，绝不输出 URL/token
"""
from __future__ import annotations

import queue
import re
import threading
import time
from typing import Any, Callable

from config import settings

Sender = Callable[[str, dict[str, Any], float], None]


def _post_json(url: str, payload: dict[str, Any], timeout: float) -> None:
    import requests

    resp = requests.post(url, json=payload, timeout=timeout)
    if resp.status_code >= 400:
        raise RuntimeError(f"HTTP {resp.status_code}")


class AlertManager:
    def __init__(
        self,
        *,
        webhook_url: str | None = None,
        telegram_bot_token: str | None = None,
        telegram_chat_id: str | None = None,
        discord_webhook_url: str | None = None,
        wecom_webhook_url: str | None = None,
        timeout_s: float | None = None,
        dedup_s: float | None = None,
        sender: Sender | None = None,
        log_fn: Callable[[str], None] | None = None,
        now_fn: Callable[[], float] | None = None,
        queue_size: int = 200,
    ) -> None:
        webhook_url = settings.ALERT_WEBHOOK_URL if webhook_url is None else webhook_url
        tg_token = settings.ALERT_TELEGRAM_BOT_TOKEN if telegram_bot_token is None else telegram_bot_token
        tg_chat = settings.ALERT_TELEGRAM_CHAT_ID if telegram_chat_id is None else telegram_chat_id
        discord_url = settings.ALERT_DISCORD_WEBHOOK_URL if discord_webhook_url is None else discord_webhook_url
        wecom_url = settings.ALERT_WECOM_WEBHOOK_URL if wecom_webhook_url is None else wecom_webhook_url
        self.timeout_s = max(0.1, float(settings.ALERT_TIMEOUT_S if timeout_s is None else timeout_s))
        self.dedup_s = max(0.0, float(settings.ALERT_DEDUP_S if dedup_s is None else dedup_s))
        self._sender = sender or _post_json
        self._log_fn = log_fn
        self._now = now_fn if now_fn is not None else (lambda: time.time())
        self._lock = threading.Lock()
        self._seen: dict[str, float] = {}
        self._queue: queue.Queue = queue.Queue(maxsize=max(1, int(queue_size)))
        self._thread: threading.Thread | None = None
        self._idle = threading.Event()
        self._idle.set()
        self._pending = 0
        self._closed = False
        self.sent_count = 0
        self.dropped_count = 0
        self.error_count = 0
        self._channels: list[tuple[str, str]] = []
        if webhook_url:
            self._channels.append(("webhook", str(webhook_url)))
        if tg_token and tg_chat:
            self._channels.append(("telegram", self._telegram_url(str(tg_token))))
        self._telegram_chat_id = str(tg_chat or "")
        if discord_url:
            self._channels.append(("discord", str(discord_url)))
        if wecom_url:
            self._channels.append(("wecom", str(wecom_url)))
        self.enabled = bool(self._channels)

    @staticmethod
    def _telegram_url(token: str) -> str:
        return f"https://api.telegram.org/bot{token}/sendMessage"

    def describe(self) -> str:
        if not self.enabled:
            return "告警：未配置（关闭）"
        return "告警：" + "/".join(name for name, _ in self._channels)

    def _log(self, msg: str) -> None:
        if self._log_fn is not None:
            try:
                self._log_fn(msg)
            except Exception:  # noqa: BLE001
                pass

    @staticmethod
    def _safe_error(exc: BaseException) -> str:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        if isinstance(exc, RuntimeError):
            m = re.match(r"^HTTP\s+(\d{3})\b", str(exc))
            if m:
                return f"HTTP {m.group(1)}"
        return f"{type(exc).__name__}" + (f"(HTTP {status})" if status else "")

    def _payload(self, name: str, text: str, *, level: str, key: str, ts: float) -> dict[str, Any]:
        if name == "telegram":
            return {"chat_id": self._telegram_chat_id, "text": text[:3800],
                    "disable_web_page_preview": True}
        if name == "discord":
            return {"content": text[:1900]}
        if name == "wecom":
            return {"msgtype": "text", "text": {"content": text[:1800]}}
        return {"source": "cex-arb-hedge", "level": level, "key": key,
                "ts": round(ts, 3), "text": text}

    def _ensure_worker(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._worker, name="alert-worker", daemon=True)
        self._thread.start()

    def _worker(self) -> None:
        while True:
            item = self._queue.get()
            try:
                if item is None:
                    return
                name, url, payload = item
                try:
                    self._sender(url, payload, self.timeout_s)
                    with self._lock:
                        self.sent_count += 1
                except Exception as exc:  # noqa: BLE001
                    with self._lock:
                        self.error_count += 1
                    self._log(f"  ! 告警发送失败[{name}]：{self._safe_error(exc)}")
            finally:
                self._queue.task_done()
                with self._lock:
                    self._pending = max(0, self._pending - 1)
                    if self._pending == 0:
                        self._idle.set()

    def notify(self, text: str, *, key: str = "", level: str = "WARN", force: bool = False) -> bool:
        """异步入队告警；禁用/去重命中/队列满时返回 False，绝不抛异常。"""
        if not self.enabled or self._closed:
            return False
        try:
            now = float(self._now())
            dedup_key = (key or " ".join(str(text or "").split()))[:200]
            with self._lock:
                if not force and self.dedup_s > 0:
                    last = self._seen.get(dedup_key)
                    if last is not None and 0.0 <= now - last < self.dedup_s:
                        self.dropped_count += 1
                        return False
                self._seen[dedup_key] = now
                if len(self._seen) > 500:
                    cutoff = now - max(self.dedup_s, 3600.0)
                    self._seen = {k: v for k, v in self._seen.items() if v >= cutoff}
            lvl = str(level or "WARN").upper()
            stamp = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now))
            body = f"[CEX套利][{lvl}] {stamp}\n{text}"
            with self._lock:
                self._idle.clear()
                self._pending += len(self._channels)
            self._ensure_worker()
            for name, url in self._channels:
                payload = self._payload(name, body, level=lvl, key=dedup_key, ts=now)
                try:
                    self._queue.put_nowait((name, url, payload))
                except queue.Full:
                    with self._lock:
                        self._pending = max(0, self._pending - 1)
                        self.dropped_count += 1
                        if self._pending == 0:
                            self._idle.set()
                    self._log(f"  ! 告警队列已满，丢弃[{name}]")
            return True
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 告警入队异常：{type(exc).__name__}")
            return False

    def flush(self, timeout: float = 2.0) -> bool:
        """等待队列发送完成（测试/退出时使用），超时返回 False。"""
        if not self.enabled:
            return True
        return bool(self._idle.wait(max(0.0, float(timeout))))

    def close(self, timeout: float = 2.0) -> None:
        if not self.enabled or self._closed:
            return
        self._closed = True
        self.flush(timeout)
        thread = self._thread
        if thread is not None and thread.is_alive():
            try:
                self._queue.put_nowait(None)
            except queue.Full:
                pass
            thread.join(timeout=max(0.0, float(timeout)))
