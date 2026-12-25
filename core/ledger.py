"""独立交易审计账本（append-only JSONL，与 state.json 完全分离）。

文件（默认 data/）：
  trade_ledger.jsonl  交易级记录（开仓 / 平仓终态 / 分级减仓等）
  trade_events.jsonl  事件级记录（候选排名 / 决策 / 预检 / 成交 / 资金费预测与结算 / 风控状态...）

设计：
  - 每条记录带事件唯一 ID、交易关联 ID（trade_id）、运行轮次关联 ID（run_id）、
    序号 seq、前一条哈希 prev_hash 和本条校验和 checksum（SHA-256 哈希链）；
  - 追加写入，不覆盖/不改写历史；重复 event_id 自动跳过（幂等防重复记账）；
  - 定期备份到 data/ledger_backups/；
  - 所有写入失败只记录错误、绝不向上抛异常，不能阻塞紧急平仓/风控巡检；
  - verify() 可离线校验两个文件的哈希链与校验和。
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from config import settings

EVENTS_FILE = "trade_events.jsonl"
LEDGER_FILE = "trade_ledger.jsonl"


def _sanitize(obj: Any) -> Any:
    """转成可严格 JSON 序列化的结构（NaN/Inf → None，Path → str，其它 → str）。"""
    if obj is None or isinstance(obj, (bool, str)):
        return obj
    if isinstance(obj, int):
        return obj
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, Path):
        return str(obj)
    if isinstance(obj, dict):
        return {str(k): _sanitize(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [_sanitize(v) for v in obj]
    # dataclass / 自定义对象
    to_dict = getattr(obj, "to_dict", None)
    if callable(to_dict):
        try:
            return _sanitize(to_dict())
        except Exception:  # noqa: BLE001
            pass
    return str(obj)


def _canonical(payload: dict) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False)


def _checksum(payload: dict) -> str:
    return hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()


class AuditLedger:
    """append-only 审计账本；任何方法都不向调用方抛异常（交易/紧急平仓不受影响）。"""

    def __init__(
        self,
        base_dir: str | Path | None = None,
        *,
        enabled: bool | None = None,
        backup_interval_s: float | None = None,
        backup_keep: int | None = None,
        clock=None,
    ) -> None:
        self.base_dir = Path(base_dir) if base_dir is not None else settings.DATA_DIR
        self.enabled = bool(getattr(settings, "LEDGER_ENABLED", True) if enabled is None else enabled)
        self.backup_interval_s = float(
            getattr(settings, "LEDGER_BACKUP_INTERVAL_S", 3600.0)
            if backup_interval_s is None else backup_interval_s)
        self.backup_keep = max(1, int(getattr(settings, "LEDGER_BACKUP_KEEP", 24)
                                      if backup_keep is None else backup_keep))
        self._clock = clock if clock is not None else (lambda: time.time())
        self.trade_path = self.base_dir / LEDGER_FILE
        self.event_path = self.base_dir / EVENTS_FILE
        self.backup_dir = self.base_dir / "ledger_backups"
        self._lock = threading.RLock()
        self._seen: set[str] = set()
        self._state: dict[str, dict] = {}
        self._last_backup_ts = 0.0
        self.errors: list[str] = []
        self.init_errors: list[str] = []
        if self.enabled:
            try:
                self.base_dir.mkdir(parents=True, exist_ok=True)
                self._load_index()
            except Exception as exc:  # noqa: BLE001
                self._record_error(f"ledger init: {exc}")

    # ---------------- 路径 / 错误 ----------------
    def _path_for(self, kind: str) -> Path:
        return self.trade_path if kind == "ledger" else self.event_path

    def _record_error(self, msg: str) -> None:
        self.errors.append(f"{time.strftime('%H:%M:%S')} {msg}")
        if len(self.errors) > 200:
            del self.errors[:-200]

    def _load_index(self) -> None:
        for kind in ("ledger", "events"):
            path = self._path_for(kind)
            state = {"seq": 0, "last_hash": "", "valid_lines": 0, "corrupt_lines": 0}
            self._state[kind] = state
            if not path.exists():
                continue
            try:
                with path.open("r", encoding="utf-8") as fh:
                    for lineno, raw in enumerate(fh, 1):
                        raw = raw.strip()
                        if not raw:
                            continue
                        try:
                            rec = json.loads(raw)
                            if not isinstance(rec, dict):
                                raise ValueError("记录不是对象")
                            eid = str(rec.get("event_id") or "")
                            if eid:
                                self._seen.add(eid)
                            state["seq"] = max(state["seq"], int(rec.get("seq") or 0))
                            state["last_hash"] = str(rec.get("checksum") or state["last_hash"])
                            state["valid_lines"] += 1
                        except Exception as exc:  # noqa: BLE001
                            state["corrupt_lines"] += 1
                            self.init_errors.append(f"{path.name}:{lineno} 损坏行已忽略：{exc}")
            except Exception as exc:  # noqa: BLE001
                self.init_errors.append(f"{path.name} 读取失败：{exc}")

    # ---------------- 写入 ----------------
    def _append(self, kind: str, event_type: str, data: dict, *, trade_id: str = "",
                run_id: str = "", event_id: str = "", ts: float | None = None) -> dict | None:
        if not self.enabled:
            return None
        try:
            with self._lock:
                state = self._state.setdefault(kind, {"seq": 0, "last_hash": "", "valid_lines": 0,
                                                       "corrupt_lines": 0})
                eid = str(event_id or f"evt-{int(time.time() * 1_000_000)}-{uuid.uuid4().hex[:10]}")
                if eid in self._seen:
                    return None   # 幂等去重
                now = float(self._clock() if ts is None else ts)
                seq = int(state["seq"]) + 1
                body = {
                    "version": 1,
                    "event_id": eid,
                    "seq": seq,
                    "ts": round(now, 6),
                    "type": str(event_type),
                    "trade_id": str(trade_id or ""),
                    "run_id": str(run_id or ""),
                    "data": _sanitize(data or {}),
                    "prev_hash": str(state["last_hash"] or ""),
                }
                body["checksum"] = _checksum(body)
                line = json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                path = self._path_for(kind)
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("a", encoding="utf-8", newline="\n") as fh:
                    fh.write(line + "\n")
                    fh.flush()
                self._seen.add(eid)
                state["seq"] = seq
                state["last_hash"] = body["checksum"]
                state["valid_lines"] = int(state.get("valid_lines", 0)) + 1
                self._maybe_backup(now)
                return body
        except Exception as exc:  # noqa: BLE001
            self._record_error(f"append {event_type}: {exc}")
            return None

    def append_event(self, event_type: str, data: dict | None = None, *, trade_id: str = "",
                     run_id: str = "", event_id: str = "", ts: float | None = None) -> dict | None:
        """追加事件到 trade_events.jsonl；失败返回 None，不抛异常。"""
        return self._append("events", event_type, data or {}, trade_id=trade_id,
                            run_id=run_id, event_id=event_id, ts=ts)

    def append_trade(self, trade_type: str, data: dict | None = None, *, trade_id: str = "",
                     run_id: str = "", event_id: str = "", ts: float | None = None) -> dict | None:
        """追加交易级记录到 trade_ledger.jsonl；失败返回 None，不抛异常。"""
        return self._append("ledger", trade_type, data or {}, trade_id=trade_id,
                            run_id=run_id, event_id=event_id, ts=ts)

    # ---------------- 备份 ----------------
    def _maybe_backup(self, now: float) -> None:
        if self.backup_interval_s <= 0:
            return
        if self._last_backup_ts <= 0:
            self._last_backup_ts = now
            return
        if now - self._last_backup_ts >= self.backup_interval_s:
            self.backup_now()
            self._last_backup_ts = now

    def backup_now(self) -> dict | None:
        """把两个账本文件复制到 data/ledger_backups/ 并只保留最近 N 份；失败不影响交易。"""
        if not self.enabled:
            return None
        try:
            with self._lock:
                self.backup_dir.mkdir(parents=True, exist_ok=True)
                stamp = time.strftime("%Y%m%d_%H%M%S", time.localtime(self._clock()))
                folder = self.backup_dir / stamp
                suffix = 1
                while folder.exists():
                    suffix += 1
                    folder = self.backup_dir / f"{stamp}_{suffix}"
                folder.mkdir(parents=True, exist_ok=True)
                copied: list[str] = []
                for src in (self.trade_path, self.event_path):
                    if not src.exists():
                        continue
                    tmp = folder / (src.name + ".tmp")
                    shutil.copy2(src, tmp)
                    os.replace(tmp, folder / src.name)
                    copied.append(src.name)
                # 清理旧备份目录（只保留最近 backup_keep 份）
                dirs = sorted([d for d in self.backup_dir.iterdir() if d.is_dir()],
                              key=lambda p: p.name)
                for old in dirs[:-self.backup_keep]:
                    shutil.rmtree(old, ignore_errors=True)
                return {"folder": str(folder), "files": copied, "ts": self._clock()}
        except Exception as exc:  # noqa: BLE001
            self._record_error(f"backup: {exc}")
            return None

    # ---------------- 校验 / 概览 ----------------
    def verify(self) -> dict:
        """校验两个账本文件的 JSON、事件 ID 唯一性、seq 连续、prev_hash 链与 checksum。"""
        result = {"ok": True, "files": {}, "issues": []}
        if not self.enabled:
            result["issues"].append("ledger disabled")
            return result
        for kind in ("ledger", "events"):
            path = self._path_for(kind)
            info = {"path": str(path), "records": 0, "issues": []}
            result["files"][kind] = info
            if not path.exists():
                continue
            prev = ""
            seq = 0
            seen_local: set[str] = set()
            try:
                with path.open("r", encoding="utf-8") as fh:
                    for lineno, raw in enumerate(fh, 1):
                        raw = raw.strip()
                        if not raw:
                            continue
                        try:
                            rec = json.loads(raw)
                        except Exception as exc:  # noqa: BLE001
                            info["issues"].append(f"line {lineno}: JSON 损坏 {exc}")
                            continue
                        eid = str(rec.get("event_id") or "")
                        if not eid:
                            info["issues"].append(f"line {lineno}: 缺少 event_id")
                        elif eid in seen_local:
                            info["issues"].append(f"line {lineno}: 重复 event_id {eid}")
                        seen_local.add(eid)
                        if int(rec.get("seq") or -1) != seq + 1:
                            info["issues"].append(
                                f"line {lineno}: seq 不连续（{rec.get('seq')} != {seq + 1}）")
                        seq += 1
                        if str(rec.get("prev_hash") or "") != prev:
                            info["issues"].append(f"line {lineno}: prev_hash 链断裂")
                        got = str(rec.get("checksum") or "")
                        body = {k: v for k, v in rec.items() if k != "checksum"}
                        try:
                            exp = _checksum(body)
                        except Exception as exc:  # noqa: BLE001
                            exp = f"<error {exc}>"
                        if got != exp:
                            info["issues"].append(f"line {lineno}: checksum 不匹配")
                        prev = got or prev
                        info["records"] += 1
            except Exception as exc:  # noqa: BLE001
                info["issues"].append(f"读取失败：{exc}")
            result["issues"].extend(f"{kind}: {x}" for x in info["issues"])
        result["ok"] = not result["issues"]
        return result

    def summary(self) -> dict:
        return {
            "enabled": self.enabled,
            "base_dir": str(self.base_dir),
            "trade_path": str(self.trade_path),
            "event_path": str(self.event_path),
            "records": {k: int(v.get("valid_lines", 0)) for k, v in self._state.items()},
            "errors": len(self.errors) + len(self.init_errors),
            "last_errors": list(self.errors[-5:]),
        }
