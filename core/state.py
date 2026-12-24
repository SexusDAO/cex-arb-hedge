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
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any

from config import settings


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
    qty_long: float = 0.0        # 多头腿原生张数（绝对值）
    qty_short: float = 0.0       # 空头腿原生张数（绝对值）
    entry_price_gap_pct: float | None = None
    entry_fee_usd: float = 0.0
    last_gap_8h_pct: float = 0.0
    last_apr_pct: float = 0.0
    last_quote_ts: float = 0.0
    funding_est_usd: float = 0.0
    funding_accrued_until: float = 0.0
    low_apr_streak: int = 0
    status: str = "OPEN"          # OPEN / CLOSE_NAKED
    note: str = ""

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
        self.cooldowns: dict[str, float] = {}       # coin -> 解除冷却的时间戳
        self.daily: dict[str, Any] = {"date": "", "opens": 0, "closes": 0, "rotations": 0}
        self.halted: bool = False
        self.halt_reason: str = ""
        self.realized_usd: float = 0.0               # 已实现（预估）累计盈亏
        self.funding_usd: float = 0.0                # 已实现（预估）累计资费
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
        self.cooldowns = {str(k): float(v) for k, v in (data.get("cooldowns") or {}).items()}
        self.daily = dict(data.get("daily") or self.daily)
        self.halted = bool(data.get("halted", False))
        self.halt_reason = str(data.get("halt_reason", ""))
        self.realized_usd = float(data.get("realized_usd", 0.0))
        self.funding_usd = float(data.get("funding_usd", 0.0))

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 1,
            "saved_at": time.time(),
            "positions": [p.to_dict() for p in self.positions],
            "trades": self.trades,
            "cooldowns": self.cooldowns,
            "daily": self.daily,
            "halted": self.halted,
            "halt_reason": self.halt_reason,
            "realized_usd": round(self.realized_usd, 6),
            "funding_usd": round(self.funding_usd, 6),
        }
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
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

    # ---------------- 停机 ----------------
    def halt(self, reason: str) -> None:
        self.halted = True
        self.halt_reason = reason

    def clear_halt(self) -> None:
        self.halted = False
        self.halt_reason = ""
