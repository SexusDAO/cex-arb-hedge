"""独立离线回测与收益归因模块（研究用途，不接入实盘交易引擎）。

设计约束：
  - 本模块只使用 Python 标准库，不导入 engine / executor / signals / core，
    实盘引擎也不会导入本模块；
  - 严格按时间顺序处理快照（point-in-time），决策只使用 ts <= 决策时刻的数据；
  - 下单存在延迟：决策后第一个 ts >= 决策时刻 + latency（+ 资金划转延迟）的快照才成交；
  - 真实成本：两腿 taker 手续费、双边滑点、实际成交价、部分成交（盘口深度 × 参与率）、
    逐笔资金费结算（按结算前已知费率与周期，含周期变化）、基差变化、轮换成本、
    资金划转限制/延迟/手续费；
  - 四种策略对比：
      funding_only             只做资费套利
      price_only               只做价差套利
      funding_first_price_aux  资费为主、价差辅助（无合格资费机会时才用价差；持仓轮换保持资费优先）
      unified_dynamic          统一竞争、动态轮换（资费/价差按年化净收益竞争，按共同窗口增量 USD 轮换）

输入快照（JSONL 每行一个对象，或 JSON 数组 / {"snapshots": [...]}）：
  {
    "ts": 1710000000.0,                         # 秒，严格递增
    "quotes": {
      "binance": {
        "BTCUSDT": {
          "bid": 100000.0, "ask": 100010.0,
          "taker_fee_bps": 5.0,                 # 可选，默认按交易所
          "depth_usd": 50000.0,                 # 可选，盘口深度 USD；也可用 bid_qty/ask_qty
          "bid_qty": 1.0, "ask_qty": 1.0,       # 可选，盘口数量（基础币）
          "symbol": "BTCUSDT"                   # 可选
        }
      }
    },
    "funding": {
      "binance": {
        "BTCUSDT": {"rate_pct": 0.01, "interval_h": 8, "next_ts": 1710028800.0}
      }
    },
    "transfers": {                              # 可选，资金划转限制（覆盖/合并到当前规则）
      "binance->bybit": {"allowed": true, "fee_usd": 0.0, "delay_s": 0.0}
    }
  }
说明：
  - quote 中的价格是「每枚基础币」的价格（已按合约乘数归一），回测两腿使用相同基础币数量；
  - funding 的 rate_pct 是该结算周期的原始费率（%），不是 8h 归一化值；
    也支持 rate_8h_pct（内部换算为周期费率 = rate_8h_pct * interval_h / 8）；
  - 资金费逐笔结算：结算金额 = 方向 × rate_pct / 100 × 结算时点名义（剩余 qty × 上一快照中间价），
    多头付费/收费符号为负，空头为正；结算前若出现新的快照更新，会先用旧费率结算到期事件再更新；
  - 价格收敛估计只使用过去 price_conv_window_h 小时（默认 4h）内的快照价差序列，不用未来数据。
"""
from __future__ import annotations

import argparse
import copy
import json
import math
import statistics
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

STRATEGIES = ("funding_only", "price_only", "funding_first_price_aux", "unified_dynamic")
BASIS_STRATEGIES = (
    "funding_only",
    "funding_basis_raw",
    "funding_basis_conservative",
    "funding_basis_conservative_expiry",
)
ALL_STRATEGIES = STRATEGIES + tuple(s for s in BASIS_STRATEGIES if s not in STRATEGIES)
STRATEGY_DESCRIPTIONS = {
    "funding_only": "只做资费套利",
    "price_only": "只做价差套利",
    "funding_first_price_aux": "资费为主、价差辅助",
    "unified_dynamic": "统一竞争、动态轮换",
    "funding_basis_raw": "资金费 + 原始基差预测（仅研究对照）",
    "funding_basis_conservative": "资金费 + 保守调整基差预测",
    "funding_basis_conservative_expiry": "资金费 + 保守基差预测 + 预测有效期管理",
}
DEFAULT_TAKER_FEE_BPS = {
    "binance": 5.0, "bybit": 5.5, "gate": 7.5, "bitget": 6.0, "okx": 5.0, "bitunix": 6.0,
}
EPS = 1e-9
BLOCK_KEYS = (
    "no_depth", "transfer_blocked", "insufficient_balance", "max_opens_per_day",
    "data_missing", "unfilled_at_end",
)


# ---------------------------------------------------------------------------
# 配置 / 数据结构
# ---------------------------------------------------------------------------
@dataclass
class BacktestConfig:
    initial_capital_usd: float = 100.0
    initial_balances: dict[str, float] | None = None
    leverage: float = 5.0
    margin_split: float = 0.5
    margin_buffer_pct: float = 0.5
    taker_fee_bps: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_TAKER_FEE_BPS))
    slippage_bps: float = 2.0
    latency_s: float = 1.0
    order_timeout_s: float = 10.0
    participation_rate: float = 0.25
    min_fill_ratio: float = 0.25
    default_depth_usd: float = 100000.0
    horizon_h: float = 24.0
    min_apr_pct: float = 200.0
    min_gap_8h_pct: float = 0.02
    exit_min_apr_pct: float = 60.0
    price_haircut: float = 0.5
    price_exit_min_apr_pct: float = 0.0
    price_neg_carry_worsen_pct: float = 1.0
    price_take_profit_pct: float = 0.0
    price_conv_window_h: float = 4.0
    price_conv_min_bars: int = 12
    price_conv_min_samples: int = 6
    price_level_ratio: float = 0.5
    price_level_floor_pct: float = 0.2
    price_min_freq_pct: float = 50.0
    price_sanity_tol_pct: float = 2.0
    price_sanity_ratio: float = 0.5
    min_hold_s: float = 900.0
    max_opens_per_day: int = 12
    rotate_min_advantage_usd: float = 0.10
    rotate_min_advantage_pct: float = 0.10
    transfer_rules: dict[str, dict] = field(default_factory=dict)

    def target_notional_per_leg_usd(self) -> float:
        return (float(self.initial_capital_usd) * float(self.margin_split)
                * float(self.leverage)
                * (1.0 - max(0.0, float(self.margin_buffer_pct)) / 100.0))

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class Candidate:
    coin: str
    long_ex: str
    short_ex: str
    long_symbol: str
    short_symbol: str
    mode: str
    price_gap_pct: float | None
    gap_8h_pct: float
    long_rate_pct: float
    short_rate_pct: float
    long_rate_8h_pct: float
    short_rate_8h_pct: float
    long_interval_h: float
    short_interval_h: float
    long_next_ts: float
    short_next_ts: float
    expected_net_pct: float
    annualized_net_pct: float
    fee_bps_long: float
    fee_bps_short: float
    trade_cost_pct: float
    roundtrip_cost_pct: float
    conv_ok: bool = False
    conv_speed_pct_h: float | None = None
    conv_hours: float | None = None
    conv_freq_pct: float | None = None
    conv_reliability: str = ""
    conv_note: str = ""
    qualifies: bool = False
    reject_reasons: list[str] = field(default_factory=list)
    basis_raw_pct: float | None = None
    basis_adjusted_pct: float | None = None
    basis_applied_pct: float = 0.0
    basis_signal: dict = field(default_factory=dict)

    @property
    def pair_key(self) -> tuple[str, str, str]:
        return (self.coin, self.long_ex, self.short_ex)

    def to_dict(self) -> dict:
        return {
            "coin": self.coin, "mode": self.mode,
            "long_exchange": self.long_ex, "short_exchange": self.short_ex,
            "long_symbol": self.long_symbol, "short_symbol": self.short_symbol,
            "price_gap_pct": _round_opt(self.price_gap_pct, 6),
            "gap_8h_pct": _round_opt(self.gap_8h_pct, 8),
            "long_rate_pct": _round_opt(self.long_rate_pct, 8),
            "short_rate_pct": _round_opt(self.short_rate_pct, 8),
            "long_rate_8h_pct": _round_opt(self.long_rate_8h_pct, 8),
            "short_rate_8h_pct": _round_opt(self.short_rate_8h_pct, 8),
            "long_interval_h": self.long_interval_h,
            "short_interval_h": self.short_interval_h,
            "long_next_ts": self.long_next_ts, "short_next_ts": self.short_next_ts,
            "expected_net_pct": _round_opt(self.expected_net_pct, 8),
            "annualized_net_pct": _round_opt(self.annualized_net_pct, 4),
            "fee_bps_long": self.fee_bps_long, "fee_bps_short": self.fee_bps_short,
            "trade_cost_pct": _round_opt(self.trade_cost_pct, 8),
            "roundtrip_cost_pct": _round_opt(self.roundtrip_cost_pct, 8),
            "price_convergence": {
                "ok": self.conv_ok, "speed_pct_h": _round_opt(self.conv_speed_pct_h, 6),
                "hours": _round_opt(self.conv_hours, 6),
                "narrow_freq_pct": _round_opt(self.conv_freq_pct, 4),
                "reliability": self.conv_reliability, "note": self.conv_note,
            },
            "qualifies": self.qualifies, "reject_reasons": list(self.reject_reasons),
            "basis_raw_pct": _round_opt(self.basis_raw_pct, 8),
            "basis_adjusted_pct": _round_opt(self.basis_adjusted_pct, 8),
            "basis_applied_pct": _round_opt(self.basis_applied_pct, 8),
            "basis_signal": copy.deepcopy(self.basis_signal),
        }


@dataclass
class Position:
    id: str
    coin: str
    mode: str
    long_ex: str
    short_ex: str
    long_symbol: str
    short_symbol: str
    qty: float
    entry_qty_total: float
    entry_ts: float
    entry_decision_ts: float
    entry_reason: str
    margin_long: float
    margin_short: float
    entry_exec_long: float
    entry_exec_short: float
    entry_ideal_long: float
    entry_ideal_short: float
    entry_notional_long: float
    entry_notional_short: float
    fee_bps_long: float
    fee_bps_short: float
    entry_fee_long: float
    entry_fee_short: float
    entry_price_gap_pct: float
    entry_exec_price_gap_pct: float
    entry_gap_8h_pct: float
    entry_long_rate_pct: float
    entry_short_rate_pct: float
    entry_long_rate_8h_pct: float
    entry_short_rate_8h_pct: float
    entry_long_interval_h: float
    entry_short_interval_h: float
    entry_expected_net_pct: float
    entry_expected_annualized_pct: float
    entry_candidate: dict = field(default_factory=dict)
    entry_fill_ratio: float = 1.0
    transfer_fee_usd: float = 0.0
    transfer_delay_s: float = 0.0
    transfers: list[dict] = field(default_factory=list)
    entry_fill: dict = field(default_factory=dict)
    rotation_record: dict | None = None
    exit_fee_long: float = 0.0
    exit_fee_short: float = 0.0
    realized_pnl: float = 0.0
    ideal_pnl: float = 0.0
    funding_usd: float = 0.0
    funding_income_usd: float = 0.0
    funding_expense_usd: float = 0.0
    funding_events: list[dict] = field(default_factory=list)
    exit_fills: list[dict] = field(default_factory=list)
    exit_reason: str = ""
    rotation_reason: str = ""
    closed_ts: float | None = None
    entry_regime: str = ""
    entry_basis_signal: dict = field(default_factory=dict)

    def notional_usd(self) -> float:
        return 0.5 * (float(self.entry_notional_long) + float(self.entry_notional_short))

    @property
    def pair_key(self) -> tuple[str, str, str]:
        return (self.coin, self.long_ex, self.short_ex)


@dataclass
class PendingEntry:
    candidate: Candidate
    decision_ts: float
    due_ts: float
    is_rotation: bool = False
    open_reason: str = "entry"
    rotation_record: dict | None = None


@dataclass
class PendingClose:
    position_id: str
    decision_ts: float
    due_ts: float
    reason: str
    rotation_target: Candidate | None = None
    rotation_record: dict | None = None
    rotation_reason: str = ""
    last_slice_ts: float | None = None


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------
def _round_opt(value: float | None, nd: int = 8) -> float | None:
    if value is None:
        return None
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(x):
        return None
    return round(x, nd)


def _finite(value: Any, default: float = 0.0) -> float:
    try:
        x = float(value)
    except (TypeError, ValueError):
        return default
    return x if math.isfinite(x) else default


def _round_floats(obj: Any, nd: int = 8) -> Any:
    if isinstance(obj, float):
        return round(obj, nd) if math.isfinite(obj) else None
    if isinstance(obj, dict):
        return {k: _round_floats(v, nd) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_round_floats(v, nd) for v in obj]
    return obj


def _iso_date(ts: float) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(float(ts)))


def _normalize_transfers(raw: Any) -> dict[str, dict]:
    """把 {"a->b": {...}} 或 {"a": {"b": {...}}} 统一成 "a->b" 扁平规则。"""
    out: dict[str, dict] = {}
    if not isinstance(raw, dict):
        return out
    for key, val in raw.items():
        k = str(key).lower().replace(" ", "")
        if "->" in k:
            out[k] = dict(val) if isinstance(val, dict) else {"allowed": bool(val)}
        elif isinstance(val, dict):
            for dst, rule in val.items():
                dk = str(dst).lower().replace(" ", "")
                out[f"{k}->{dk}"] = dict(rule) if isinstance(rule, dict) else {"allowed": bool(rule)}
    return out


def _normalize_snapshot(raw: dict) -> dict:
    if not isinstance(raw, dict):
        raise ValueError("快照必须是 JSON 对象")
    try:
        ts = float(raw["ts"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"快照缺少有效 ts：{raw!r}") from exc
    if not math.isfinite(ts) or ts <= 0:
        raise ValueError(f"快照 ts 非法：{ts}")
    quotes: dict[str, dict[str, dict]] = {}
    for ex, coins in (raw.get("quotes") or {}).items():
        exl = str(ex).lower().strip()
        if not exl or not isinstance(coins, dict):
            continue
        dst = quotes.setdefault(exl, {})
        for coin, q in coins.items():
            if isinstance(q, dict):
                dst[str(coin).upper().strip()] = dict(q)
    funding: dict[str, dict[str, dict]] = {}
    for ex, coins in (raw.get("funding") or {}).items():
        exl = str(ex).lower().strip()
        if not exl or not isinstance(coins, dict):
            continue
        dst = funding.setdefault(exl, {})
        for coin, f in coins.items():
            if isinstance(f, dict):
                dst[str(coin).upper().strip()] = dict(f)
    snap = {"ts": ts, "quotes": quotes, "funding": funding}
    tr_raw = raw.get("transfers") if "transfers" in raw else raw.get("transfer_rules")
    if isinstance(tr_raw, dict):
        snap["transfers"] = _normalize_transfers(tr_raw)
    basis_raw = raw.get("basis") if isinstance(raw.get("basis"), dict) else raw.get("basis_forecast")
    if isinstance(basis_raw, dict):
        snap["basis"] = {str(k): dict(v) for k, v in basis_raw.items() if isinstance(v, dict)}
    regime = raw.get("market_regime", raw.get("regime"))
    if regime is not None:
        snap["market_regime"] = str(regime)
    return snap


def load_snapshots(source: str | Path | list | tuple) -> list[dict]:
    """读取标准化快照列表；支持 list、JSON 文件、JSONL 文件。"""
    if isinstance(source, (list, tuple)):
        raw = list(source)
    else:
        path = Path(source)
        if not path.exists():
            raise FileNotFoundError(f"快照文件不存在：{path}")
        text = path.read_text(encoding="utf-8")
        if path.suffix.lower() == ".jsonl":
            raw = []
            for lineno, line in enumerate(text.splitlines(), 1):
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                try:
                    raw.append(json.loads(line))
                except Exception as exc:  # noqa: BLE001
                    raise ValueError(f"{path.name}:{lineno} JSON 解析失败：{exc}") from exc
        else:
            data = json.loads(text or "[]")
            if isinstance(data, dict) and isinstance(data.get("snapshots"), list):
                raw = data["snapshots"]
            elif isinstance(data, list):
                raw = data
            else:
                raise ValueError(f"{path.name} 需要 JSON 数组或带 snapshots 字段的对象")
    snaps = [_normalize_snapshot(s) for s in raw]
    if not snaps:
        raise ValueError("快照列表为空，无法回测")
    snaps.sort(key=lambda s: s["ts"])
    for i in range(1, len(snaps)):
        if abs(snaps[i]["ts"] - snaps[i - 1]["ts"]) <= 1e-9:
            raise ValueError(f"快照时间戳重复：{snaps[i]['ts']}（同一时刻只能有一个快照）")
    return snaps


# ---------------------------------------------------------------------------
# 回测引擎
# ---------------------------------------------------------------------------
class BacktestEngine:
    def __init__(self, snapshots: list[dict], strategy: str = "unified_dynamic",
                 config: BacktestConfig | dict | None = None) -> None:
        if strategy not in ALL_STRATEGIES:
            raise ValueError(f"未知策略 {strategy}，可选：{', '.join(ALL_STRATEGIES)}")
        if isinstance(config, dict):
            config = BacktestConfig(**config)
        self.cfg = config or BacktestConfig()
        if self.cfg.initial_capital_usd <= 0:
            raise ValueError("initial_capital_usd 必须 > 0")
        if self.cfg.leverage <= 0:
            raise ValueError("leverage 必须 > 0")
        if self.cfg.margin_split <= 0 or self.cfg.margin_split > 1:
            raise ValueError("margin_split 必须在 (0, 1]")
        self.strategy = strategy
        self.snapshots = [_normalize_snapshot(s) for s in snapshots]
        self.snapshots.sort(key=lambda s: s["ts"])
        for i in range(1, len(self.snapshots)):
            if abs(self.snapshots[i]["ts"] - self.snapshots[i - 1]["ts"]) <= 1e-9:
                raise ValueError(f"快照时间戳重复：{self.snapshots[i]['ts']}")
        self.start_ts = self.snapshots[0]["ts"]
        self.end_ts = self.snapshots[-1]["ts"]
        self._exchanges = sorted(self._collect_exchanges())
        self.initial_balances = self._make_initial_balances()
        self.balances: dict[str, float] = dict(self.initial_balances)
        self.transfer_rules: dict[str, dict] = {k: dict(v) for k, v in self.cfg.transfer_rules.items()}
        # 把配置里的嵌套划转规则也归一化
        self.transfer_rules.update(_normalize_transfers(self.cfg.transfer_rules))
        self.funding_state: dict[tuple[str, str], dict] = {}
        self.spread_history: dict[tuple[str, str, str], list[tuple[float, float]]] = {}
        self.last_quotes: dict[tuple[str, str], dict] = {}
        self.position: Position | None = None
        self.pending_entry: PendingEntry | None = None
        self.pending_close: PendingClose | None = None
        self.trades: list[dict] = []
        self.rotations: list[dict] = []
        self.equity_curve: list[dict] = []
        self.opens_by_day: dict[str, int] = {}
        self.blocked: dict[str, int] = {k: 0 for k in BLOCK_KEYS}
        self.candidate_stats = {
            "evaluated": 0, "funding_candidates": 0, "price_candidates": 0,
            "funding_qualified": 0, "price_qualified": 0,
        }
        self._trade_seq = 0
        self._rotation_seq = 0

    # ---------------- 初始资金 / 基础访问 ----------------
    def _collect_exchanges(self) -> set[str]:
        out: set[str] = set()
        for s in self.snapshots:
            out.update(s.get("quotes", {}).keys())
            out.update(s.get("funding", {}).keys())
        if self.cfg.initial_balances:
            out.update(str(k).lower() for k in self.cfg.initial_balances)
        return out

    def _make_initial_balances(self) -> dict[str, float]:
        if self.cfg.initial_balances is not None:
            bal = {str(k).lower(): _finite(v, 0.0) for k, v in self.cfg.initial_balances.items()}
            total = sum(bal.values())
            if abs(total - float(self.cfg.initial_capital_usd)) > 1e-6:
                raise ValueError(
                    f"initial_balances 合计 {total:.6f} 必须等于 initial_capital_usd "
                    f"{self.cfg.initial_capital_usd:.6f}")
            for ex in self._exchanges:
                bal.setdefault(ex, 0.0)
            return bal
        if not self._exchanges:
            raise ValueError("快照中没有任何交易所行情/资金费数据")
        share = float(self.cfg.initial_capital_usd) / len(self._exchanges)
        return {ex: share for ex in self._exchanges}

    def _quote_info(self, exchange: str, coin: str, snapshot: dict | None) -> dict | None:
        if snapshot is None:
            return None
        q = ((snapshot.get("quotes") or {}).get(exchange) or {}).get(coin)
        if not isinstance(q, dict):
            return None
        bid = _finite(q.get("bid", q.get("best_bid")), float("nan"))
        ask = _finite(q.get("ask", q.get("best_ask")), float("nan"))
        if not (math.isfinite(bid) and math.isfinite(ask)) or bid <= 0 or ask <= 0:
            return None
        if bid > ask + 1e-12:
            return None
        fee_bps = _finite(
            q.get("taker_fee_bps", q.get("fee_bps", self.cfg.taker_fee_bps.get(exchange, 6.0))),
            6.0)
        if fee_bps < 0:
            fee_bps = 0.0
        part = max(0.0, float(self.cfg.participation_rate))
        depth_usd = q.get("depth_usd")
        if depth_usd is not None:
            d = max(0.0, _finite(depth_usd, 0.0)) * part
            bid_cap_usd = ask_cap_usd = d
        else:
            bid_qty = q.get("bid_qty", q.get("top_bid_qty"))
            ask_qty = q.get("ask_qty", q.get("top_ask_qty"))
            if bid_qty is not None or ask_qty is not None:
                bq = max(0.0, _finite(bid_qty, 0.0))
                aq = max(0.0, _finite(ask_qty, 0.0))
                bid_cap_usd = bq * part * bid
                ask_cap_usd = aq * part * ask
            else:
                d = max(0.0, float(self.cfg.default_depth_usd)) * part
                bid_cap_usd = ask_cap_usd = d
        return {
            "exchange": exchange, "coin": coin,
            "symbol": str(q.get("symbol") or coin),
            "bid": bid, "ask": ask, "mid": 0.5 * (bid + ask),
            "fee_bps": fee_bps,
            "bid_cap_usd": max(0.0, bid_cap_usd), "ask_cap_usd": max(0.0, ask_cap_usd),
        }

    def _last_quote_info(self, exchange: str, coin: str) -> dict | None:
        return self.last_quotes.get((exchange, coin))

    def _is_basis_strategy(self) -> bool:
        return self.strategy in ("funding_basis_raw", "funding_basis_conservative",
                                 "funding_basis_conservative_expiry")

    @staticmethod
    def _basis_lookup(snap: dict | None, coin: str, long_ex: str, short_ex: str,
                      long_symbol: str | None = None, short_symbol: str | None = None) -> dict | None:
        if not isinstance(snap, dict):
            return None
        bmap = snap.get("basis")
        if not isinstance(bmap, dict) or not bmap:
            return None
        c = str(coin or "").upper()
        le, se = str(long_ex or "").lower(), str(short_ex or "").lower()
        ls = str(long_symbol or coin or "").lower()
        ss = str(short_symbol or coin or "").lower()
        keys = [
            f"{c}|{le}|{se}", f"{c}|{le}|{ls}|{se}|{ss}", c,
            f"{c.lower()}|{le}|{se}", f"{le}|{se}",
        ]
        lower_map = {str(k).lower(): v for k, v in bmap.items() if isinstance(v, dict)}
        for k in keys:
            if k in bmap and isinstance(bmap[k], dict):
                return bmap[k]
            lk = str(k).lower()
            if lk in lower_map:
                return lower_map[lk]
        return None

    def _basis_signal(self, snap: dict | None, coin: str, long_ex: str, short_ex: str,
                      t: float, *, long_symbol: str | None = None,
                      short_symbol: str | None = None) -> dict:
        """按策略读取 point-in-time 基差预测信号；原始/保守/有效期三种口径严格区分。"""
        base = {"strategy": self.strategy, "available": False, "raw_pct": None,
                "adjusted_pct": None, "applied_pct": 0.0, "as_of": None,
                "expires_at": None, "source_quote_ts": None, "stale_reason": "",
                "forecast": {}}
        if not self._is_basis_strategy():
            return base
        f = self._basis_lookup(snap, coin, long_ex, short_ex, long_symbol, short_symbol)
        if not isinstance(f, dict):
            base["stale_reason"] = "no_forecast"
            return base
        base["forecast"] = copy.deepcopy(f)
        as_of = _finite(f.get("as_of", f.get("prediction_as_of")), t)
        if as_of is None:
            as_of = t
        if as_of > t + 1e-6:
            base.update({"as_of": as_of, "stale_reason": "future_forecast_rejected"})
            return base
        raw = _finite(f.get("raw_expected_change_pct",
                           f.get("expected_change_pct", f.get("raw_pct"))))
        adj = _finite(f.get("adjusted_change_pct",
                           f.get("conservative_change_pct",
                                  f.get("adjusted_expected_change_pct",
                                         f.get("adjusted_pct")))))
        expires = _finite(f.get("expires_at", f.get("prediction_expires_at")))
        quote_ts = _finite(f.get("source_quote_ts"), as_of)
        stale_reason = str(f.get("prediction_stale_reason") or "")
        base.update({"raw_pct": raw, "adjusted_pct": adj, "as_of": as_of,
                     "expires_at": expires, "source_quote_ts": quote_ts,
                     "stale_reason": stale_reason})
        if self.strategy == "funding_basis_raw":
            if raw is None:
                base["stale_reason"] = stale_reason or "missing_raw_forecast"
                return base
            base.update({"available": True, "applied_pct": raw})
            return base
        if self.strategy == "funding_basis_conservative":
            if adj is None:
                base["stale_reason"] = stale_reason or "missing_adjusted_forecast"
                return base
            base.update({"available": True, "applied_pct": adj})
            return base
        # funding_basis_conservative_expiry
        if stale_reason:
            base["stale_reason"] = stale_reason
            return base
        if expires is None:
            base["stale_reason"] = "missing_expiry"
            return base
        if float(expires) <= float(t) + 1e-9:
            base["stale_reason"] = f"expired(expires_at={expires})"
            return base
        if adj is None:
            base["stale_reason"] = "missing_adjusted_forecast"
            return base
        base.update({"available": True, "applied_pct": adj})
        return base

    # ---------------- 资金划转规则 ----------------
    def _resolve_transfer_rule(self, src: str, dst: str) -> dict:
        defaults = {"allowed": True, "fee_usd": 0.0, "delay_s": 0.0, "reason": ""}
        rule = dict(defaults)
        for key in (f"{src}->{dst}", f"{src}->*", "*->*", "*"):
            r = self.transfer_rules.get(key)
            if isinstance(r, dict):
                rule.update(r)
        rule["allowed"] = bool(rule.get("allowed", True))
        rule["fee_usd"] = max(0.0, _finite(rule.get("fee_usd"), 0.0))
        rule["delay_s"] = max(0.0, _finite(rule.get("delay_s"), 0.0))
        return rule

    def _simulate_transfers(self, needs: dict[str, float], base_balances: dict[str, float]
                            ) -> dict:
        """在给定余额上模拟把资金从富余交易所划转到需要保证金的交易所。"""
        work: dict[str, float] = {k: max(0.0, _finite(v, 0.0)) for k, v in base_balances.items()}
        for ex in self._exchanges:
            work.setdefault(ex, 0.0)
        for ex in needs:
            work.setdefault(ex, 0.0)
        need_total = sum(max(0.0, n) for n in needs.values())
        if sum(work.values()) + 1e-9 < need_total:
            return {"ok": False, "reason": "insufficient_balance",
                    "detail": f"总余额 ${sum(work.values()):.4f} < 需要 ${need_total:.4f}"}
        transfers: list[dict] = []
        fee_total = 0.0
        delay_max = 0.0
        saw_disallowed = False
        for dst, need in needs.items():
            need = max(0.0, float(need))
            avail = work.get(dst, 0.0)
            if avail + 1e-12 >= need:
                continue
            deficit = need - avail
            sources = sorted(work.keys(), key=lambda e: (-work.get(e, 0.0), e))
            for src in sources:
                if deficit <= 1e-12:
                    break
                if src == dst:
                    continue
                src_avail = work.get(src, 0.0)
                if src_avail <= 1e-12:
                    continue
                rule = self._resolve_transfer_rule(src, dst)
                if not rule["allowed"]:
                    saw_disallowed = True
                    continue
                fee = float(rule["fee_usd"])
                max_send = src_avail - fee
                if max_send <= 1e-12:
                    continue
                send = min(deficit, max_send)
                if send <= 1e-12:
                    continue
                work[src] -= send + fee
                work[dst] = work.get(dst, 0.0) + send
                deficit -= send
                fee_total += fee
                delay_max = max(delay_max, float(rule["delay_s"]))
                transfers.append({
                    "from": src, "to": dst, "amount_usd": send, "fee_usd": fee,
                    "delay_s": float(rule["delay_s"]), "reason": rule.get("reason", ""),
                })
            if deficit > 1e-9:
                reason = "transfer_blocked" if saw_disallowed else "insufficient_balance"
                return {"ok": False, "reason": reason,
                        "detail": f"{dst} 资金缺口 ${deficit:.4f} 无法通过划转补足"}
        for dst, need in needs.items():
            need = max(0.0, float(need))
            if work.get(dst, 0.0) + 1e-8 < need:
                return {"ok": False, "reason": "insufficient_balance",
                        "detail": f"{dst} 余额 ${work.get(dst, 0.0):.4f} < 需要 ${need:.4f}"}
            work[dst] -= need
        return {
            "ok": True, "transfers": transfers, "transfer_fee_usd": fee_total,
            "transfer_delay_s": delay_max, "balances_after": work,
        }

    # ---------------- 快照状态更新 ----------------
    def _refresh_last_quotes(self, snap: dict) -> None:
        for ex, coins in (snap.get("quotes") or {}).items():
            for coin in coins:
                info = self._quote_info(ex, coin, snap)
                if info is not None:
                    self.last_quotes[(ex, coin)] = info

    def _append_spread_history(self, snap: dict, t: float) -> None:
        coins: set[str] = set()
        for ex_map in (snap.get("quotes") or {}).values():
            coins.update(ex_map.keys())
        window_s = max(float(self.cfg.price_conv_window_h), 0.1) * 3600.0
        cutoff = t - window_s - 3600.0
        for coin in coins:
            infos: dict[str, dict] = {}
            for ex in self._exchanges:
                info = self._quote_info(ex, coin, snap)
                if info is not None:
                    infos[ex] = info
            exs = sorted(infos)
            for i, long_ex in enumerate(exs):
                for short_ex in exs:
                    if long_ex == short_ex:
                        continue
                    gap = ((infos[short_ex]["bid"] - infos[long_ex]["ask"])
                           / infos[long_ex]["ask"] * 100.0)
                    if not math.isfinite(gap):
                        continue
                    key = (coin, long_ex, short_ex)
                    series = self.spread_history.setdefault(key, [])
                    series.append((t, gap))
                    if len(series) > 2 and series[0][0] < cutoff:
                        self.spread_history[key] = [x for x in series if x[0] >= cutoff]

    def _apply_funding_snapshot(self, snap: dict, t: float) -> None:
        updates: dict[tuple[str, str], dict] = {}
        for ex, coins in (snap.get("funding") or {}).items():
            for coin, f in (coins or {}).items():
                if isinstance(f, dict):
                    updates[(ex, coin)] = f
        # 兼容写在 quote 内的资金费字段
        for ex, coins in (snap.get("quotes") or {}).items():
            for coin, q in (coins or {}).items():
                if not isinstance(q, dict):
                    continue
                key = (ex, coin)
                nested = q.get("funding")
                if key not in updates and isinstance(nested, dict):
                    updates[key] = nested
                elif key not in updates and any(
                        k in q for k in ("funding_rate_pct", "funding_rate_8h_pct")):
                    f = {}
                    if "funding_rate_pct" in q:
                        f["rate_pct"] = q["funding_rate_pct"]
                    if "funding_rate_8h_pct" in q:
                        f["rate_8h_pct"] = q["funding_rate_8h_pct"]
                    if "funding_interval_h" in q:
                        f["interval_h"] = q["funding_interval_h"]
                    if "next_funding_ts" in q:
                        f["next_ts"] = q["next_funding_ts"]
                    updates[key] = f
        for (ex, coin), f in updates.items():
            old = self.funding_state.get((ex, coin))
            iv = _finite(f.get("interval_h", f.get("funding_interval_h",
                                                   old["interval_h"] if old else 8.0)), 8.0)
            if iv <= 0:
                iv = 8.0
            if f.get("rate_pct") is not None:
                rate_pct = _finite(f.get("rate_pct"), old["rate_pct"] if old else 0.0)
            elif f.get("rate_8h_pct") is not None:
                rate_pct = _finite(f.get("rate_8h_pct"), 0.0) * iv / 8.0
            elif old is not None:
                rate_pct = old["rate_pct"]
            else:
                continue
            rate_8h = rate_pct * 8.0 / iv
            raw_next = f.get("next_ts", f.get("next_funding_ts"))
            if raw_next is not None:
                next_ts = _finite(raw_next, 0.0)
            elif old is not None:
                next_ts = old["next_ts"]
            else:
                next_ts = 0.0
            if next_ts <= 0:
                next_ts = t + iv * 3600.0
            elif next_ts <= t + 1e-9:
                steps = int(math.floor((t - next_ts) / (iv * 3600.0))) + 1
                next_ts += max(1, steps) * iv * 3600.0
            self.funding_state[(ex, coin)] = {
                "rate_pct": rate_pct, "rate_8h_pct": rate_8h, "interval_h": iv,
                "next_ts": next_ts, "updated_ts": t, "exchange": ex, "coin": coin,
            }

    def _apply_snapshot_state(self, snap: dict, t: float) -> None:
        if "transfers" in snap:
            self.transfer_rules.update(snap["transfers"])
        self._apply_funding_snapshot(snap, t)
        self._append_spread_history(snap, t)

    # ---------------- 资金费逐笔结算 ----------------
    def _settle_due(self, up_to: float) -> None:
        pos = self.position
        if pos is None:
            return
        for side, ex, entry_price in (
                ("long", pos.long_ex, pos.entry_exec_long),
                ("short", pos.short_ex, pos.entry_exec_short)):
            st = self.funding_state.get((ex, pos.coin))
            if st is None:
                continue
            iv_s = max(float(st["interval_h"]), 1e-6) * 3600.0
            guard = 0
            while st["next_ts"] <= up_to + 1e-9 and guard < 1000:
                settle_ts = float(st["next_ts"])
                if settle_ts > pos.entry_ts + 1e-9 and pos.qty > 1e-12:
                    last = self._last_quote_info(ex, pos.coin)
                    mark = last["mid"] if last is not None else float(entry_price)
                    notional = pos.qty * mark
                    sign = -1.0 if side == "long" else 1.0
                    amount = sign * (float(st["rate_pct"]) / 100.0) * notional
                    self.balances[ex] = self.balances.get(ex, 0.0) + amount
                    pos.funding_usd += amount
                    if amount >= 0:
                        pos.funding_income_usd += amount
                    else:
                        pos.funding_expense_usd += -amount
                    event = {
                        "ts": settle_ts, "exchange": ex, "coin": pos.coin, "side": side,
                        "rate_pct": float(st["rate_pct"]),
                        "rate_8h_pct": float(st["rate_8h_pct"]),
                        "interval_h": float(st["interval_h"]),
                        "mark_price": mark, "qty": pos.qty, "notional_usd": notional,
                        "amount_usd": amount, "kind": "income" if amount >= 0 else "expense",
                        "source": "backtest_scheduled",
                    }
                    pos.funding_events.append(event)
                st["next_ts"] = settle_ts + iv_s
                guard += 1

    # ---------------- 价差收敛估计（仅过去窗口） ----------------
    def _estimate_convergence(self, key: tuple[str, str, str], current_gap: float,
                              now: float, gap_8h: float, roundtrip_cost_pct: float) -> dict:
        cfg = self.cfg
        fail = {"ok": False, "speed_pct_h": None, "hours": None, "median_speed_pct_h": None,
                "std_speed_pct_h": None, "narrow_freq_pct": None,
                "max_adverse_expansion_pct": None, "samples": 0, "bars": 0,
                "reliability": "", "note": ""}
        if current_gap <= 0:
            fail["note"] = "当前价差 ≤ 0，无法估计收敛"
            return fail
        window_s = max(float(cfg.price_conv_window_h), 0.1) * 3600.0
        all_series = self.spread_history.get(key, [])
        series = [(ts, g) for ts, g in all_series if now - window_s - 1e-9 <= ts <= now + 1e-9]
        fail["bars"] = len(series)
        if len(series) < max(1, int(cfg.price_conv_min_bars)):
            fail["note"] = (f"{cfg.price_conv_window_h:g}h 内快照样本不足"
                            f"（{len(series)} < {int(cfg.price_conv_min_bars)}）")
            return fail
        last_sp = float(series[-1][1])
        if last_sp <= 0:
            fail["note"] = f"历史最新价差 {last_sp:+.3f}% ≤ 0"
            return fail
        tol = max(float(cfg.price_sanity_tol_pct), float(cfg.price_sanity_ratio) * abs(current_gap))
        if abs(last_sp - current_gap) > tol + 1e-9:
            fail["note"] = (f"历史最新价差 {last_sp:+.3f}% 与当前 {current_gap:+.3f}% "
                            f"偏差超过容差 {tol:.3f}%")
            return fail
        anchor = max(float(cfg.price_level_floor_pct), float(cfg.price_level_ratio) * current_gap)
        samples: list[float] = []
        step_dts: list[float] = []
        for i in range(len(series) - 1):
            s0 = float(series[i][1])
            s1 = float(series[i + 1][1])
            dt_h = (float(series[i + 1][0]) - float(series[i][0])) / 3600.0
            if s0 >= anchor - 1e-12 and dt_h > 1e-9:
                samples.append((s0 - s1) / dt_h)
                step_dts.append(dt_h)
        n = len(samples)
        fail["samples"] = n
        if n < max(1, int(cfg.price_conv_min_samples)):
            fail["note"] = (f"{cfg.price_conv_window_h:g}h 内同档价差样本不足"
                            f"（{n} < {int(cfg.price_conv_min_samples)}，档位 ≥ {anchor:.3f}%）")
            return fail
        mean_speed = statistics.fmean(samples)
        median_speed = statistics.median(samples)
        std_speed = statistics.pstdev(samples) if n > 1 else 0.0
        freq = 100.0 * sum(1 for x in samples if x > 0) / max(n, 1)
        max_adverse = max(0.0, -min(samples))
        cv = (std_speed / abs(mean_speed)) if abs(mean_speed) > 1e-12 else float("inf")
        adverse_ratio = (max_adverse / current_gap) if current_gap > 0 else float("inf")
        score = 0
        score += 2 if n >= max(int(cfg.price_conv_min_samples) * 2, 12) else (
            1 if n >= int(cfg.price_conv_min_samples) else 0)
        score += 2 if freq >= 75.0 else (1 if freq >= float(cfg.price_min_freq_pct) else 0)
        score += 2 if cv <= 0.5 else (1 if cv <= 1.0 else 0)
        score += 2 if adverse_ratio <= 0.15 else (1 if adverse_ratio <= 0.35 else 0)
        grade = "高" if score >= 7 else ("中" if score >= 4 else "低")
        stats_fields = {
            "speed_pct_h": mean_speed, "median_speed_pct_h": median_speed,
            "std_speed_pct_h": std_speed, "narrow_freq_pct": freq,
            "max_adverse_expansion_pct": max_adverse, "samples": n,
            "bars": len(series), "reliability": grade,
        }
        note_tail = (f"同档样本 {n}，缩小频率 {freq:.0f}%，均速 {mean_speed:+.3f}%/h，"
                     f"中位速度 {median_speed:+.3f}%/h，σ={std_speed:.3f}%/h，"
                     f"最大不利扩张 {max_adverse:.3f}%，可靠性{grade}（{score}/8）")
        if mean_speed <= 0:
            out = dict(fail, **stats_fields)
            out["note"] = "无收敛趋势（均速 ≤ 0）；" + note_tail
            return out
        if freq < float(cfg.price_min_freq_pct) - 1e-9:
            out = dict(fail, **stats_fields)
            out["note"] = (f"缩小频率 {freq:.0f}% < 下限 {cfg.price_min_freq_pct:g}%；"
                           + note_tail)
            return out
        hours = current_gap / mean_speed
        if not math.isfinite(hours) or hours <= 0:
            out = dict(fail, **stats_fields)
            out["note"] = "预计收敛时间无效；" + note_tail
            return out
        net = (current_gap * float(cfg.price_haircut)
               + gap_8h * hours / 8.0 - roundtrip_cost_pct)
        t_low = (current_gap / (mean_speed + std_speed)
                 if mean_speed + std_speed > 1e-12 else None)
        if std_speed <= 1e-12:
            t_high = hours
        elif mean_speed - std_speed > 1e-12:
            t_high = current_gap / (mean_speed - std_speed)
        else:
            t_high = None
        out = {
            "ok": True, "hours": hours, "expected_net_pct": net,
            "annualized_net_pct": net / hours * 24.0 * 365.0,
            "t_low_h": t_low, "t_high_h": t_high,
            "note": f"{cfg.price_conv_window_h:g}h 预计 {hours:.2f}h 收敛；" + note_tail,
        }
        out.update(stats_fields)
        return out

    # ---------------- 候选评估 ----------------
    def _evaluate_candidates(self, snap: dict, t: float) -> list[Candidate]:
        cfg = self.cfg
        quotes = snap.get("quotes") or {}
        coins: set[str] = set()
        for ex_map in quotes.values():
            coins.update(ex_map.keys())
        slip = float(cfg.slippage_bps) / 10000.0
        horizon = max(float(cfg.horizon_h), 1e-9)
        out: list[Candidate] = []
        for coin in sorted(coins):
            infos: dict[str, dict] = {}
            for ex in self._exchanges:
                info = self._quote_info(ex, coin, snap)
                if info is not None:
                    infos[ex] = info
            exs = sorted(infos)
            for long_ex in exs:
                for short_ex in exs:
                    if long_ex == short_ex:
                        continue
                    li, si = infos[long_ex], infos[short_ex]
                    ls = self.funding_state.get((long_ex, coin))
                    ss = self.funding_state.get((short_ex, coin))
                    if ls is None or ss is None:
                        continue
                    fee_l = float(li["fee_bps"])
                    fee_s = float(si["fee_bps"])
                    trade_cost = (fee_l + fee_s) / 100.0 + 2.0 * cfg.slippage_bps / 100.0
                    roundtrip = 2.0 * trade_cost
                    gap_8h = float(ss["rate_8h_pct"]) - float(ls["rate_8h_pct"])
                    price_gap = (si["bid"] - li["ask"]) / li["ask"] * 100.0
                    self.candidate_stats["evaluated"] += 1

                    # --- 资费候选（原有资金费资格门槛保持不变；新策略仅将基差加入收益排序/轮换） ---
                    expected_f_funding = gap_8h * horizon / 8.0 - roundtrip
                    annual_f_funding = expected_f_funding / horizon * 24.0 * 365.0
                    basis_sig = self._basis_signal(
                        snap, coin, long_ex, short_ex, t,
                        long_symbol=li["symbol"], short_symbol=si["symbol"],
                    )
                    basis_applied = float(basis_sig.get("applied_pct") or 0.0)
                    expected_f = expected_f_funding + basis_applied
                    annual_f = expected_f / horizon * 24.0 * 365.0
                    reasons_f: list[str] = []
                    if gap_8h < float(cfg.min_gap_8h_pct) - 1e-12:
                        reasons_f.append(f"费率差 {gap_8h:+.4f}% < 下限 {cfg.min_gap_8h_pct:g}%")
                    if expected_f_funding <= 0:
                        reasons_f.append(f"预期净收益 {expected_f_funding:+.4f}% ≤ 0")
                    if annual_f_funding < float(cfg.min_apr_pct) - 1e-9:
                        reasons_f.append(f"年化净收益 {annual_f_funding:.1f}% < 下限 {cfg.min_apr_pct:g}%")
                    fc = Candidate(
                        coin=coin, long_ex=long_ex, short_ex=short_ex,
                        long_symbol=li["symbol"], short_symbol=si["symbol"], mode="funding",
                        price_gap_pct=price_gap, gap_8h_pct=gap_8h,
                        long_rate_pct=float(ls["rate_pct"]), short_rate_pct=float(ss["rate_pct"]),
                        long_rate_8h_pct=float(ls["rate_8h_pct"]),
                        short_rate_8h_pct=float(ss["rate_8h_pct"]),
                        long_interval_h=float(ls["interval_h"]),
                        short_interval_h=float(ss["interval_h"]),
                        long_next_ts=float(ls["next_ts"]), short_next_ts=float(ss["next_ts"]),
                        expected_net_pct=expected_f, annualized_net_pct=annual_f,
                        fee_bps_long=fee_l, fee_bps_short=fee_s,
                        trade_cost_pct=trade_cost, roundtrip_cost_pct=roundtrip,
                        qualifies=not reasons_f, reject_reasons=reasons_f,
                        basis_raw_pct=basis_sig.get("raw_pct"),
                        basis_adjusted_pct=basis_sig.get("adjusted_pct"),
                        basis_applied_pct=basis_applied,
                        basis_signal=basis_sig,
                    )
                    self.candidate_stats["funding_candidates"] += 1
                    if fc.qualifies:
                        self.candidate_stats["funding_qualified"] += 1
                    out.append(fc)

                    # --- 价差候选（仅过去 4h 快照估计收敛，不使用未来数据） ---
                    key = (coin, long_ex, short_ex)
                    conv = self._estimate_convergence(key, price_gap, t, gap_8h, roundtrip)
                    reasons_p: list[str] = []
                    if price_gap <= 0:
                        reasons_p.append(f"可执行价差 {price_gap:+.4f}% ≤ 0")
                    if not conv["ok"]:
                        reasons_p.append(f"收敛校验未通过：{conv['note']}")
                        expected_p = float("-inf")
                        annual_p = float("-inf")
                    else:
                        expected_p = float(conv["expected_net_pct"])
                        annual_p = float(conv["annualized_net_pct"])
                        if expected_p <= 0:
                            reasons_p.append(f"预期净收益 {expected_p:+.4f}% ≤ 0")
                        if annual_p < float(cfg.min_apr_pct) - 1e-9:
                            reasons_p.append(f"年化净收益 {annual_p:.1f}% < 下限 {cfg.min_apr_pct:g}%")
                    pc = Candidate(
                        coin=coin, long_ex=long_ex, short_ex=short_ex,
                        long_symbol=li["symbol"], short_symbol=si["symbol"], mode="price",
                        price_gap_pct=price_gap, gap_8h_pct=gap_8h,
                        long_rate_pct=float(ls["rate_pct"]), short_rate_pct=float(ss["rate_pct"]),
                        long_rate_8h_pct=float(ls["rate_8h_pct"]),
                        short_rate_8h_pct=float(ss["rate_8h_pct"]),
                        long_interval_h=float(ls["interval_h"]),
                        short_interval_h=float(ss["interval_h"]),
                        long_next_ts=float(ls["next_ts"]), short_next_ts=float(ss["next_ts"]),
                        expected_net_pct=expected_p, annualized_net_pct=annual_p,
                        fee_bps_long=fee_l, fee_bps_short=fee_s,
                        trade_cost_pct=trade_cost, roundtrip_cost_pct=roundtrip,
                        conv_ok=bool(conv["ok"]),
                        conv_speed_pct_h=conv.get("speed_pct_h"),
                        conv_hours=conv.get("hours"),
                        conv_freq_pct=conv.get("narrow_freq_pct"),
                        conv_reliability=conv.get("reliability") or "",
                        conv_note=conv.get("note") or "",
                        qualifies=not reasons_p, reject_reasons=reasons_p,
                    )
                    self.candidate_stats["price_candidates"] += 1
                    if pc.qualifies:
                        self.candidate_stats["price_qualified"] += 1
                    out.append(pc)
        return out

    # ---------------- 策略选择 ----------------
    @staticmethod
    def _rank_entry(cands: list[Candidate]) -> list[Candidate]:
        return sorted(cands, key=lambda c: (c.annualized_net_pct, c.expected_net_pct,
                                            c.gap_8h_pct, c.coin), reverse=True)

    def _select_entry_candidate(self, cands: list[Candidate]) -> Candidate | None:
        fund = self._rank_entry([c for c in cands if c.mode == "funding" and c.qualifies])
        price = self._rank_entry([c for c in cands if c.mode == "price" and c.qualifies])
        if self.strategy == "funding_only" or self.strategy in BASIS_STRATEGIES:
            return fund[0] if fund else None
        if self.strategy == "price_only":
            return price[0] if price else None
        if self.strategy == "funding_first_price_aux":
            return fund[0] if fund else (price[0] if price else None)
        pool = self._rank_entry(fund + price)
        return pool[0] if pool else None

    def _position_metrics(self, pos: Position, snap: dict) -> dict:
        ls = self.funding_state.get((pos.long_ex, pos.coin))
        ss = self.funding_state.get((pos.short_ex, pos.coin))
        long_rate_8h = float(ls["rate_8h_pct"]) if ls else float(pos.entry_long_rate_8h_pct)
        short_rate_8h = float(ss["rate_8h_pct"]) if ss else float(pos.entry_short_rate_8h_pct)
        gap_8h = short_rate_8h - long_rate_8h
        apr = gap_8h * 3.0 * 365.0
        ql = self._quote_info(pos.long_ex, pos.coin, snap)
        qs = self._quote_info(pos.short_ex, pos.coin, snap)
        spread = None
        if ql is not None and qs is not None:
            spread = (qs["bid"] - ql["ask"]) / ql["ask"] * 100.0
        return {
            "long_rate_8h_pct": long_rate_8h, "short_rate_8h_pct": short_rate_8h,
            "gap_8h_pct": gap_8h, "apr_pct": apr, "price_spread_pct": spread,
            "quotes_ok": ql is not None and qs is not None,
        }

    def _oneway_cost_pct(self, pos: Position) -> float:
        return ((pos.fee_bps_long + pos.fee_bps_short) / 100.0
                + 2.0 * float(self.cfg.slippage_bps) / 100.0)

    def _hold_window_usd(self, pos: Position, gap_8h: float, snap: dict | None = None,
                         t: float | None = None) -> float:
        hourly = gap_8h / 100.0 * pos.notional_usd() / 8.0
        out = hourly * float(self.cfg.horizon_h)
        if self._is_basis_strategy():
            ts = float(t if t is not None else (snap or {}).get("ts") or pos.entry_ts)
            sig = self._basis_signal(snap, pos.coin, pos.long_ex, pos.short_ex, ts,
                                     long_symbol=pos.long_symbol, short_symbol=pos.short_symbol)
            out += float(sig.get("applied_pct") or 0.0) / 100.0 * pos.notional_usd()
        return out

    def _switch_window_usd(self, pos: Position, cand: Candidate, pos_gap_8h: float,
                           snap: dict | None = None, t: float | None = None) -> float:
        h = float(self.cfg.horizon_h)
        notional = pos.notional_usd()
        if cand.mode == "price" and cand.conv_ok and cand.conv_hours and cand.conv_hours > 0:
            t = float(cand.conv_hours)
            net_t = float(cand.expected_net_pct)
            if not math.isfinite(net_t):
                return float("-inf")
            hold_hourly = pos_gap_8h / 100.0 * notional / 8.0
            if t <= h:
                return net_t / 100.0 * notional + hold_hourly * (h - t)
            spread = float(cand.price_gap_pct or 0.0) * float(self.cfg.price_haircut) * (h / t)
            carry = float(cand.gap_8h_pct) * h / 8.0
            net = spread + carry - float(cand.roundtrip_cost_pct)
            return net / 100.0 * notional if math.isfinite(net) else float("-inf")
        return float(cand.expected_net_pct) / 100.0 * notional

    def _rotate_advantage(self, pos: Position, cand: Candidate, pos_gap_8h: float,
                          snap: dict | None = None, t: float | None = None) -> dict | None:
        hold = self._hold_window_usd(pos, pos_gap_8h, snap=snap, t=t)
        sw = self._switch_window_usd(pos, cand, pos_gap_8h, snap=snap, t=t)
        if not math.isfinite(sw):
            return None
        adv = sw - hold
        min_adv = max(float(self.cfg.rotate_min_advantage_usd),
                      float(self.cfg.rotate_min_advantage_pct) / 100.0 * pos.notional_usd())
        return {
            "hold_window_usd": hold, "switch_window_usd": sw,
            "advantage_usd": adv, "min_advantage_usd": min_adv,
            "passes": bool(math.isfinite(adv) and adv > 1e-9 and adv + 1e-9 >= min_adv),
        }

    def _select_rotation(self, pos: Position, cands: list[Candidate], snap: dict,
                         t: float) -> tuple[Candidate, dict] | None:
        cfg = self.cfg
        metrics = self._position_metrics(pos, snap)
        gap = float(metrics["gap_8h_pct"])
        qualified = [c for c in cands if c.qualifies and c.pair_key != pos.pair_key]
        if not qualified:
            return None

        def ranked(pool: list[Candidate]) -> list[tuple[Candidate, dict]]:
            scored = []
            for c in pool:
                info = self._rotate_advantage(pos, c, gap, snap=snap, t=t)
                if info is not None:
                    scored.append((c, info))
            scored.sort(key=lambda x: (x[1]["advantage_usd"], x[0].annualized_net_pct, x[0].coin),
                        reverse=True)
            return scored

        fund_ranked = ranked([c for c in qualified if c.mode == "funding"])
        price_ranked = ranked([c for c in qualified if c.mode == "price"])
        choice_pool: list[tuple[Candidate, dict]] = []
        if self.strategy == "funding_only" or self.strategy in BASIS_STRATEGIES:
            choice_pool = fund_ranked
        elif self.strategy == "price_only":
            choice_pool = price_ranked
        elif self.strategy == "funding_first_price_aux":
            if pos.mode == "funding":
                choice_pool = fund_ranked
            else:
                if fund_ranked and fund_ranked[0][1]["passes"]:
                    choice_pool = fund_ranked
                else:
                    choice_pool = price_ranked
        else:
            choice_pool = ranked(qualified)
        if not choice_pool:
            return None
        cand, info = choice_pool[0]
        if not info["passes"]:
            return None
        return cand, info

    # ---------------- 入场资金计划 ----------------
    def _entry_plan(self, cand: Candidate, desired_qty: float, min_qty: float,
                    snap: dict, base_balances: dict[str, float] | None = None) -> dict:
        cfg = self.cfg
        li = self._quote_info(cand.long_ex, cand.coin, snap)
        si = self._quote_info(cand.short_ex, cand.coin, snap)
        if li is None or si is None:
            return {"ok": False, "reason": "data_missing", "detail": "盘口缺失或非法"}
        slip = float(cfg.slippage_bps) / 10000.0
        lev = float(cfg.leverage)
        base = self.balances if base_balances is None else base_balances

        def attempt(qty: float) -> dict:
            if qty <= 1e-12:
                return {"ok": False, "reason": "no_depth", "detail": "可成交数量为 0"}
            exec_long = li["ask"] * (1.0 + slip)
            exec_short = si["bid"] * (1.0 - slip)
            notional_l = qty * exec_long
            notional_s = qty * exec_short
            margin_l = notional_l / lev
            margin_s = notional_s / lev
            fee_l = notional_l * li["fee_bps"] / 10000.0
            fee_s = notional_s * si["fee_bps"] / 10000.0
            needs = {cand.long_ex: margin_l + fee_l, cand.short_ex: margin_s + fee_s}
            tr = self._simulate_transfers(needs, base)
            if not tr["ok"]:
                return tr
            return {
                "ok": True, "qty": qty, "exec_long": exec_long, "exec_short": exec_short,
                "ideal_long": li["ask"], "ideal_short": si["bid"],
                "notional_long": notional_l, "notional_short": notional_s,
                "margin_long": margin_l, "margin_short": margin_s,
                "entry_fee_long": fee_l, "entry_fee_short": fee_s,
                "fee_bps_long": li["fee_bps"], "fee_bps_short": si["fee_bps"],
                "transfers": tr["transfers"],
                "transfer_fee_usd": tr["transfer_fee_usd"],
                "transfer_delay_s": tr["transfer_delay_s"],
                "balances_after": tr["balances_after"],
            }

        res = attempt(desired_qty)
        if res["ok"]:
            return res
        if desired_qty <= min_qty + 1e-12:
            return res
        rmin = attempt(min_qty)
        if not rmin["ok"]:
            return rmin
        lo, hi, best = min_qty, desired_qty, rmin
        for _ in range(26):
            mid = 0.5 * (lo + hi)
            r = attempt(mid)
            if r["ok"]:
                lo, best = mid, r
            else:
                hi = mid
        return best

    def _entry_quote_plan(self, cand: Candidate, snap: dict,
                          base_balances: dict[str, float] | None = None) -> dict:
        cfg = self.cfg
        li = self._quote_info(cand.long_ex, cand.coin, snap)
        si = self._quote_info(cand.short_ex, cand.coin, snap)
        if li is None or si is None:
            return {"ok": False, "reason": "data_missing", "detail": "盘口缺失或非法"}
        slip = float(cfg.slippage_bps) / 10000.0
        target_notional = cfg.target_notional_per_leg_usd()
        exec_long = li["ask"] * (1.0 + slip)
        exec_short = si["bid"] * (1.0 - slip)
        target_qty = min(target_notional / exec_long, target_notional / exec_short)
        if target_qty <= 1e-12:
            return {"ok": False, "reason": "no_depth", "detail": "目标数量无效"}
        cap_long_base = li["ask_cap_usd"] / exec_long if exec_long > 0 else 0.0
        cap_short_base = si["bid_cap_usd"] / exec_short if exec_short > 0 else 0.0
        desired = min(target_qty, cap_long_base, cap_short_base)
        min_qty = float(cfg.min_fill_ratio) * target_qty
        if desired + 1e-12 < min_qty:
            return {
                "ok": False, "reason": "no_depth",
                "detail": (f"盘口可成交 {desired:.6f} 基础币 < 最小成交比例 "
                           f"{cfg.min_fill_ratio:g}×{target_qty:.6f}"),
            }
        plan = self._entry_plan(cand, desired, min_qty, snap, base_balances)
        if not plan.get("ok"):
            return plan
        plan["target_qty"] = target_qty
        plan["fill_ratio"] = plan["qty"] / target_qty if target_qty > 0 else 0.0
        return plan

    # ---------------- 持仓状态辅助 ----------------
    def _post_close_preview_balances(self, pos: Position, snap: dict) -> dict[str, float]:
        """轮换前置预检：估算平掉旧仓后各交易所可用余额（不改变真实账本）。"""
        bal = dict(self.balances)
        bal[pos.long_ex] = bal.get(pos.long_ex, 0.0) + pos.margin_long
        bal[pos.short_ex] = bal.get(pos.short_ex, 0.0) + pos.margin_short
        li = self._quote_info(pos.long_ex, pos.coin, snap)
        si = self._quote_info(pos.short_ex, pos.coin, snap)
        if li is not None and si is not None and pos.qty > 1e-12:
            slip = float(self.cfg.slippage_bps) / 10000.0
            exit_long = li["bid"] * (1.0 - slip)
            exit_short = si["ask"] * (1.0 + slip)
            pnl_long = (exit_long - pos.entry_exec_long) * pos.qty
            pnl_short = (pos.entry_exec_short - exit_short) * pos.qty
            fee_long = pos.qty * exit_long * pos.fee_bps_long / 10000.0
            fee_short = pos.qty * exit_short * pos.fee_bps_short / 10000.0
            bal[pos.long_ex] = bal.get(pos.long_ex, 0.0) + pnl_long - fee_long
            bal[pos.short_ex] = bal.get(pos.short_ex, 0.0) + pnl_short - fee_short
        return bal

    def _record_block(self, reason: str) -> None:
        key = reason if reason in self.blocked else "data_missing"
        self.blocked[key] = self.blocked.get(key, 0) + 1

    # ---------------- 决策 ----------------
    def _decide(self, snap: dict, t: float) -> bool:
        if self.pending_entry is not None or self.pending_close is not None:
            return False
        if self.position is not None:
            return self._decide_open_position(snap, t)
        return self._decide_flat(snap, t)

    def _decide_flat(self, snap: dict, t: float) -> bool:
        cands = self._evaluate_candidates(snap, t)
        cand = self._select_entry_candidate(cands)
        if cand is None:
            return False
        day = _iso_date(t)
        if int(self.cfg.max_opens_per_day) > 0 and self.opens_by_day.get(day, 0) >= int(
                self.cfg.max_opens_per_day):
            self._record_block("max_opens_per_day")
            return False
        plan = self._entry_quote_plan(cand, snap)
        if not plan.get("ok"):
            self._record_block(str(plan.get("reason") or "data_missing"))
            return False
        delay = float(plan["transfer_delay_s"])
        due = t + float(self.cfg.latency_s) + delay
        self.pending_entry = PendingEntry(
            candidate=cand, decision_ts=t, due_ts=due, is_rotation=False,
            open_reason="entry", rotation_record=None)
        return True

    def _forced_exit_reason(self, pos: Position, metrics: dict) -> str | None:
        cfg = self.cfg
        gap = float(metrics["gap_8h_pct"])
        apr = float(metrics["apr_pct"])
        if pos.mode == "funding":
            exit_cost = self._oneway_cost_pct(pos)
            fwd = gap * float(cfg.horizon_h) / 8.0 - exit_cost
            if gap <= 0 or apr < float(cfg.exit_min_apr_pct) or fwd <= 0:
                return (f"资费优势消失(gap {gap:+.4f}%/8h，APR {apr:.1f}%，"
                        f"未来{cfg.horizon_h:g}h扣平仓成本净收益 {fwd:+.3f}%)")
            return None
        # 价差仓：先看资费逻辑是否破坏
        spread = metrics.get("price_spread_pct")
        entry_gap_8h = float(pos.entry_gap_8h_pct)
        if entry_gap_8h <= 0:
            floor_gap = min(entry_gap_8h, 0.0) - float(cfg.price_neg_carry_worsen_pct)
            if gap < floor_gap - 1e-9:
                return (f"价差仓负资费恶化(gap {gap:+.4f}%/8h < "
                        f"{floor_gap:+.4f}%)")
        else:
            if gap <= 0:
                return f"价差仓资费逻辑失效(gap {gap:+.4f}%/8h ≤ 0)"
            if float(cfg.price_exit_min_apr_pct) > 0 and apr < float(cfg.price_exit_min_apr_pct):
                return (f"价差仓资费 APR {apr:.1f}% < "
                        f"{cfg.price_exit_min_apr_pct:g}%")
        if spread is not None and spread <= float(cfg.price_take_profit_pct) + 1e-9:
            return (f"价差已收敛(当前可执行价差 {spread:+.4f}% ≤ "
                    f"{cfg.price_take_profit_pct:g}%)")
        return None

    def _decide_open_position(self, snap: dict, t: float) -> bool:
        pos = self.position
        assert pos is not None
        cfg = self.cfg
        metrics = self._position_metrics(pos, snap)
        forced = self._forced_exit_reason(pos, metrics)
        if forced is not None:
            due = t + float(cfg.latency_s)
            self.pending_close = PendingClose(
                position_id=pos.id, decision_ts=t, due_ts=due, reason=forced,
                rotation_target=None, rotation_record=None, rotation_reason="")
            return True
        if t - pos.entry_ts + 1e-9 < float(cfg.min_hold_s):
            return False
        cands = self._evaluate_candidates(snap, t)
        choice = self._select_rotation(pos, cands, snap, t)
        if choice is None:
            return False
        cand, adv = choice
        day = _iso_date(t)
        if int(cfg.max_opens_per_day) > 0 and self.opens_by_day.get(day, 0) >= int(
                cfg.max_opens_per_day):
            self._record_block("max_opens_per_day")
            return False
        preview_bal = self._post_close_preview_balances(pos, snap)
        pre = self._entry_quote_plan(cand, snap, preview_bal)
        if not pre.get("ok"):
            self._record_block(str(pre.get("reason") or "data_missing"))
            return False
        self._rotation_seq += 1
        reason_txt = (
            f"共同{cfg.horizon_h:g}h窗口：切换净收益 ${adv['switch_window_usd']:+.4f} "
            f"- 继续持有 ${adv['hold_window_usd']:+.4f} = 增量 ${adv['advantage_usd']:+.4f} "
            f"(≥ 最小优势 ${adv['min_advantage_usd']:.4f})；"
            f"目标 {cand.coin} {cand.mode} {cand.long_ex}多/{cand.short_ex}空 "
            f"预期年化 {cand.annualized_net_pct:.1f}%")
        rec = {
            "rotation_id": f"ROT{self._rotation_seq:04d}",
            "ts": t, "from_trade_id": pos.id, "from_coin": pos.coin,
            "from_mode": pos.mode, "from_long_exchange": pos.long_ex,
            "from_short_exchange": pos.short_ex,
            "to_coin": cand.coin, "to_mode": cand.mode,
            "to_long_exchange": cand.long_ex, "to_short_exchange": cand.short_ex,
            "to_annualized_net_pct": cand.annualized_net_pct,
            "to_expected_net_pct": cand.expected_net_pct,
            "hold_window_usd": adv["hold_window_usd"],
            "switch_window_usd": adv["switch_window_usd"],
            "advantage_usd": adv["advantage_usd"],
            "min_advantage_usd": adv["min_advantage_usd"],
            "reason": reason_txt, "status": "closing_old",
            "new_trade_id": None, "old_closed_ts": None, "new_entry_ts": None,
            "entry_failure": None, "candidate": cand.to_dict(),
        }
        self.rotations.append(rec)
        pos.rotation_reason = reason_txt
        due = t + float(cfg.latency_s)
        self.pending_close = PendingClose(
            position_id=pos.id, decision_ts=t, due_ts=due, reason="rotation",
            rotation_target=cand, rotation_record=rec, rotation_reason=reason_txt)
        return True

    # ---------------- 订单执行 ----------------
    def _run_due_orders(self, snap: dict, t: float) -> bool:
        any_progress = False
        for _ in range(8):
            progress = False
            if self.pending_close is not None:
                if self.position is None:
                    self.pending_close = None
                    progress = True
                elif (self.pending_close.due_ts <= t + 1e-9
                      and self.pending_close.last_slice_ts != t):
                    if self._execute_close_slice(snap, t):
                        progress = True
            if self.pending_entry is not None and self.pending_entry.due_ts <= t + 1e-9:
                if self._execute_entry(snap, t):
                    progress = True
            if not progress:
                break
            any_progress = True
        return any_progress

    def _execute_entry(self, snap: dict, t: float) -> bool:
        pending = self.pending_entry
        assert pending is not None
        cand = pending.candidate
        li = self._quote_info(cand.long_ex, cand.coin, snap)
        si = self._quote_info(cand.short_ex, cand.coin, snap)
        if li is None or si is None:
            if t > pending.due_ts + float(self.cfg.order_timeout_s) + 1e-9:
                self._record_block("data_missing")
                self._fail_rotation(pending, "data_missing", "盘口缺失/非法直至超时")
                self.pending_entry = None
                return True
            return False
        day = _iso_date(t)
        if int(self.cfg.max_opens_per_day) > 0 and self.opens_by_day.get(day, 0) >= int(
                self.cfg.max_opens_per_day):
            self._record_block("max_opens_per_day")
            self._fail_rotation(pending, "max_opens_per_day", "达到单日开仓上限")
            self.pending_entry = None
            return True
        plan = self._entry_quote_plan(cand, snap)
        if not plan.get("ok"):
            reason = str(plan.get("reason") or "data_missing")
            self._record_block(reason)
            self._fail_rotation(pending, reason, str(plan.get("detail") or ""))
            self.pending_entry = None
            return True
        qty = float(plan["qty"])
        exec_long = float(plan["exec_long"])
        exec_short = float(plan["exec_short"])
        ideal_long = float(plan["ideal_long"])
        ideal_short = float(plan["ideal_short"])
        self.balances = dict(plan["balances_after"])
        self._trade_seq += 1
        pos_id = f"BT{self._trade_seq:04d}"
        ls = self.funding_state.get((cand.long_ex, cand.coin), {})
        ss = self.funding_state.get((cand.short_ex, cand.coin), {})
        long_rate_pct = float(ls.get("rate_pct", cand.long_rate_pct))
        short_rate_pct = float(ss.get("rate_pct", cand.short_rate_pct))
        long_rate_8h = float(ls.get("rate_8h_pct", cand.long_rate_8h_pct))
        short_rate_8h = float(ss.get("rate_8h_pct", cand.short_rate_8h_pct))
        gap_8h = short_rate_8h - long_rate_8h
        entry_price_gap = (ideal_short - ideal_long) / ideal_long * 100.0
        entry_exec_gap = (exec_short - exec_long) / exec_long * 100.0
        fill_ratio = float(plan.get("fill_ratio", 1.0))
        entry_fill = {
            "ts": t, "decision_ts": pending.decision_ts, "due_ts": pending.due_ts,
            "latency_s": t - pending.decision_ts, "reason": pending.open_reason,
            "target_qty": float(plan.get("target_qty", qty)),
            "filled_qty": qty, "fill_ratio": fill_ratio,
            "exec_price_long": exec_long, "exec_price_short": exec_short,
            "ideal_price_long": ideal_long, "ideal_price_short": ideal_short,
            "fee_long_usd": float(plan["entry_fee_long"]),
            "fee_short_usd": float(plan["entry_fee_short"]),
            "fee_bps_long": float(plan["fee_bps_long"]),
            "fee_bps_short": float(plan["fee_bps_short"]),
            "transfers": copy.deepcopy(plan["transfers"]),
            "transfer_fee_usd": float(plan["transfer_fee_usd"]),
            "transfer_delay_s": float(plan["transfer_delay_s"]),
            "partial_fill": fill_ratio < 1.0 - 1e-9,
        }
        pos = Position(
            id=pos_id, coin=cand.coin, mode=cand.mode,
            long_ex=cand.long_ex, short_ex=cand.short_ex,
            long_symbol=li["symbol"], short_symbol=si["symbol"],
            qty=qty, entry_qty_total=qty, entry_ts=t, entry_decision_ts=pending.decision_ts,
            entry_reason=pending.open_reason,
            margin_long=float(plan["margin_long"]), margin_short=float(plan["margin_short"]),
            entry_exec_long=exec_long, entry_exec_short=exec_short,
            entry_ideal_long=ideal_long, entry_ideal_short=ideal_short,
            entry_notional_long=float(plan["notional_long"]),
            entry_notional_short=float(plan["notional_short"]),
            fee_bps_long=float(plan["fee_bps_long"]), fee_bps_short=float(plan["fee_bps_short"]),
            entry_fee_long=float(plan["entry_fee_long"]),
            entry_fee_short=float(plan["entry_fee_short"]),
            entry_price_gap_pct=entry_price_gap, entry_exec_price_gap_pct=entry_exec_gap,
            entry_gap_8h_pct=gap_8h,
            entry_long_rate_pct=long_rate_pct, entry_short_rate_pct=short_rate_pct,
            entry_long_rate_8h_pct=long_rate_8h, entry_short_rate_8h_pct=short_rate_8h,
            entry_long_interval_h=float(ls.get("interval_h", cand.long_interval_h)),
            entry_short_interval_h=float(ss.get("interval_h", cand.short_interval_h)),
            entry_expected_net_pct=float(cand.expected_net_pct),
            entry_expected_annualized_pct=float(cand.annualized_net_pct),
            entry_candidate=cand.to_dict(), entry_fill_ratio=fill_ratio,
            transfer_fee_usd=float(plan["transfer_fee_usd"]),
            transfer_delay_s=float(plan["transfer_delay_s"]),
            transfers=copy.deepcopy(plan["transfers"]), entry_fill=entry_fill,
            rotation_record=pending.rotation_record,
            entry_regime=str(snap.get("market_regime") or ""),
            entry_basis_signal=copy.deepcopy(cand.basis_signal),
        )
        self.position = pos
        self.opens_by_day[day] = self.opens_by_day.get(day, 0) + 1
        if pending.rotation_record is not None:
            pending.rotation_record["status"] = "entered"
            pending.rotation_record["new_trade_id"] = pos.id
            pending.rotation_record["new_entry_ts"] = t
        self.pending_entry = None
        return True

    def _fail_rotation(self, pending: PendingEntry | None, reason: str, detail: str) -> None:
        if pending is None or pending.rotation_record is None:
            return
        rec = pending.rotation_record
        rec["status"] = "entry_failed_after_close"
        rec["entry_failure"] = {"reason": reason, "detail": detail}

    def _execute_close_slice(self, snap: dict, t: float, *, forced_full: bool = False,
                             reason_override: str | None = None) -> bool:
        pending = self.pending_close
        pos = self.position
        if pos is None:
            if pending is not None:
                self.pending_close = None
            return True
        li = self._quote_info(pos.long_ex, pos.coin, snap)
        si = self._quote_info(pos.short_ex, pos.coin, snap)
        price_source = "snapshot"
        if li is None:
            li = self._last_quote_info(pos.long_ex, pos.coin)
            price_source = "last_known"
        if si is None:
            si = self._last_quote_info(pos.short_ex, pos.coin)
            price_source = "last_known"
        if li is None or si is None:
            if forced_full:
                # 最后兜底：按入场执行价强制平仓（数据完全缺失时仍保证账本闭合）
                li = {"bid": pos.entry_ideal_long, "ask": pos.entry_ideal_long,
                      "bid_cap_usd": float("inf"), "ask_cap_usd": float("inf")}
                si = {"bid": pos.entry_ideal_short, "ask": pos.entry_ideal_short,
                      "bid_cap_usd": float("inf"), "ask_cap_usd": float("inf")}
                price_source = "entry_fallback"
            else:
                return False
        slip = float(self.cfg.slippage_bps) / 10000.0
        exit_long = li["bid"] * (1.0 - slip)
        exit_short = si["ask"] * (1.0 + slip)
        ideal_exit_long = li["bid"]
        ideal_exit_short = si["ask"]
        if forced_full:
            q_slice = pos.qty
        else:
            cap_long = (li["bid_cap_usd"] / exit_long
                        if math.isfinite(li["bid_cap_usd"]) and exit_long > 0 else pos.qty)
            cap_short = (si["ask_cap_usd"] / exit_short
                         if math.isfinite(si["ask_cap_usd"]) and exit_short > 0 else pos.qty)
            q_slice = min(pos.qty, cap_long, cap_short)
            if q_slice <= 1e-12:
                return False
        q_before = pos.qty
        q_slice = min(q_slice, q_before)
        is_final = forced_full or (q_before - q_slice <= max(1e-12, pos.entry_qty_total * 1e-9))
        if is_final:
            q_slice = q_before
        frac = q_slice / q_before if q_before > 0 else 0.0
        pnl_long = (exit_long - pos.entry_exec_long) * q_slice
        pnl_short = (pos.entry_exec_short - exit_short) * q_slice
        actual_pnl = pnl_long + pnl_short
        ideal_pnl_long = (ideal_exit_long - pos.entry_ideal_long) * q_slice
        ideal_pnl_short = (pos.entry_ideal_short - ideal_exit_short) * q_slice
        ideal_pnl = ideal_pnl_long + ideal_pnl_short
        fee_long = q_slice * exit_long * pos.fee_bps_long / 10000.0
        fee_short = q_slice * exit_short * pos.fee_bps_short / 10000.0
        margin_ret_long = pos.margin_long if is_final else pos.margin_long * frac
        margin_ret_short = pos.margin_short if is_final else pos.margin_short * frac
        pos.margin_long -= margin_ret_long
        pos.margin_short -= margin_ret_short
        pos.qty = 0.0 if is_final else q_before - q_slice
        self.balances[pos.long_ex] = (self.balances.get(pos.long_ex, 0.0)
                                      + margin_ret_long + pnl_long - fee_long)
        self.balances[pos.short_ex] = (self.balances.get(pos.short_ex, 0.0)
                                       + margin_ret_short + pnl_short - fee_short)
        pos.realized_pnl += actual_pnl
        pos.ideal_pnl += ideal_pnl
        pos.exit_fee_long += fee_long
        pos.exit_fee_short += fee_short
        reason = reason_override or (pending.reason if pending is not None else "close")
        fill = {
            "ts": t, "decision_ts": pending.decision_ts if pending is not None else t,
            "filled_qty": q_slice, "remaining_qty": pos.qty,
            "exec_price_long": exit_long, "exec_price_short": exit_short,
            "ideal_price_long": ideal_exit_long, "ideal_price_short": ideal_exit_short,
            "fee_long_usd": fee_long, "fee_short_usd": fee_short,
            "price_pnl_usd": actual_pnl, "ideal_pnl_usd": ideal_pnl,
            "slippage_cost_usd": actual_pnl - ideal_pnl,
            "forced": forced_full, "reason": reason, "price_source": price_source,
        }
        pos.exit_fills.append(fill)
        pos.exit_reason = reason
        if pending is not None:
            pending.last_slice_ts = t
        if not is_final:
            return True
        # 完整平仓：生成交易记录
        self.pending_close = None
        rotation_target = pending.rotation_target if pending is not None else None
        rotation_record = pending.rotation_record if pending is not None else None
        if rotation_record is not None:
            rotation_record["old_closed_ts"] = t
            pos.rotation_record = rotation_record
        pos.closed_ts = t
        trade = self._build_trade_record(pos, reason)
        self.trades.append(trade)
        if rotation_target is not None:
            due = t + float(self.cfg.latency_s)
            self.pending_entry = PendingEntry(
                candidate=rotation_target, decision_ts=t, due_ts=due,
                is_rotation=True, open_reason="rotation", rotation_record=rotation_record)
            if rotation_record is not None:
                rotation_record["status"] = "entry_pending"
        self.position = None
        return True

    def _build_trade_record(self, pos: Position, exit_reason: str) -> dict:
        entry_fees = pos.entry_fee_long + pos.entry_fee_short
        exit_fees = pos.exit_fee_long + pos.exit_fee_short
        fee_total = entry_fees + exit_fees
        final_net = pos.realized_pnl + pos.funding_usd - fee_total - pos.transfer_fee_usd
        basis_pnl = pos.ideal_pnl
        slippage_cost = pos.realized_pnl - pos.ideal_pnl
        notional = pos.notional_usd()
        hold_h = max(0.0, float(pos.closed_ts or pos.entry_ts) - pos.entry_ts) / 3600.0
        entry_fill_qty = pos.entry_qty_total
        exit_qty = sum(float(f.get("filled_qty", 0.0)) for f in pos.exit_fills)
        exit_wavg_long = (sum(float(f["exec_price_long"]) * float(f["filled_qty"])
                              for f in pos.exit_fills) / exit_qty) if exit_qty > 0 else None
        exit_wavg_short = (sum(float(f["exec_price_short"]) * float(f["filled_qty"])
                               for f in pos.exit_fills) / exit_qty) if exit_qty > 0 else None
        ideal_exit_long = (sum(float(f["ideal_price_long"]) * float(f["filled_qty"])
                               for f in pos.exit_fills) / exit_qty) if exit_qty > 0 else None
        ideal_exit_short = (sum(float(f["ideal_price_short"]) * float(f["filled_qty"])
                                for f in pos.exit_fills) / exit_qty) if exit_qty > 0 else None
        is_rotation = exit_reason == "rotation"
        entry_basis_pct = ((pos.entry_exec_long - pos.entry_exec_short) / pos.entry_exec_long * 100.0
                           if pos.entry_exec_long > 0 else None)
        exit_basis_pct = ((exit_wavg_long - exit_wavg_short) / exit_wavg_long * 100.0
                          if (exit_wavg_long and exit_wavg_short and exit_wavg_long > 0) else None)
        realized_basis_change_pct = ((exit_basis_pct - entry_basis_pct)
                                     if (entry_basis_pct is not None and exit_basis_pct is not None) else None)
        sig = pos.entry_basis_signal if isinstance(pos.entry_basis_signal, dict) else {}
        forecast_raw = _finite(sig.get("raw_pct"))
        forecast_adj = _finite(sig.get("adjusted_pct"))
        forecast_error = ((forecast_raw - realized_basis_change_pct)
                          if (forecast_raw is not None and realized_basis_change_pct is not None) else None)
        return {
            "trade_id": pos.id, "coin": pos.coin, "mode": pos.mode,
            "long_exchange": pos.long_ex, "short_exchange": pos.short_ex,
            "long_symbol": pos.long_symbol, "short_symbol": pos.short_symbol,
            "entry_reason": pos.entry_reason, "exit_reason": exit_reason,
            "rotation_reason": pos.rotation_reason if is_rotation else "",
            "decision_ts": pos.entry_decision_ts, "entry_ts": pos.entry_ts,
            "exit_ts": pos.closed_ts, "hold_hours": hold_h,
            "qty_base": entry_fill_qty, "exit_qty_base": exit_qty,
            "entry": {
                "exec_price_long": pos.entry_exec_long,
                "exec_price_short": pos.entry_exec_short,
                "ideal_price_long": pos.entry_ideal_long,
                "ideal_price_short": pos.entry_ideal_short,
                "notional_long_usd": pos.entry_notional_long,
                "notional_short_usd": pos.entry_notional_short,
                "notional_usd": notional,
                "margin_long_usd": pos.entry_notional_long / float(self.cfg.leverage),
                "margin_short_usd": pos.entry_notional_short / float(self.cfg.leverage),
                "fee_long_usd": pos.entry_fee_long, "fee_short_usd": pos.entry_fee_short,
                "fee_bps_long": pos.fee_bps_long, "fee_bps_short": pos.fee_bps_short,
                "fee_source": "taker_fee_bps",
                "price_gap_pct": pos.entry_price_gap_pct,
                "exec_price_gap_pct": pos.entry_exec_price_gap_pct,
                "gap_8h_pct": pos.entry_gap_8h_pct,
                "long_rate_pct": pos.entry_long_rate_pct,
                "short_rate_pct": pos.entry_short_rate_pct,
                "long_rate_8h_pct": pos.entry_long_rate_8h_pct,
                "short_rate_8h_pct": pos.entry_short_rate_8h_pct,
                "long_interval_h": pos.entry_long_interval_h,
                "short_interval_h": pos.entry_short_interval_h,
                "fill_ratio": pos.entry_fill_ratio,
                "fill": copy.deepcopy(pos.entry_fill),
                "expected_return_at_entry_pct": pos.entry_expected_net_pct,
                "expected_annualized_at_entry_pct": pos.entry_expected_annualized_pct,
                "expected_net_usd_at_entry": pos.entry_expected_net_pct / 100.0 * notional,
                "candidate": copy.deepcopy(pos.entry_candidate),
            },
            "exit": {
                "exec_price_long": exit_wavg_long, "exec_price_short": exit_wavg_short,
                "ideal_price_long": ideal_exit_long, "ideal_price_short": ideal_exit_short,
                "fee_long_usd": pos.exit_fee_long, "fee_short_usd": pos.exit_fee_short,
                "fill_count": len(pos.exit_fills),
                "fills": copy.deepcopy(pos.exit_fills),
            },
            "fees": {
                "entry_usd": entry_fees, "exit_usd": exit_fees, "total_usd": fee_total,
                "source": "taker_fee_bps",
            },
            "funding": {
                "net_usd": pos.funding_usd,
                "income_usd": pos.funding_income_usd,
                "expense_usd": pos.funding_expense_usd,
                "count": len(pos.funding_events),
                "settlements": copy.deepcopy(pos.funding_events),
                "source": "backtest_scheduled_known_rate_at_settlement",
            },
            "price_pnl": {
                "actual_usd": pos.realized_pnl,
                "basis_pnl_usd": basis_pnl,
                "slippage_cost_usd": slippage_cost,
            },
            "transfer": {
                "fees_usd": pos.transfer_fee_usd,
                "delay_s": pos.transfer_delay_s,
                "transfers": copy.deepcopy(pos.transfers),
            },
            "rotation_expected_advantage_usd": (
                (pos.rotation_record or {}).get("advantage_usd") if is_rotation else None),
            "market_regime": pos.entry_regime or "all",
            "basis_signal_at_entry": copy.deepcopy(sig),
            "basis_forecast_raw_pct": forecast_raw,
            "basis_forecast_adjusted_pct": forecast_adj,
            "basis_realized_change_pct": realized_basis_change_pct,
            "basis_forecast_error_pct": forecast_error,
            "final_net_usd": final_net,
            "final_net_pct_on_notional": (final_net / notional * 100.0) if notional > 1e-12 else None,
            "attribution": {
                "basis_pnl_usd": basis_pnl,
                "slippage_cost_usd": slippage_cost,
                "funding_usd": pos.funding_usd,
                "fees_usd": fee_total,
                "transfer_fees_usd": pos.transfer_fee_usd,
                "net_usd": final_net,
            },
        }

    # ---------------- 权益曲线 / 结束处理 ----------------
    def _record_equity(self, snap: dict, t: float) -> None:
        eq = sum(self.balances.values())
        deployed_margin = 0.0
        in_pos = self.position is not None
        if self.position is not None:
            pos = self.position
            deployed_margin = pos.margin_long + pos.margin_short
            eq += deployed_margin
            li = self._quote_info(pos.long_ex, pos.coin, snap) or self._last_quote_info(
                pos.long_ex, pos.coin)
            si = self._quote_info(pos.short_ex, pos.coin, snap) or self._last_quote_info(
                pos.short_ex, pos.coin)
            if li is not None and si is not None:
                slip = float(self.cfg.slippage_bps) / 10000.0
                exit_long = li["bid"] * (1.0 - slip)
                exit_short = si["ask"] * (1.0 + slip)
                pnl = ((exit_long - pos.entry_exec_long) * pos.qty
                       + (pos.entry_exec_short - exit_short) * pos.qty)
                exit_fee = (pos.qty * exit_long * pos.fee_bps_long / 10000.0
                            + pos.qty * exit_short * pos.fee_bps_short / 10000.0)
                eq += pnl - exit_fee
        self.equity_curve.append({
            "ts": t, "equity_usd": eq, "in_position": in_pos,
            "deployed_margin_usd": deployed_margin,
        })

    def _finalize(self, snap: dict) -> None:
        t = snap["ts"]
        if self.position is not None:
            # 回测结束强制平掉剩余仓位（全量成交，仍计滑点与手续费）
            if self.pending_close is None:
                self.pending_close = PendingClose(
                    position_id=self.position.id, decision_ts=t, due_ts=t,
                    reason="回测结束强制平仓", rotation_target=None, rotation_record=None)
            else:
                self.pending_close.reason = "回测结束强制平仓"
                self.pending_close.rotation_target = None
                self.pending_close.rotation_record = None
            self._execute_close_slice(snap, t, forced_full=True, reason_override="回测结束强制平仓")
            if self.position is not None:
                # 极端兜底（理论上不会发生）
                self._execute_close_slice(snap, t, forced_full=True, reason_override="回测结束强制平仓")
        if self.pending_entry is not None:
            self._record_block("unfilled_at_end")
            self._fail_rotation(self.pending_entry, "unfilled_at_end", "回测结束前未成交")
            self.pending_entry = None
        self.pending_close = None
        final_eq = sum(self.balances.values())
        self.equity_curve.append({
            "ts": t, "equity_usd": final_eq, "in_position": False, "deployed_margin_usd": 0.0,
        })

    def _summary(self) -> dict:
        cfg = self.cfg
        initial = float(cfg.initial_capital_usd)
        curve = self.equity_curve
        final_eq = float(curve[-1]["equity_usd"]) if curve else initial
        net = final_eq - initial
        realized = sum(float(t["final_net_usd"]) for t in self.trades)
        duration_h = max(0.0, (self.end_ts - self.start_ts) / 3600.0)
        net_ret_pct = net / initial * 100.0 if initial > 0 else 0.0
        annualized = (net_ret_pct * 24.0 * 365.0 / duration_h) if duration_h > 1e-9 else 0.0
        fees = sum(float(t["fees"]["total_usd"]) for t in self.trades)
        basis = sum(float(t["price_pnl"]["basis_pnl_usd"]) for t in self.trades)
        slippage = sum(float(t["price_pnl"]["slippage_cost_usd"]) for t in self.trades)
        price_actual = sum(float(t["price_pnl"]["actual_usd"]) for t in self.trades)
        funding = sum(float(t["funding"]["net_usd"]) for t in self.trades)
        funding_in = sum(float(t["funding"]["income_usd"]) for t in self.trades)
        funding_out = sum(float(t["funding"]["expense_usd"]) for t in self.trades)
        transfer_fees = sum(float(t["transfer"]["fees_usd"]) for t in self.trades)
        wins = sum(1 for t in self.trades if float(t["final_net_usd"]) > 0)
        win_rate = (wins / len(self.trades) * 100.0) if self.trades else 0.0
        avg_hold_h = (statistics.fmean([float(t["hold_hours"]) for t in self.trades])
                      if self.trades else 0.0)
        win_vals = [float(t["final_net_usd"]) for t in self.trades if float(t["final_net_usd"]) > 0]
        loss_vals = [float(t["final_net_usd"]) for t in self.trades if float(t["final_net_usd"]) < 0]
        gross_profit = sum(win_vals)
        gross_loss = sum(loss_vals)
        profit_loss_ratio = (gross_profit / abs(gross_loss)) if gross_loss < -1e-12 else None
        avg_win = statistics.fmean(win_vals) if win_vals else 0.0
        avg_loss = statistics.fmean(loss_vals) if loss_vals else 0.0
        err_vals = [float(t["basis_forecast_error_pct"]) for t in self.trades
                    if t.get("basis_forecast_error_pct") is not None]
        pred_err = {
            "count": len(err_vals),
            "mae_pct": _round_opt(statistics.fmean([abs(x) for x in err_vals]), 8) if err_vals else None,
            "rmse_pct": _round_opt(math.sqrt(statistics.fmean([x * x for x in err_vals])), 8) if err_vals else None,
            "bias_pct": _round_opt(statistics.fmean(err_vals), 8) if err_vals else None,
            "note": "entry raw forecast - realized basis change over holding period; strategy comparison only",
        }
        regimes: dict[str, dict] = {}
        for t in self.trades:
            rg = str(t.get("market_regime") or "all")
            d = regimes.setdefault(rg, {"trades": 0, "net_usd": 0.0, "funding_usd": 0.0,
                                        "basis_pnl_usd": 0.0, "fees_usd": 0.0, "wins": 0})
            net_t = float(t["final_net_usd"])
            d["trades"] += 1
            d["net_usd"] += net_t
            d["funding_usd"] += float(t["funding"]["net_usd"])
            d["basis_pnl_usd"] += float(t["price_pnl"]["basis_pnl_usd"])
            d["fees_usd"] += float(t["fees"]["total_usd"])
            if net_t > 0:
                d["wins"] += 1
        for d in regimes.values():
            d["win_rate_pct"] = round(d["wins"] / d["trades"] * 100.0, 4) if d["trades"] else 0.0
            for k in ("net_usd", "funding_usd", "basis_pnl_usd", "fees_usd"):
                d[k] = round(d[k], 6)
        # 最大回撤（含初始资金点）
        peak = initial
        max_dd = 0.0
        max_dd_pct = 0.0
        for pt in curve:
            eq = float(pt["equity_usd"])
            peak = max(peak, eq)
            dd = peak - eq
            if dd > max_dd:
                max_dd = dd
                max_dd_pct = dd / peak * 100.0 if peak > 0 else 0.0
        in_pos_points = [p for p in curve if p.get("in_position")]
        time_in_mkt = (len(in_pos_points) / len(curve) * 100.0) if curve else 0.0
        util_vals = []
        for p in curve:
            eq = float(p.get("equity_usd") or 0.0)
            if eq > 0 and float(p.get("deployed_margin_usd") or 0.0) > 0:
                util_vals.append(float(p["deployed_margin_usd"]) / eq * 100.0)
        avg_util = statistics.fmean(util_vals) if util_vals else 0.0
        rotations_completed = sum(1 for r in self.rotations if r.get("status") == "entered")
        rotation_failed = sum(1 for r in self.rotations
                              if r.get("status") == "entry_failed_after_close")
        rotation_expected_adv = sum(float(r.get("advantage_usd") or 0.0)
                                    for r in self.rotations)
        executed_rotation_exits = sum(1 for t in self.trades if t.get("exit_reason") == "rotation")
        blocked_clean = {k: int(v) for k, v in self.blocked.items()}
        return {
            "strategy": self.strategy,
            "description": STRATEGY_DESCRIPTIONS.get(self.strategy, self.strategy),
            "initial_capital_usd": initial,
            "final_equity_usd": final_eq,
            "net_profit_usd": net,
            "realized_net_profit_usd": realized,
            "accounting_diff_usd": net - realized,
            "net_return_pct": net_ret_pct,
            "annualized_return_pct": annualized,
            "trades": len(self.trades),
            "wins": wins, "win_rate_pct": win_rate,
            "gross_profit_usd": round(gross_profit, 6),
            "gross_loss_usd": round(gross_loss, 6),
            "avg_win_usd": round(avg_win, 6), "avg_loss_usd": round(avg_loss, 6),
            "profit_loss_ratio": _round_opt(profit_loss_ratio, 6),
            "profit_loss_ratio_definition": "gross_profit / abs(gross_loss); None=无亏损交易",
            "prediction_error": pred_err,
            "regime_breakdown": regimes,
            "rotations": executed_rotation_exits,
            "rotation_decisions": len(self.rotations),
            "rotations_completed": rotations_completed,
            "rotation_entry_failures": rotation_failed,
            "rotation_expected_advantage_usd": rotation_expected_adv,
            "avg_hold_hours": avg_hold_h,
            "fees_usd": fees,
            "slippage_cost_usd": slippage,
            "basis_pnl_usd": basis,
            "price_pnl_actual_usd": price_actual,
            "funding_usd": funding,
            "funding_income_usd": funding_in,
            "funding_expense_usd": funding_out,
            "transfer_fees_usd": transfer_fees,
            "attribution_check": {
                "basis_plus_slippage_usd": basis + slippage,
                "price_pnl_actual_usd": price_actual,
                "identity_net_usd": price_actual + funding - fees - transfer_fees,
                "net_profit_usd": net,
                "ok": abs((basis + slippage) - price_actual) < 1e-6
                      and abs((price_actual + funding - fees - transfer_fees) - realized) < 1e-6
                      and abs(net - realized) < 1e-4,
            },
            "time_in_market_pct": time_in_mkt,
            "avg_capital_utilization_pct": avg_util,
            "max_drawdown_usd": max_dd,
            "max_drawdown_pct": max_dd_pct,
            "blocked": blocked_clean,
            "blocked_total": sum(blocked_clean.values()),
            "candidate_stats": dict(self.candidate_stats),
            "rotation_log": copy.deepcopy(self.rotations),
            "trades_detail": copy.deepcopy(self.trades),
            "equity_curve": copy.deepcopy(curve),
        }

    def run(self) -> dict:
        for idx, snap in enumerate(self.snapshots):
            t = float(snap["ts"])
            # 1) 先用快照之前已知的费率结算到期资金费（不使用当前快照的新费率）
            self._settle_due(t)
            # 2) 应用当前快照的资金费率/周期/结算时间、划转规则、价差历史
            self._apply_snapshot_state(snap, t)
            # 3) 执行到期订单 + 决策（允许 0 延迟/部分成交在后续快照继续）
            for _ in range(4):
                self._run_due_orders(snap, t)
                changed = self._decide(snap, t)
                if not changed:
                    break
            # 4) 记录当前快照盯市权益，再更新 last_quotes 供下一快照结算使用
            self._record_equity(snap, t)
            self._refresh_last_quotes(snap)
        self._finalize(self.snapshots[-1])
        result = {
            "strategy": self.strategy,
            "description": STRATEGY_DESCRIPTIONS.get(self.strategy, self.strategy),
            "config": self.cfg.to_dict(),
            "data_summary": {
                "snapshots": len(self.snapshots),
                "start_ts": self.start_ts, "end_ts": self.end_ts,
                "duration_hours": max(0.0, (self.end_ts - self.start_ts) / 3600.0),
                "exchanges": list(self._exchanges),
                "initial_balances": dict(self.initial_balances),
            },
            "metrics": self._summary(),
        }
        return _round_floats(result, 8)


# ---------------------------------------------------------------------------
# 对外接口
# ---------------------------------------------------------------------------
def run_backtest(snapshots: str | Path | list | tuple, strategy: str = "unified_dynamic",
                 config: BacktestConfig | dict | None = None) -> dict:
    """运行单一策略回测；返回完整结果（metrics / 交易明细 / 轮换与归因）。"""
    snaps = load_snapshots(snapshots)
    engine = BacktestEngine(snaps, strategy=strategy, config=config)
    return engine.run()


def compare_strategies(snapshots: str | Path | list | tuple,
                       strategies: tuple[str, ...] | list[str] = STRATEGIES,
                       config: BacktestConfig | dict | None = None) -> dict:
    """在同一份快照数据上对比四种策略，返回统一比较结果与逐策略明细。"""
    snaps = load_snapshots(snapshots)
    if isinstance(config, dict):
        config = BacktestConfig(**config)
    cfg = config or BacktestConfig()
    results: dict[str, dict] = {}
    comparison: list[dict] = []
    for strat in strategies:
        if strat not in STRATEGIES:
            raise ValueError(f"未知策略 {strat}")
        res = run_backtest(snaps, strategy=strat, config=cfg)
        results[strat] = res
        m = res["metrics"]
        comparison.append({
            "strategy": strat, "description": STRATEGY_DESCRIPTIONS.get(strat, strat),
            "net_profit_usd": m["net_profit_usd"],
            "net_return_pct": m["net_return_pct"],
            "annualized_return_pct": m["annualized_return_pct"],
            "max_drawdown_pct": m["max_drawdown_pct"],
            "trades": m["trades"], "rotations": m["rotations"],
            "win_rate_pct": m["win_rate_pct"],
            "fees_usd": m["fees_usd"],
            "funding_usd": m["funding_usd"],
            "basis_pnl_usd": m["basis_pnl_usd"],
            "slippage_cost_usd": m["slippage_cost_usd"],
            "transfer_fees_usd": m["transfer_fees_usd"],
        })
    comparison.sort(key=lambda x: (x["net_profit_usd"], x["annualized_return_pct"]), reverse=True)
    best = comparison[0]["strategy"] if comparison else None
    return _round_floats({
        "module": "research.backtest",
        "live_engine_independent": True,
        "generated_ts": time.time(),
        "config": cfg.to_dict(),
        "data_summary": results[comparison[0]["strategy"]]["data_summary"] if comparison else {},
        "no_lookahead_policy": {
            "decision_data": "仅使用 ts <= 决策时刻的历史/当前快照",
            "execution": "决策后首个 ts >= 决策时刻 + latency(+资金划转延迟) 的快照成交",
            "funding_settlement": "到期结算先用结算前最后已知费率/周期，再应用新快照费率/周期",
            "price_convergence": "仅使用过去 price_conv_window_h 小时快照价差序列",
        },
        "comparison": comparison,
        "best_strategy": best,
        "strategies": {k: v["metrics"] for k, v in results.items()},
    }, 8)


def compare_basis_strategies(snapshots: str | Path | list | tuple,
                             strategies: tuple[str, ...] | list[str] = BASIS_STRATEGIES,
                             config: BacktestConfig | dict | None = None) -> dict:
    """在同一数据/初始资金/成本/执行假设下对比 A/B/C/D 基差策略。"""
    snaps = load_snapshots(snapshots)
    if isinstance(config, dict):
        config = BacktestConfig(**config)
    cfg = config or BacktestConfig()
    results: dict[str, dict] = {}
    comparison: list[dict] = []
    for strat in strategies:
        if strat not in BASIS_STRATEGIES:
            raise ValueError(f"未知基差对照策略 {strat}，可选：{', '.join(BASIS_STRATEGIES)}")
        res = run_backtest(snaps, strategy=strat, config=cfg)
        results[strat] = res
        m = res["metrics"]
        comparison.append({
            "strategy": strat, "description": STRATEGY_DESCRIPTIONS.get(strat, strat),
            "net_profit_usd": m["net_profit_usd"],
            "net_return_pct": m["net_return_pct"],
            "annualized_return_pct": m["annualized_return_pct"],
            "max_drawdown_usd": m["max_drawdown_usd"],
            "max_drawdown_pct": m["max_drawdown_pct"],
            "win_rate_pct": m["win_rate_pct"],
            "profit_loss_ratio": m.get("profit_loss_ratio"),
            "avg_hold_hours": m["avg_hold_hours"],
            "trades": m["trades"], "rotations": m["rotations"],
            "fees_usd": m["fees_usd"],
            "slippage_cost_usd": m["slippage_cost_usd"],
            "funding_usd": m["funding_usd"],
            "basis_pnl_usd": m["basis_pnl_usd"],
            "transfer_fees_usd": m["transfer_fees_usd"],
            "prediction_error": m.get("prediction_error"),
            "regime_breakdown": m.get("regime_breakdown"),
        })
    comparison.sort(key=lambda x: (x["net_profit_usd"], x["annualized_return_pct"]), reverse=True)
    best = comparison[0]["strategy"] if comparison else None
    return _round_floats({
        "module": "research.backtest",
        "comparison_type": "basis_strategy_ablation",
        "live_engine_independent": True,
        "generated_ts": time.time(),
        "config": cfg.to_dict(),
        "same_data_and_assumptions": True,
        "data_summary": results[comparison[0]["strategy"]]["data_summary"] if comparison else {},
        "no_lookahead_policy": {
            "decision_data": "仅使用 ts <= 决策时刻的历史/当前快照（含 point-in-time 基差预测）",
            "execution": "决策后首个 ts >= 决策时刻 + latency(+资金划转延迟) 的快照成交",
            "funding_settlement": "到期结算先用结算前最后已知费率/周期，再应用新快照费率/周期",
            "basis_signal": "快照内 basis 预测必须 as_of <= t；有效期策略要求 expires_at > t，过期按0",
        },
        "comparison": comparison,
        "best_strategy": best,
        "strategies": {k: v["metrics"] for k, v in results.items()},
    }, 8)


def format_basis_comparison(result: dict) -> str:
    lines = ["基差策略对照（A 仅资金费 / B 原始基差 / C 保守基差 / D 保守基差+有效期）："]
    for row in result.get("comparison", []):
        pe = row.get("prediction_error") or {}
        lines.append(
            f"  {row['strategy']:<34} 净收益 ${row['net_profit_usd']:+.4f} "
            f"({row['net_return_pct']:+.3f}% / 年化 {row['annualized_return_pct']:+.1f}%) "
            f"回撤 {row['max_drawdown_pct']:.3f}% 胜率 {row['win_rate_pct']:.1f}% "
            f"盈亏比 {row.get('profit_loss_ratio')} 平均持仓 {row.get('avg_hold_hours'):.2f}h "
            f"交易 {row['trades']} 轮换 {row['rotations']} 手续费 ${row['fees_usd']:.4f} "
            f"滑点 ${row['slippage_cost_usd']:.4f} 资金费 ${row['funding_usd']:+.4f} "
            f"基差 ${row['basis_pnl_usd']:+.4f} 预测MAE {pe.get('mae_pct')}")
    return "\n".join(lines)


def format_comparison(result: dict) -> str:
    lines = ["策略对比（离线回测，已扣手续费/滑点/实际资金费/划转与轮换成本）："]
    for row in result.get("comparison", []):
        lines.append(
            f"  {row['strategy']:<24} 净收益 ${row['net_profit_usd']:+.4f} "
            f"({row['net_return_pct']:+.3f}% / 年化 {row['annualized_return_pct']:+.1f}%) "
            f"交易 {row['trades']} 笔 轮换 {row['rotations']} 次 "
            f"最大回撤 {row['max_drawdown_pct']:.3f}% "
            f"[资费 {row['funding_usd']:+.4f} 基差 {row['basis_pnl_usd']:+.4f} "
            f"滑点 {row['slippage_cost_usd']:+.4f} 手续费 {row['fees_usd']:.4f} "
            f"划转费 {row['transfer_fees_usd']:.4f}]")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m research.backtest",
        description="离线回测与收益归因（独立研究模块，不接入实盘引擎）")
    p.add_argument("--input", required=True, help="标准化快照 JSON / JSONL 文件路径")
    p.add_argument("--out", default="", help="完整结果输出 JSON 路径（可选）")
    p.add_argument("--strategies", default=",".join(STRATEGIES),
                   help="逗号分隔策略列表，默认四种全部运行")
    p.add_argument("--capital", type=float, default=100.0, help="初始资金 USD（默认 100）")
    p.add_argument("--leverage", type=float, default=5.0, help="杠杆（默认 5）")
    p.add_argument("--latency-s", type=float, default=1.0, help="下单延迟秒（默认 1）")
    p.add_argument("--slippage-bps", type=float, default=2.0, help="单腿单边滑点 bps（默认 2）")
    p.add_argument("--participation-rate", type=float, default=0.25,
                   help="盘口参与率上限（默认 0.25）")
    p.add_argument("--min-fill-ratio", type=float, default=0.25,
                   help="最小成交比例（相对目标数量，默认 0.25）")
    p.add_argument("--min-apr-pct", type=float, default=200.0, help="开仓最低年化净收益 %%（默认 200）")
    p.add_argument("--min-gap-8h-pct", type=float, default=0.02,
                   help="资费候选最低 8h 费率差 %%（默认 0.02）")
    p.add_argument("--horizon-h", type=float, default=24.0, help="资费/共同窗口小时（默认 24）")
    p.add_argument("--price-haircut", type=float, default=0.5, help="价差利润折算（默认 0.5）")
    p.add_argument("--min-hold-min", type=float, default=15.0, help="最短持有分钟数（默认 15）")
    p.add_argument("--max-opens-per-day", type=int, default=12, help="单日开仓上限（默认 12）")
    p.add_argument("--rotate-min-advantage-usd", type=float, default=0.10,
                   help="轮换最小增量优势 USD（默认 0.10）")
    p.add_argument("--rotate-min-advantage-pct", type=float, default=0.10,
                   help="轮换最小增量优势占名义 %%（默认 0.10）")
    p.add_argument("--basis-compare", action="store_true",
                   help="运行 A/B/C/D 基差策略对照（funding_only / raw / conservative / expiry）")
    p.add_argument("--pretty", action="store_true", help="终端打印完整 JSON（默认打印对比摘要）")
    return p


def main(argv: list[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)
    try:
        if args.basis_compare and args.strategies == ",".join(STRATEGIES):
            strategies = list(BASIS_STRATEGIES)
        else:
            strategies = [s.strip() for s in str(args.strategies).split(",") if s.strip()]
        valid = set(ALL_STRATEGIES)
        for s in strategies:
            if s not in valid:
                raise ValueError(f"未知策略 {s}，可选：{', '.join(ALL_STRATEGIES)}")
        cfg = BacktestConfig(
            initial_capital_usd=float(args.capital),
            leverage=float(args.leverage),
            latency_s=float(args.latency_s),
            slippage_bps=float(args.slippage_bps),
            participation_rate=float(args.participation_rate),
            min_fill_ratio=float(args.min_fill_ratio),
            min_apr_pct=float(args.min_apr_pct),
            min_gap_8h_pct=float(args.min_gap_8h_pct),
            horizon_h=float(args.horizon_h),
            price_haircut=float(args.price_haircut),
            min_hold_s=float(args.min_hold_min) * 60.0,
            max_opens_per_day=int(args.max_opens_per_day),
            rotate_min_advantage_usd=float(args.rotate_min_advantage_usd),
            rotate_min_advantage_pct=float(args.rotate_min_advantage_pct),
        )
        if args.basis_compare:
            result = compare_basis_strategies(args.input, strategies=strategies, config=cfg)
        else:
            result = compare_strategies(args.input, strategies=strategies, config=cfg)
        if args.out:
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False),
                                encoding="utf-8")
        if args.pretty:
            print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
        else:
            print(format_basis_comparison(result) if args.basis_compare else format_comparison(result))
            if args.out:
                print(f"完整结果已写入：{args.out}")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"回测失败：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
