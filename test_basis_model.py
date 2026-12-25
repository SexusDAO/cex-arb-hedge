"""基差收益模型验收自检（12 项）。

全离线：纯函数 + 临时目录 + 假时钟/纸面客户端/假 K 线源，不联网、不下真单、不读写真实状态文件。
覆盖：基差收益公式（有利/不利/反向/同涨同跌/数量不一致）、不重复计入总收益、样本不足不输出预测、
组合数据隔离、三口径基差分离、第一阶段不改变开仓与排序、无未来数据泄漏、旧状态与历史记录兼容。

用法：python test_basis_model.py [场景编号 1-12 | all]
"""
from __future__ import annotations

import json
import math
import sys
import tempfile
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core import basis as B
from core import runtime_state as rs
from core.basis_history import (BasisHistoryProvider, BasisHistoryService, BasisHistoryStore,
                                format_basis_line)
from core.ledger import EVENTS_FILE, LEDGER_FILE, AuditLedger
from core.maintenance import LEVEL_OK, HedgeCheck
from core.state import Position, StateStore
from executor.atomic_order import CLOSED, PARTIAL_CLOSED, CloseReport, PartialCloseReport
from executor.clients.base import BUY, SELL, OrderResult
from test_engine import BASE_T, Clock, build_engine, expect, make_opp, make_quote
from test_optimizations import ENTRY_DEFAULTS, make_position, settings_override

# 自检隔离本机 .env 差异（费率、基差阈值、资金费窗口、风控开关）
_BASIS_SETTINGS = dict(
    TAKER_FEE_BPS={"binance": 5.0, "bybit": 5.5, "gate": 7.5, "bitget": 6.0, "okx": 5.0},
    BASIS_MODEL_ENABLED=True, BASIS_BACKFILL_ENABLED=False,
    BASIS_HISTORY_DAYS=30.0, BASIS_BAR_MIN=60.0, BASIS_CACHE_S=900.0,
    BASIS_LIVE_RECORD_INTERVAL_S=300.0, BASIS_BACKFILL_RETRY_S=900.0,
    BASIS_MIN_STATS_SAMPLES_24H=12, BASIS_MIN_STATS_SAMPLES_7D=48, BASIS_MIN_STATS_SAMPLES_30D=120,
    BASIS_PRED_MIN_SAMPLES=24, BASIS_PRED_MIN_COND_SAMPLES=8,
    BASIS_VELOCITY_WINDOW_H=1.0, BASIS_EXPECTED_HORIZON_H=24.0,
    CASHFLOW_LOG=True,
    HEDGE_BASIS_WARN_PCT=2.5, HEDGE_BASIS_STOP_LOSS_PCT=5.0,
    HEDGE_BASIS_RISK_ENABLED=True, HEDGE_GAP_EXTREME_PCT=8.0,
    DELEVER_ENABLED=False, MAX_FUNDING_AGE_S=180.0,
)

A_IDENT = B.basis_identity("A", "binance", "AUSDT", "bybit", "AUSDT", 1.0, 1.0, 1.0, 1.0)
B_IDENT = B.basis_identity("B", "gate", "B_USDT", "bybit", "BUSDT", 1.0, 1.0, 1.0, 1.0)


def _settings():
    return settings_override(**ENTRY_DEFAULTS, **_BASIS_SETTINGS)


def _approx(a, b, tol: float = 1e-6) -> bool:
    if a is None or b is None:
        return a is None and b is None
    try:
        return abs(float(a) - float(b)) <= tol
    except Exception:  # noqa: BLE001
        return False


def _has(text: str, *subs: str) -> bool:
    t = text or ""
    return all(s in t for s in subs)


def _raises(fn, substr: str) -> bool:
    try:
        fn()
    except Exception as exc:  # noqa: BLE001
        return substr in str(exc)
    return False


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out: list[dict] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception:  # noqa: BLE001
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def _points_basis(fn, n: int = 719, end_ts: float | None = None, coin_pl: float = 100.0,
                  source: str = "test_seed") -> list[dict]:
    end = (BASE_T - 3600.0) if end_ts is None else float(end_ts)
    pts: list[dict] = []
    for i in range(int(n)):
        ts = end - 3600.0 * (int(n) - 1 - i)
        b = float(fn(i))
        ps = coin_pl * (1.0 - b / 100.0)
        pts.append({
            "ts": ts, "price_long": coin_pl, "price_short": ps,
            "spread": coin_pl - ps, "basis_pct": b, "source": source, "bar_seconds": 3600,
        })
    return pts


def _open_a(eng, src, clock, *, coin: str = "A", price: float = 1.0):
    src.opps = [make_opp(coin, "binance", -1.0, "bybit", 0.0, price=price, price_gap=-0.1)]
    src.quotes = {coin: [make_quote(coin, [("binance", -1.0, price), ("bybit", 0.0, price)])]}
    out = eng.run_once()
    return out, eng.store.positions[0]


def _order(ex: str, sym: str, side: str, qty: float, avg_price: float,
           filled_qty: float | None = None, ok: bool = True, error: str = "") -> OrderResult:
    return OrderResult(ok=ok, exchange=ex, symbol=sym, side=side, qty=qty,
                       filled_qty=(qty if filled_qty is None else filled_qty),
                       avg_price=avg_price, order_id=f"oid-{ex}-{side}", error=error)


def _refs(lb: float, la: float, sb: float, sa: float, *, valid: bool = True,
          source: str = "test_bbo", pm_l: float = 1.0, pm_s: float = 1.0) -> dict:
    return {
        "ts": BASE_T, "source": source, "valid": valid,
        "long": {"exchange": "binance", "symbol": "XUSDT", "price_mult": pm_l, "bid": lb, "ask": la},
        "short": {"exchange": "bybit", "symbol": "XUSDT", "price_mult": pm_s, "bid": sb, "ask": sa},
    }


def _seeded_service(pts: list[dict], ident: dict = A_IDENT) -> BasisHistoryService:
    st = BasisHistoryStore(None)
    st.add_points(ident, pts, source="test_seed")
    return BasisHistoryService(store=st, provider=None, enabled=True, backfill_enabled=False)


def _settlement() -> dict:
    return {"actual_usd": 0.2, "predicted_usd": 0.1, "diff_usd": 0.1, "kind": "income",
            "side": "short", "exchange": "bybit", "ts": BASE_T - 1800, "detected_ts": BASE_T - 1700,
            "interval_h": 8.0, "rate_8h_pct": 0.08, "source": "test"}


class FakeResp:
    def __init__(self, status_code: int = 200, payload=None, text: str = "") -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text if text else json.dumps(payload)

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, routes: dict | None = None) -> None:
        self.routes = dict(routes or {})
        self.headers: dict = {}
        self.calls: list[tuple[str, dict]] = []

    def get(self, url, params=None, proxies=None, timeout=None):
        p = dict(params or {})
        self.calls.append((url, p))
        for k, v in self.routes.items():
            if k not in url:
                continue
            if callable(v):
                return v(p)
            if isinstance(v, Exception):
                raise v
            if isinstance(v, FakeResp):
                return v
            if isinstance(v, list) and v and all(isinstance(x, (FakeResp, Exception)) for x in v):
                item = v.pop(0)
                if isinstance(item, Exception):
                    raise item
                return item
            return FakeResp(200, payload=v)
        raise RuntimeError(f"no route for {url}")


class FakeProvider:
    def __init__(self, points: list[dict] | None = None) -> None:
        self.points = list(points or [])
        self.fail = False
        self.calls: list[dict] = []

    def fetch_series(self, identity, *, now, lookback_days=None, bar_min=None):
        self.calls.append({"key": B.basis_key(identity), "now": now,
                           "lookback_days": lookback_days, "bar_min": bar_min})
        if self.fail:
            raise RuntimeError("boom")
        return [dict(p) for p in self.points]


# ====================================================================== 场景 1
def scenario_1_favorable(results: list[bool]) -> None:
    """A 多、B 空，基差（Spread = Price_A - Price_B）扩大 → 基差收益为正。"""
    a = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=100.0,
                                exit_price_long=101.0, exit_price_short=100.0,
                                qty_long_base=10.0, qty_short_base=10.0)
    expect(results, "归因可用且两腿真实数量/均价参与", a["available"] is True)
    expect(results, "多腿价格盈亏 +10、空腿 0、总价格盈亏 +10",
           _approx(a["price_pnl_long_usd"], 10.0, 1e-9)
           and _approx(a["price_pnl_short_usd"], 0.0, 1e-9)
           and _approx(a["price_pnl_usd"], 10.0, 1e-9))
    expect(results, "基差收益 = 两腿价格盈亏 = +10（仅归因、已含在价格盈亏中）",
           _approx(a["basis_pnl_usd"], 10.0, 1e-9)
           and a["basis_pnl_attribution_only"] is True
           and a["basis_pnl_included_in_price_pnl"] is True)
    expect(results, "Spread 1.0→2.0（变化 +1）、等量匹配 10 币、无残差",
           _approx(a["entry_spread"], 0.0, 1e-9) and _approx(a["exit_spread"], 1.0, 1e-9)
           and _approx(a["spread_change"], 1.0, 1e-9)
           and _approx(a["matched_basis_qty_base"], 10.0, 1e-9)
           and _approx(a["matched_basis_pnl_usd"], 10.0, 1e-9)
           and _approx(a["residual_base_qty"], 0.0, 1e-9)
           and a["residual_leg"] == "" and a["equal_qty"] is True
           and _approx(a["residual_price_pnl_usd"], 0.0, 1e-9))
    expect(results, "百分比基差 0% → +0.990099%（1/101）",
           _approx(a["entry_basis_pct"], 0.0, 1e-9)
           and _approx(a["exit_basis_pct"], 1.0 / 101.0 * 100.0, 1e-9))
    expect(results, "等量公式 Q×(Spread_exit−Spread_entry) = 10×(1−0) = +10",
           _approx(B.directional_basis_pnl(qty_base=10.0, spread_entry=0.0, spread_exit=1.0,
                                           direction="long_spread"), 10.0, 1e-9))


# ====================================================================== 场景 2
def scenario_2_adverse(results: list[bool]) -> None:
    """A 多、B 空，基差收敛/反向 → 基差收益为负。"""
    a = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=100.0,
                                exit_price_long=99.0, exit_price_short=100.0,
                                qty_long_base=10.0, qty_short_base=10.0)
    expect(results, "多腿 −10、空腿 0、总价格盈亏 −10",
           _approx(a["price_pnl_long_usd"], -10.0, 1e-9)
           and _approx(a["price_pnl_short_usd"], 0.0, 1e-9)
           and _approx(a["price_pnl_usd"], -10.0, 1e-9))
    expect(results, "基差收益 −10（与价格盈亏同源，不重复）",
           _approx(a["basis_pnl_usd"], -10.0, 1e-9)
           and a["basis_pnl_attribution_only"] is True
           and a["basis_pnl_included_in_price_pnl"] is True)
    expect(results, "Spread 0 → −1、变化 −1、匹配盈亏 −10、残差 0",
           _approx(a["exit_spread"], -1.0, 1e-9) and _approx(a["spread_change"], -1.0, 1e-9)
           and _approx(a["matched_basis_pnl_usd"], -10.0, 1e-9)
           and _approx(a["residual_base_qty"], 0.0, 1e-9) and a["residual_leg"] == "")
    expect(results, "百分比基差 0% → −1.010101%（−1/99）",
           _approx(a["entry_basis_pct"], 0.0, 1e-9)
           and _approx(a["exit_basis_pct"], -1.0 / 99.0 * 100.0, 1e-9))
    expect(results, "等量公式 10×(−1) = −10",
           _approx(B.directional_basis_pnl(qty_base=10.0, spread_entry=0.0, spread_exit=-1.0,
                                           direction="long_spread"), -10.0, 1e-9))


# ====================================================================== 场景 3
def scenario_3_reverse(results: list[bool]) -> None:
    """反向组合（B 多、A 空）：基差收益自动反转。"""
    up = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=100.0,
                                 exit_price_long=101.0, exit_price_short=100.0,
                                 qty_long_base=10.0, qty_short_base=10.0)
    dn = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=100.0,
                                 exit_price_long=100.0, exit_price_short=101.0,
                                 qty_long_base=10.0, qty_short_base=10.0)
    expect(results, "B 多 A 空：A 涨（Spread 扩大）→ 空腿亏 10、基差收益 −10",
           _approx(dn["price_pnl_long_usd"], 0.0, 1e-9)
           and _approx(dn["price_pnl_short_usd"], -10.0, 1e-9)
           and _approx(dn["price_pnl_usd"], -10.0, 1e-9)
           and _approx(dn["basis_pnl_usd"], -10.0, 1e-9)
           and _approx(dn["exit_spread"], -1.0, 1e-9)
           and _approx(dn["spread_change"], -1.0, 1e-9)
           and _approx(dn["matched_basis_pnl_usd"], -10.0, 1e-9)
           and dn["equal_qty"] is True and _approx(dn["residual_base_qty"], 0.0, 1e-9))
    expect(results, "B 多 A 空：A 跌（Spread 收窄）→ 空腿赚 10、基差收益 +10",
           _approx(up["price_pnl_long_usd"], 10.0, 1e-9)
           and _approx(up["price_pnl_short_usd"], 0.0, 1e-9)
           and _approx(up["basis_pnl_usd"], 10.0, 1e-9)
           and _approx(up["spread_change"], 1.0, 1e-9)
           and _approx(up["matched_basis_pnl_usd"], 10.0, 1e-9)
           and up["equal_qty"] is True)
    expect(results, "方向化公式：short_spread / b_long_a_short 对 Spread 扩大为负",
           _approx(B.directional_basis_pnl(qty_base=10.0, spread_entry=0.0, spread_exit=1.0,
                                           direction="short_spread"), -10.0, 1e-9)
           and _approx(B.directional_basis_pnl(qty_base=10.0, spread_entry=0.0, spread_exit=1.0,
                                               direction="b_long_a_short"), -10.0, 1e-9)
           and _approx(B.directional_basis_pnl(qty_base=10.0, spread_entry=0.0, spread_exit=1.0,
                                               direction="long_spread"), 10.0, 1e-9))


# ====================================================================== 场景 4
def scenario_4_common_move(results: list[bool]) -> None:
    """两腿同涨/同跌：价格盈亏在两条腿间对冲，只保留 Spread 变化。"""
    up = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=100.0,
                                 exit_price_long=105.0, exit_price_short=105.0,
                                 qty_long_base=10.0, qty_short_base=10.0)
    expect(results, "同涨 5%：多腿 +50、空腿 −50、净价格/基差收益 0、Spread 变化 0",
           _approx(up["price_pnl_long_usd"], 50.0, 1e-9)
           and _approx(up["price_pnl_short_usd"], -50.0, 1e-9)
           and _approx(up["price_pnl_usd"], 0.0, 1e-9)
           and _approx(up["basis_pnl_usd"], 0.0, 1e-9)
           and _approx(up["exit_spread"], 0.0, 1e-9)
           and _approx(up["spread_change"], 0.0, 1e-9)
           and _approx(up["matched_basis_pnl_usd"], 0.0, 1e-9)
           and _approx(up["residual_base_qty"], 0.0, 1e-9))
    dn = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=100.0,
                                 exit_price_long=90.0, exit_price_short=90.0,
                                 qty_long_base=10.0, qty_short_base=10.0)
    expect(results, "同跌 10%：多腿 −100、空腿 +100、净 0",
           _approx(dn["price_pnl_long_usd"], -100.0, 1e-9)
           and _approx(dn["price_pnl_short_usd"], 100.0, 1e-9)
           and _approx(dn["price_pnl_usd"], 0.0, 1e-9)
           and _approx(dn["basis_pnl_usd"], 0.0, 1e-9)
           and _approx(dn["spread_change"], 0.0, 1e-9))
    mix = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=100.0,
                                  exit_price_long=105.0, exit_price_short=103.0,
                                  qty_long_base=10.0, qty_short_base=10.0)
    expect(results, "同向但幅度不同（105/103）：多 +50、空 −30、净 +20 = 10×(2−0)",
           _approx(mix["price_pnl_long_usd"], 50.0, 1e-9)
           and _approx(mix["price_pnl_short_usd"], -30.0, 1e-9)
           and _approx(mix["price_pnl_usd"], 20.0, 1e-9)
           and _approx(mix["basis_pnl_usd"], 20.0, 1e-9)
           and _approx(mix["exit_spread"], 2.0, 1e-9)
           and _approx(mix["matched_basis_pnl_usd"], 20.0, 1e-9)
           and _approx(mix["residual_base_qty"], 0.0, 1e-9))


# ====================================================================== 场景 5
def scenario_5_unequal_qty(results: list[bool]) -> None:
    """两腿数量不一致：按各自真实成交数量核算，并拆分匹配部分与残差敞口。"""
    a = B.basis_pnl_attribution(entry_price_long=100.0, entry_price_short=102.0,
                                exit_price_long=101.0, exit_price_short=100.0,
                                qty_long_base=10.0, qty_short_base=8.0)
    expect(results, "多腿 10 币赚 10、空腿 8 币赚 16、合计 +26（各按自身数量）",
           _approx(a["price_pnl_long_usd"], 10.0, 1e-9)
           and _approx(a["price_pnl_short_usd"], 16.0, 1e-9)
           and _approx(a["price_pnl_usd"], 26.0, 1e-9)
           and _approx(a["basis_pnl_usd"], 26.0, 1e-9))
    expect(results, "Spread −2 → +1（变化 +3），匹配 8 币 = +24",
           _approx(a["entry_spread"], -2.0, 1e-9) and _approx(a["exit_spread"], 1.0, 1e-9)
           and _approx(a["spread_change"], 3.0, 1e-9)
           and _approx(a["entry_basis_pct"], -2.0, 1e-9)
           and _approx(a["exit_basis_pct"], 1.0 / 101.0 * 100.0, 1e-9)
           and _approx(a["matched_basis_qty_base"], 8.0, 1e-9)
           and _approx(a["matched_basis_pnl_usd"], 24.0, 1e-9)
           and a["equal_qty"] is False)
    expect(results, "残差 2 币在 long 腿、残差盈亏 +2、匹配+残差 = 26",
           _approx(a["residual_base_qty"], 2.0, 1e-9)
           and a["residual_leg"] == "long"
           and _approx(a["residual_price_pnl_usd"], 2.0, 1e-9)
           and _approx(a["matched_basis_pnl_usd"] + a["residual_price_pnl_usd"], 26.0, 1e-9))


# ====================================================================== 场景 6
def scenario_6_no_double_count(results: list[bool]) -> None:
    """实际收益核算：基差收益只归因、不重复计入总收益；独立字段落账/落审计；滑点基准不足返回 None。"""
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)

        def _mk_pos(pid: str, ticker: str, refs: dict) -> Position:
            return make_position(
                ticker, qty_long=100.0, qty_short=100.0, id=pid, notional_usd=1005.0,
                entry_ts=BASE_T - 3600.0, entry_price_long=10.0, entry_price_short=10.1,
                entry_fill_basis=B.fill_basis(avg_price_long=10.0, avg_price_short=10.1,
                                              ts=BASE_T - 3600.0, phase="entry"),
                entry_basis_pct=-1.0, entry_basis_spread=-0.1, basis_arrival_refs=refs,
                entry_fee_usd=1.0, funding_est_usd=0.5,
                cashflow_settlements=[_settlement()],
            )

        def _mk_report(rep_cls, state, ticker: str, long_px: float, short_px: float, **kw) -> CloseReport:
            return rep_cls(state=state, coin=ticker,
                           long_exchange="binance", short_exchange="bybit",
                           long_symbol=f"{ticker}USDT", short_symbol=f"{ticker}USDT",
                           long_close=_order("binance", f"{ticker}USDT", SELL, 100.0, long_px, 100.0),
                           short_close=_order("bybit", f"{ticker}USDT", BUY, 100.0, short_px, 100.0),
                           **kw)

        # ---------- Part A：只有开仓基准（entry 滑点 0），无平仓基准 ----------
        pos_a = _mk_pos("pos-X-1", "X", _refs(9.99, 10.0, 10.1, 10.11))
        rep_a = _mk_report(CloseReport, CLOSED, "X", 10.2, 10.0)
        eng._realize(pos_a, rep_a, BASE_T, "BasisTest")
        t = store.trades[-1]
        expect(results, "总收益 = 两腿价格盈亏 30 + 资费 0.5 − 手续费 2.0605 = +28.4395",
               _approx(t["price_pnl_usd"], 30.0, 1e-9)
               and _approx(t["fee_usd"], 2.0605, 1e-9)
               and _approx(t["funding_est_usd"], 0.5, 1e-9)
               and _approx(t["total_est_usd"], 28.4395, 1e-6)
               and _approx(store.realized_usd, 28.4395, 1e-6)
               and _approx(store.funding_usd, 0.5, 1e-9))
        expect(results, "两腿归因：多腿 +20、空腿 +10，合计 = 基差收益 = 价格盈亏 = 30（不重复相加）",
               _approx(t["price_pnl_long_usd"], 20.0, 1e-9)
               and _approx(t["price_pnl_short_usd"], 10.0, 1e-9)
               and _approx(t["basis_pnl_usd"], 30.0, 1e-9)
               and _approx(t["basis_pnl_usd"], t["price_pnl_usd"], 1e-9)
               and t["basis_pnl_attribution_only"] is True
               and t["basis_pnl_included_in_price_pnl"] is True)
        expect(results, "总收益未再次加 basis_pnl（若重复计入会是 58.4395）",
               _approx(t["total_est_usd"], 28.4395, 1e-6)
               and abs(t["total_est_usd"] - 58.4395) > 1.0)
        expect(results, "实际资金费独立记录（已观测 0.2 vs 预测 0.5），总收益仍用预估 0.5",
               _approx(t["actual_funding_net_usd"], 0.2, 1e-9)
               and _approx(t["actual_funding_income_usd"], 0.2, 1e-9)
               and _approx(t["actual_funding_expense_usd"], 0.0, 1e-9)
               and _approx(t["funding_used_in_total_usd"], 0.5, 1e-9)
               and _approx(t["entry_expected_basis_usd"], None))
        expect(results, "成交基差单独记录：入场 −1.0% → 出场 +1.9607843%（2.9607843 个点变化）",
               _approx((t["entry_fill_basis"] or {}).get("basis_pct"), -1.0, 1e-9)
               and _approx((t["exit_fill_basis"] or {}).get("basis_pct"), 1.9607843137, 1e-6)
               and (t["exit_fill_basis"] or {}).get("phase") == "exit"
               and (t["exit_fill_basis"] or {}).get("ts") == BASE_T
               and _approx(t["entry_basis_pct"], -1.0, 1e-9)
               and _approx(t["exit_basis_pct"], 1.9607843137, 1e-6)
               and _approx(t["basis_pct_change"], 2.9607843137, 1e-6)
               and _approx(t["matched_basis_pnl_usd"], 30.0, 1e-9)
               and _approx(t["residual_base_qty"], 0.0, 1e-9))
        expect(results, "观察/可执行基差在旧仓位为空 dict（成交基差由真实均价补齐）",
               t["entry_observation_basis"] == {} and t["entry_executable_basis"] == {})
        expect(results, "实际滑点：无平仓基准 → None + exit_benchmark_unavailable（不伪造）",
               t["actual_slippage_usd"] is None
               and t["actual_slippage_status"] == "exit_benchmark_unavailable"
               and _approx(t["actual_slippage_entry_usd"], 0.0, 1e-9)
               and t["actual_slippage_exit_usd"] is None)
        expect(results, "trade 记录不含账本专用字段（net_formula/exit_orders 只在审计 CLOSE）",
               t.get("basis_pnl_double_counted") is None
               and t.get("net_formula") is None and "exit_orders" not in t)
        expect(results, "日志明确：已实现预估、基差归因、不重复计入、滑点基准不足未计算",
               any(_has(x, "已实现（预估）") for x in logs)
               and any(_has(x, "基差归因", "不重复计入", "基准不足(未计算)",
                            "exit_benchmark_unavailable") for x in logs))
        rows = _read_jsonl(Path(tmp) / "audit" / LEDGER_FILE)
        expect(results, "审计账本写入 1 条 CLOSE 且哈希链校验通过",
               len(rows) == 1 and rows[0]["type"] == "CLOSE"
               and rows[0]["trade_id"] == "pos-X-1" and eng.ledger.verify()["ok"] is True)
        d = rows[0]["data"] if rows else {}
        expect(results, "审计 CLOSE：final_net_usd=28.4395、basis_pnl_double_counted=False、公式声明不重复加",
               _approx(d.get("final_net_usd"), 28.4395, 1e-9)
               and d.get("basis_pnl_double_counted") is False
               and _has(d.get("net_formula") or "", "NOT added again")
               and _has(d.get("basis_pnl_formula") or "", "BasisPnL")
               and d.get("actual_slippage_pct_of_notional") is None
               and d.get("actual_slippage_attribution_only") is True
               and d.get("actual_slippage_included_in_price_pnl") is True
               and set(d.get("exit_orders") or {}) >= {"long", "short", "retries"}
               and d.get("basis_state_last") == ""
               and d.get("entry_expected_net") == {})

        # ---------- Part B：开平仓基准齐全 → 实际滑点可算（−2.0，仅归因，不改总收益） ----------
        pos_b = _mk_pos("pos-X-2", "X", _refs(9.99, 10.0, 10.1, 10.11))
        rep_b = _mk_report(CloseReport, CLOSED, "X", 10.2, 10.0)
        rep_b._basis_arrival_refs = {
            "ts": BASE_T, "source": "test_exit_bbo", "valid": True,
            "long": {"exchange": "binance", "symbol": "XUSDT", "price_mult": 1.0, "bid": 10.19, "ask": 10.2},
            "short": {"exchange": "bybit", "symbol": "XUSDT", "price_mult": 1.0, "bid": 10.0, "ask": 10.01},
        }
        eng._realize(pos_b, rep_b, BASE_T, "BasisTest")
        t2 = store.trades[-1]
        expect(results, "基准齐全：实际滑点 −2.0（卖 10.2 低于 bid 10.19 的 1.0 + 买 10.0 低于 ask 10.01 的 1.0）",
               _approx(t2["actual_slippage_usd"], -2.0, 1e-9)
               and t2["actual_slippage_status"] == "ok"
               and _approx(t2["actual_slippage_entry_usd"], 0.0, 1e-9)
               and _approx(t2["actual_slippage_exit_usd"], -2.0, 1e-9)
               and _approx(t2["total_est_usd"], 28.4395, 1e-6))
        rows2 = _read_jsonl(Path(tmp) / "audit" / LEDGER_FILE)
        d2 = rows2[-1]["data"] if rows2 else {}
        expect(results, "审计 CLOSE：滑点占名义 −0.199005%、明细归因、总收益不变",
               len(rows2) == 2 and rows2[-1]["trade_id"] == "pos-X-2"
               and _approx(d2.get("actual_slippage_pct_of_notional"), -2.0 / 1005.0 * 100.0, 1e-6)
               and _approx((d2.get("actual_slippage_detail") or {}).get("exit", {}).get("usd"), -2.0, 1e-9)
               and _approx(d2.get("final_net_usd"), 28.4395, 1e-9))
        expect(results, "日志含实际滑点 ok 与仅归因说明",
               any(_has(x, "基差归因", "ok，仅归因") for x in logs))

        # ---------- Part C：只有平仓基准，缺开仓基准 → 不输出总滑点 ----------
        pos_c = _mk_pos("pos-X-3", "X", {})
        rep_c = _mk_report(CloseReport, CLOSED, "X", 10.2, 10.0)
        rep_c._basis_arrival_refs = rep_b._basis_arrival_refs
        eng._realize(pos_c, rep_c, BASE_T, "BasisTest")
        t3 = store.trades[-1]
        expect(results, "缺开仓基准：status=entry_benchmark_unavailable、总滑点 None、平仓 −2.0 保留",
               t3["actual_slippage_status"] == "entry_benchmark_unavailable"
               and t3["actual_slippage_usd"] is None
               and t3["actual_slippage_entry_usd"] is None
               and _approx(t3["actual_slippage_exit_usd"], -2.0, 1e-9)
               and _approx(t3["total_est_usd"], 28.4395, 1e-6))
        expect(results, "三笔平仓累计已实现 = 28.4395×3",
               _approx(store.realized_usd, 28.4395 * 3.0, 1e-4))

        # ---------- Part D：分级减仓部分平仓同样不重复计入 ----------
        pos_y = make_position(
            "Y", qty_long=100.0, qty_short=100.0, id="pos-Y-1", notional_usd=1005.0,
            entry_ts=BASE_T - 3600.0, entry_price_long=10.0, entry_price_short=10.1,
            entry_fill_basis=B.fill_basis(avg_price_long=10.0, avg_price_short=10.1),
            entry_basis_pct=-1.0, entry_basis_spread=-0.1,
            basis_arrival_refs=_refs(10.0, 10.0, 10.1, 10.1),
            entry_fee_usd=1.0, funding_est_usd=0.2, cashflow_settlements=[_settlement()],
        )
        rep_y = PartialCloseReport(
            state=PARTIAL_CLOSED, coin="Y", long_exchange="binance", short_exchange="bybit",
            long_symbol="YUSDT", short_symbol="YUSDT", close_fraction=0.3, target_base=30.0,
            closed_base_long=30.0, closed_base_short=30.0,
            remaining_base_long=70.0, remaining_base_short=70.0,
            avg_price_long=10.2, avg_price_short=10.0,
        )
        chk_y = HedgeCheck(position_id="pos-Y-1", coin="Y", mark_long=10.2, mark_short=10.0)
        info = eng._apply_partial_close(pos_y, rep_y, BASE_T, "测试减仓", 1, chk_y)
        expect(results, "部分平仓：已平 30 币/腿，价格盈亏 +9，分摊费用 0.618，资费 0.06，净 +8.442",
               _approx(info["frac"], 0.3, 1e-9)
               and _approx(info["price_pnl"], 9.0, 1e-9)
               and _approx(info["fee_total"], 0.618, 1e-9)
               and _approx(info["funding_alloc"], 0.06, 1e-9)
               and _approx(info["total"], 8.442, 1e-6)
               and _approx(info["net_l"], 5.695515, 1e-4)
               and _approx(info["net_s"], 2.686485, 1e-4)
               and _approx(info["amount"], 0.0, 1e-9)
               and info["source_exchange"] == "binance" and info["dest_exchange"] == "bybit")
        tr = store.trades[-1]
        expect(results, "部分平仓 trace：basis_pnl_usd=9 与 price_pnl_usd 相等、仅归因，总收益 8.442 未重复加",
               tr["kind"] == "partial_delever" and tr["delever_step"] == 1 and tr["coin"] == "Y"
               and _approx(tr["closed_base"], 30.0, 1e-9) and _approx(tr["remaining_base"], 70.0, 1e-9)
               and _approx(tr["price_pnl_long_usd"], 6.0, 1e-9)
               and _approx(tr["price_pnl_short_usd"], 3.0, 1e-9)
               and _approx(tr["price_pnl_usd"], 9.0, 1e-9)
               and _approx(tr["basis_pnl_usd"], 9.0, 1e-9)
               and tr["basis_pnl_attribution_only"] is True
               and tr["basis_pnl_included_in_price_pnl"] is True
               and _approx(tr["fee_usd"], 0.618, 1e-9)
               and _approx(tr["funding_est_usd"], 0.06, 1e-9)
               and _approx(tr["total_est_usd"], 8.442, 1e-6)
               and _approx(tr["net_leg_pnl_long_usd"], 5.695515, 1e-4)
               and _approx(tr["net_leg_pnl_short_usd"], 2.686485, 1e-4)
               and _approx(tr["matched_basis_pnl_usd"], 9.0, 1e-9)
               and _approx(tr["residual_base_qty"], 0.0, 1e-9) and tr["residual_leg"] == ""
               and _approx((tr["exit_fill_basis"] or {}).get("basis_pct"), 1.9607843137, 1e-6)
               and _approx((tr["entry_fill_basis"] or {}).get("basis_pct"), -1.0, 1e-9)
               and tr["actual_slippage_status"] == "exit_benchmark_unavailable"
               and tr["actual_slippage_usd"] is None
               and _approx(tr["actual_slippage_entry_usd"], 0.0, 1e-9)
               and _approx(tr["actual_funding_net_usd"], 0.06, 1e-9)
               and _approx(tr["funding_used_in_total_usd"], 0.06, 1e-9)
               and tr["reason"] == "分级减仓第1次：测试减仓")
        expect(results, "部分平仓 trace 不含账本专用字段（net_formula/exit_orders/滑点占名义）",
               tr.get("basis_pnl_double_counted") is None
               and "exit_orders" not in tr and "net_formula" not in tr
               and "actual_slippage_pct_of_notional" not in tr)
        rows3 = _read_jsonl(Path(tmp) / "audit" / LEDGER_FILE)
        d3 = rows3[-1]["data"] if rows3 else {}
        expect(results, "审计 PARTIAL_CLOSE：不重复计入声明、final_net_usd=8.442、分段费用/退出单明细",
               len(rows3) == 4 and rows3[-1]["type"] == "PARTIAL_CLOSE"
               and rows3[-1]["trade_id"] == "pos-Y-1"
               and d3.get("basis_pnl_double_counted") is False
               and _has(d3.get("net_formula") or "", "is NOT added again")
               and _approx(d3.get("final_net_usd"), 8.442, 1e-6)
               and set(d3.get("exit_orders") or {}) >= {"limits", "fallbacks", "retries"}
               and d3.get("actual_slippage_pct_of_notional") is None
               and _approx(d3.get("entry_fee_alloc_usd"), 0.3, 1e-9)
               and d3.get("partial_state") == PARTIAL_CLOSED
               and _approx(d3.get("target_base"), 30.0, 1e-9)
               and _approx(d3.get("close_fraction"), 0.3, 1e-9)
               and _approx(d3.get("exit_price_long_native"), 10.2, 1e-9)
               and _approx(d3.get("exit_price_short_native"), 10.0, 1e-9))
        expect(results, "剩余仓位按比例拆分：70 币/腿、入场费 0.7、已计资费 0.14、名义 707",
               _approx(pos_y.qty, 70.0, 1e-9)
               and _approx(pos_y.qty_long, 70.0, 1e-9) and _approx(pos_y.qty_short, 70.0, 1e-9)
               and _approx(pos_y.qty_long_base, 70.0, 1e-9)
               and _approx(pos_y.qty_short_base, 70.0, 1e-9)
               and _approx(pos_y.entry_fee_usd, 0.7, 1e-9)
               and _approx(pos_y.funding_est_usd, 0.14, 1e-9)
               and _approx(pos_y.notional_usd, 707.0, 1e-9)
               and _approx(pos_y.last_spread_profit_usd, -14.0, 1e-9)
               and pos_y.delever_active is True and pos_y.delever_steps == 1
               and pos_y.status == "OPEN" and pos_y.last_delever_ts == BASE_T
               and pos_y.note == "分级减仓 1 次：已平 30 币/腿，剩余 70 币/腿"
               and _approx(pos_y.last_restore_attempt_ts, 0.0, 1e-9))
        expect(results, "累计已实现 = 28.4395×3 + 8.442",
               _approx(store.realized_usd, 28.4395 * 3.0 + 8.442, 1e-4))
        expect(results, "账本哈希链校验通过（4 条交易记录）", eng.ledger.verify()["ok"] is True)

    # ---------- Part E：引擎 _open → _close 全链路（真实成交价与归因一致） ----------
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = _seeded_service(_points_basis(lambda i: 0.05 * math.sin(2.0 * math.pi * i / 24.0)))
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        out, pos = _open_a(eng, src, clock)
        expect(results, "开仓成功 1 笔，账本记录 0 笔平仓", pos.coin == "A" and len(store.trades) == 0)
        clock.advance(60)
        rep = eng._close(pos, clock.now(), "BasisTest")
        expect(results, "引擎平仓返回 CLOSED，仓位清空、交易记录 1 条",
               rep.state == CLOSED and store.positions == [] and len(store.trades) == 1)
        tr = store.trades[-1]
        expect(results, "开平仓实际收益全部用真实成交均价：多腿/空腿均亏，合计 = 价格盈亏 = 基差收益",
               tr["price_pnl_usd"] < 0 and tr["price_pnl_long_usd"] < 0 and tr["price_pnl_short_usd"] < 0
               and _approx(tr["basis_pnl_usd"], tr["price_pnl_usd"], 1e-9)
               and abs(tr["price_pnl_long_usd"] + tr["price_pnl_short_usd"] - tr["price_pnl_usd"]) < 1e-4
               and _approx(tr["entry_price_long"], 1.0002, 1e-6)
               and _approx(tr["entry_price_short"], 0.9998, 1e-6)
               and _approx(tr["exit_price_long"], 0.9998, 1e-6)
               and _approx(tr["exit_price_short"], 1.0002, 1e-6))
        expect(results, "总收益 = 价格盈亏 − 手续费 + 资费，且已实现累计与 trade 一致",
               abs(tr["total_est_usd"] - (tr["price_pnl_usd"] - tr["fee_usd"] + tr["funding_est_usd"])) < 1e-4
               and abs(store.realized_usd - tr["total_est_usd"]) < 1e-6)
        expect(results, "成交基差与观察基差分离：fill 0.039992%→−0.040008%，observation 0.0%",
               _approx((tr["entry_fill_basis"] or {}).get("basis_pct"), 0.039992, 1e-5)
               and _approx((tr["exit_fill_basis"] or {}).get("basis_pct"), -0.040008, 1e-5)
               and _approx((tr["entry_observation_basis"] or {}).get("basis_pct"), 0.0, 1e-9)
               and (tr["entry_observation_basis"] or {}).get("price_basis") == "per_coin_normalized"
               and (tr["entry_fill_basis"] or {}).get("price_basis") == "actual_fill_vwap_per_coin"
               and (tr["entry_executable_basis"] or {}).get("price_basis") == "order_book_vwap_per_coin")
        expect(results, "实际滑点：自然平仓缺平仓基准 → exit_benchmark_unavailable，开仓滑点 >0 保留",
               tr["actual_slippage_status"] == "exit_benchmark_unavailable"
               and tr["actual_slippage_usd"] is None
               and (tr["actual_slippage_entry_usd"] or 0.0) > 0
               and tr["actual_slippage_exit_usd"] is None)
        rows = _read_jsonl(Path(tmp) / "audit" / LEDGER_FILE)
        d = rows[-1]["data"] if rows else {}
        expect(results, "审计 CLOSE 与 trade 一致：final_net_usd、不重复计入、退出单与滑点归因",
               len(rows) == 2 and rows[0]["type"] == "OPEN" and rows[-1]["type"] == "CLOSE"
               and eng.ledger.verify()["ok"] is True
               and _approx(d.get("final_net_usd"), tr["total_est_usd"], 1e-9)
               and d.get("basis_pnl_double_counted") is False
               and _has(d.get("net_formula") or "", "NOT added again")
               and _approx(d.get("basis_pnl_usd"), d.get("price_pnl_usd"), 1e-9)
               and "exit_orders" in d and "entry_fill_basis" in d and "exit_fill_basis" in d
               and d.get("actual_slippage_pct_of_notional") is None
               and (d.get("actual_slippage_entry_usd") or 0.0) > 0)
        expect(results, "平仓日志含基差归因与不重复计入", any(_has(x, "基差归因", "不重复计入") for x in logs))


# ====================================================================== 场景 7
def scenario_7_insufficient(results: list[bool]) -> None:
    """样本不足：不输出任何虚假预测值；引擎综合预期基差与净值为 None（不伪造 0）。"""
    pts20 = _points_basis(lambda i: 0.01 * math.sin(i), n=20)
    cur = B.observation_basis(100.0, 99.9, ts=BASE_T, source="test")
    p4 = B.predict_basis(pts20, current_basis_pct=cur["basis_pct"], now=BASE_T,
                         horizon_h=4.0, qty_base=10.0, reference_price_long=100.0,
                         current_spread=cur["spread"], entry_spread=cur["spread"])
    expect(results, "4h：样本 16 < 24 → available=False/insufficient，reason 写明样本数",
           p4["available"] is False and p4["status"] == "insufficient"
           and p4["reason"] == "forward_samples 16 < min_samples 24"
           and p4["sample_count"] == 16 and p4["historical_samples"] == 16
           and p4["conditional_sample_count"] == 0
           and p4["horizon_key"] == "4h" and p4["horizon_h"] == 4.0)
    none_keys = ("expected_change_pct", "expected_spread_change", "expected_pnl_usd",
                 "median_change_pct", "median_pnl_usd", "favorable_probability",
                 "adverse_probability", "neutral_probability", "adverse_scenario_loss_usd",
                 "expected_pnl_vs_entry_usd", "similar_state_band_pct")
    expect(results, "4h：全部预测数值字段为 None（不输出 0 或伪值）",
           all(p4.get(k) is None for k in none_keys))
    expect(results, "4h：相似状态未启用、可信度 insufficient、分数 0",
           p4["similar_state_used"] is False and _approx(p4["similar_state_weight"], 0.0, 1e-12)
           and p4["similar_state_insufficient"] is True
           and p4["model_credibility"] == "insufficient"
           and _approx(p4["model_credibility_score"], 0.0, 1e-12)
           and _has(p4["model_credibility_note"], "样本不足"))
    sc = p4.get("scenarios") or {}
    expect(results, "4h：三情景（保守/正常/压力）全部 None 且注明样本不足",
           set(sc) == {"conservative", "normal", "stress"}
           and all(sc[k].get("change_pct") is None and sc[k].get("spread_change") is None
                   and sc[k].get("pnl_usd") is None and sc[k].get("expected_exit_spread") is None
                   and sc[k].get("pnl_vs_entry_usd") is None
                   and sc[k].get("note") == "样本不足，不输出预测值" for k in sc))
    m4 = p4.get("model") or {}
    expect(results, "4h：模型元数据声明 lookahead_free、as_of=now、status=insufficient",
           m4.get("lookahead_free") is True and m4.get("as_of") == BASE_T
           and m4.get("status") == "insufficient")
    p24 = B.predict_basis(pts20, current_basis_pct=cur["basis_pct"], now=BASE_T, horizon_h=24.0,
                          qty_base=10.0, reference_price_long=100.0)
    expect(results, "24h：无任何前瞻样本（sample_count=0）→ 不可用",
           p24["available"] is False and p24["sample_count"] == 0
           and p24["status"] == "insufficient")
    allp = B.predict_basis_all_horizons(pts20, current_basis_pct=cur["basis_pct"], now=BASE_T,
                                        qty_base=10.0, reference_price_long=100.0)
    counts = {k: v["sample_count"] for k, v in allp.items()}
    expect(results, "五期限样本数 19/16/12/8/0 且全部不可用",
           set(allp) == {"1h", "4h", "8h", "12h", "24h"}
           and counts == {"1h": 19, "4h": 16, "8h": 12, "12h": 8, "24h": 0}
           and all(v["available"] is False for v in allp.values()))
    p_nocur = B.predict_basis(pts20, current_basis_pct=None, now=BASE_T, horizon_h=4.0)
    expect(results, "缺当前基差 → insufficient / missing_current_basis",
           p_nocur["available"] is False and p_nocur["status"] == "insufficient"
           and p_nocur["reason"] == "missing_current_basis")

    # ---------- expected_net_pnl 分量独立性 ----------
    e1 = B.expected_net_pnl(expected_funding_pnl_usd=7.5, expected_basis_pnl_usd=None,
                            expected_fees_usd=0.525, expected_slippage_usd=0.2, horizon_h=24.0)
    expect(results, "基差不可用：资金费/费用/滑点仍独立保留，仅净值与基差为 None",
           e1["expected_net_pnl_usd"] is None and e1["expected_basis_pnl_usd"] is None
           and _approx(e1["expected_funding_pnl_usd"], 7.5, 1e-9)
           and _approx(e1["expected_fees_usd"], 0.525, 1e-9)
           and _approx(e1["expected_slippage_usd"], 0.2, 1e-9)
           and e1["status"] == "basis_prediction_unavailable"
           and e1["fields_independent"] is True
           and e1["basis_affects_trading_decision"] is False
           and "ExpectedNetPnL" in e1["formula"])
    e2 = B.expected_net_pnl(expected_funding_pnl_usd=7.5, expected_basis_pnl_usd=1.0,
                            expected_fees_usd=None, expected_slippage_usd=0.2, horizon_h=24.0)
    expect(results, "缺手续费分量 → net None、status=missing_component、基差独立保留",
           e2["expected_net_pnl_usd"] is None and e2["status"] == "missing_component"
           and _approx(e2["expected_basis_pnl_usd"], 1.0, 1e-9))
    e3 = B.expected_net_pnl(expected_funding_pnl_usd=7.5, expected_basis_pnl_usd=0.1,
                            expected_fees_usd=0.525, expected_slippage_usd=0.2, horizon_h=24.0,
                            extra={"foo": "bar"})
    expect(results, "分量齐全：7.5 + 0.1 − 0.525 − 0.2 = 6.875，extra 原样并入",
           e3["status"] == "ok" and _approx(e3["expected_net_pnl_usd"], 6.875, 1e-9)
           and e3.get("foo") == "bar")

    # ---------- 引擎：空历史开仓 ----------
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = BasisHistoryService(store=BasisHistoryStore(None), provider=None,
                                        enabled=True, backfill_enabled=False)
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        out, pos = _open_a(eng, src, clock)
        n = float(pos.notional_usd)
        expect(results, "空历史仍正常开仓，三口径基差各自记录（成交口径有真实值）",
               len(store.positions) == 1
               and pos.entry_observation_basis.get("available") is True
               and pos.entry_executable_basis.get("available") is True
               and pos.entry_fill_basis.get("available") is True
               and pos.entry_basis_pct is not None)
        expect(results, "空历史：预期基差与综合净值存为 None（不伪造 0）",
               pos.entry_expected_basis_usd is None and pos.entry_expected_net_usd is None)
        exp = pos.entry_expected_net or {}
        expect(results, "综合预期状 basis_prediction_unavailable；资金费/费用/滑点按公式独立计算",
               exp.get("status") == "basis_prediction_unavailable"
               and exp.get("expected_net_pnl_usd") is None
               and exp.get("expected_basis_pnl_usd") is None
               and _approx(exp.get("expected_funding_pnl_usd"), round(n * 0.03, 6), 1e-9)
               and _approx(exp.get("expected_fees_usd"), round(n * 0.0021, 6), 1e-9)
               and _approx(exp.get("expected_slippage_usd"), round(n * 0.0008, 6), 1e-9)
               and exp.get("horizon_key") == "24h"
               and exp.get("fields_independent") is True
               and exp.get("basis_affects_trading_decision") is True
               and (exp.get("basis_decision") or {}).get("available") is False)
        by = exp.get("by_horizon") or {}
        expect(results, "五期限均保留分量；资金费 1h/4h=0、8h/12h≈n×1%、24h≈n×3%",
               set(by) == {"1h", "4h", "8h", "12h", "24h"}
               and all(by[k].get("expected_basis_pnl_usd") is None
                       and by[k].get("expected_net_pnl_usd") is None
                       and by[k].get("status") == "basis_prediction_unavailable"
                       and by[k].get("basis_prediction_status") == "insufficient" for k in by)
               and _approx(by["1h"].get("expected_funding_pnl_usd"), 0.0, 1e-9)
               and _approx(by["4h"].get("expected_funding_pnl_usd"), 0.0, 1e-9)
               and _approx(by["8h"].get("expected_funding_pnl_usd"), n * 0.01, 1e-5)
               and _approx(by["12h"].get("expected_funding_pnl_usd"), n * 0.01, 1e-5)
               and _approx(by["24h"].get("expected_funding_pnl_usd"), n * 0.03, 1e-5))
        snap = pos.last_basis_snapshot or {}
        stt = snap.get("stats") or {}
        expect(results, "快照：统计标记样本不足、状态保守 NEUTRAL、历史样本仅开仓留痕 1 条",
               _approx(pos.entry_expected_horizon_h, 24.0, 1e-9)
               and pos.last_basis_state == "NEUTRAL"
               and snap.get("state", {}).get("insufficient") is True
               and stt.get("insufficient") is True
               and eng.basis.store.count(pos.basis_identity) == 1)
        expect(results, "日志：开仓行综合预期基差为 —、净值为 —，并标注样本不足",
               any(_has(x, "样本不足，不输出预测值") for x in logs)
               and any(_has(x, "综合预期[24h]", "基差 —", "= —", "决策用保守基差") for x in logs))
        line = format_basis_line(snap, "24h")
        expect(results, "展示行含历史样本不足与不输出预测值",
               _has(line, "历史样本不足", "样本不足，不输出预测值"))
        bm = eng.status_report().get("basis_model") or {}
        expect(results, "状态报告：模型启用且声明已接入交易决策（空历史时按 0 退化）",
               bm.get("enabled") is True and bm.get("affects_trading_decision") is True
               and bm.get("decision_enabled") is True and bm.get("decision_horizon") == "24h")


# ====================================================================== 场景 8
def scenario_8_isolation_data_layer(results: list[bool]) -> None:
    """数据层隔离（币种/交易所/合约乘数互不污染）、统计、K 线拉取、服务与展示（全离线）。"""
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        # ---------- Store 键隔离 ----------
        id1 = A_IDENT
        id2 = B.basis_identity("A", "bybit", "AUSDT", "binance", "AUSDT")
        id3 = B.basis_identity("A", "binance", "AUSDT", "bybit", "AUSDT", 1.0, 1.0, 1.0, 10.0)
        id4 = B.basis_identity("A", "binance", "AUSDT", "gate", "A_USDT")
        id5 = B.basis_identity("B", "binance", "BUSDT", "bybit", "BUSDT")
        ids = [id1, id2, id3, id4, id5]
        keys = [B.basis_key(x) for x in ids]
        expect(results, "5 个不同币种/交易所方向/合约乘数的 basis_key 互不相同",
               len(set(keys)) == 5
               and B.basis_key(id1) == "A|binance:AUSDT|bybit:AUSDT|m1:1|q1:1",
               f"keys={keys}")
        isolated = True
        for k, ident in enumerate(ids):
            fresh = BasisHistoryStore(None)
            pt = {"ts": BASE_T, "price_long": 100.0,
                  "price_short": 100.0 * (1.0 - (k + 1) * 0.001), "source": f"src{k}"}
            added = fresh.add_points(ident, [pt], source="backfill")
            series = fresh.load_series(ident)
            ok = (added == 1 and fresh.count(ident) == 1 and len(series) == 1
                  and _approx(series[0]["basis_pct"], (k + 1) * 0.1, 1e-9)
                  and series[0]["source"] == f"src{k}"
                  and series[0]["coin"] == ident["coin"]
                  and series[0]["long_exchange"] == ident["long_exchange"]
                  and series[0]["short_exchange"] == ident["short_exchange"])
            isolated = isolated and ok
        expect(results, "各组合独立保存：同一价格在不同 key 下互不串，币种/交易所/乘数随记录保留",
               isolated)
        fresh = BasisHistoryStore(None)
        expect(results, "重复时间戳不重复写入",
               fresh.add_points(id1, [{"ts": BASE_T, "basis_pct": 0.1}]) == 1
               and fresh.add_points(id1, [{"ts": BASE_T, "basis_pct": 0.9}]) == 0
               and fresh.count(id1) == 1
               and _approx(fresh.load_series(id1)[0]["basis_pct"], 0.1, 1e-12))
        bad_pts = [{"ts": 0, "price_long": 100.0, "price_short": 99.0},
                   {"ts": BASE_T + 1, "price_short": 99.0},
                   "not-a-dict",
                   {"ts": BASE_T + 2, "basis_pct": float("nan")}]
        expect(results, "无效点（ts<=0/缺价格/非 dict/NaN）被丢弃，返回 0",
               fresh.add_points(id1, bad_pts) == 0 and fresh.count(id1) == 1)

        # ---------- 持久化：按 key 分文件、错键记录被忽略、时间过滤 ----------
        bdir = Path(tmp) / "basis"
        st_disk = BasisHistoryStore(bdir)
        st_disk.add_points(id1, [{"ts": BASE_T, "price_long": 100.0, "price_short": 99.9}], source="s1")
        st_disk.add_points(id2, [{"ts": BASE_T, "price_long": 100.0, "price_short": 99.8}], source="s2")
        expect(results, "不同 key 落不同文件（2 个 jsonl）",
               len(list(bdir.glob("basis_*.jsonl"))) == 2)
        st_re = BasisHistoryStore(bdir)
        s1 = st_re.load_series(id1)
        s2 = st_re.load_series(id2)
        expect(results, "重启重载后各自数据一致、互不污染",
               st_re.count(id1) == 1 and st_re.count(id2) == 1
               and _approx(s1[0]["basis_pct"], 0.1, 1e-12)
               and _approx(s2[0]["basis_pct"], 0.2, 1e-12)
               and s1[0]["source"] == "s1" and s2[0]["source"] == "s2")
        p1 = st_disk._path_for(B.basis_key(id1))
        with p1.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(s2[0], ensure_ascii=False) + "\n")
        st_re2 = BasisHistoryStore(bdir)
        expect(results, "文件被塞入其它组合记录时按 basis_key 校验丢弃",
               st_re2.count(id1) == 1 and _approx(st_re2.load_series(id1)[0]["basis_pct"], 0.1, 1e-12))
        expect(results, "时间过滤：[BASE_T,BASE_T] 命中 1 条，[BASE_T+1,∞) 命中 0 条",
               len(st_re2.load_series(id1, start_ts=BASE_T, end_ts=BASE_T)) == 1
               and len(st_re2.load_series(id1, start_ts=BASE_T + 1.0)) == 0)

        # ---------- 历史统计层 ----------
        pts = _points_basis(lambda i: 0.30 * math.sin(2.0 * math.pi * i / 24.0))
        cur = B.observation_basis(100.0, 99.9, ts=BASE_T, source="test")
        stt = B.compute_basis_stats(pts, now=BASE_T, current=cur)
        expect(results, "统计：30d 样本 719、覆盖率 0.998611、三窗口样本 24/168/719、状态 ok",
               stt["data_status"] == "ok" and stt["insufficient"] is False
               and stt["sample_count"] == 719 and stt["sample_count_total"] == 719
               and stt["sample_counts"] == {"24h": 24, "7d": 168, "30d": 719}
               and _approx(stt["data_coverage"], 0.998611, 1e-5)
               and set(stt["window_stats"]) == {"24h", "7d", "30d"}
               and stt["has_current"] is True
               and _approx(stt["current_basis_pct"], 0.1, 1e-9)
               and _approx(stt["current_spread"], 0.1, 1e-9))
        expect(results, "统计：中位/百分位/标准差/MAD/速度/最大有利不利/相对中位/zscore 数值正确",
               abs(stt["median_24h_pct"]) < 1e-12 and abs(stt["median_7d_pct"]) < 1e-12
               and abs(stt["median_30d_pct"]) < 1e-12
               and _approx(stt["historical_percentile"], 62.4478, 1e-3)
               and _approx(stt["std_pct"], 0.21225972, 1e-4)
               and _approx(stt["mad_pct"], 0.21213203, 1e-4)
               and _approx(stt["basis_velocity_pct_per_h"], 0.25, 1e-9)
               and _approx(stt["max_favorable_change_pct"], 0.07764571, 1e-5)
               and _approx(stt["max_adverse_change_pct"], -0.07764571, 1e-5)
               and _approx(stt["current_vs_median_30d_pct"], 0.1, 1e-9)
               and _approx(stt["level_zscore_30d"], 0.47112095, 1e-4)
               and stt["price_basis"] == "observation_per_coin_normalized")
        pts_future = pts + [
            {"ts": BASE_T + 1800, "price_long": 100.0, "price_short": 50.0,
             "spread": 50.0, "basis_pct": 50.0, "source": "future"},
            {"ts": BASE_T + 7200, "price_long": 100.0, "price_short": 150.0,
             "spread": -50.0, "basis_pct": -50.0, "source": "future"},
        ]
        expect(results, "统计严格因果：未来极端点不改变当前统计结果",
               B.compute_basis_stats(pts_future, now=BASE_T, current=cur) == stt)

        pts5 = _points_basis(lambda i: 0.01 * i, n=5)
        cur5 = B.observation_basis(100.0, 99.95, ts=BASE_T, source="test")
        st5 = B.compute_basis_stats(pts5, now=BASE_T, current=cur5)
        expect(results, "5 条小样本：insufficient、三窗口 5 条、中位/σ/百分位/最大变化/zscore 为 None（不伪造）",
               st5["insufficient"] is True and st5["data_status"] == "insufficient"
               and st5["sample_count"] == 5 and st5["sample_count_total"] == 5
               and st5["sample_counts"] == {"24h": 5, "7d": 5, "30d": 5}
               and _approx(st5["data_coverage"], 5.0 / 720.0, 1e-6)
               and st5["median_24h_pct"] is None and st5["median_7d_pct"] is None
               and st5["median_30d_pct"] is None and st5["std_pct"] is None
               and st5["mad_pct"] is None and st5["historical_percentile"] is None
               and st5["max_favorable_change_pct"] is None
               and st5["max_adverse_change_pct"] is None
               and st5["current_vs_median_30d_pct"] is None
               and st5["level_zscore_30d"] is None
               and st5["has_current"] is True
               and _approx(st5["basis_velocity_pct_per_h"], 0.01, 1e-9)
               and all(st5["window_stats"][k]["sufficient"] is False
                       and st5["window_stats"][k]["sample_count"] == 5
                       and st5["window_stats"][k]["median_pct"] is None
                       for k in ("24h", "7d", "30d")))
        pts_gap = [p for i, p in enumerate(pts) if not (300 <= i < 348)]
        stg = B.compute_basis_stats(pts_gap, now=BASE_T, current=cur)
        expect(results, "缺口 48 桶：30d 671 条、覆盖率 0.931944、仍可用（缺失不补、不伪造）",
               stg["data_status"] == "ok" and stg["insufficient"] is False
               and stg["sample_count"] == 671
               and stg["sample_counts"] == {"24h": 24, "7d": 168, "30d": 671}
               and _approx(stg["data_coverage"], 0.931944, 1e-5)
               and abs(stg["median_30d_pct"]) < 1e-12)

        # ---------- K 线 Provider（离线假 session） ----------
        t_ms = int(BASE_T * 1000)

        def _prov(routes):
            return BasisHistoryProvider(session=FakeSession(routes))

        expect(results, "_interval 周期映射（okx 1H/15m、bybit 60、binance 1h/15m、gate 4h、bitget 1h）",
               BasisHistoryProvider._interval("okx", 60) == "1H"
               and BasisHistoryProvider._interval("okx", 15) == "15m"
               and BasisHistoryProvider._interval("bybit", 60) == "60"
               and BasisHistoryProvider._interval("binance", 60) == "1h"
               and BasisHistoryProvider._interval("binance", 15) == "15m"
               and BasisHistoryProvider._interval("gate", 240) == "4h"
               and BasisHistoryProvider._interval("bitget", 60) == "1h")
        p_bn = _prov({"fapi.binance.com": [[t_ms, 0, 0, 0, 1000.0, 0]]})
        r_bn = p_bn._closes("binance", "AUSDT", 10.0, 60, BASE_T, 1.0)
        p_by = _prov({"api.bybit.com": {"retCode": 0, "result": {"list": [[t_ms, 0, 0, 0, 200.0, 0]]}}})
        r_by = p_by._closes("bybit", "AUSDT", 1.0, 60, BASE_T, 1.0)
        p_gt = _prov({"api.gateio.ws": [{"t": t_ms, "c": 300.0}]})
        r_gt = p_gt._closes("gate", "A_USDT", 1.0, 60, BASE_T, 1.0)
        p_bg = _prov({"api.bitget.com": {"code": "00000", "data": [[t_ms, 0, 0, 0, 400.0, 0]]}})
        r_bg = p_bg._closes("bitget", "AUSDT", 1.0, 60, BASE_T, 1.0)
        p_ok = _prov({"www.okx.com": {"code": "0", "data": [[t_ms, 0, 0, 0, 500.0, 0]]}})
        r_ok = p_ok._closes("okx", "A-USDT-SWAP", 1.0, 60, BASE_T, 1.0)
        expect(results, "五所公开 K 线解析 + 乘数归一（binance 1000/10=100、其余 200/300/400/500）",
               _approx(r_bn.get(t_ms), 100.0, 1e-9) and _approx(r_by.get(t_ms), 200.0, 1e-9)
               and _approx(r_gt.get(t_ms), 300.0, 1e-9) and _approx(r_bg.get(t_ms), 400.0, 1e-9)
               and _approx(r_ok.get(t_ms), 500.0, 1e-9))
        expect(results, "错误码/不支持交易所/缺合约/空 K 线均显式报错（不静默返回假数据）",
               _raises(lambda: _prov({"api.bybit.com": {"retCode": 10001, "retMsg": "bad"}})
                       ._closes("bybit", "AUSDT", 1.0, 60, BASE_T, 1.0), "retCode")
               and _raises(lambda: _prov({"api.bitget.com": {"code": "40001", "msg": "bad"}})
                           ._closes("bitget", "AUSDT", 1.0, 60, BASE_T, 1.0), "bitget code")
               and _raises(lambda: _prov({"www.okx.com": {"code": "50011", "msg": "bad"}})
                           ._closes("okx", "A-USDT-SWAP", 1.0, 60, BASE_T, 1.0), "okx code")
               and _raises(lambda: _prov({})._closes("kucoin", "AUSDT", 1.0, 60, BASE_T, 1.0),
                           "不支持基差历史K线")
               and _raises(lambda: _prov({})._closes("binance", "", 1.0, 60, BASE_T, 1.0),
                           "缺少合约代码")
               and _raises(lambda: _prov({"fapi.binance.com": []})
                           ._closes("binance", "AUSDT", 1.0, 60, BASE_T, 1.0), "K线为空"))
        sess_retry = FakeSession({"example.test/x": [FakeResp(500, text="boom"), FakeResp(200, {"ok": 1})]})
        got = BasisHistoryProvider(session=sess_retry)._get("https://example.test/x", {"a": 1}, "unit")
        sess_fail = FakeSession({"example.test/y": [FakeResp(502, text="bad1"), FakeResp(502, text="bad2")]})
        expect(results, "_get 失败重试一次：500→200 成功（2 次请求）；连续 502 → 请求失败（2 次请求）",
               got == {"ok": 1} and len(sess_retry.calls) == 2
               and _raises(lambda: BasisHistoryProvider(session=sess_fail)
                           ._get("https://example.test/y", {}, "unit2"), "请求失败")
               and len(sess_fail.calls) == 2)

        # ---------- fetch_series 对齐/乘数/缓存/因果 ----------
        t0 = int(BASE_T * 1000)
        t_old = t0 - 90 * 3600 * 1000
        t2 = t0 - 2 * 3600 * 1000
        t1 = t0 - 3600 * 1000
        t_fut = t0 + 3600 * 1000
        rows_bn = [[t_old, 0, 0, 0, 1.0, 0], [t2, 0, 0, 0, 98.0, 0], [t1, 0, 0, 0, 99.0, 0],
                   [t0, 0, 0, 0, 100.0, 0], [t_fut, 0, 0, 0, 1.0, 0]]
        rows_by = [[t_old, 0, 0, 0, 1.0, 0], [t2, 0, 0, 0, 990.0, 0], [t1, 0, 0, 0, 980.0, 0],
                   [t0, 0, 0, 0, 990.0, 0], [t_fut, 0, 0, 0, 1.0, 0]]
        sess_fs = FakeSession({
            "fapi.binance.com": rows_bn,
            "api.bybit.com": {"retCode": 0, "result": {"list": rows_by}},
        })
        prov_fs = BasisHistoryProvider(session=sess_fs)
        identZ = B.basis_identity("Z", "binance", "ZUSDT", "bybit", "ZUSDT", 1.0, 10.0, 1.0, 10.0)
        now0 = BASE_T + 3600.0
        zpts = prov_fs.fetch_series(identZ, now=now0, lookback_days=1.0, bar_min=60.0)
        expect(results, "fetch_series：两腿时间戳对齐、只保留已完成 K 线（3 点）、乘数归一后算基差",
               len(zpts) == 3
               and [p["ts"] for p in zpts] == [BASE_T - 7200.0, BASE_T - 3600.0, BASE_T]
               and _approx(zpts[0]["basis_pct"], -1.0 / 98.0 * 100.0, 1e-9)
               and _approx(zpts[1]["basis_pct"], 1.0 / 99.0 * 100.0, 1e-9)
               and _approx(zpts[2]["basis_pct"], 1.0, 1e-9)
               and all(p["bar_seconds"] == 3600 and p["source"] == "kline_close_60m"
                       and p["price_basis"] == "per_coin_normalized" for p in zpts)
               and len(sess_fs.calls) == 2
               and sess_fs.calls[0][1].get("interval") == "1h"
               and sess_fs.calls[1][1].get("interval") == "60")
        prov_fs.fetch_series(identZ, now=now0, lookback_days=1.0, bar_min=60.0)
        expect(results, "同腿 K 线缓存复用：同 now 再取不重复请求（仍 2 次）", len(sess_fs.calls) == 2)
        prov_fs.fetch_series(identZ, now=now0 + 901.0, lookback_days=1.0, bar_min=60.0)
        expect(results, "缓存过期（>900s）后重新拉取两腿（4 次）", len(sess_fs.calls) == 4)
        sess_only_fut = FakeSession({
            "fapi.binance.com": [[t_fut, 0, 0, 0, 100.0, 0]],
            "api.bybit.com": {"retCode": 0, "result": {"list": [[t_fut, 0, 0, 0, 100.0, 0]]}},
        })
        identF = B.basis_identity("F", "binance", "FUSDT", "bybit", "FUSDT")
        expect(results, "只有未完成/未来 K 线时拒绝（两腿没有对齐的已完成K线）",
               _raises(lambda: BasisHistoryProvider(session=sess_only_fut)
                       .fetch_series(identF, now=now0, lookback_days=1.0, bar_min=60.0),
                       "两腿没有对齐的已完成K线"))

        # ---------- 服务：按需回填、重试窗、错误缓存、留痕限频、状态 ----------
        fp = FakeProvider(_points_basis(lambda i: 0.01 * i, n=30))
        st_svc = BasisHistoryStore(None)
        svc = BasisHistoryService(store=st_svc, provider=fp, enabled=True, backfill_enabled=True)
        key_a = B.basis_key(A_IDENT)
        r1 = svc.ensure_history(A_IDENT, now=BASE_T)
        expect(results, "ensure_history：拉取 30 点入库，请求参数使用 30d/60m",
               r1 == {"status": "ok", "added": 30, "fetched": 30, "error": "", "history_key": key_a}
               and fp.calls[0] == {"key": key_a, "now": BASE_T, "lookback_days": 30.0, "bar_min": 60.0})
        r2 = svc.ensure_history(A_IDENT, now=BASE_T + 100.0)
        expect(results, "重试窗口内（100s < 900s）直接复用结果，不再请求",
               r2 == r1 and len(fp.calls) == 1)
        r3 = svc.ensure_history(A_IDENT, now=BASE_T + 901.0)
        expect(results, "超过重试窗口重新拉取：样本已存在 added=0、fetched=30",
               r3["status"] == "ok" and r3["added"] == 0 and r3["fetched"] == 30
               and len(fp.calls) == 2)
        r4 = svc.ensure_history(A_IDENT, now=BASE_T + 902.0, force=True)
        expect(results, "force=True 绕过重试窗",
               r4["status"] == "ok" and r4["added"] == 0 and len(fp.calls) == 3)
        ident_err = B.basis_identity("E", "binance", "EUSDT", "bybit", "EUSDT")
        fp.fail = True
        r5 = svc.ensure_history(ident_err, now=BASE_T + 10.0)
        r6 = svc.ensure_history(ident_err, now=BASE_T + 15.0)
        expect(results, "拉取异常记录 error 且缓存错误结果（不反复轰炸接口）",
               r5["status"] == "error" and r5["added"] == 0 and r5["error"] == "boom"
               and r6 == r5 and len(fp.calls) == 4)
        snap_err = svc.analyze(ident_err, now=BASE_T + 15.0,
                               price_long=100.0, price_short=99.9, backfill=True)
        expect(results, "无历史分析：no_history + 预测全部不可用 + 状态 NEUTRAL（仍保留当前观察基差）",
               snap_err["status"] == "no_history"
               and snap_err["history"]["status"] == "error"
               and snap_err["history"]["samples_loaded"] == 0
               and snap_err["stats"]["insufficient"] is True
               and all(v["available"] is False for v in snap_err["predictions"].values())
               and snap_err["state"]["state"] == "NEUTRAL"
               and snap_err["state"]["insufficient"] is True
               and snap_err["current"]["available"] is True
               and _approx(snap_err["current"]["basis_pct"], 0.1, 1e-9))
        svc_dis = BasisHistoryService(store=BasisHistoryStore(None), provider=FakeProvider(),
                                      enabled=False, backfill_enabled=True)
        rd = svc_dis.ensure_history(A_IDENT, now=BASE_T)
        sd = svc_dis.analyze(A_IDENT, now=BASE_T, price_long=100.0, price_short=99.9)
        expect(results, "模型关闭：disabled、samples_loaded=0、预测不可用",
               rd["status"] == "disabled" and sd["history"]["status"] == "disabled"
               and sd["history"]["samples_loaded"] == 0
               and all(v["available"] is False for v in sd["predictions"].values())
               and sd["status"] == "no_history")

        idC = B.basis_identity("C", "binance", "CUSDT", "bybit", "CUSDT")
        st_obs = BasisHistoryStore(None)
        svc_obs = BasisHistoryService(store=st_obs, provider=None, enabled=True, backfill_enabled=False)
        o1 = svc_obs.observe(idC, price_long=100.0, price_short=99.9, now=BASE_T, source="live")
        o2 = svc_obs.observe(idC, price_long=100.0, price_short=99.9, now=BASE_T + 10.0, source="live")
        o3 = svc_obs.observe(idC, price_long=100.0, price_short=99.9, now=BASE_T + 300.0, source="live")
        o4 = svc_obs.observe(idC, price_long=100.0, price_short=99.9, now=BASE_T + 301.0, source="live")
        o5 = svc_obs.observe(idC, price_long=100.0, price_short=99.9, now=BASE_T + 601.0, source="live")
        o_bad = svc_obs.observe(idC, price_long=0.0, price_short=99.9, now=BASE_T + 2000.0)
        expect(results, "实时观察留痕限频 300s：留痕 True/False/True/False/True，共 3 条（非观察序号重复）",
               o1["persisted"] is True and o2["persisted"] is False and o3["persisted"] is True
               and o4["persisted"] is False and o5["persisted"] is True
               and st_obs.count(idC) == 3 and o1["history_key"] == B.basis_key(idC)
               and _approx(o1["basis_pct"], 0.1, 1e-9))
        expect(results, "无效价格不落库（available=False、persisted=False、不伪造）",
               o_bad["available"] is False and o_bad["persisted"] is False
               and o_bad["reason"] == "invalid_price" and st_obs.count(idC) == 3)
        idD = B.basis_identity("D", "binance", "DUSDT", "bybit", "DUSDT")
        st_pc = BasisHistoryStore(None)
        svc_pc = BasisHistoryService(store=st_pc, provider=None, enabled=True, backfill_enabled=False)
        cur_d1 = B.observation_basis(100.0, 99.9, ts=BASE_T, source="manual")
        snap_d1 = svc_pc.analyze(idD, now=BASE_T, current=cur_d1, backfill=False, persist_current=True)
        cur_d2 = B.observation_basis(100.0, 99.9, ts=BASE_T + 10.0, source="manual")
        snap_d2 = svc_pc.analyze(idD, now=BASE_T + 10.0, current=cur_d2, backfill=False, persist_current=True)
        expect(results, "analyze persist_current 同样遵守 300s 限频（首条留痕、第二条跳过）",
               snap_d1["current"].get("persisted") is True
               and snap_d2["current"].get("persisted") is False
               and st_pc.count(idD) == 1)

        # ---------- 展示行 format_basis_line ----------
        pts_sin = _points_basis(lambda i: 0.05 * math.sin(2.0 * math.pi * i / 24.0))
        svc_sin = _seeded_service(pts_sin)
        snap_q = svc_sin.analyze(A_IDENT, now=BASE_T, price_long=100.0, price_short=99.95,
                                 qty_base=250.0, entry_spread=0.05, backfill=False)
        line = format_basis_line(snap_q, "24h")
        expect(results, "展示行：观察基差/中位/σ/样本/覆盖率/状态/预测/有利不利/压力损失/可信度齐全",
               _has(line, "观察基差 +0.0500%", "24h中位", "30d中位", "百分位", "σ", "样本 719",
                    "覆盖率", "基差状态", "24h预期变化", "有利/不利", "压力损失", "样本 695", "可信度 high"),
               line[:120])
        snap_noref = svc_sin.analyze(A_IDENT, now=BASE_T, price_long=100.0, price_short=99.95, backfill=False)
        line_noref = format_basis_line(snap_noref, "24h")
        expect(results, "未给数量/参考价：展示不抛异常，金额用 — 占位",
               _has(line_noref, "24h预期变化", "($—)", "中位 $—"))
        snap30 = svc.analyze(A_IDENT, now=BASE_T, price_long=100.0, price_short=99.9,
                             qty_base=10.0, backfill=False)
        line30_4h = format_basis_line(snap30, "4h")
        line30_24h = format_basis_line(snap30, "24h")
        expect(results, "30 点种子：4h 可预测（样本 26）、24h 不可预测 → 明确写样本不足不输出",
               _has(line30_4h, "历史样本不足", "4h预期变化", "样本 26")
               and _has(line30_24h, "24h预测：样本不足，不输出预测值"))
        expect(results, "None 输入返回空串", format_basis_line(None) == "")


# ====================================================================== 场景 9
def scenario_9_three_basis_calibers(results: list[bool]) -> None:
    """三口径分离：观察基差（统一口径）/可执行基差（盘口深度VWAP）/实际成交基差（真实成交均价）。"""
    obs = B.observation_basis(1000.0, 2000.0, ts=10.0, source="x",
                              price_mult_long=100.0, price_mult_short=200.0)
    expect(results, "观察基差：按乘数归一为每币价格 10/10，spread 0、pct 0、bps 0",
               obs["available"] is True and _approx(obs["price_long"], 10.0, 1e-9)
               and _approx(obs["price_short"], 10.0, 1e-9)
               and _approx(obs["spread"], 0.0, 1e-9) and _approx(obs["basis_pct"], 0.0, 1e-9)
               and _approx(obs["basis_bps"], 0.0, 1e-9)
               and obs["price_basis"] == "per_coin_normalized"
               and obs["source"] == "x" and obs["ts"] == 10.0 and obs["reason"] == "")
    bad = B.observation_basis(0.0, 100.0)
    expect(results, "观察基差：无效价格 available=False / invalid_price，不伪造数",
               bad["available"] is False and bad["reason"] == "invalid_price"
               and bad["spread"] is None and bad["basis_pct"] is None
               and B.normalize_leg_price(1000.0, 100.0) == 10.0
               and B.normalize_leg_price(-1.0, 1.0) is None)
    fb = B.fill_basis(avg_price_long=1002.0, avg_price_short=1996.0,
                      long_price_mult=100.0, short_price_mult=200.0, ts=20.0, phase="entry")
    expect(results, "成交基差：真实成交均价 1002/1996 归一为 10.02/9.98，pct=0.3992016%，来源 actual_fill",
               fb["available"] is True and _approx(fb["price_long"], 10.02, 1e-9)
               and _approx(fb["price_short"], 9.98, 1e-9)
               and _approx(fb["spread"], 0.04, 1e-9)
               and _approx(fb["basis_pct"], 0.04 / 10.02 * 100.0, 1e-9)
               and _approx(fb["basis_bps"], 0.04 / 10.02 * 10000.0, 1e-7)
               and fb["phase"] == "entry" and fb["source"] == "actual_fill"
               and fb["price_basis"] == "actual_fill_vwap_per_coin"
               and _approx(fb["long_price_native"], 1002.0, 1e-9)
               and _approx(fb["short_price_native"], 1996.0, 1e-9)
               and fb["ts"] == 20.0)
    empty = B._book_vwap(([], []), BUY, 1.0)
    expect(results, "空盘口 VWAP：enough=False / empty_book_or_invalid_qty",
               empty["enough"] is False and empty["vwap"] is None and empty["impact_bps"] is None
               and empty["reason"] == "empty_book_or_invalid_qty")
    ex = B.executable_basis(
        long_book=([(990.0, 5.0)], [(1000.0, 5.0), (1010.0, 5.0)]),
        short_book=([(1000.0, 10.0)], [(1010.0, 10.0)]),
        long_side=BUY, short_side=SELL, qty_long_base=10.0, qty_short_base=10.0,
        long_price_mult=100.0, short_price_mult=100.0, phase="open", ts=BASE_T,
    )
    expect(results, "可执行基差（开仓）：多腿吃 asks VWAP 1005→10.05（冲击 50bps），空腿吃 bids 1000→10.0",
               ex["available"] is True and _approx(ex["price_long"], 10.05, 1e-9)
               and _approx(ex["price_short"], 10.0, 1e-9)
               and _approx(ex["spread"], 0.05, 1e-9)
               and _approx(ex["basis_pct"], 0.05 / 10.05 * 100.0, 1e-9)
               and ex["phase"] == "open" and ex["long_side"] == BUY and ex["short_side"] == SELL
               and ex["price_basis"] == "order_book_vwap_per_coin"
               and _approx(ex["qty_long_base"], 10.0, 1e-9)
               and _approx(ex["qty_short_base"], 10.0, 1e-9))
    expect(results, "可执行基差两腿明细：VWAP/顶档/冲击/成交量",
               _approx(ex["long"]["vwap_native"], 1005.0, 1e-9)
               and _approx(ex["long"]["vwap_coin"], 10.05, 1e-9)
               and _approx(ex["long"]["top_native"], 1000.0, 1e-9)
               and _approx(ex["long"]["top_coin"], 10.0, 1e-9)
               and _approx(ex["long"]["impact_bps"], 50.0, 1e-9)
               and _approx(ex["long"]["filled_native"], 10.0, 1e-9)
               and ex["long"]["side"] == BUY
               and _approx(ex["short"]["vwap_native"], 1000.0, 1e-9)
               and _approx(ex["short"]["vwap_coin"], 10.0, 1e-9)
               and _approx(ex["short"]["impact_bps"], 0.0, 1e-9))
    thin = B.executable_basis(
        long_book=([(990.0, 20.0)], [(1000.0, 5.0)]),
        short_book=([(1000.0, 20.0)], [(1010.0, 20.0)]),
        long_side=BUY, short_side=SELL, qty_long_base=20.0, qty_short_base=10.0,
        long_price_mult=100.0, short_price_mult=100.0, phase="open",
    )
    expect(results, "深度不足：available=False、spread/pct 为 None、原因注明 long:insufficient_depth",
               thin["available"] is False and thin["spread"] is None and thin["basis_pct"] is None
               and thin["long"]["available"] is False
               and thin["long"]["reason"] == "insufficient_depth"
               and _approx(thin["long"]["filled_native"], 5.0, 1e-9)
               and _approx(thin["long"]["target_native"], 20.0, 1e-9)
               and thin["short"]["available"] is True
               and thin["reason"] == "long:insufficient_depth")
    exc = B.executable_basis(
        long_book=([(990.0, 10.0)], [(1000.0, 10.0)]),
        short_book=([(1000.0, 10.0)], [(1010.0, 10.0)]),
        long_side=SELL, short_side=BUY, qty_long_base=10.0, qty_short_base=10.0,
        long_price_mult=100.0, short_price_mult=100.0, phase="close", ts=BASE_T,
    )
    expect(results, "可执行基差（平仓）：多腿卖 bids 990→9.9、空腿买 asks 1010→10.1，spread −0.2",
               exc["available"] is True and _approx(exc["price_long"], 9.9, 1e-9)
               and _approx(exc["price_short"], 10.1, 1e-9)
               and _approx(exc["spread"], -0.2, 1e-9)
               and _approx(exc["basis_pct"], -0.2 / 9.9 * 100.0, 1e-9)
               and exc["phase"] == "close" and exc["long_side"] == SELL and exc["short_side"] == BUY
               and _approx(exc["long"]["vwap_native"], 990.0, 1e-9)
               and _approx(exc["short"]["vwap_native"], 1010.0, 1e-9)
               and _approx(exc["long"]["vwap_coin"], 9.9, 1e-9)
               and _approx(exc["short"]["vwap_coin"], 10.1, 1e-9))

    # ---------- 引擎三口径写入 + 落盘 + 审计 ----------
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        svc = _seeded_service(_points_basis(lambda i: 0.05 * math.sin(2.0 * math.pi * i / 24.0)))
        eng.basis = svc
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        out, pos = _open_a(eng, src, clock)
        expect(results, "开仓动作 OPEN；仓位 identity 为归一化组合键；历史留痕含开仓观察点（719+1=720）",
               out["actions"][0].type == "OPEN" and out["actions"][0].coin == "A"
               and pos.basis_identity == A_IDENT
               and svc.store.count(A_IDENT) == 720)
        series = svc.store.load_series(A_IDENT)
        expect(results, "实时观察点按 ts=BASE_T、source=preflight_bbo_mid 落库，pct=0.0",
               len(series) == 720
               and series[-1]["ts"] == BASE_T
               and series[-1]["source"] == "preflight_bbo_mid"
               and _approx(series[-1]["basis_pct"], 0.0, 1e-9))
        ob = pos.entry_observation_basis or {}
        expect(results, "观察口径：BBO 中价 1.0/1.0 → 0%，per_coin_normalized，已留痕",
               ob.get("available") is True and _approx(ob.get("basis_pct"), 0.0, 1e-9)
               and _approx(ob.get("spread"), 0.0, 1e-9)
               and _approx(ob.get("price_long"), 1.0, 1e-9)
               and _approx(ob.get("price_short"), 1.0, 1e-9)
               and ob.get("source") == "preflight_bbo_mid"
               and ob.get("price_basis") == "per_coin_normalized"
               and ob.get("persisted") is True
               and ob.get("history_key") == B.basis_key(A_IDENT))
        exb = pos.entry_executable_basis or {}
        expect(results, "可执行口径：盘口深度 VWAP、phase=open、多买空卖、数量≈250 币/腿，无 persisted 概念",
               exb.get("available") is True and _approx(exb.get("spread"), 0.0, 1e-6)
               and _approx(exb.get("basis_pct"), 0.0, 1e-6)
               and exb.get("price_basis") == "order_book_vwap_per_coin"
               and exb.get("phase") == "open"
               and exb.get("long_side") == BUY and exb.get("short_side") == SELL
               and exb.get("long", {}).get("side") == BUY and exb.get("short", {}).get("side") == SELL
               and _approx(exb["long"].get("vwap_coin"), 1.0, 1e-9)
               and _approx(exb["short"].get("vwap_coin"), 1.0, 1e-9)
               and _approx(exb["long"].get("impact_bps"), 0.0, 1e-9)
               and _approx(exb.get("qty_long_base"), 250.0, 1e-6)
               and _approx(exb.get("qty_short_base"), 250.0, 1e-6)
               and 200.0 < float(exb.get("qty_long_base") or 0.0) < 300.0
               and "persisted" not in exb)
        flb = pos.entry_fill_basis or {}
        expect(results, "成交口径：真实成交均价 1.0002/0.9998 → spread 0.0004、pct 0.039992%，来源 actual_fill",
               flb.get("available") is True
               and _approx(flb.get("price_long"), 1.0002, 1e-6)
               and _approx(flb.get("price_short"), 0.9998, 1e-6)
               and _approx(flb.get("spread"), 0.0004, 1e-6)
               and _approx(flb.get("basis_pct"), 0.0004 / 1.0002 * 100.0, 1e-5)
               and flb.get("price_basis") == "actual_fill_vwap_per_coin"
               and flb.get("phase") == "entry" and flb.get("source") == "actual_fill"
               and _approx(flb.get("long_price_native"), 1.0002, 1e-6)
               and _approx(flb.get("short_price_native"), 0.9998, 1e-6)
               and flb.get("ts") == BASE_T)
        expect(results, "三口径 price_basis 互不相同；入场基差字段取成交口径（真实成交价）",
               len({ob.get("price_basis"), exb.get("price_basis"), flb.get("price_basis")}) == 3
               and _approx(pos.entry_basis_pct, flb.get("basis_pct"), 1e-12)
               and _approx(pos.entry_basis_spread, flb.get("spread"), 1e-12)
               and _approx(pos.entry_price_long, 1.0002, 1e-6)
               and _approx(pos.entry_price_short, 0.9998, 1e-6))
        refs = pos.basis_arrival_refs or {}
        expect(results, "到达盘口基准（开仓前 BBO）落库：valid、source=preflight_bbo、1.0/1.0",
               refs.get("valid") is True and refs.get("source") == "preflight_bbo"
               and _approx(refs.get("long", {}).get("bid"), 1.0, 1e-9)
               and _approx(refs.get("long", {}).get("ask"), 1.0, 1e-9)
               and _approx(refs.get("short", {}).get("bid"), 1.0, 1e-9)
               and _approx(refs.get("short", {}).get("ask"), 1.0, 1e-9)
               and refs.get("long", {}).get("exchange") == "binance"
               and refs.get("short", {}).get("exchange") == "bybit")
        n = float(pos.notional_usd)
        exp = pos.entry_expected_net or {}
        expect(results, "综合预期：资金费/基差/费用/滑点独立，净值 = 资金费+基差−费用−滑点",
               _approx(pos.entry_expected_funding_usd, round(n * 0.03, 6), 1e-9)
               and _approx(pos.entry_expected_fees_usd, round(n * 0.0021, 6), 1e-9)
               and _approx(pos.entry_expected_slippage_usd, round(n * 0.0008, 6), 1e-9)
               and pos.entry_expected_basis_usd is not None and pos.entry_expected_net_usd is not None
               and abs(float(pos.entry_expected_net_usd) - (
                   float(pos.entry_expected_funding_usd) + float(pos.entry_expected_basis_usd)
                   - float(pos.entry_expected_fees_usd) - float(pos.entry_expected_slippage_usd))) < 1e-4
               and _approx(pos.entry_expected_horizon_h, 24.0, 1e-9)
               and exp.get("fields_independent") is True
               and exp.get("basis_affects_trading_decision") is True
               and exp.get("horizon_key") == "24h")
        by = exp.get("by_horizon") or {}
        expect(results, "五期限综合预期均为 ok 且有基差/净值",
               set(by) == {"1h", "4h", "8h", "12h", "24h"}
               and all(by[k].get("status") == "ok"
                       and by[k].get("expected_basis_pnl_usd") is not None
                       and by[k].get("expected_net_pnl_usd") is not None
                       and by[k].get("basis_affects_trading_decision") is True for k in by))
        snap = pos.last_basis_snapshot or {}
        expect(results, "持仓基差快照：状态在 4 状态内、预测 24h 可用、保守预测收益已接入决策",
               pos.last_basis_state in B.BASIS_STATES
               and (snap.get("predictions") or {}).get("24h", {}).get("available") is True
               and isinstance(pos.last_basis_decision, dict) and pos.last_basis_decision.get("applied") is True
               and snap.get("state", {}).get("state_affects_trading_decision") is False
               and snap.get("history_key") == B.basis_key(A_IDENT))
        rep = eng.status_report().get("basis_model") or {}
        expect(results, "状态报告：enabled、affects_trading_decision=True、24h、仓位状态/决策映射",
               rep.get("enabled") is True and rep.get("affects_trading_decision") is True
               and rep.get("expected_horizon") == "24h"
               and (rep.get("position_decisions") or {}).get(pos.id) == pos.last_basis_decision
               and (rep.get("position_states") or {}).get(pos.id) == pos.last_basis_state)
        expect(results, "日志：预检/开仓基差模型行、保守决策行、成交基差、已建仓",
               any(_has(x, "基差决策 A[24h]") for x in logs)
               and any(_has(x, "基差模型 开仓 A", "成交基差", "决策用保守基差") for x in logs)
               and any(_has(x, "✓ 已建仓 A") for x in logs))
        rows = _read_jsonl(Path(tmp) / "audit" / LEDGER_FILE)
        evs = _read_jsonl(Path(tmp) / "audit" / EVENTS_FILE)
        d = rows[0]["data"] if rows else {}
        expect(results, "审计 OPEN：三口径基差/identity/状态/综合预期完整，链校验通过",
               len(rows) == 1 and rows[0]["type"] == "OPEN" and eng.ledger.verify()["ok"] is True
               and d.get("basis_identity") == pos.basis_identity
               and _approx((d.get("entry_fill_basis") or {}).get("basis_pct"),
                           pos.entry_fill_basis.get("basis_pct"), 1e-12)
               and _approx((d.get("entry_observation_basis") or {}).get("basis_pct"), 0.0, 1e-9)
               and (d.get("entry_executable_basis") or {}).get("available") is True
               and _approx(d.get("entry_basis_pct"), pos.entry_basis_pct, 1e-12)
               and d.get("basis_state") == pos.last_basis_state
               and _approx((d.get("entry_expected_net") or {}).get("expected_basis_pnl_usd"),
                           pos.entry_expected_basis_usd, 1e-12)
               and _approx(d.get("entry_expected_basis_usd"), pos.entry_expected_basis_usd, 1e-12))
        ev_types = {e.get("type") for e in evs}
        open_ev = [e for e in evs if e.get("type") == "BASIS_OPEN_SNAPSHOT"]
        fc_ev = [e for e in evs if e.get("type") == "BASIS_FORECAST"]
        expect(results, "审计事件：CANDIDATE/DECISION/BASIS_OPEN_SNAPSHOT/BASIS_FORECAST/CASHFLOW_FORECAST",
               {"CANDIDATE_SNAPSHOT", "DECISION", "BASIS_OPEN_SNAPSHOT",
                "BASIS_FORECAST", "CASHFLOW_FORECAST"} <= ev_types
               and len(open_ev) == 1 and len(fc_ev) == 1
               and _has((open_ev[0].get("data") or {}).get("note") or "", "三口径")
               and (open_ev[0].get("data") or {}).get("entry_fill_basis") is not None
               and (open_ev[0].get("data") or {}).get("entry_executable_basis") is not None
               and (open_ev[0].get("data") or {}).get("entry_observation_basis") is not None)
        fc = (fc_ev[0].get("data") or {}).get("forecast") or {}
        expect(results, "BASIS_FORECAST：预期基差独立字段非空且声明已接入交易决策",
               fc.get("expected_basis_pnl_usd") is not None
               and fc.get("basis_affects_trading_decision") is True
               and isinstance(fc.get("basis_decision"), dict))


# ====================================================================== 场景 10
def scenario_10_decision_invariant(results: list[bool]) -> None:
    """第一阶段：基差预期只展示/记录，不改变候选排序、预检结果与自动开仓结果。"""

    def _mk(tmp: str, clock: Clock, seed_fn) -> tuple:
        eng, src, clients, store, logs = build_engine(tmp, clock)
        st = BasisHistoryStore(None)
        if seed_fn is not None:
            st.add_points(A_IDENT, _points_basis(seed_fn), source="test_seed")
            st.add_points(B_IDENT, _points_basis(seed_fn), source="test_seed")
        eng.basis = BasisHistoryService(store=st, provider=None, enabled=True, backfill_enabled=False)
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        return eng, src, clients, store, logs

    with _settings(), tempfile.TemporaryDirectory() as tmp:
        fav = _mk(Path(tmp) / "fav", Clock(), lambda i: -1.44 + 0.002 * i)
        adv = _mk(Path(tmp) / "adv", Clock(), lambda i: 1.44 - 0.002 * i)
        non = _mk(Path(tmp) / "non", Clock(), None)
        engines = [fav, adv, non]

        # ---------- 排序函数与预检结果在三种基差历史下完全一致 ----------
        rank_snap = []
        pre_ok = []
        for eng, src, clients, store, logs in engines:
            clock = Clock()
            cand_a = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
            cand_b = make_opp("B", "gate", -2.0, "bybit", 1.0, price=1.0, price_gap=-0.1)
            cand_a.ts = clock.now()
            cand_b.ts = clock.now()
            pol = eng.policy
            # 真实流程：决策前先按需挂载候选保守基差决策（run_once 1.75 步），再排序与预检
            eng._basis_attach_candidates_for_decision([cand_a, cand_b], clock.now())
            pre = [(pol.expected_net_pct(o), pol.annualized_net_pct(o)) for o in (cand_a, cand_b)]
            why = eng._preflight(cand_a, 250.0)
            post = [(pol.expected_net_pct(o), pol.annualized_net_pct(o)) for o in (cand_a, cand_b)]
            rank_snap.append((pre, post))
            pre_ok.append(why == "")
            cand_a._b10 = (cand_a, why)
        expect(results, "三种基差历史下预检均通过", all(pre_ok), str(pre_ok))
        # 新语义：预检前已挂载决策，排序指标不再受预检影响；且有利历史 > 无历史 > 不利历史
        fav_pre, non_pre, adv_pre = rank_snap[0][0], rank_snap[2][0], rank_snap[1][0]
        expect(results, "排序指标：预检前后一致；有利历史提升、不利历史降低候选净收益",
               rank_snap[0][0] == rank_snap[0][1]
               and rank_snap[1][0] == rank_snap[1][1]
               and rank_snap[2][0] == rank_snap[2][1]
               and fav_pre[0][0] > non_pre[0][0] > adv_pre[0][0],
               f"fav={fav_pre[0][0]:+.4f} non={non_pre[0][0]:+.4f} adv={adv_pre[0][0]:+.4f}")

        # ---------- 预检附加的基差预期仅展示字段：fav / adv / none 三种状态 ----------
        # _preflight 接收的 cand 对象即被附加属性，重新构造以便断言
        def _pre_cand(eng) -> tuple:
            clock = Clock()
            c = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
            c.ts = clock.now()
            why = eng._preflight(c, 250.0)
            return c, why

        c_fav, _ = _pre_cand(fav[0])
        c_adv, _ = _pre_cand(adv[0])
        c_non, _ = _pre_cand(non[0])
        ef, ea, en = (c._basis_expected for c in (c_fav, c_adv, c_non))
        expect(results, "预检综合预期：三种情况均声明字段独立、已接入决策，且保留全部 5 期限",
               all(e.get("fields_independent") is True
                   and e.get("basis_affects_trading_decision") is True
                   and len(c._basis_snapshot.get("predictions") or {}) == 5
                   for c, e in ((c_fav, ef), (c_adv, ea), (c_non, en))))
        expect(results, "预期基差收益：有利历史 +0.12、不利历史 −0.12、空历史 None",
               0.10 < float(ef.get("expected_basis_pnl_usd")) < 0.14
               and -0.14 < float(ea.get("expected_basis_pnl_usd")) < -0.10
               and en.get("expected_basis_pnl_usd") is None,
               f"fav={ef.get('expected_basis_pnl_usd')} adv={ea.get('expected_basis_pnl_usd')}")
        expect(results, "综合预期状态：fav/adv=ok、none=basis_prediction_unavailable",
               ef.get("status") == "ok" and ea.get("status") == "ok"
               and en.get("status") == "basis_prediction_unavailable")
        pf = c_fav._basis_snapshot["predictions"]["24h"]
        pa = c_adv._basis_snapshot["predictions"]["24h"]
        expect(results, "有利历史 24h 预测：预期变化 +0.048%、有利概率 1.0、不利 0.0、样本 695/条件 125、可信度 high",
               _approx(pf["expected_change_pct"], 0.048, 1e-6)
               and _approx(pf["favorable_probability"], 1.0, 1e-9)
               and _approx(pf["adverse_probability"], 0.0, 1e-9)
               and pf["sample_count"] == 695 and pf["conditional_sample_count"] == 125
               and _approx(pf["similar_state_weight"], 0.85, 1e-9)
               and pf["model_credibility"] == "high")
        expect(results, "不利历史 24h 预测：预期变化 −0.048%、不利概率 1.0、有利 0.0",
               _approx(pa["expected_change_pct"], -0.048, 1e-6)
               and _approx(pa["favorable_probability"], 0.0, 1e-9)
               and _approx(pa["adverse_probability"], 1.0, 1e-9)
               and pa["sample_count"] == 695 and pa["conditional_sample_count"] == 125
               and _approx(pa["similar_state_weight"], 0.85, 1e-9)
               and pa["model_credibility"] == "high")
        by_f = ef.get("by_horizon") or {}
        by_a = ea.get("by_horizon") or {}
        expect(results, "by_horizon[24h]：fav 预期基差 +0.12（样本 695/条件 125/high），adv 反向",
               _approx(by_f["24h"].get("expected_basis_pnl_usd"), 0.12, 1e-4)
               and by_f["24h"].get("basis_sample_count") == 695
               and by_f["24h"].get("basis_conditional_sample_count") == 125
               and by_f["24h"].get("basis_model_credibility") == "high"
               and _approx(by_a["24h"].get("expected_basis_pnl_usd"), -0.12, 1e-4)
               and by_a["24h"].get("basis_sample_count") == 695
               and by_a["24h"].get("basis_model_credibility") == "high")
        expect(results, "预检日志含保守基差决策行；空历史标注样本不足/退化",
               any(_has(x, "基差决策 A[24h]", "保守调整") for x in fav[4])
               and any(_has(x, "基差决策 A[24h]", "退化为原资金费收益模型") for x in non[4])
               and any(_has(x, "样本不足，不输出预测值") for x in non[4]))

        # ---------- 自动开仓结果在三种基差历史下完全一致 ----------
        opens = []
        for eng, src, clients, store, logs in engines:
            clock = Clock()
            src.opps = [
                make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1),
                make_opp("B", "gate", -2.0, "bybit", 1.0, price=1.0, price_gap=-0.1),
            ]
            src.quotes = {
                "A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])],
                "B": [make_quote("B", [("gate", -2.0, 1.0), ("bybit", 1.0, 1.0)])],
            }
            out = eng.run_once()
            opens.append(([(a.type, a.coin) for a in out["actions"]], eng, store, logs))
        acts = [o[0] for o in opens]
        expect(results, "三种基差历史自动开仓动作完全相同：[OPEN B]，未被基差预期改写",
               acts[0] == acts[1] == acts[2] == [("OPEN", "B")], str(acts))
        expect(results, "三种情况均未停机、均持仓 1 笔 B、单持仓结构不变",
               all(o[1].store.halted is False and len(o[1].store.positions) == 1
                   and o[1].store.positions[0].coin == "B" for o in opens))
        qty_bases = []
        for _i, (_act, eng, store, logs) in enumerate(opens):
            pos = store.positions[0]
            n = float(pos.notional_usd)
            qty_bases.append((pos.qty_long_base, pos.qty_short_base))
            expect(results, f"同一笔 B 仓位（引擎{_i + 1}）：成交数量两腿对齐、真实成交价 1.0002/0.9998、资金费/费用/滑点按公式",
                   abs(pos.qty_long_base - pos.qty_short_base) < 1e-6
                   and _approx(pos.entry_price_long, 1.0002, 1e-6)
                   and _approx(pos.entry_price_short, 0.9998, 1e-6)
                   and _approx(pos.entry_expected_funding_usd, round(n * 0.09, 6), 1e-9)
                   and _approx(pos.entry_expected_fees_usd, round(n * 0.0026, 6), 1e-9)
                   and _approx(pos.entry_expected_slippage_usd, round(n * 0.0008, 6), 1e-9))
        expect(results, "三种情况两腿成交基础币数量完全一致（≥200 且两腿相等）",
               all(abs(q - qty_bases[0][0]) < 1e-9 for q, _ in qty_bases)
               and qty_bases[0][0] > 200.0)
        p_fav = opens[0][2].positions[0]
        p_adv = opens[1][2].positions[0]
        p_non = opens[2][2].positions[0]
        expect(results, "同一笔 B 仓位的预期基差：fav ∈ (0.01,0.03)、adv ∈ (−0.23,−0.21)、none=None",
               0.01 < float(p_fav.entry_expected_basis_usd) < 0.03
               and -0.23 < float(p_adv.entry_expected_basis_usd) < -0.21
               and p_non.entry_expected_basis_usd is None,
               f"fav={p_fav.entry_expected_basis_usd} adv={p_adv.entry_expected_basis_usd}")
        expect(results, "预期基差字段确实随历史变化（fav−adv > 0.1），证明是「记录差异」而非「决策差异」",
               float(p_fav.entry_expected_basis_usd) - float(p_adv.entry_expected_basis_usd) > 0.1)
        pf24 = p_fav.last_basis_snapshot["predictions"]["24h"]
        pa24 = p_adv.last_basis_snapshot["predictions"]["24h"]
        expect(results, "同一笔 B 仓位监控快照：fav 预期变化>0/有利≥90%/不利≤10%，adv 相反",
               pf24["available"] is True and pf24["expected_change_pct"] > 0
               and pf24["favorable_probability"] >= 0.9 and pf24["adverse_probability"] <= 0.1
               and pa24["available"] is True and pa24["expected_change_pct"] < 0
               and pa24["favorable_probability"] <= 0.1 and pa24["adverse_probability"] >= 0.9)
        expect(results, "fav/adv 综合净值满足公式（分量独立、未把基差合并进资金费）",
               abs(float(p_fav.entry_expected_net_usd) - (
                   float(p_fav.entry_expected_funding_usd) + float(p_fav.entry_expected_basis_usd)
                   - float(p_fav.entry_expected_fees_usd) - float(p_fav.entry_expected_slippage_usd))) < 1e-4
               and abs(float(p_adv.entry_expected_net_usd) - (
                   float(p_adv.entry_expected_funding_usd) + float(p_adv.entry_expected_basis_usd)
                   - float(p_adv.entry_expected_fees_usd) - float(p_adv.entry_expected_slippage_usd))) < 1e-4
               and _approx(p_adv.entry_expected_funding_usd, p_fav.entry_expected_funding_usd, 1e-9))
        expect(results, "none 情况：净值 None、状态 basis_prediction_unavailable、资金费分量照常",
               p_non.entry_expected_net_usd is None
               and (p_non.entry_expected_net or {}).get("status") == "basis_prediction_unavailable"
               and p_non.entry_expected_funding_usd is not None)
        expect(results, "状态报告三种情况均声明基差模型已接入交易决策",
               all(e[0].status_report()["basis_model"]["affects_trading_decision"] is True
                   for e in engines))


# ====================================================================== 场景 11
def scenario_11_lookahead_free(results: list[bool]) -> None:
    """无未来数据泄漏：未来点/截断点/未来可触发结算的 ts 都不能改变 as_of 时刻的统计与预测。"""
    pts_all = _points_basis(lambda i: 0.25 * math.sin(2.0 * math.pi * i / 24.0) + 0.002 * i,
                            n=720, end_ts=BASE_T)
    now_t = BASE_T - 6.0 * 3600.0
    pts_trunc = [p for p in pts_all if p["ts"] <= now_t]
    expect(results, "构造：720 点全量，as_of 前 714 点", len(pts_all) == 720 and len(pts_trunc) == 714)
    cur_pct = pts_trunc[-1]["basis_pct"]
    kw = dict(current_basis_pct=cur_pct, now=now_t, horizon_h=4.0, qty_base=10.0,
              reference_price_long=100.0, current_spread=cur_pct, entry_spread=cur_pct)
    p_all = B.predict_basis(pts_all, **kw)
    p_tr = B.predict_basis(pts_trunc, **kw)
    expect(results, "预测：全量点集与截断点集输出完全一致（未来点被严格过滤）",
           p_all == p_tr and p_tr["available"] is True)
    m = p_tr["model"]
    expect(results, "预测模型元数据：as_of=now、last_outcome_ts<=now、lookahead_free=True",
           m["as_of"] == round(now_t, 3) and m["last_outcome_ts"] <= now_t + 1e-6
           and m["lookahead_free"] is True
           and m["data_start_ts"] == round(pts_trunc[0]["ts"], 3)
           and p_all["model"]["data_start_ts"] == p_tr["model"]["data_start_ts"])
    fut = [
        {"ts": now_t + 900.0, "basis_pct": 1.0, "price_long": 100.0, "price_short": 99.0},
        {"ts": now_t + 1800.0, "basis_pct": 50.0, "price_long": 100.0, "price_short": 50.0},
        {"ts": now_t + 7200.0, "basis_pct": -50.0, "price_long": 100.0, "price_short": 150.0},
    ]
    p_fut = B.predict_basis(pts_trunc + fut, **kw)
    expect(results, "注入 now 之后的极端未来点：预测结果完全不变",
           p_fut == p_tr)
    current = {"basis_pct": cur_pct, "spread": 0.0, "available": True, "source": "test"}
    st_all = B.compute_basis_stats(pts_all, now=now_t, current=current)
    st_tr = B.compute_basis_stats(pts_trunc, now=now_t, current=current)
    st_fut = B.compute_basis_stats(pts_trunc + fut, now=now_t, current=current)
    expect(results, "统计：三种输入一致，样本 714、覆盖率 714/720（未来点不计入样本）",
           st_all == st_tr == st_fut and st_tr["sample_count"] == 714
           and st_tr["sample_count_total"] == 714
           and st_tr["sample_counts"] == {"24h": 25, "7d": 169, "30d": 714}
           and _approx(st_tr["data_coverage"], 714.0 / 720.0, 1e-6)
           and st_tr["insufficient"] is False)
    recent4 = [{"ts": now_t - 3600.0 * j, "basis_pct": 0.0} for j in range(4)]
    p1h = B.predict_basis(recent4, current_basis_pct=0.0, now=now_t, horizon_h=1.0)
    p8h = B.predict_basis(recent4, current_basis_pct=0.0, now=now_t, horizon_h=8.0)
    expect(results, "前瞻样本只用已存在于数据中的终点：4 点 1h 只有 3 个样本、8h 为 0，均不可用",
           p1h["available"] is False and p1h["sample_count"] == 3
           and p8h["available"] is False and p8h["sample_count"] == 0
           and p1h["status"] == "insufficient" and p8h["status"] == "insufficient")
    B0 = BASE_T - 36000.0
    rp = [
        {"ts": B0 + 10.0, "basis_pct": 0.1, "source": "a"},
        {"ts": B0 + 20.0, "basis_pct": 0.2, "source": "b"},
        {"ts": B0 + 3500.0, "basis_pct": 0.3, "source": "a"},
        {"ts": B0 + 3700.0, "basis_pct": 0.5, "source": "y"},
        {"ts": B0 + 7300.0, "basis_pct": 0.6, "source": "z"},
    ]
    rows = B.resample_basis_points(rp, 3600.0, B0 + 8000.0)
    expect(results, "resample：每桶取桶内 ts<=as_of 的最后一条（3 桶）",
           len(rows) == 3
           and rows[0]["bucket_ts"] == B0 and rows[0]["ts"] == B0 + 3500.0
           and _approx(rows[0]["basis_pct"], 0.3, 1e-12) and rows[0]["source"] == "a"
           and rows[1]["bucket_ts"] == B0 + 3600.0 and rows[1]["ts"] == B0 + 3700.0
           and _approx(rows[1]["basis_pct"], 0.5, 1e-12) and rows[1]["source"] == "y"
           and rows[2]["bucket_ts"] == B0 + 7200.0 and rows[2]["ts"] == B0 + 7300.0
           and _approx(rows[2]["basis_pct"], 0.6, 1e-12) and rows[2]["source"] == "z")
    rows2 = B.resample_basis_points(rp, 3600.0, B0 + 3605.0)
    expect(results, "resample：as_of=B0+3605 排除未来点 3700/7300，只剩桶 B0 最后一条 B0+3500",
           len(rows2) == 1 and rows2[0]["bucket_ts"] == B0
           and rows2[0]["ts"] == B0 + 3500.0
           and _approx(rows2[0]["basis_pct"], 0.3, 1e-12))
    rows2b = B.resample_basis_points(rp, 3600.0, B0 + 3700.0)
    expect(results, "resample：as_of=B0+3700 恰好看到第 2 桶（B0+3600→3700），7420 之外仍不可见",
           len(rows2b) == 2 and rows2b[1]["bucket_ts"] == B0 + 3600.0
           and rows2b[1]["ts"] == B0 + 3700.0
           and _approx(rows2b[1]["basis_pct"], 0.5, 1e-12))
    expect(results, "resample：as_of 早于所有点返回空；spread/price_long 回退计算 pct",
           B.resample_basis_points(rp, 3600.0, B0 + 5.0) == []
           and len(B.resample_basis_points(
               [{"ts": B0 + 9000.0, "spread": 0.5, "price_long": 100.0, "source": "s"}],
               3600.0, B0 + 9000.0)) == 1
           and _approx(B.resample_basis_points(
               [{"ts": B0 + 9000.0, "spread": 0.5, "price_long": 100.0, "source": "s"}],
               3600.0, B0 + 9000.0)[0]["basis_pct"], 0.5, 1e-12))

    # ---------- 服务/引擎路径同样因果 ----------
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        c = B.observation_basis(100.0, 100.0, ts=now_t, source="test")
        st_p = BasisHistoryStore(None)
        st_p.add_points(A_IDENT, pts_trunc, source="test_seed")
        st_f = BasisHistoryStore(None)
        st_f.add_points(A_IDENT, pts_all, source="test_seed")
        svc_p = BasisHistoryService(store=st_p, provider=None, enabled=True, backfill_enabled=False)
        svc_f = BasisHistoryService(store=st_f, provider=None, enabled=True, backfill_enabled=False)
        sp = svc_p.analyze(A_IDENT, now=now_t, current=c, qty_base=10.0, entry_spread=0.0,
                           entry_basis_pct=0.0, backfill=False, persist_current=False, source="test")
        sf = svc_f.analyze(A_IDENT, now=now_t, current=c, qty_base=10.0, entry_spread=0.0,
                           entry_basis_pct=0.0, backfill=False, persist_current=False, source="test")
        expect(results, "服务层：历史含未来 6 根 K 线时，统计/预测/状态与截断库完全一致",
               sp["stats"] == sf["stats"] and sp["predictions"] == sf["predictions"]
               and sp["state"] == sf["state"]
               and sp["history"]["samples_loaded"] == 714
               and sf["history"]["samples_loaded"] == 714
               and sf["history"]["data_end_ts"] <= now_t + 1e-6
               and len(st_f.load_series(A_IDENT)) == 720
               and len(st_f.load_series(A_IDENT, end_ts=now_t)) == 714)
        expect(results, "服务层：4h 预测可用、30d 统计充分（sample_count=714）",
               sp["predictions"]["4h"]["available"] is True
               and sp["stats"]["sample_count"] == 714
               and sp["stats"]["insufficient"] is False)


# ====================================================================== 场景 12
def scenario_12_compat_state_monitor(results: list[bool]) -> None:
    """兼容旧状态/旧交易记录；持仓基差监控只记录/展示/审计，不触发平仓或轮换。"""
    # ---------- 旧 Position / 旧 state.json ----------
    legacy_pos = {
        "id": "pos-OLD-1", "coin": "OLD", "long_exchange": "binance", "long_symbol": "OLDUSDT",
        "short_exchange": "bybit", "short_symbol": "OLDUSDT", "qty": 10.0, "notional_usd": 100.0,
        "entry_ts": BASE_T, "entry_price_long": 10.0, "entry_price_short": 10.1,
        "entry_gap_8h_pct": 1.0, "entry_apr_pct": 400.0, "unknown_extra_field": "ignored",
    }
    p_old = Position.from_dict(legacy_pos)
    new_fields = ("basis_identity", "entry_observation_basis", "entry_executable_basis",
                  "entry_fill_basis", "entry_basis_pct", "entry_basis_spread", "basis_arrival_refs",
                  "last_observation_basis", "last_executable_basis", "last_basis_snapshot",
                  "last_basis_state", "last_basis_update_ts", "entry_expected_basis_usd",
                  "entry_expected_funding_usd", "entry_expected_fees_usd", "entry_expected_slippage_usd",
                  "entry_expected_net_usd", "entry_expected_horizon_h", "entry_expected_net")
    expect(results, "旧仓位 dict 反序列化：19 个基差新字段取默认值、未知字段被忽略",
           p_old.basis_identity == {} and p_old.entry_observation_basis == {}
           and p_old.entry_executable_basis == {} and p_old.entry_fill_basis == {}
           and p_old.entry_basis_pct is None and p_old.entry_basis_spread is None
           and p_old.basis_arrival_refs == {} and p_old.last_observation_basis == {}
           and p_old.last_executable_basis == {} and p_old.last_basis_snapshot == {}
           and p_old.last_basis_state == "" and p_old.last_basis_update_ts == 0.0
           and p_old.entry_expected_basis_usd is None and p_old.entry_expected_funding_usd is None
           and p_old.entry_expected_fees_usd is None and p_old.entry_expected_slippage_usd is None
           and p_old.entry_expected_net_usd is None and p_old.entry_expected_horizon_h == 24.0
           and p_old.entry_expected_net == {}
           and "unknown_extra_field" not in p_old.to_dict()
           and all(k in p_old.to_dict() for k in new_fields))

    with tempfile.TemporaryDirectory() as tmp:
        state_file = Path(tmp) / "state.json"
        state_file.write_text(json.dumps({
            "version": 2, "positions": [legacy_pos],
            "trades": [{"id": "t-old", "total_est_usd": 1.0, "funding_est_usd": 0.3}],
            "transfers": [], "cooldowns": {"OLD": BASE_T + 600.0},
            "daily": {"date": "", "opens": 1, "closes": 0, "rotations": 0},
            "halted": False, "realized_usd": 1.25, "funding_usd": 0.5,
        }, ensure_ascii=False), encoding="utf-8")
        st = StateStore(state_file)
        expect(results, "旧 state.json 加载：旧仓位/旧交易/冷却/累计盈亏完整保留",
               len(st.positions) == 1 and st.positions[0].id == "pos-OLD-1"
               and st.positions[0].last_basis_state == ""
               and st.trades == [{"id": "t-old", "total_est_usd": 1.0, "funding_est_usd": 0.3}]
               and st.cooldowns.get("OLD") == BASE_T + 600.0
               and _approx(st.realized_usd, 1.25, 1e-12)
               and _approx(st.funding_usd, 0.5, 1e-12))
        st.positions[0].last_basis_state = "FAVORABLE"
        st.positions[0].entry_expected_basis_usd = 0.12
        st.positions[0].last_basis_snapshot = {"basis_state": "FAVORABLE", "stats": {"sample_count": 5}}
        st.save()
        raw = json.loads(state_file.read_text(encoding="utf-8"))
        st2 = StateStore(state_file)
        expect(results, "写盘为 version 2 且新字段往返不丢",
               raw.get("version") == 2
               and "entry_expected_basis_usd" in raw["positions"][0]
               and "last_basis_snapshot" in raw["positions"][0]
               and st2.positions[0].last_basis_state == "FAVORABLE"
               and _approx(st2.positions[0].entry_expected_basis_usd, 0.12, 1e-12)
               and st2.positions[0].last_basis_snapshot.get("basis_state") == "FAVORABLE")
        st2.record_trade({"id": "new", "total_est_usd": 0.5, "funding_est_usd": 0.2})
        expect(results, "record_trade 累计口径不变：realized 1.75、funding 0.7",
               _approx(st2.realized_usd, 1.75, 1e-12)
               and _approx(st2.funding_usd, 0.7, 1e-12)
               and len(st2.trades) == 2)

        # ---------- 旧审计账本兼容 ----------
        ldir = Path(tmp) / "legacy_audit"
        led = AuditLedger(ldir, enabled=True, clock=Clock().now)
        led.append_trade("OPEN", {"id": "old-1", "coin": "OLD", "qty": 10.0}, trade_id="old-1")
        led.append_trade("CLOSE", {"id": "old-1", "price_pnl_usd": 1.2, "total_est_usd": 1.0},
                         trade_id="old-1")
        led.append_event("DECISION", {"action": "HOLD"})
        v1 = led.verify()
        led2 = AuditLedger(ldir, enabled=True, clock=Clock().now)
        v2 = led2.verify()
        s_led = "trade_ledger.jsonl"
        s_ev = "trade_events.jsonl"
        before = _read_jsonl(ldir / s_led)
        expect(results, "旧格式账本（无基差字段）写入与重开校验通过，行数 2 + 事件 1",
               v1["ok"] is True and v2["ok"] is True
               and len(before) == 2 and len(_read_jsonl(ldir / s_ev)) == 1
               and [r["type"] for r in before] == ["OPEN", "CLOSE"])
        led2.append_trade("CLOSE", {"id": "new-1", "price_pnl_usd": 2.0, "basis_pnl_usd": 2.0,
                                    "basis_pnl_double_counted": False, "total_est_usd": 1.8},
                          trade_id="new-1")
        after = _read_jsonl(ldir / s_led)
        expect(results, "向旧账本追加新格式 CLOSE：校验通过、旧两行哈希/内容不变",
               led2.verify()["ok"] is True and len(after) == 3
               and after[0] == before[0] and after[1] == before[1]
               and after[2]["data"].get("basis_pnl_double_counted") is False)

    # ---------- 基差状态分类 ----------
    stats_ok = {"insufficient": False, "std_pct": 0.05, "median_30d_pct": 0.0,
                "historical_percentile": 50.0}
    s1 = B.classify_basis_state(current_basis_pct=0.06, entry_basis_pct=0.0, stats=stats_ok)
    expect(results, "状态 FAVORABLE：+0.06% vs 入场 0、σ=0.05 → move/level/score=1.2",
           s1["state"] == "FAVORABLE" and s1["available"] is True and s1["insufficient"] is False
           and _approx(s1["change_vs_entry_pct"], 0.06, 1e-9)
           and _approx(s1["move_sigma"], 1.2, 1e-6)
           and _approx(s1["level_zscore"], 1.2, 1e-6)
           and _approx(s1["score"], 1.2, 1e-6)
           and s1["state_affects_trading_decision"] is False)
    s2 = B.classify_basis_state(current_basis_pct=0.01, entry_basis_pct=0.0, stats=stats_ok)
    expect(results, "状态 NEUTRAL：+0.01% → score=0.2 落在中性带",
           s2["state"] == "NEUTRAL" and _approx(s2["score"], 0.2, 1e-6))
    s3 = B.classify_basis_state(current_basis_pct=-0.04, entry_basis_pct=0.0, stats=stats_ok)
    expect(results, "状态 ADVERSE：−0.04% → score=−0.8 ≤ −0.75",
           s3["state"] == "ADVERSE" and _approx(s3["score"], -0.8, 1e-6))
    s4 = B.classify_basis_state(current_basis_pct=-0.11, entry_basis_pct=0.0, stats=stats_ok)
    expect(results, "状态 EXTREME_ADVERSE：−0.11% → move_sigma=−2.2 ≤ −2",
           s4["state"] == "EXTREME_ADVERSE" and _approx(s4["move_sigma"], -2.2, 1e-6))
    s5 = B.classify_basis_state(current_basis_pct=0.5, entry_basis_pct=0.0,
                                stats={"insufficient": True})
    s6 = B.classify_basis_state(current_basis_pct=0.5, entry_basis_pct=0.0,
                                stats={"insufficient": False, "std_pct": 0.0,
                                       "median_30d_pct": 0.0, "historical_percentile": 50.0})
    expect(results, "样本不足或 σ=0：保守 NEUTRAL、available=False、insufficient=True、仅保留方向差",
           s5["state"] == "NEUTRAL" and s5["available"] is False and s5["insufficient"] is True
           and _approx(s5["change_vs_entry_pct"], 0.5, 1e-9)
           and s5["move_sigma"] is None and s5["score"] is None
           and s6["state"] == "NEUTRAL" and s6["available"] is False and s6["insufficient"] is True
           and _approx(s6["change_vs_entry_pct"], 0.5, 1e-9))
    s7 = B.classify_basis_state(current_basis_pct=0.05, entry_basis_pct=None, stats=stats_ok)
    expect(results, "无入场基差时按水平 zscore 判定：z=1.0 → FAVORABLE",
           s7["state"] == "FAVORABLE" and s7["available"] is True
           and _approx(s7["change_vs_entry_pct"], 0.0, 1e-9)
           and _approx(s7["move_sigma"], 0.0, 1e-6)
           and _approx(s7["level_zscore"], 1.0, 1e-6)
           and _approx(s7["score"], 1.0, 1e-6))
    stats_low = {"insufficient": False, "std_pct": 0.05, "median_30d_pct": 0.0,
                 "historical_percentile": 10.0}
    s8 = B.classify_basis_state(current_basis_pct=-0.02, entry_basis_pct=-0.02, stats=stats_low)
    expect(results, "低位（百分位 10、score<0 且已达不利阈值）→ ADVERSE",
           s8["state"] == "ADVERSE" and _approx(s8["score"], -0.16, 1e-6)
           and _approx(s8["change_vs_entry_pct"], 0.0, 1e-9))
    expect(results, "四状态常量齐全", tuple(B.BASIS_STATES) == ("FAVORABLE", "NEUTRAL", "ADVERSE", "EXTREME_ADVERSE"))

    # ---------- 持仓基差监控（只记录/展示，不触发平仓/轮换/强平） ----------
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        svc = _seeded_service(_points_basis(lambda i: 0.05 * math.sin(2.0 * math.pi * i / 24.0)))
        eng.basis = svc
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        out, pos = _open_a(eng, src, clock)
        expect(results, "开仓后：1 仓、0 平仓、未停机、运行态 NORMAL、历史 720 条",
               len(store.positions) == 1 and len(store.trades) == 0
               and store.halted is False and store.runtime_state == rs.NORMAL
               and svc.store.count(A_IDENT) == 720 and pos.last_basis_state == "NEUTRAL")

        # 第一刷：观察基差升至 +0.06%，应判 FAVORABLE；120s < 300s 不留痕
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0006), ("bybit", 0.0, 1.0)])]}
        clock.advance(120.0)
        eng._refresh_positions(clock.now())
        obs1 = pos.last_observation_basis or {}
        snap1 = pos.last_basis_snapshot or {}
        exp_pct1 = (1.0006 - 1.0) / 1.0006 * 100.0
        expect(results, "盯市第 1 刷：更新观察基差 +0.059964%、限频未落库、状态 FAVORABLE",
               pos.last_basis_update_ts == clock.now()
               and _approx(obs1.get("basis_pct"), exp_pct1, 1e-9)
               and obs1.get("persisted") is False
               and pos.last_basis_state == "FAVORABLE"
               and snap1.get("state", {}).get("state") == "FAVORABLE"
               and snap1.get("stats", {}).get("sample_count") == 720
               and snap1.get("stats", {}).get("insufficient") is False
               and len(snap1.get("predictions") or {}) == 5
               and snap1["predictions"]["4h"].get("available") is True)
        exp_pnl1 = (1.0006 - pos.entry_price_long) * pos.qty_long_base + \
                   (pos.entry_price_short - 1.0) * pos.qty_short_base
        expect(results, "盯市第 1 刷：仅更新账本状态，不落库/不交易/不停机；last_price_gap/last_basis_pnl 正确",
               svc.store.count(A_IDENT) == 720 and len(store.positions) == 1
               and len(store.trades) == 0 and store.halted is False
               and store.runtime_state == rs.NORMAL
               and _approx(pos.last_price_gap_pct, (1.0 - 1.0006) / 1.0006 * 100.0, 1e-9)
               and _approx(pos.last_basis_pnl_usd, exp_pnl1, 1e-6))
        expect(results, "盯市日志：基差模型行 + 状态仅记录不直接触发 + 基差决策行 + 盯市基差浮盈亏",
               any(_has(x, "基差模型 A", "状态仅记录不直接触发平仓/轮换") for x in logs)
               and any(_has(x, "基差决策 A[24h]") for x in logs)
               and any(_has(x, "盯市 A[", "基差浮盈亏(相对入场)") for x in logs))

        # 第二刷：累计 320s ≥ 300s 留痕一次；价差反转至 −0.1001%，判 EXTREME_ADVERSE，仍不强平
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 0.999), ("bybit", 0.0, 1.0)])]}
        clock.advance(200.0)
        eng._refresh_positions(clock.now())
        obs2 = pos.last_observation_basis or {}
        snap2 = pos.last_basis_snapshot or {}
        exp_pct2 = (0.999 - 1.0) / 0.999 * 100.0
        expect(results, "盯市第 2 刷：累计间隔 320s→留痕 1 条（共 721），观察基差 −0.1001% 判 EXTREME_ADVERSE",
               _approx(obs2.get("basis_pct"), exp_pct2, 1e-9)
               and obs2.get("persisted") is True
               and svc.store.count(A_IDENT) == 721
               and pos.last_basis_state == "EXTREME_ADVERSE"
               and snap2.get("state", {}).get("state") == "EXTREME_ADVERSE"
               and snap2.get("stats", {}).get("sample_count") == 720
               and snap2["predictions"]["4h"].get("available") is True
               and _approx(pos.last_price_gap_pct, (1.0 - 0.999) / 0.999 * 100.0, 1e-9))
        has_extreme = any("EXTREME_ADVERSE" in x for x in logs)
        tail_logs = logs[logs.index(next(x for x in logs if "EXTREME_ADVERSE" in x)):] if has_extreme else []
        expect(results, "极端不利状态也不触发任何平仓/轮换（仓位仍在、无交易、未停机）",
               len(store.positions) == 1 and len(store.trades) == 0
               and store.halted is False and store.runtime_state == rs.NORMAL
               and any(_has(x, "EXTREME_ADVERSE") for x in tail_logs))
        guard = eng.run_guard_once(clock.now())
        chk = guard["results"][0]
        expect(results, "5s 巡检：LEVEL_OK、无 basis_risk_warn、未强平、状态报告映射到 EXTREME_ADVERSE",
               guard["checked"] == 1 and guard["halted"] is False and guard["closed"] == []
               and chk.level == LEVEL_OK and chk.basis_risk_warn is False
               and pos.basis_warn_until == 0.0
               and len(store.positions) == 1 and len(store.trades) == 0
               and store.halted is False and store.runtime_state == rs.NORMAL
               and (eng.status_report()["basis_model"]["position_states"] or {}).get(pos.id)
               == "EXTREME_ADVERSE")

    # ---------- 旧仓位（无任何基差字段）接入监控与平仓核算 ----------
    with _settings(), tempfile.TemporaryDirectory() as tmp2:
        clock2 = Clock()
        eng2, src2, clients2, store2, logs2 = build_engine(tmp2, clock2)
        eng2.basis = BasisHistoryService(store=BasisHistoryStore(None), provider=None,
                                         enabled=True, backfill_enabled=False)
        legacy = Position(
            id="pos-L-1", coin="L", long_exchange="binance", long_symbol="LUSDT",
            short_exchange="bybit", short_symbol="LUSDT", qty=100.0, notional_usd=1000.0,
            entry_ts=BASE_T, entry_price_long=10.0, entry_price_short=10.1,
            entry_gap_8h_pct=1.0, entry_apr_pct=400.0, qty_long=100.0, qty_short=100.0,
            qty_long_base=100.0, qty_short_base=100.0, entry_fee_usd=1.0, funding_est_usd=0.5,
        )
        eng2._basis_update_position(legacy, BASE_T, price_long_coin=10.1, price_short_coin=10.0,
                                    source="test_legacy")
        l_obs = legacy.last_observation_basis or {}
        l_snap = legacy.last_basis_snapshot or {}
        l_key = B.basis_key(B.basis_identity("L", "binance", "LUSDT", "bybit", "LUSDT",
                                             1.0, 1.0, 1.0, 1.0))
        expect(results, "旧仓位监控：由旧入场价补算入场基差 −1.0%/−0.1，identity 自动生成",
               legacy.basis_identity.get("coin") == "L"
               and _approx(legacy.entry_basis_pct, -1.0, 1e-9)
               and _approx(legacy.entry_basis_spread, -0.1, 1e-9))
        expect(results, "旧仓位监控：当前观察基差留痕成功（pct≈0.990099%、persisted=True）、无历史→NEUTRAL/不足",
               l_obs.get("available") is True
               and _approx(l_obs.get("basis_pct"), 0.1 / 10.1 * 100.0, 1e-9)
               and l_obs.get("persisted") is True
               and legacy.last_basis_state == "NEUTRAL"
               and l_snap.get("history_key") == l_key
               and l_snap.get("state", {}).get("insufficient") is True
               and l_snap["predictions"]["24h"].get("available") is False
               and legacy.last_basis_update_ts == BASE_T
               and any(_has(x, "基差模型 L") for x in logs2))
        eng2._realize(legacy, CloseReport(
            state=CLOSED, coin="L", long_exchange="binance", short_exchange="bybit",
            long_symbol="LUSDT", short_symbol="LUSDT",
            long_close=_order("binance", "LUSDT", SELL, 100.0, 10.2, 100.0),
            short_close=_order("bybit", "LUSDT", BUY, 100.0, 10.0, 100.0),
        ), BASE_T, "LegacyClose")
        lt = store2.trades[-1]
        expect(results, "旧仓位平仓：用旧入场价与真实平仓价补算归因 +30、费用 2.0605、净 +28.4395",
               _approx(lt["price_pnl_usd"], 30.0, 1e-9)
               and _approx(lt["basis_pnl_usd"], 30.0, 1e-9)
               and _approx(lt["price_pnl_long_usd"], 20.0, 1e-9)
               and _approx(lt["price_pnl_short_usd"], 10.0, 1e-9)
               and _approx(lt["fee_usd"], 2.0605, 1e-9)
               and _approx(lt["total_est_usd"], 28.4395, 1e-6)
               and abs(store2.realized_usd - 28.4395) < 1e-6)
        expect(results, "旧仓位平仓：成交基差由旧入场价/平仓价补算，滑点/实际资金费缺失返回 None 不伪造",
               _approx((lt["entry_fill_basis"] or {}).get("basis_pct"), -1.0, 1e-9)
               and (lt["entry_fill_basis"] or {}).get("phase") == "entry"
               and _approx((lt["exit_fill_basis"] or {}).get("basis_pct"), 1.9607843137, 1e-6)
               and lt["actual_slippage_status"] == "benchmark_unavailable"
               and lt["actual_slippage_usd"] is None
               and lt["actual_slippage_entry_usd"] is None
               and lt["actual_slippage_exit_usd"] is None
               and lt["actual_funding_net_usd"] is None
               and lt["funding_used_in_total_usd"] == 0.5)
        expect(results, "旧仓位平仓日志：基差归因 + benchmark_unavailable",
               any(_has(x, "基差归因", "benchmark_unavailable") for x in logs2))


SCENARIOS = {
    1: ("场景 1：A 多 B 空，基差有利变化 → 收益为正", scenario_1_favorable),
    2: ("场景 2：A 多 B 空，基差不利变化 → 收益为负", scenario_2_adverse),
    3: ("场景 3：反向组合 B 多 A 空 → 基差收益自动反转", scenario_3_reverse),
    4: ("场景 4：两腿同涨同跌 → 只保留价差变化", scenario_4_common_move),
    5: ("场景 5：数量不一致 → 按各自真实数量并拆分残差", scenario_5_unequal_qty),
    6: ("场景 6：基差收益不重复计入总收益 + 独立归因/滑点/资金费", scenario_6_no_double_count),
    7: ("场景 7：样本不足 → 不输出虚假预测值与综合净值", scenario_7_insufficient),
    8: ("场景 8：不同币种/交易所/合约数据隔离 + 历史数据层", scenario_8_isolation_data_layer),
    9: ("场景 9：观察/可执行/成交三口径基差分开记录", scenario_9_three_basis_calibers),
    10: ("场景 10：第一阶段预期基差收益不改变排序/预检/自动开仓", scenario_10_decision_invariant),
    11: ("场景 11：无未来数据泄漏（预测/统计/重采样/服务层）", scenario_11_lookahead_free),
    12: ("场景 12：旧状态/旧记录兼容 + 持仓基差监控仅记录", scenario_12_compat_state_monitor),
}


def main() -> int:
    ensure_utf8_stdout()
    args = [a.strip() for a in sys.argv[1:] if a.strip()]
    results: list[bool] = []
    if not args or args[0].lower() in ("all", "0"):
        todo = list(SCENARIOS.values())
    else:
        todo = []
        for a in args:
            try:
                n = int(a)
            except ValueError:
                print(f"未知场景参数：{a}")
                return 2
            if n not in SCENARIOS:
                print(f"场景编号超出范围（1-12）：{a}")
                return 2
            todo.append(SCENARIOS[n])
    for title, fn in todo:
        print(f"\n{title}")
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
