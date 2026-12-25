"""构建真实公开行情的多币种回测快照（binance/bybit，30d 1h），用于 A/B/C/D 对照。"""
from __future__ import annotations

import json
import statistics
import time
from pathlib import Path

from config import settings
from core import basis as B
from core.basis_history import BasisHistoryProvider
from signals.funding_history import FundingHistoryProvider

SYMBOLS = [("BTC", "BTCUSDT"), ("ETH", "ETHUSDT"), ("DIA", "DIAUSDT")]
EXCHANGES = ["binance", "bybit"]


def _latest_before(hist, t):
    best = None
    for ts, rate in hist:
        if ts <= t + 1e-6:
            best = (ts, rate)
        else:
            break
    return best


def _next_ts(last_ts, t, iv_h=8.0):
    iv = iv_h * 3600.0
    ts = last_ts + iv
    while ts <= t + 1e-6:
        ts += iv
    return ts


def main():
    now = time.time()
    lookback = 30.0
    bar_min = 60
    bp = BasisHistoryProvider(proxies=settings.PROXIES, timeout=12.0)
    fp = FundingHistoryProvider(proxies=settings.PROXIES, timeout=12.0)
    closes: dict[tuple[str, str], dict[int, float]] = {}
    funding: dict[tuple[str, str], list[tuple[float, float]]] = {}
    for coin, sym in SYMBOLS:
        for ex in EXCHANGES:
            closes[(ex, sym)] = bp._closes(ex, sym, 1.0, bar_min, now, lookback)
            funding[(ex, sym)] = fp.history(ex, sym, now=now, hours=lookback * 24.0 + 48.0)
            print(f"loaded {ex} {sym}: bars={len(closes[(ex, sym)])} funding={len(funding[(ex, sym)])}", flush=True)
    # 公共小时桶（全部交易所/币种都有收盘价）
    keys = list(closes)
    common_ts = sorted(set.intersection(*[set(closes[k].keys()) for k in keys]))
    # 只保留已完成 K 线
    bar_ms = bar_min * 60_000
    now_ms = int(now * 1000)
    common_ts = [t for t in common_ts if t + bar_ms <= now_ms + 1000]
    print("common bars", len(common_ts), flush=True)
    if len(common_ts) < 80:
        raise SystemExit("common bars too few")
    cfg_dec = {
        "min_samples": int(getattr(settings, "BASIS_DECISION_MIN_SAMPLES", 24)),
        "min_credibility": str(getattr(settings, "BASIS_DECISION_MIN_CREDIBILITY", "medium")),
        "cred_floor": float(getattr(settings, "BASIS_DECISION_CRED_FLOOR", 0.35)),
        "cred_power": float(getattr(settings, "BASIS_DECISION_CRED_POWER", 1.0)),
        "min_fav_prob": float(getattr(settings, "BASIS_DECISION_MIN_FAV_PROB", 0.55)),
        "tail_penalty_mult": float(getattr(settings, "BASIS_DECISION_TAIL_PENALTY_MULT", 0.5)),
        "vol_penalty_coef": float(getattr(settings, "BASIS_DECISION_VOL_PENALTY_COEF", 0.10)),
        "horizon_weights": B.parse_horizon_weights(getattr(settings, "BASIS_DECISION_HORIZON_WEIGHTS", "")),
    }
    cfg_val = {
        "min_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MIN_S", 300.0)),
        "max_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MAX_S", 7200.0)),
        "valid_bar_mult": float(getattr(settings, "BASIS_PRED_VALID_BAR_MULT", 2.0)),
        "valid_poll_cycles": float(getattr(settings, "BASIS_PRED_VALID_POLL_CYCLES", 5.0)),
        "valid_horizon_frac": float(getattr(settings, "BASIS_PRED_VALID_HORIZON_FRAC", 0.5)),
        "decay_factor_floor": float(getattr(settings, "BASIS_PRED_DECAY_FACTOR_FLOOR", 0.25)),
    }
    # 预构建每个组合的方向序列，便于滚动预测
    series: dict[tuple[str, str, str], list[dict]] = {}
    for coin, sym in SYMBOLS:
        for le, se in (("binance", "bybit"), ("bybit", "binance")):
            pts = []
            for t in common_ts:
                pl = closes[(le, sym)][t]
                ps = closes[(se, sym)][t]
                if pl > 0 and ps > 0:
                    obs = B.observation_basis(pl, ps, ts=t / 1000.0, source="real_kline")
                    if obs.get("available"):
                        pts.append(obs)
            series[(coin, le, se)] = pts
    notional = 250.0
    snaps = []
    vol_raw = []
    total = len(common_ts)
    for idx, t_ms in enumerate(common_ts):
        t = t_ms / 1000.0
        if idx < 25:
            continue
        quotes = {ex: {} for ex in EXCHANGES}
        for coin, sym in SYMBOLS:
            for ex in EXCHANGES:
                px = closes[(ex, sym)][t_ms]
                half = 0.0002
                quotes[ex][coin] = {"bid": px * (1 - half), "ask": px * (1 + half),
                                    "depth_usd": 100000.0,
                                    "taker_fee_bps": 5.0 if ex == "binance" else 5.5}
        funding_map = {ex: {} for ex in EXCHANGES}
        for coin, sym in SYMBOLS:
            for ex in EXCHANGES:
                f = _latest_before(funding[(ex, sym)], t)
                if f is None:
                    continue
                funding_map[ex][coin] = {"rate_pct": float(f[1]), "interval_h": 8.0,
                                         "next_ts": _next_ts(float(f[0]), t)}
        basis_map = {}
        for coin, sym in SYMBOLS:
            for le, se in (("binance", "bybit"), ("bybit", "binance")):
                pts = [p for p in series[(coin, le, se)] if float(p["ts"]) <= t + 1e-6]
                if len(pts) < 30:
                    continue
                cur = pts[-1]
                pl = float(cur["price_long"])
                ps = float(cur["price_short"])
                cur_pct = float(cur["basis_pct"])
                spread = float(cur["spread"])
                qty = notional / pl if pl > 0 else 0.0
                pred = B.predict_basis(
                    pts, current_basis_pct=cur_pct, now=t, horizon_h=24.0,
                    qty_base=qty, reference_price_long=pl, current_spread=spread,
                    entry_spread=spread, bar_s=3600.0, lookback_days=30.0,
                    min_samples=int(cfg_dec["min_samples"]),
                    min_cond_samples=int(getattr(settings, "BASIS_PRED_MIN_COND_SAMPLES", 8)),
                )
                if not pred.get("available"):
                    continue
                stats = B.compute_basis_stats(pts, now=t, current=cur, bar_s=3600.0, lookback_days=30.0)
                dec = B.conservative_basis_expected_pnl(
                    pred, raw_pnl_usd=pred.get("expected_pnl_usd"), qty_base=qty,
                    reference_price_long=pl, std_pct=stats.get("std_pct"),
                    horizon_h=24.0, config=cfg_dec,
                )
                decay = B.estimate_decay_half_life_h(pts, now=t, bar_s=3600.0, lookback_days=30.0)
                ttl, _ = B.prediction_validity_seconds(24.0, bar_s=3600.0, poll_interval_s=60.0,
                                                       decay_half_life_h=decay, config=cfg_val)
                raw_pct = float(pred.get("expected_change_pct") or 0.0)
                adj_pct = (float(dec.get("adjusted_expected_pnl_usd")) / notional * 100.0
                           if dec.get("applied") and dec.get("adjusted_expected_pnl_usd") is not None else None)
                basis_map[f"{coin}|{le}|{se}"] = {
                    "as_of": t, "expires_at": t + ttl, "source_quote_ts": t,
                    "expected_change_pct": raw_pct, "adjusted_change_pct": adj_pct,
                    "favorable_probability": pred.get("favorable_probability"),
                    "credibility_score": pred.get("model_credibility_score"),
                    "prediction_horizon_h": 24.0,
                }
        # 市场环境：BTC 两腿基差近 24h 波动
        btc_pts = [p for p in series[("BTC", "binance", "bybit")] if t - 24 * 3600 < float(p["ts"]) <= t]
        vol = statistics.pstdev([float(p["basis_pct"]) for p in btc_pts]) if len(btc_pts) > 1 else 0.0
        vol_raw.append(vol)
        snaps.append({"ts": t, "quotes": quotes, "funding": funding_map, "basis": basis_map, "_vol": vol})
        if idx % 100 == 0:
            print(f"built {idx}/{total} t={t}", flush=True)
    vals = sorted(vol_raw)
    med = vals[len(vals) // 2]
    q75 = vals[int(len(vals) * 0.75)]
    for s in snaps:
        v = float(s.pop("_vol", 0.0))
        s["market_regime"] = "low_vol" if v <= med else ("high_vol" if v > q75 else "mid_vol")
    out = Path("reports/real_multi_snapshots.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"snapshots": snaps}, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print("snapshots", len(snaps), "->", out, flush=True)


if __name__ == "__main__":
    main()
