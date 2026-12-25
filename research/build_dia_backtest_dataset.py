"""从真实 DIA 基差历史 + 公开资金费历史构建离线回测快照（研究用途）。

- 基差历史：data/basis_history/basis_*.jsonl（DIA bybit/binance 30d 1h）
- 资金费历史：Bybit/Binance 公开 funding history（只读，无 Key）
- 基差预测：每个小时只用 <= t 的历史做 point-in-time 24h 预测，写入快照 basis 字段
- 快照包含真实价格/资金费/基差预测/市场环境标签，供 A/B/C/D 策略对照使用。
"""
from __future__ import annotations

import json
import math
import statistics
import sys
from pathlib import Path

from config import settings
from core import basis as B
from signals.funding_history import FundingHistoryProvider


def _latest_before(hist: list[tuple[float, float]], t: float) -> tuple[float, float] | None:
    best = None
    for ts, rate in hist:
        if ts <= t + 1e-6:
            best = (ts, rate)
        else:
            break
    return best


def _next_ts(last_ts: float, t: float, interval_h: float = 8.0) -> float:
    iv = interval_h * 3600.0
    ts = last_ts + iv
    while ts <= t + 1e-6:
        ts += iv
    return ts


def main() -> int:
    hist_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data/basis_history/basis_36c40cf307011ea94e23362a.jsonl")
    out_path = Path(sys.argv[2]) if len(sys.argv) > 2 else Path("reports/dia_backtest_snapshots.json")
    rows = [json.loads(l) for l in hist_path.read_text(encoding="utf-8").splitlines() if l.strip()]
    rows = sorted([r for r in rows if str(r.get("source") or "").startswith("kline_close")],
                  key=lambda r: float(r["ts"]))
    if not rows:
        raise SystemExit("没有可用的 DIA 小时 K 线基差历史")
    t_end = float(rows[-1]["ts"])
    t_start = float(rows[0]["ts"])
    provider = FundingHistoryProvider(proxies=settings.PROXIES, timeout=12.0)
    by_hist = provider.history("bybit", "DIAUSDT", now=t_end, hours=(t_end - t_start) / 3600.0 + 48.0)
    bn_hist = provider.history("binance", "DIAUSDT", now=t_end, hours=(t_end - t_start) / 3600.0 + 48.0)
    print(f"history rows={len(rows)} bybit_funding={len(by_hist)} binance_funding={len(bn_hist)}")
    cfg_dec = {
        "min_samples": int(getattr(settings, "BASIS_DECISION_MIN_SAMPLES", 24)),
        "min_credibility": str(getattr(settings, "BASIS_DECISION_MIN_CREDIBILITY", "medium")),
        "cred_floor": float(getattr(settings, "BASIS_DECISION_CRED_FLOOR", 0.35)),
        "cred_power": float(getattr(settings, "BASIS_DECISION_CRED_POWER", 1.0)),
        "min_fav_prob": float(getattr(settings, "BASIS_DECISION_MIN_FAV_PROB", 0.55)),
        "tail_penalty_mult": float(getattr(settings, "BASIS_DECISION_TAIL_PENALTY_MULT", 0.5)),
        "vol_penalty_coef": float(getattr(settings, "BASIS_DECISION_VOL_PENALTY_COEF", 0.10)),
        "horizon_weights": B.parse_horizon_weights(
            getattr(settings, "BASIS_DECISION_HORIZON_WEIGHTS", "")),
    }
    cfg_val = {
        "min_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MIN_S", 300.0)),
        "max_valid_s": float(getattr(settings, "BASIS_PRED_VALID_MAX_S", 7200.0)),
        "valid_bar_mult": float(getattr(settings, "BASIS_PRED_VALID_BAR_MULT", 2.0)),
        "valid_poll_cycles": float(getattr(settings, "BASIS_PRED_VALID_POLL_CYCLES", 5.0)),
        "valid_horizon_frac": float(getattr(settings, "BASIS_PRED_VALID_HORIZON_FRAC", 0.5)),
        "decay_factor_floor": float(getattr(settings, "BASIS_PRED_DECAY_FACTOR_FLOOR", 0.25)),
    }
    notional = 250.0
    snaps: list[dict] = []
    regimes_raw: list[float] = []
    for i, r in enumerate(rows):
        t = float(r["ts"])
        pl = float(r["price_long"])
        ps = float(r["price_short"])
        cur_pct = float(r["basis_pct"])
        spread = float(r.get("spread") if r.get("spread") is not None else pl - ps)
        hist = rows[:i + 1]
        # 滚动 24h 波动（市场环境标签用）
        tail = [float(x["basis_pct"]) for x in hist[-24:]]
        vol = statistics.pstdev(tail) if len(tail) > 1 else 0.0
        regimes_raw.append(vol)
        basis_map: dict[str, dict] = {}
        if i >= 24:
            qty = notional / pl if pl > 0 else 0.0
            pred = B.predict_basis(
                hist, current_basis_pct=cur_pct, now=t, horizon_h=24.0,
                qty_base=qty, reference_price_long=pl, current_spread=spread,
                entry_spread=spread, bar_s=3600.0, lookback_days=30.0,
                min_samples=int(cfg_dec["min_samples"]),
                min_cond_samples=int(getattr(settings, "BASIS_PRED_MIN_COND_SAMPLES", 8)),
            )
            if pred.get("available"):
                stats = B.compute_basis_stats(
                    hist, now=t, current={"basis_pct": cur_pct, "spread": spread, "price_long": pl},
                    bar_s=3600.0, lookback_days=30.0,
                )
                dec = B.conservative_basis_expected_pnl(
                    pred, raw_pnl_usd=pred.get("expected_pnl_usd"), qty_base=qty,
                    reference_price_long=pl, std_pct=stats.get("std_pct"),
                    horizon_h=24.0, config=cfg_dec,
                )
                decay = B.estimate_decay_half_life_h(hist, now=t, bar_s=3600.0, lookback_days=30.0)
                ttl, _ = B.prediction_validity_seconds(
                    24.0, bar_s=3600.0, poll_interval_s=60.0,
                    decay_half_life_h=decay, config=cfg_val,
                )
                raw_pct = float(pred.get("expected_change_pct") or 0.0)
                adj_pct = (float(dec.get("adjusted_expected_pnl_usd")) / notional * 100.0
                           if dec.get("applied") and dec.get("adjusted_expected_pnl_usd") is not None else None)
                basis_map["DIA|bybit|binance"] = {
                    "as_of": t, "expires_at": t + ttl, "source_quote_ts": t,
                    "expected_change_pct": raw_pct, "adjusted_change_pct": adj_pct,
                    "favorable_probability": pred.get("favorable_probability"),
                    "credibility_score": pred.get("model_credibility_score"),
                    "prediction_horizon_h": 24.0,
                    "decay_half_life_h": decay, "ttl_s": ttl,
                }
        # 资金费：使用 t 之前最后一次已结算费率（真实公开历史）作为当前费率
        b_f = _latest_before(by_hist, t)
        n_f = _latest_before(bn_hist, t)
        if b_f is None or n_f is None:
            continue
        by_rate = float(b_f[1])
        bn_rate = float(n_f[1])
        # 基差历史价格方向：long bybit / short binance
        half = 0.0002
        snaps.append({
            "ts": t,
            "quotes": {
                "bybit": {"DIA": {"bid": pl * (1 - half), "ask": pl * (1 + half),
                                   "depth_usd": 100000.0, "taker_fee_bps": 5.5}},
                "binance": {"DIA": {"bid": ps * (1 - half), "ask": ps * (1 + half),
                                     "depth_usd": 100000.0, "taker_fee_bps": 5.0}},
            },
            "funding": {
                "bybit": {"DIA": {"rate_pct": by_rate, "interval_h": 8.0,
                                   "next_ts": _next_ts(float(b_f[0]), t)}},
                "binance": {"DIA": {"rate_pct": bn_rate, "interval_h": 8.0,
                                     "next_ts": _next_ts(float(n_f[0]), t)}},
            },
            "basis": basis_map,
            "_vol24": vol,
        })
    # 按 24h 基差波动分位标记市场环境
    if regimes_raw:
        vals = sorted(regimes_raw)
        med = vals[len(vals) // 2]
        q75 = vals[int(len(vals) * 0.75)]
        for s in snaps:
            v = float(s.pop("_vol24", 0.0))
            s["market_regime"] = "low_vol" if v <= med else ("high_vol" if v > q75 else "mid_vol")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps({"snapshots": snaps}, ensure_ascii=False, separators=(",", ":")),
                        encoding="utf-8")
    print(f"snapshots={len(snaps)} -> {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
