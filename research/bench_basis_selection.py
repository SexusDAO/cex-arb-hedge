"""离线基准：比较旧 Top-N 选择 vs 新 Top-N+分层探索选择的覆盖率/请求量/耗时。"""
from __future__ import annotations

import json
import math
import statistics
import tempfile
import time
from pathlib import Path

from config import settings
from core import basis as B
from core.basis_history import BasisHistoryService, BasisHistoryStore
from signals.models import opportunity_identity
from test_engine import BASE_T, Clock, build_engine, make_opp
from test_optimizations import ENTRY_DEFAULTS, settings_override


def _hist(ident, n=200):
    out = []
    for i in range(n):
        ts = BASE_T - (n - i) * 3600
        pct = 0.1 + 0.002 * i
        out.append({"ts": ts, "price_long": 100.0, "price_short": 100.0 - pct,
                    "basis_pct": pct, "spread": pct, "source": "bench"})
    return out


def _old_select(pool, eng, top_n):
    def key(o):
        try:
            return float(eng.policy.annualized_net_pct(o))
        except Exception:  # noqa: BLE001
            return -1e18
    ordered = sorted(pool, key=key, reverse=True)
    picked = []
    seen = set()
    for o in ordered:
        if len(picked) >= top_n:
            break
        k = opportunity_identity(o)
        if k in seen:
            continue
        seen.add(k)
        picked.append(o)
    return picked


def main():
    cfg = dict(
        TAKER_FEE_BPS={"binance": 5.0, "bybit": 5.5, "gate": 7.5, "bitget": 6.0, "okx": 5.0},
        BASIS_MODEL_ENABLED=True, BASIS_BACKFILL_ENABLED=False,
        BASIS_HISTORY_DAYS=30.0, BASIS_BAR_MIN=60.0, BASIS_CACHE_S=900.0,
        BASIS_LIVE_RECORD_INTERVAL_S=300.0, BASIS_BACKFILL_RETRY_S=900.0,
        BASIS_HISTORY_RETENTION_DAYS=60.0,
        BASIS_DECISION_ENABLED=True, BASIS_DECISION_TOP_N=10,
        BASIS_DECISION_STRATA_N=2, BASIS_DECISION_EXPLORE_N=2,
        BASIS_DECISION_EXPLORE_ROTATE_S=3600.0, BASIS_DECISION_HISTORY_MIN_SAMPLES=24,
        BASIS_DECISION_BUDGET_S=8.0, BASIS_HTTP_TIMEOUT_S=5.0,
        BASIS_DECISION_MIN_SAMPLES=24, BASIS_DECISION_MIN_CREDIBILITY="medium",
        BASIS_DECISION_CRED_FLOOR=0.35, BASIS_DECISION_CRED_POWER=1.0,
        BASIS_DECISION_MIN_FAV_PROB=0.55, BASIS_DECISION_TAIL_PENALTY_MULT=0.5,
        BASIS_DECISION_VOL_PENALTY_COEF=0.10,
        BASIS_DECISION_HORIZON_WEIGHTS="1h:0.4,4h:0.7,8h:0.85,12h:0.95,24h:1.0",
        BASIS_DECISION_BOOK_LIMIT=20, BASIS_DECISION_PRICE_MODE=False,
    )
    with settings_override(**ENTRY_DEFAULTS, **cfg), tempfile.TemporaryDirectory() as tmp:
        eng, src, clients, store, logs = build_engine(tmp, Clock())
        st = BasisHistoryStore(None)
        eng.basis = BasisHistoryService(store=st, provider=None, enabled=True, backfill_enabled=False)
        # 40 个候选，资金费收益递减；Top 10 为 C00..C09
        pool = [make_opp(f"C{i:02d}", "binance", -(2.0 - 0.04 * i), "bybit", 0.0) for i in range(40)]
        # 真实“高基差价值”集合：3 个在 Top10 内 + 5 个在 Top10 外（仅基准标签，选择器不可见）
        high_value = {f"C{i:02d}" for i in (0, 1, 2, 15, 20, 25, 30, 35)}
        # 历史数据质量：C15 高覆盖近因；其余一些有部分历史
        for coin, n in (("C15", 200), ("C20", 80), ("C25", 30), ("C05", 60)):
            st.add_points(B.basis_identity(coin, "binance", f"{coin}USDT", "bybit", f"{coin}USDT"),
                          _hist(None, n), source="bench")
        top_n = 10
        old_picked = _old_select(pool, eng, top_n)
        new_picked, meta = eng._select_basis_candidates_for_decision(pool, BASE_T, top_n, False)
        old_coins = {o.coin for o in old_picked}
        new_coins = {o.coin for o in new_picked}
        # 多轮（每小时一个 rotate bucket）累计探索覆盖
        cycles = 8
        old_union, new_union = set(), set()
        old_high, new_high = set(), set()
        for c in range(cycles):
            now = BASE_T + c * 3600.0
            op = _old_select(pool, eng, top_n)
            np, _m = eng._select_basis_candidates_for_decision(pool, now, top_n, False)
            old_union.update(o.coin for o in op)
            new_union.update(o.coin for o in np)
            old_high.update(o.coin for o in op if o.coin in high_value)
            new_high.update(o.coin for o in np if o.coin in high_value)
        high_outside = high_value - {f"C{i:02d}" for i in range(10)}
        # 耗时（选择阶段；attach 用空操作避免网络）
        def bench(fn, rounds=100):
            t0 = time.perf_counter()
            for _ in range(rounds):
                fn()
            return (time.perf_counter() - t0) / rounds * 1000.0
        old_ms = bench(lambda: _old_select(pool, eng, top_n))
        new_ms = bench(lambda: eng._select_basis_candidates_for_decision(pool, BASE_T, top_n, False))
        # 请求量估算：每选中候选 2 BBO + 2 深度盘口=4 次；K线按腿缓存 2 次/轮
        old_calls = len(old_picked)
        new_calls = len(new_picked)
        def http_est(calls):
            return calls * 4 + 2
        report = {
            "universe_candidates": len(pool),
            "top_n": top_n,
            "old": {
                "selected_per_cycle": old_calls,
                "selected_coverage": round(len(old_coins) / len(pool), 4),
                "top10_coverage": 1.0,
                "high_value_cycle0": sorted(old_coins & high_value),
                "high_value_captured_cycle0": len(old_coins & high_value),
                "high_value_total": len(high_value),
                "outside_top10_unique_8cycles": len(old_union - {f"C{i:02d}" for i in range(10)}),
                "high_value_outside_captured_8cycles": len(old_high & high_outside),
                "high_value_outside_total": len(high_outside),
                "http_requests_est_per_cycle": http_est(old_calls),
                "selection_ms": round(old_ms, 4),
            },
            "new": {
                "selected_per_cycle": new_calls,
                "selected_coverage": round(len(new_coins) / len(pool), 4),
                "top10_coverage": meta.get("top_funding_coverage"),
                "high_value_cycle0": sorted(new_coins & high_value),
                "high_value_captured_cycle0": len(new_coins & high_value),
                "high_value_total": len(high_value),
                "outside_top10_unique_8cycles": len(new_union - {f"C{i:02d}" for i in range(10)}),
                "high_value_outside_captured_8cycles": len(new_high & high_outside),
                "high_value_outside_total": len(high_outside),
                "http_requests_est_per_cycle": http_est(new_calls),
                "selection_ms": round(new_ms, 4),
                "meta": meta,
            },
        }
        report["delta"] = {
            "selected_per_cycle": new_calls - old_calls,
            "http_requests_est_pct": round((http_est(new_calls) - http_est(old_calls)) / http_est(old_calls) * 100.0, 2),
            "selection_ms_delta": round(new_ms - old_ms, 4),
            "high_value_outside_captured_8cycles_delta": report["new"]["high_value_outside_captured_8cycles"] - report["old"]["high_value_outside_captured_8cycles"],
        }
        Path("reports").mkdir(exist_ok=True)
        Path("reports/basis_selection_benchmark.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        md = [
            "# 基差候选筛选优化前后对比（离线基准，40 候选）", "",
            f"- 候选池：{len(pool)} 个；Top N：{top_n}；旧：仅 Top N；新：Top N + 分层探索 2（总预算 12）",
            "",
            "| 指标 | 优化前 | 优化后 | 变化 |",
            "| --- | --- | --- | --- |",
            f"| 每轮计算候选数 | {old_calls} | {new_calls} | {report['delta']['selected_per_cycle']:+d} |",
            f"| 候选覆盖率（单轮） | {report['old']['selected_coverage']*100:.1f}% | {report['new']['selected_coverage']*100:.1f}% | — |",
            f"| Top N 资金费覆盖 | 100% | {float(report['new']['top10_coverage'])*100:.1f}% | — |",
            f"| 8 轮累计覆盖 Top N 外唯一候选 | {report['old']['outside_top10_unique_8cycles']} | {report['new']['outside_top10_unique_8cycles']} | — |",
            f"| 8 轮累计捕获 Top N 外高基差价值候选 | {report['old']['high_value_outside_captured_8cycles']}/{len(high_outside)} | {report['new']['high_value_outside_captured_8cycles']}/{len(high_outside)} | {report['delta']['high_value_outside_captured_8cycles_delta']:+d} |",
            f"| 每轮 HTTP 请求估算（4 盘口/候选+2 K线缓存） | {http_est(old_calls)} | {http_est(new_calls)} | {report['delta']['http_requests_est_pct']:+.1f}% |",
            f"| 候选选择耗时（ms/轮） | {old_ms:.4f} | {new_ms:.4f} | {new_ms-old_ms:+.4f} |",
            "",
            f"- 新选择器首轮命中高价值候选：{report['new']['high_value_cycle0']}；旧选择器：{report['old']['high_value_cycle0']}",
            f"- 说明：高价值标签仅用于离线评估，选择器不可见；探索名额只从 Top N 之外选，受完整组合身份去重与请求预算约束。",
        ]
        Path("reports/basis_selection_benchmark.md").write_text("\n".join(md) + "\n", encoding="utf-8")
        print("\n".join(md))


if __name__ == "__main__":
    main()
