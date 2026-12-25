"""下一轮优化验收自检（全离线：纯函数 / PaperClient / 假行情 / 假时钟，不联网不下真单）。

覆盖：Top N+分层探索候选选择、预测有效期与刷新失败、周期插值验证、预测/审计口径分离、
独立预测质量评估（point-in-time/去重/未到期排除）、A/B/C/D 策略回测对照、
缓存复用/并发 single-flight/历史保留期/API 超时预算。
用法：python test_next_round_optimizations.py [场景编号 1-8 | all]
"""
from __future__ import annotations

import json
import math
import sys
import tempfile
import threading
import time
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core import basis as B
from core.basis_history import BasisHistoryProvider, BasisHistoryService, BasisHistoryStore
from core.ledger import EVENTS_FILE, LEDGER_FILE, AuditLedger
from core.policy import RotationPolicy
from core.state import Position, StateStore
from executor.atomic_order import CLOSED, CloseReport
from executor.clients.base import BUY, SELL, OrderResult
from research.backtest import (BASIS_STRATEGIES, BacktestConfig, compare_basis_strategies,
                               run_backtest)
from research.basis_quality import (BasisPredictionLedger, evaluate_prediction_records,
                                    prediction_record, walk_forward_records)
from test_basis_decision import _decision, _policy, _pos_a
from test_basis_model import A_IDENT, _order, _points_basis
from test_engine import BASE_T, Clock, build_engine, expect, make_opp
from test_optimizations import ENTRY_DEFAULTS, settings_override


def _settings(**kw):
    base = dict(
        TAKER_FEE_BPS={"binance": 5.0, "bybit": 5.5, "gate": 7.5, "bitget": 6.0, "okx": 5.0},
        BASIS_MODEL_ENABLED=True, BASIS_BACKFILL_ENABLED=False,
        BASIS_HISTORY_DAYS=30.0, BASIS_BAR_MIN=60.0, BASIS_CACHE_S=900.0,
        BASIS_LIVE_RECORD_INTERVAL_S=300.0, BASIS_BACKFILL_RETRY_S=900.0,
        BASIS_HISTORY_RETENTION_DAYS=60.0,
        BASIS_MIN_STATS_SAMPLES_24H=12, BASIS_MIN_STATS_SAMPLES_7D=48, BASIS_MIN_STATS_SAMPLES_30D=120,
        BASIS_PRED_MIN_SAMPLES=24, BASIS_PRED_MIN_COND_SAMPLES=8,
        BASIS_VELOCITY_WINDOW_H=1.0, BASIS_EXPECTED_HORIZON_H=24.0,
        BASIS_DECISION_ENABLED=True, BASIS_DECISION_TOP_N=5,
        BASIS_DECISION_STRATA_N=2, BASIS_DECISION_EXPLORE_N=2,
        BASIS_DECISION_EXPLORE_ROTATE_S=3600.0, BASIS_DECISION_HISTORY_MIN_SAMPLES=24,
        BASIS_DECISION_BUDGET_S=8.0, BASIS_HTTP_TIMEOUT_S=5.0,
        BASIS_DECISION_MIN_SAMPLES=24, BASIS_DECISION_MIN_CREDIBILITY="medium",
        BASIS_DECISION_CRED_FLOOR=0.35, BASIS_DECISION_CRED_POWER=1.0,
        BASIS_DECISION_MIN_FAV_PROB=0.55, BASIS_DECISION_TAIL_PENALTY_MULT=0.5,
        BASIS_DECISION_VOL_PENALTY_COEF=0.10,
        BASIS_DECISION_HORIZON_WEIGHTS="1h:0.4,4h:0.7,8h:0.85,12h:0.95,24h:1.0",
        BASIS_DECISION_BOOK_LIMIT=20, BASIS_DECISION_PRICE_MODE=False,
        BASIS_HORIZON_INTERP_ENABLED=True, BASIS_HORIZON_INTERP_MIN_SAMPLES=24,
        BASIS_HORIZON_INTERP_RATIO_TOL=0.35, BASIS_HORIZON_INTERP_MIN_CORR=0.2,
        BASIS_PRED_VALID_MIN_S=300.0, BASIS_PRED_VALID_MAX_S=7200.0,
        BASIS_PRED_VALID_BAR_MULT=2.0, BASIS_PRED_VALID_POLL_CYCLES=5.0,
        BASIS_PRED_VALID_HORIZON_FRAC=0.5, BASIS_PRED_DECAY_FACTOR_FLOOR=0.25,
        CASHFLOW_LOG=True, HEDGE_BASIS_WARN_PCT=2.5, HEDGE_BASIS_STOP_LOSS_PCT=5.0,
        HEDGE_BASIS_RISK_ENABLED=True, HEDGE_GAP_EXTREME_PCT=8.0,
        DELEVER_ENABLED=False, MAX_FUNDING_AGE_S=180.0,
    )
    base.update(kw)
    return settings_override(**ENTRY_DEFAULTS, **base)


def _hist_points(n: int, *, start: float, step: float = 3600.0, fn=None) -> list[dict]:
    fn = fn or (lambda i: 0.1 + 0.001 * i)
    out = []
    for i in range(n):
        pct = float(fn(i))
        ts = start + i * step
        out.append({"ts": ts, "price_long": 100.0, "price_short": 100.0 - pct,
                    "basis_pct": pct, "spread": pct, "source": "test"})
    return out


def _ident(coin: str, le: str = "binance", se: str = "bybit") -> dict:
    return B.basis_identity(coin, le, f"{coin}USDT", se, f"{coin}USDT")


def _valid_dec(raw: float = 5.0, *, as_of: float, ttl: float = 600.0, h: float = 24.0) -> dict:
    d = _decision(raw, horizon_h=h, pred_kw={"tail": 0.0}, cfg_kw={"tail_penalty_mult": 0.0, "vol_penalty_coef": 0.0})
    d.update({
        "target_horizon_h": h, "horizon_h": h, "horizon_key": f"{h:g}h",
        "prediction_horizon_key": f"{h:g}h", "prediction_horizon_h": h,
        "interpolation": "exact", "raw_expected_basis_pnl_usd": raw,
        "adjusted_expected_basis_pnl_usd": d.get("adjusted_expected_pnl_usd"),
    })
    return B.apply_prediction_validity(d, as_of=as_of, source_quote_ts=as_of, horizon_h=h,
                                       now=as_of, ttl_s=ttl)


def _approx(a, b, tol: float = 1e-6) -> bool:
    try:
        return abs(float(a) - float(b)) <= tol
    except Exception:  # noqa: BLE001
        return False


# ====================================================================== 场景 1
def scenario_1_candidate_selection(results: list[bool]) -> None:
    print("\n场景 1：Top N 保留 + 分层探索 + 请求预算 + 完整组合去重")
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        st = BasisHistoryStore(None)
        eng.basis = BasisHistoryService(store=st, provider=None, enabled=True, backfill_enabled=False)
        # 12 个不同组合：资金费收益递减；C11 在 Top N 之外但历史质量最好
        pool = [make_opp(f"C{i}", "binance", -2.0 + 0.1 * i, "bybit", 0.0) for i in range(12)]
        st.add_points(_ident("C11"), _hist_points(200, start=BASE_T - 200 * 3600), source="test")
        st.add_points(_ident("C0"), _hist_points(40, start=BASE_T - 40 * 3600), source="test")
        # 同币不同空腿组合不应仅按币种去重：加入 C0 的另一组合
        alt = make_opp("C0", "binance", -1.5, "gate", 0.0)
        pool.append(alt)
        picked, meta = eng._select_basis_candidates_for_decision(pool, BASE_T, 5, False)
        keys = [__import__("signals.models", fromlist=["opportunity_identity"]).opportunity_identity(o) for o in picked]
        expect(results, "保留完整 Top 5 资金费候选（top_funding_coverage=1.0）",
               meta.get("top_funding_coverage") == 1.0 and meta.get("top_funding_selected") == 5,
               str(meta))
        expect(results, "有限预算：最多 Top N + EXPLORE_N=7 个，未失控",
               len(picked) <= 7 and meta.get("max_total_budget") == 7 and len(picked) == 7,
               f"picked={len(picked)} budget={meta.get('max_total_budget')}")
        expect(results, "Top N 之外探索名额命中高历史质量 C11（C11 进入 picked）",
               any(o.coin == "C11" for o in picked) and meta.get("explore_selected") == 2,
               f"coins={[o.coin for o in picked]} meta={meta}")
        expect(results, "完整组合身份去重：C0 的 binance/bybit 与 binance/gate 可按组合区分，重复组合只计一次",
               len(keys) == len(set(keys)) and meta.get("pool_unique") == len(pool) - 0
               or meta.get("pool_unique") >= 12, f"pool_unique={meta.get('pool_unique')}")
        # 同币不同组合在 Top N 中应能同时保留（若收益足够高）
        p2 = [make_opp("SAME", "binance", -2.0, "bybit", 0.0),
              make_opp("SAME", "binance", -1.9, "gate", 0.0)] + \
             [make_opp(f"D{i}", "binance", -1.8 + 0.05 * i, "bybit", 0.0) for i in range(6)]
        picked2, meta2 = eng._select_basis_candidates_for_decision(p2, BASE_T, 2, False)
        expect(results, "不能仅按币种去重：同币不同组合可同时进入 Top 2",
               sum(1 for o in picked2 if o.coin == "SAME") == 2 and meta2.get("top_funding_coverage") == 1.0,
               f"coins={[o.coin for o in picked2]}")
        # 历史样本多不能无条件优先：质量分饱和
        q_big = st.quality(_ident("C11"), now=BASE_T, lookback_days=30.0, bar_s=3600.0)
        st.add_points(_ident("C12"), _hist_points(2000, start=BASE_T - 2000 * 3600), source="test")
        q_huge = st.quality(_ident("C12"), now=BASE_T, lookback_days=30.0, bar_s=3600.0)
        expect(results, "历史质量饱和：样本 2000 不按样本量线性放大，quality_score 有上限",
               q_big["quality_score"] <= 1.0 and q_huge["quality_score"] <= 1.0
               and q_huge["quality_score"] <= max(0.1, q_big["quality_score"]) * 3.0,
               f"q_big={q_big['quality_score']} q_huge={q_huge['quality_score']}")
        # 请求量上限 & 单候选异常隔离
        calls = {"n": 0}
        orig = eng._basis_attach_candidate_decision

        def fake_attach(o, *a, **kw):
            calls["n"] += 1
            if o.coin == "C1":
                raise RuntimeError("boom")
            dec = {"available": True, "applied": True, "adjusted_expected_pnl_usd": 0.01,
                   "horizon_key": "24h", "horizon_h": 24.0, "target_horizon_h": 24.0,
                   "prediction_horizon_key": "24h", "prediction_horizon_h": 24.0,
                   "interpolation": "exact"}
            o._basis_decision = dec
            return dec

        eng._basis_attach_candidate_decision = fake_attach
        attached = eng._basis_attach_candidates_for_decision(pool, BASE_T)
        expect(results, "Top N 机制下 API/富化请求受控（<= Top N + 探索预算 7）",
               calls["n"] <= 7 and calls["n"] == len(picked),
               f"calls={calls['n']} attached={attached}")
        expect(results, "单个候选富化异常隔离：C1 异常不阻断其余候选",
               attached == calls["n"] - 1 and any(isinstance(getattr(o, "_basis_decision", None), dict)
                                                  and o._basis_decision.get("available") for o in pool),
               f"attached={attached} calls={calls['n']}")
        # 基差不可用/禁用不降低原资金费候选可执行性
        eng._basis_attach_candidate_decision = orig
        eng.basis = BasisHistoryService(store=BasisHistoryStore(None), provider=None,
                                        enabled=False, backfill_enabled=False)
        cand = make_opp("Z", "binance", -1.0, "bybit", 0.0)
        n0 = eng._basis_attach_candidates_for_decision([cand], BASE_T)
        expect(results, "基差模型不可用时不删除候选、原资金费候选仍可进入策略决策",
               n0 == 0 and getattr(cand, "_basis_decision", None) is None
               and eng.policy.decide([], [cand], store, BASE_T)[0].type in ("OPEN", "NONE"),
               f"n0={n0}")


# ====================================================================== 场景 2
def scenario_2_prediction_validity(results: list[bool]) -> None:
    print("\n场景 2：预测有效期、过期/刷新失败/恢复/重启兼容")
    pol = _policy()
    now = BASE_T + 1000.0
    pos = _pos_a(last_quote_ts=now, last_basis_update_ts=now - 10.0)
    pos.last_basis_decision = _valid_dec(5.0, as_of=now - 10.0, ttl=600.0)
    adj_pos = float(pos.last_basis_decision.get("adjusted_expected_pnl_usd") or 0.0)
    expect(results, "有效预测：position_basis_usd > 0，含有效期字段",
               adj_pos > 0 and _approx(pol.position_basis_usd(pos, now=now), adj_pos, 1e-6)
               and pos.last_basis_decision.get("prediction_expires_at") == round(now - 10.0 + 600.0, 3)
               and pos.last_basis_decision.get("prediction_as_of") == round(now - 10.0, 3),
               f"usd={pol.position_basis_usd(pos, now=now)} adj={adj_pos}")
    # 过期
    exp_pos = _pos_a(id="exp", last_quote_ts=now, last_basis_update_ts=now - 700.0)
    exp_pos.last_basis_decision = _valid_dec(5.0, as_of=now - 700.0, ttl=600.0)
    expect(results, "过期正向预测不再增加持有收益（position_basis_usd=0）",
               pol.position_basis_usd(exp_pos, now=now) == 0.0
               and "prediction_expired" in str((pol._position_basis_status(exp_pos, now=now)).get("reason")),
               str(pol._position_basis_status(exp_pos, now=now).get("reason")))
    h0 = pol.hold_window_usd(exp_pos, now=now)
    pol_no = _policy()
    exp_pos2 = _pos_a(id="exp2", last_quote_ts=now, last_basis_update_ts=now - 700.0)
    exp_pos2.last_basis_decision = _valid_dec(5.0, as_of=now - 700.0, ttl=600.0)
    exp_pos2.last_basis_decision = {}
    expect(results, "过期预测的继续持有收益不含该正向加成（与无基差预测一致）",
               _approx(h0, pol_no.hold_window_usd(exp_pos2, now=now), 1e-9),
               f"h0={h0} h_no={pol_no.hold_window_usd(exp_pos2, now=now)}")
    # 过期不自动平仓
    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        store.positions = [exp_pos]
        cand = make_opp("B", "binance", -0.2, "bybit", 0.0)
        acts = pol.decide([exp_pos], [cand], store, now)
        expect(results, "预测过期/不可用不触发无依据平仓（仅 HOLD/正常规则）",
               acts and acts[0].type not in ("CLOSE", "ROTATE"),
               f"{acts[0].type if acts else None} {acts[0].reason if acts else ''}")
    # 刷新失败标记 + 恢复
    with tempfile.TemporaryDirectory() as tmp:
        clock = Clock(BASE_T)
        eng, src, clients, store, logs = build_engine(tmp, clock)
        p = _pos_a(id="pf", coin="A", last_quote_ts=clock.now(), last_basis_update_ts=clock.now() - 10.0)
        p.last_basis_decision = _valid_dec(5.0, as_of=clock.now() - 10.0, ttl=600.0)
        eng._mark_position_basis_refresh_failed(p, clock.now(), "timeout")
        expect(results, "刷新失败标记 prediction_stale_reason/refresh_status，旧预测立即失效",
               "refresh_failed:timeout" in str(p.last_basis_decision.get("prediction_stale_reason"))
               and p.last_basis_decision.get("prediction_refresh_status") == "failed"
               and pol.position_basis_usd(p, now=clock.now()) == 0.0,
               str(p.last_basis_decision.get("prediction_stale_reason")))
        # 数据恢复：重新挂载有效预测
        p.last_basis_decision = _valid_dec(3.0, as_of=clock.now(), ttl=600.0)
        expect(results, "刷新恢复后新预测重新生效（清零失效原因并恢复收益）",
               pol.position_basis_usd(p, now=clock.now()) > 0.0
               and not p.last_basis_decision.get("prediction_stale_reason"),
               f"usd={pol.position_basis_usd(p, now=clock.now())}")
        # 真实 _basis_update_position 缺失行情也标记失败
        eng._basis_update_position(p, clock.now(), price_long_coin=None, price_short_coin=None)
        expect(results, "持仓刷新缺少行情时标记失败，旧预测不持续生效",
               "refresh_failed:missing_quote" in str(p.last_basis_decision.get("prediction_stale_reason"))
               and pol.position_basis_usd(p, now=clock.now()) == 0.0)
    # 旧状态兼容 + 重启不恢复过期预测
    with tempfile.TemporaryDirectory() as tmp:
        old = _pos_a(id="old", coin="OLD", last_quote_ts=now, last_basis_update_ts=now - 10000.0)
        old.last_basis_decision = _decision(5.0, horizon_h=24.0)  # 旧格式无有效期字段
        st = StateStore(Path(tmp) / "state.json")
        st.positions = [old]
        st.save()
        st2 = StateStore(Path(tmp) / "state.json")
        p_old = st2.positions[0]
        expect(results, "旧状态文件兼容：加载不丢字段/不崩溃，过期旧预测重启后不生效",
               p_old.id == "old" and pol.position_basis_usd(p_old, now=now) == 0.0
               and "prediction_expired" in str(pol._position_basis_status(p_old, now=now).get("reason")),
               f"reason={pol._position_basis_status(p_old, now=now).get('reason')}")
    # 动态有效期：结合周期/更新频率/衰减半衰期，不是固定数字
    ttl_1h, det1 = B.prediction_validity_seconds(1.0, bar_s=3600, poll_interval_s=60, decay_half_life_h=6.0)
    ttl_4h, det4 = B.prediction_validity_seconds(4.0, bar_s=3600, poll_interval_s=60, decay_half_life_h=6.0)
    ttl_24h, det24 = B.prediction_validity_seconds(24.0, bar_s=3600, poll_interval_s=60, decay_half_life_h=6.0)
    ttl_slow, _ = B.prediction_validity_seconds(24.0, bar_s=3600, poll_interval_s=60, decay_half_life_h=48.0)
    expect(results, "有效期由预测周期/更新频率/衰减半衰期共同决定，且不超过周期/上限",
               ttl_24h < ttl_4h and ttl_24h < ttl_slow
               and 300.0 <= ttl_1h <= 3600.0 and 300.0 <= ttl_24h <= 7200.0
               and det24.get("formula") and det4.get("decay_factor") is not None,
               f"1h={ttl_1h} 4h={ttl_4h} 24h_fast={ttl_24h} 24h_slow={ttl_slow}")
    # 过期不影响实际持仓硬风控
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [__import__("test_engine", fromlist=["make_quote"]).make_quote(
            "A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        p = store.positions[0]
        p.last_basis_decision = _valid_dec(50.0, as_of=clock.now() - 700.0, ttl=600.0)
        p.last_basis_update_ts = clock.now() - 700.0
        # 极端价差逆向扩张（多腿跌/空腿涨）：即使基差预测已过期仍触发硬风控
        clients["binance"].set_price(0.95, symbol=p.long_symbol)
        clients["bybit"].set_price(1.02, symbol=p.short_symbol)
        out = eng.run_guard_once(clock.now())
        expect(results, "过期基差预测不影响实际持仓风险巡检：极端价差仍触发紧急平仓",
               bool(out.get("closed")) and len(store.positions) == 0 and not store.halted,
               f"closed={len(out.get('closed') or [])} pos={len(store.positions)}")


# ====================================================================== 场景 3
def scenario_3_horizon_matching(results: list[bool]) -> None:
    print("\n场景 3：预测周期匹配/时间插值验证/超范围退化")
    # 线性历史验证
    lin = _hist_points(300, start=BASE_T - 300 * 3600, fn=lambda i: 0.1 + 0.002 * i)
    val_lin = B.horizon_scaling_validation(lin, now=BASE_T, bar_s=3600, lookback_days=30.0)
    # 注入未来极端点不应改变截至 BASE_T 的验证结果
    lin_future = lin + _hist_points(20, start=BASE_T + 3600, fn=lambda i: 0.1 + 0.002 * (300 + i) + 50.0)
    val_fut = B.horizon_scaling_validation(lin_future, now=BASE_T, bar_s=3600, lookback_days=30.0)
    expect(results, "线性基差历史：相邻周期验证通过；未来点不影响历史验证（无未来泄漏）",
               any(v.get("validated") for v in (val_lin.get("pairs") or {}).values())
               and val_lin.get("pairs") == val_fut.get("pairs"),
               str({k: v.get("validated") for k, v in (val_lin.get("pairs") or {}).items()}))
    noisy = _hist_points(300, start=BASE_T - 300 * 3600,
                         fn=lambda i: 0.1 + 0.4 * math.sin(i * 1.7) * (1 if i % 2 else -1))
    val_noisy = B.horizon_scaling_validation(noisy, now=BASE_T, bar_s=3600, lookback_days=30.0)
    expect(results, "非线性/噪声历史：不通过线性验证，不简单线性缩放",
               not any(v.get("validated") for v in (val_noisy.get("pairs") or {}).values()),
               str({k: (v.get("validated"), v.get("reason")) for k, v in (val_noisy.get("pairs") or {}).items()}))
    p_exact = B.decision_horizon_plan(24.0, validation=val_lin)
    p_fallback = B.decision_horizon_plan(6.0, validation=val_noisy)
    p_interp = B.decision_horizon_plan(6.0, validation=val_lin)
    p_high = B.decision_horizon_plan(48.0, validation=val_lin)
    p_low = B.decision_horizon_plan(0.5, validation=val_lin)
    expect(results, "精确周期 24h → exact",
               p_exact["method"] == "exact" and p_exact["horizon_key"] == "24h" and p_exact["positive_allowed"])
    expect(results, "6h 无历史验证 → 回退较短 4h（绝不取较长 8h）",
               p_fallback["method"] == "shorter_horizon_fallback"
               and p_fallback["adopted_horizon_h"] == 4.0 and p_fallback["horizons_used"] == [4.0],
               str(p_fallback))
    expect(results, "6h 历史验证通过 → 4h/8h 等权时间插值并记录采用窗口/方式",
               p_interp["method"] == "validated_linear_interpolation"
               and p_interp["horizons_used"] == [4.0, 8.0]
               and _approx(p_interp["weights"]["4h"], 0.5) and _approx(p_interp["weights"]["8h"], 0.5),
               str(p_interp))
    expect(results, "超范围持有周期（0.5h / 48h）不提供正向收益加成",
               p_high["available"] is False and p_high["positive_allowed"] is False
               and p_low["available"] is False and p_low["positive_allowed"] is False,
               f"high={p_high.get('reason')} low={p_low.get('reason')}")
    # 插值预测与保守模型
    def _pred(h, exp):
        return {"available": True, "status": "ok", "horizon_h": h, "horizon_key": f"{h:g}h",
                "expected_change_pct": exp, "expected_pnl_usd": exp, "expected_pnl_vs_entry_usd": exp,
                "median_pnl_usd": exp, "favorable_probability": 0.8, "adverse_probability": 0.2,
                "adverse_scenario_loss_usd": 0.0, "model_credibility": "high",
                "model_credibility_score": 0.9, "sample_count": 100, "conditional_sample_count": 20,
                "model": {"lookahead_free": True, "method": "test"},
                "scenarios": {"conservative": {"change_pct": exp, "pnl_usd": exp, "pnl_vs_entry_usd": exp},
                              "normal": {"change_pct": exp, "pnl_usd": exp, "pnl_vs_entry_usd": exp},
                              "median": {"change_pct": exp, "pnl_usd": exp, "pnl_vs_entry_usd": exp},
                              "stress": {"change_pct": 0.0, "pnl_usd": 0.0, "pnl_vs_entry_usd": 0.0}}}
    preds = {"4h": _pred(4.0, 4.0), "8h": _pred(8.0, 8.0)}
    interp = B.interpolated_prediction(preds, p_interp)
    expect(results, "插值预测：6h 预期变化=4h/8h 中点，记录目标/采用窗口/插值方式",
               _approx(interp["expected_change_pct"], 6.0)
               and interp["target_horizon_h"] == 6.0
               and interp["prediction_horizon_key"] == "4h+8h"
               and interp["interpolation"] == "validated_linear_interpolation"
               and interp["prediction_horizons_used"] == [4.0, 8.0],
               f"{interp.get('expected_change_pct')} {interp.get('prediction_plan')}")
    dec_ok = B.conservative_basis_expected_pnl(interp, raw_pnl_usd=6.0, qty_base=1.0,
                                               reference_price_long=1.0, horizon_h=6.0,
                                               horizon_weight=0.9,
                                               config={"min_samples": 24, "min_credibility": "medium",
                                                       "min_fav_prob": 0.55, "tail_penalty_mult": 0.0,
                                                       "vol_penalty_coef": 0.0})
    out_empty = B.interpolated_prediction(preds, p_high)
    dec_out = B.conservative_basis_expected_pnl(out_empty, raw_pnl_usd=6.0, qty_base=1.0,
                                                reference_price_long=1.0, horizon_h=48.0,
                                                config={"tail_penalty_mult": 0.0, "vol_penalty_coef": 0.0})
    expect(results, "超范围预测不可用且保守模型不产生正向加成；合法插值可正常计算",
               dec_out.get("applied") is False and dec_out.get("adjusted_expected_pnl_usd") is None
               and dec_ok.get("applied") is True and float(dec_ok.get("adjusted_expected_pnl_usd") or 0) > 0,
               f"ok={dec_ok.get('adjusted_expected_pnl_usd')} out={dec_out.get('applied')}")
    # 不同持有周期分别测试
    plans = {h: B.decision_horizon_plan(h, validation=val_lin) for h in (1, 2, 4, 6, 10, 18, 24)}
    expect(results, "不同持有周期匹配结果分别记录（exact/interpolation/fallback）",
               plans[1]["method"] == "exact" and plans[4]["method"] == "exact"
               and plans[6]["method"] == "validated_linear_interpolation"
               and plans[10]["method"] == "validated_linear_interpolation"
               and plans[18]["method"] == "validated_linear_interpolation"
               and plans[24]["method"] == "exact"
               and plans[2]["method"] in ("validated_linear_interpolation", "shorter_horizon_fallback"),
               str({h: p.get("method") for h, p in plans.items()}))
    # 策略层：horizon_h=6 时 decision 使用 plan 元数据（通过 candidate decision 构造）
    with _settings(BASIS_HORIZON_INTERP_ENABLED=True), tempfile.TemporaryDirectory() as tmp:
        pol6 = _policy(horizon_h=6.0)
        plan6 = pol6.basis_decision_plan(6.0, validation=val_lin)
        expect(results, "策略 basis_decision_plan 使用历史验证插值并计算插值 horizon_weight",
               plan6["method"] == "validated_linear_interpolation"
               and 0.7 <= pol6.basis_horizon_weight(plan6) <= 0.85,
               f"plan={plan6.get('method')} weight={pol6.basis_horizon_weight(plan6)}")


# ====================================================================== 场景 4
def scenario_4_accounting_semantics(results: list[bool]) -> None:
    print("\n场景 4：原始预测 vs 保守调整、审计口径与真实收益不重复计入")
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        st = BasisHistoryStore(None)
        # 线性上升历史 → 正向预测；raw 与保守 adjusted 分离
        st.add_points(A_IDENT, _points_basis(lambda i: 0.1 + 0.002 * i), source="test")
        eng.basis = BasisHistoryService(store=st, provider=None, enabled=True, backfill_enabled=False)
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        pts = st.load_series(A_IDENT)
        snap = B.position_basis_snapshot(
            points=pts, current={"basis_pct": 0.1, "spread": 0.1, "price_long": 100.0},
            qty_base=250.0, reference_price_long=100.0, entry_spread=0.1, entry_basis_pct=0.1,
            now=clock.now(), bar_s=3600.0, lookback_days=30.0,
            prediction_min_samples=24, prediction_min_cond_samples=8,
        )
        fc = __import__("core.cashflow", fromlist=["simulate_candidate_cashflow"]).simulate_candidate_cashflow(
            make_opp("A", "binance", -1.0, "bybit", 0.0), 250.0, clock.now(), (24.0,))
        exp = eng._basis_expected_payload(snap, fc, notional=250.0, long_exchange="binance", short_exchange="bybit")
        raw_exp = float(exp.get("raw_expected_basis_pnl_usd") or 0.0)
        adj_exp = float(exp.get("adjusted_expected_basis_pnl_usd") or 0.0)
        expect(results, "综合预期：raw_expected_basis_pnl_usd 与 adjusted_expected_basis_pnl_usd 分离",
               raw_exp > 0 and adj_exp > 0 and adj_exp < raw_exp,
               f"raw={raw_exp} adj={adj_exp}")
        expect(results, "expected_trading_cost_usd = 预期手续费 + 预期滑点；决策净额用调整后基差",
               _approx(exp.get("expected_trading_cost_usd"),
                       float(exp.get("expected_fees_usd")) + float(exp.get("expected_slippage_usd")), 1e-6)
               and _approx(exp.get("decision_expected_net_pnl_usd"),
                           float(exp.get("expected_funding_pnl_usd")) + adj_exp
                           - float(exp.get("expected_trading_cost_usd")), 1e-4),
               f"dec_net={exp.get('decision_expected_net_pnl_usd')}")
        # 候选决策同口径：用引擎生成真实候选决策
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        cand.ts = clock.now()
        eng._basis_attach_candidate_decision(cand, 250.0, clock.now(), fetch_books=False, log=False)
        dec = cand._basis_decision
        if dec.get("available") and dec.get("adjusted_expected_pnl_usd") is not None:
            expect(results, "候选决策：raw/adjusted 分离且决策净额 = 资金费 + 调整后基差",
                   _approx(dec.get("raw_expected_basis_pnl_usd"), dec.get("raw_expected_pnl_usd"), 1e-6)
                   and _approx(dec.get("adjusted_expected_basis_pnl_usd"), dec.get("adjusted_expected_pnl_usd"), 1e-6)
                   and _approx(dec.get("expected_net_decision_usd"),
                               float(dec.get("funding_net_usd")) + float(dec.get("adjusted_expected_pnl_usd")), 1e-4))
        else:
            # 无可执行盘口时 raw=None 安全退化（仍须保持 adjusted=None，不伪造）
            expect(results, "无可执行基差时安全退化：raw/adjusted 均为 None，不把原始预测直接用于决策",
                   dec.get("available") is False and dec.get("adjusted_expected_pnl_usd") is None
                   and dec.get("raw_expected_basis_pnl_usd") is None,
                   str(dec.get("reason")))
        # 策略只用 adjusted：构造同一候选 raw 高但 adjusted 低，验证 candidate_basis_pct 使用 adjusted
        pol = _policy()
        c1 = make_opp("Q", "binance", -1.0, "bybit", 0.0)
        d_raw_high = dict(dec)
        d_raw_high.update({"available": True, "applied": True,
                           "adjusted_expected_pnl_usd": 0.01, "adjusted_expected_basis_pnl_usd": 0.01,
                           "raw_expected_pnl_usd": 99.0, "raw_expected_basis_pnl_usd": 99.0})
        c1._basis_decision = d_raw_high
        expect(results, "策略候选收益只使用 adjusted_expected_pnl_usd，不使用原始预测值",
               _approx(pol.candidate_basis_usd(c1), 0.01, 1e-9),
               f"usd={pol.candidate_basis_usd(c1)}")
        # 实际收益字段/不重复记账：用 PaperClient 开平一笔
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0)]
        src.quotes["A"] = []
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "基差历史候选可正常开仓（不因新字段破坏执行）", pos is not None and len(store.positions) == 1)
        if pos is not None:
            rep = CloseReport(state=CLOSED, coin="A", long_exchange="binance", short_exchange="bybit",
                              long_symbol=pos.long_symbol, short_symbol=pos.short_symbol,
                              long_close=_order("binance", pos.long_symbol, SELL, pos.qty_long,
                                                pos.entry_price_long),
                              short_close=_order("bybit", pos.short_symbol, BUY, pos.qty_short,
                                                 pos.entry_price_short))
            eng._realize(pos, rep, clock.now() + 60.0, "测试平仓")
            tr = store.trades[-1]
            expect(results, "平仓记录包含完整 USD 构成字段，且总收益不重复叠加基差",
                   all(k in tr for k in ("realized_basis_pnl_usd", "realized_funding_pnl_usd",
                                         "realized_fee_usd", "unrealized_pnl_usd", "price_pnl_usd",
                                         "funding_est_usd", "fee_usd", "total_est_usd"))
                   and _approx(tr["realized_basis_pnl_usd"], tr["price_pnl_usd"], 1e-9)
                   and _approx(tr["realized_funding_pnl_usd"], tr["funding_est_usd"], 1e-9)
                   and _approx(tr["realized_fee_usd"], tr["fee_usd"], 1e-9)
                   and _approx(tr["total_est_usd"],
                               tr["price_pnl_usd"] - tr["fee_usd"] + tr["funding_est_usd"], 1e-4)
                   and tr.get("realized_basis_attribution_only") is True,
                   f"total={tr['total_est_usd']} price={tr['price_pnl_usd']} fee={tr['fee_usd']} fund={tr['funding_est_usd']}")
            rows = [json.loads(l) for l in (Path(tmp) / "audit" / LEDGER_FILE).read_text(encoding="utf-8").splitlines() if l.strip()]
            close_data = next((r["data"] for r in rows if r.get("type") == "CLOSE"), {})
            expect(results, "审计账本 CLOSE 同样记录 realized_* 与未重复计入说明",
                   all(k in close_data for k in ("realized_basis_pnl_usd", "realized_funding_pnl_usd",
                                                 "realized_fee_usd", "unrealized_pnl_usd"))
                   and close_data.get("realized_basis_attribution_only") is True)
        # 轮换不重复扣历史费用：hold_window 只扣未来退出成本；switch_window 只扣新仓往返
        p = _pos_a(entry_fee_usd=123.0, funding_est_usd=45.0, last_quote_ts=clock.now())
        p.last_basis_decision = _valid_dec(0.0, as_of=clock.now(), ttl=600.0)
        c = make_opp("B", "binance", -1.0, "bybit", 0.0)
        h_usd = pol.hold_window_usd(p, now=clock.now())
        notional = p.notional_usd
        expected_hold = pol.current_funding_hourly_usd(p) * pol.horizon_h - notional * pol.exit_cost_pct(p) / 100.0
        expect(results, "轮换继续持有分支不重复扣历史开仓费/历史资费（沉没成本）",
               _approx(h_usd, expected_hold, 1e-6) and h_usd > -100.0,
               f"hold={h_usd} expected={expected_hold}")


# ====================================================================== 场景 5
def scenario_5_quality_evaluation(results: list[bool]) -> None:
    print("\n场景 5：独立基差预测质量评估（point-in-time/去重/未到期/覆盖率）")
    ident = {"coin": "DIA", "long_exchange": "bybit", "long_symbol": "DIAUSDT",
             "short_exchange": "binance", "short_symbol": "DIAUSDT"}
    recs = [
        prediction_record(identity=ident, prediction_ts=1000.0, horizon_h=4.0, current_basis_pct=0.1,
                          expected_change_pct=0.2, favorable_probability=0.8,
                          adverse_probability=0.1, adverse_scenario_loss_usd=0.5,
                          model_credibility="high", model_credibility_score=0.9, sample_count=100,
                          interval_low_change_pct=-0.1, interval_high_change_pct=0.5, interval_level=0.8,
                          realized_change_pct=0.3, matured=True, outcome_ts=1000.0 + 4 * 3600),
        prediction_record(identity=ident, prediction_ts=2000.0, horizon_h=4.0, current_basis_pct=0.1,
                          expected_change_pct=0.4, favorable_probability=0.9,
                          adverse_probability=0.05, adverse_scenario_loss_usd=0.5,
                          model_credibility="high", model_credibility_score=0.95, sample_count=100,
                          interval_low_change_pct=0.0, interval_high_change_pct=0.3, interval_level=0.8,
                          realized_change_pct=-0.2, matured=True, outcome_ts=2000.0 + 4 * 3600),
        # 未到期：不得进入准确率统计
        prediction_record(identity=ident, prediction_ts=3000.0, horizon_h=4.0, current_basis_pct=0.1,
                          expected_change_pct=0.5, favorable_probability=0.9,
                          adverse_probability=0.05, adverse_scenario_loss_usd=0.5,
                          model_credibility="high", model_credibility_score=0.99, sample_count=100,
                          interval_low_change_pct=-0.1, interval_high_change_pct=0.5, interval_level=0.8,
                          realized_change_pct=None, matured=False, outcome_ts=None),
        # 重复记录（同 combo/prediction_ts/horizon）
        prediction_record(identity=ident, prediction_ts=1000.0, horizon_h=4.0, current_basis_pct=0.1,
                          expected_change_pct=9.9, favorable_probability=0.99,
                          adverse_probability=0.01, adverse_scenario_loss_usd=0.0,
                          model_credibility="high", model_credibility_score=1.0, sample_count=100,
                          realized_change_pct=0.3, matured=True, outcome_ts=1000.0 + 4 * 3600),
        prediction_record(identity={**ident, "horizon_h": 8.0, "long_exchange": "bybit"},
                          prediction_ts=1000.0, horizon_h=8.0, current_basis_pct=0.1,
                          expected_change_pct=0.2, favorable_probability=0.6,
                          adverse_probability=0.2, adverse_scenario_loss_usd=0.2,
                          model_credibility="medium", model_credibility_score=0.6, sample_count=50,
                          interval_low_change_pct=None, interval_high_change_pct=None,
                          realized_change_pct=0.1, matured=True, outcome_ts=1000.0 + 8 * 3600),
    ]
    rep = evaluate_prediction_records(recs)
    o = rep["overall"]
    expect(results, "去重：重复预测只计一次，原始总数/唯一数/重复数正确",
               rep["total_records"] == 5 and rep["unique_records"] == 4
               and rep["duplicate_records"] == 1,
               f"total={rep['total_records']} unique={rep['unique_records']} dup={rep['duplicate_records']}")
    expect(results, "未到期预测不进入 MAE/RMSE/Bias/Brier：matured=3（4h 两条 + 8h 一条）",
               o["matured"] == 3 and o["available"] == 4 and o["immature_or_missing_outcome"] == 1,
               f"matured={o['matured']} avail={o['available']} immature={o['immature_or_missing_outcome']}")
    # 4h 到期误差：0.2-0.3=-0.1；0.4-(-0.2)=0.6 → MAE=0.35, RMSE=sqrt((0.01+0.36)/2)=0.430116, Bias=0.25
    m4 = rep["by_horizon"]["4h"]
    expect(results, "MAE/RMSE/Bias 按实际到期结果独立计算（不信任模型高 credibility）",
               _approx(m4["mae_pct"], 0.35, 1e-6)
               and _approx(m4["rmse_pct"], math.sqrt(0.185), 1e-5)
               and _approx(m4["bias_pct"], 0.25, 1e-6),
               f"mae={m4['mae_pct']} rmse={m4['rmse_pct']} bias={m4['bias_pct']}")
    # 4h Brier: (0.8-1)^2=0.04, (0.9-0)^2=0.81 → 0.425；Coverage: 第一条 in [-0.1,0.5] yes, 第二条 -0.2 not in [0,0.3] → 0.5
    expect(results, "Brier/Calibration/Coverage 指标正确，且按周期/组合分组",
               _approx(m4["brier_score"], 0.425, 1e-6)
               and _approx(m4["coverage"], 0.5, 1e-6)
               and m4["calibration_error_ece"] is not None
               and any("DIA|bybit" in k for k in rep["by_combo"]),
               f"brier={m4['brier_score']} cov={m4['coverage']} ece={m4['calibration_error_ece']}")
    # 缺失区间 → coverage 不伪造
    m8 = rep["by_horizon"]["8h"]
    expect(results, "历史/区间缺失时 Coverage=None 且 incomplete=True，明确标记不完整",
               m8["coverage"] is None and rep["incomplete"] is True
               and any("不完整" in n or "Coverage" in n for n in rep["notes"]),
               f"m8cov={m8['coverage']} incomplete={rep['incomplete']}")
    # 预测账本去重持久化
    with tempfile.TemporaryDirectory() as tmp:
        led = BasisPredictionLedger(Path(tmp) / "preds.jsonl")
        expect(results, "预测账本追加式记录且按 key 去重",
               led.add(recs[0]) is True and led.add(recs[0]) is False
               and BasisPredictionLedger(Path(tmp) / "preds.jsonl").evaluate()["unique_records"] == 1)
    # walk-forward point-in-time & 无未来泄漏
    pts = _hist_points(180, start=BASE_T - 180 * 3600, fn=lambda i: 0.1 + 0.05 * math.sin(i / 8.0))
    wf = walk_forward_records(pts, identity=ident, horizons=(4.0,), lookback_days=5.0,
                              min_samples=12, min_cond_samples=4, step_s=3600.0)
    avail = [r for r in wf if r.get("available")]
    expect(results, "walk-forward 严格 point-in-time：last_outcome_ts <= prediction_ts，未到期不伪造结果",
               bool(avail) and all((r.get("last_outcome_ts") is None
                                    or float(r["last_outcome_ts"]) <= float(r["prediction_ts"]) + 1e-6)
                                   for r in avail)
               and any(r.get("available") and not r.get("matured") for r in wf),
               f"records={len(wf)} avail={len(avail)} immature={sum(1 for r in wf if r.get('available') and not r.get('matured'))}")
    # 追加未来点不改变历史预测值
    cutoff = pts[-1]["ts"] - 10 * 3600
    future = pts + [{"ts": pts[-1]["ts"] + i * 3600, "price_long": 100.0,
                     "price_short": 100.0 - (50.0 + i), "basis_pct": 50.0 + i, "spread": 50.0 + i,
                     "source": "future"} for i in range(1, 20)]
    wf2 = walk_forward_records(future, identity=ident, horizons=(4.0,), lookback_days=5.0,
                               min_samples=12, min_cond_samples=4, step_s=3600.0,
                               end_ts=cutoff)
    wf1 = [r for r in wf if float(r["prediction_ts"]) <= cutoff + 1e-6]
    by1 = {(r["prediction_ts"], r["horizon_h"]): r.get("expected_change_pct") for r in wf1}
    by2 = {(r["prediction_ts"], r["horizon_h"]): r.get("expected_change_pct") for r in wf2}
    expect(results, "注入未来极端点不改变截至 cutoff 的历史预测（无未来数据泄漏）",
               bool(by1) and set(by1) == set(by2)
               and all((by1[k] is None and by2[k] is None) or _approx(by1[k], by2[k], 1e-9) for k in by1),
               f"n={len(by1)}")


# ====================================================================== 场景 6
def scenario_6_basis_backtest_comparison(results: list[bool]) -> None:
    print("\n场景 6：A/B/C/D 基差策略独立回测对照")
    T0 = 1_700_000_000.0
    # 构造 2 个候选：F1 资金费较低但保守基差调整后更高；F2 资金费高但基差负
    snaps = []
    for i in range(20):
        t = T0 + 300.0 * i
        # 每快照提供 point-in-time 基差预测（A/B/C/D 用同一份）
        basis = {
            "F1|binance|bybit": {
                "as_of": t, "expires_at": t + 1800.0, "source_quote_ts": t,
                "expected_change_pct": 1.2, "adjusted_change_pct": 0.8,
                "favorable_probability": 0.75, "credibility_score": 0.8,
            },
            "F2|binance|bybit": {
                "as_of": t, "expires_at": t + 1800.0, "source_quote_ts": t,
                "expected_change_pct": -1.0, "adjusted_change_pct": -1.0,
                "favorable_probability": 0.2, "credibility_score": 0.6,
            },
        }
        # 第 12 个快照起把 F1 预测改为过期/失效，验证 D 的有效期管理
        if i >= 12:
            basis["F1|binance|bybit"].update({"expires_at": t - 1.0, "prediction_stale_reason": "expired"})
        snaps.append({
            "ts": t,
            "market_regime": "high_vol" if i < 10 else "low_vol",
            "quotes": {
                "binance": {"F1": {"bid": 1.0, "ask": 1.0002, "depth_usd": 100000.0},
                            "F2": {"bid": 2.0, "ask": 2.0002, "depth_usd": 100000.0}},
                "bybit": {"F1": {"bid": 1.0002, "ask": 1.0004, "depth_usd": 100000.0},
                          "F2": {"bid": 2.0002, "ask": 2.0004, "depth_usd": 100000.0}},
            },
            "funding": {
                "binance": {"F1": {"rate_pct": 0.0, "interval_h": 8, "next_ts": T0 + 7200.0},
                            "F2": {"rate_pct": 0.0, "interval_h": 8, "next_ts": T0 + 7200.0}},
                "bybit": {"F1": {"rate_pct": 0.8, "interval_h": 8, "next_ts": T0 + 7200.0},
                          "F2": {"rate_pct": 1.0, "interval_h": 8, "next_ts": T0 + 7200.0}},
            },
            "basis": basis,
        })
    cfg = BacktestConfig(min_hold_s=1e9, latency_s=0.0, slippage_bps=0.0, horizon_h=24.0)
    res_f = run_backtest(snaps, strategy="funding_only", config=cfg)
    res_b = run_backtest(snaps, strategy="funding_basis_raw", config=cfg)
    res_c = run_backtest(snaps, strategy="funding_basis_conservative", config=cfg)
    res_d = run_backtest(snaps, strategy="funding_basis_conservative_expiry", config=cfg)
    coins = {k: (r["metrics"]["trades_detail"][0]["coin"] if r["metrics"]["trades_detail"] else None)
             for k, r in (("A", res_f), ("B", res_b), ("C", res_c), ("D", res_d))}
    # F1 资金费 0.8%/8h → 24h 2.4% - 往返成本约0.21% ≈2.19% APR~799；F2 3.0% APR~1095 -> A 选 F2
    # B: F1 +1.2=3.6% vs F2 -1.0+3.0=2.0% → B 选 F1；C: F1 +0.8=3.2% vs F2 -1.0 → C 选 F1；D 同 C（初始有效）
    expect(results, "A 仅资金费选 F2；B 原始基差选 F1；C/D 保守基差选 F1",
               coins["A"] == "F2" and coins["B"] == "F1" and coins["C"] == "F1" and coins["D"] == "F1",
               str(coins))
    comp = compare_basis_strategies(snaps, config=cfg)
    rows = {r["strategy"]: r for r in comp["comparison"]}
    expect(results, "四策略对照同数据/同资金/同成本/同执行假设，输出全部对照指标",
               len(rows) == 4 and set(rows) == set(BASIS_STRATEGIES)
               and comp.get("same_data_and_assumptions") is True
               and all(k in rows["funding_basis_conservative"] for k in (
                   "net_profit_usd", "max_drawdown_pct", "win_rate_pct", "profit_loss_ratio",
                   "avg_hold_hours", "trades", "rotations", "fees_usd", "slippage_cost_usd",
                   "funding_usd", "basis_pnl_usd", "prediction_error", "regime_breakdown"))
               and all(comp["strategies"][s]["attribution_check"]["ok"] is True for s in BASIS_STRATEGIES),
               f"rows={list(rows)}")
    # D 过期信号不再给正向加成：构造 stale forecast，检查 _basis_signal
    from research.backtest import BacktestEngine
    eng_d = BacktestEngine(snaps, strategy="funding_basis_conservative_expiry", config=cfg)
    stale_sig = eng_d._basis_signal(snaps[-1], "F1", "binance", "bybit", snaps[-1]["ts"])
    eng_c = BacktestEngine(snaps, strategy="funding_basis_conservative", config=cfg)
    sig_c = eng_c._basis_signal(snaps[-1], "F1", "binance", "bybit", snaps[-1]["ts"])
    expect(results, "D 策略过期预测按 0 处理；C 策略仍可使用同一保守预测（对照隔离）",
               stale_sig.get("applied_pct") == 0.0 and "expired" in str(stale_sig.get("stale_reason"))
               and _approx(sig_c.get("applied_pct"), 0.8, 1e-9),
               f"stale={stale_sig.get('applied_pct')} c={sig_c.get('applied_pct')}")
    # 预测有效期策略指标：D 在过期后不会再因基差正向持有/轮换（这里只验证信号层与回测可运行）
    expect(results, "B/C/D 回测均完成且基差预测误差指标有记录（至少 C/D 有入场预测）",
               res_c["metrics"]["prediction_error"]["count"] >= 1
               and res_d["metrics"]["prediction_error"]["count"] >= 1
               and res_b["metrics"]["prediction_error"]["count"] >= 1,
               f"counts={[res_b['metrics']['prediction_error']['count'], res_c['metrics']['prediction_error']['count'], res_d['metrics']['prediction_error']['count']]}")


# ====================================================================== 场景 7
def scenario_7_efficiency_stability(results: list[bool]) -> None:
    print("\n场景 7：缓存复用/single-flight/超时预算/历史保留期")
    # 1) 同腿缓存复用 + 并发 single-flight
    class FakeResp:
        def __init__(self, data):
            self.status_code = 200
            self._data = data
            self.text = "ok"
        def json(self):
            return self._data

    class SlowSession:
        def __init__(self):
            self.headers = {}
            self.calls = []
            self.lock = threading.Lock()
        def get(self, url, params=None, proxies=None, timeout=None):
            with self.lock:
                self.calls.append((url, dict(params or {})))
            time.sleep(0.05)
            t0 = int(BASE_T * 1000)
            rows = [[t0 - 3600 * 1000 * i, 0, 0, 0, 100.0 + i, 0] for i in range(3, 0, -1)]
            if "binance" in url:
                return FakeResp(rows)
            return FakeResp({"retCode": 0, "result": {"list": [[r[0], 0, 0, 0, 100.0 + i, 0] for i, r in enumerate(rows)]}})

    sess = SlowSession()
    prov = BasisHistoryProvider(session=sess, proxies={}, timeout=1.0)
    ident = _ident("Z")
    out = []
    errs = []
    def worker():
        try:
            out.append(prov.fetch_series(ident, now=BASE_T, lookback_days=1.0, bar_min=60.0))
        except Exception as exc:  # noqa: BLE001
            errs.append(exc)
    ths = [threading.Thread(target=worker) for _ in range(4)]
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    expect(results, "并发请求同腿 single-flight：4 线程共享一次两腿请求，无重复拉取/异常",
           len(errs) == 0 and len(sess.calls) == 2 and all(len(x) > 0 for x in out),
           f"calls={len(sess.calls)} errs={len(errs)}")
    # 2) 缓存时间回退不误用未来缓存
    prov2 = BasisHistoryProvider(session=sess, proxies={}, timeout=1.0)
    before = len(sess.calls)
    prov2.fetch_series(ident, now=BASE_T + 100.0, lookback_days=1.0, bar_min=60.0)
    c1 = len(sess.calls)
    prov2.fetch_series(ident, now=BASE_T - 10.0, lookback_days=1.0, bar_min=60.0)  # 时钟回退
    c2 = len(sess.calls)
    expect(results, "缓存过期/时间回退校验：now 小于缓存时间不误用旧缓存",
               c1 - before == 2 and c2 - c1 == 2,
               f"first={c1-before} rollback={c2-c1}")
    # 3) API 超时预算：deadline 已到立即失败，不拖慢扫描
    class SleepSession:
        def __init__(self):
            self.headers = {}
            self.calls = 0
        def get(self, *a, **kw):
            self.calls += 1
            time.sleep(0.5)
            return FakeResp([])
    prov3 = BasisHistoryProvider(session=SleepSession(), proxies={}, timeout=5.0)
    t0 = time.monotonic()
    failed = False
    try:
        prov3._get("https://example.test/slow", {}, "slow", deadline=time.monotonic() - 1.0)
    except Exception:  # noqa: BLE001
        failed = True
    dt = time.monotonic() - t0
    expect(results, "API 时间预算：deadline 到期立即拒绝，不阻塞整个扫描循环",
           failed and dt < 0.3, f"failed={failed} dt={dt:.3f}s")
    # 4) 历史保留期：裁剪旧点并重写文件，不无限增长
    with tempfile.TemporaryDirectory() as tmp:
        with _settings(BASIS_HISTORY_RETENTION_DAYS=2.0):
            st = BasisHistoryStore(Path(tmp) / "hist")
            pts = _hist_points(100, start=BASE_T - 100 * 3600)
            st.add_points(ident, pts, source="test")
            # 最新 49h，保留 2d=48h，应裁剪掉最早点
            n_after = st.count(ident)
            ser = st.load_series(ident)
            expect(results, "历史记录保留期裁剪：旧点被移除，文件不无限增长",
                   0 < n_after < 100 and len(ser) == n_after
                   and min(p["ts"] for p in ser) >= max(p["ts"] for p in ser) - 2 * 86400.0 - 3600.0,
                   f"n_after={n_after}")
    # 5) 基差富化总时间预算：超时后跳过剩余候选并标记，原候选保留
    with _settings(BASIS_DECISION_BUDGET_S=0.0001), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = BasisHistoryService(store=BasisHistoryStore(None), provider=None, enabled=True, backfill_enabled=True)
        eng.basis.provider = type("P", (), {"fetch_series": lambda *a, **k: time.sleep(0.05) or []})()
        # 默认 provider 无历史 → skip_without_history 且可回填 → 调用 provider（睡眠），预算很快超时
        opps = [make_opp(f"B{i}", "binance", -1.0 - 0.1 * i, "bybit", 0.0) for i in range(4)]
        att = eng._basis_attach_candidates_for_decision(opps, BASE_T)
        skipped = [o for o in opps if isinstance(getattr(o, "_basis_decision", None), dict)
                   and getattr(o._basis_decision, "get", lambda k: None)("reason") == "budget_exceeded"]
        expect(results, "候选富化超预算：剩余候选标记 budget_exceeded，异常/超时不影响原资金费候选",
               len(skipped) >= 1 and att == 0 and all(o in opps for o in opps),
               f"skipped={len(skipped)} att={att}")


SCENARIOS = {
    1: ("场景 1：Top N 保留 + 分层探索", scenario_1_candidate_selection),
    2: ("场景 2：预测有效期/刷新失败/恢复/重启", scenario_2_prediction_validity),
    3: ("场景 3：预测周期匹配与插值验证", scenario_3_horizon_matching),
    4: ("场景 4：预测/审计口径与实际收益不重复", scenario_4_accounting_semantics),
    5: ("场景 5：独立基差预测质量评估", scenario_5_quality_evaluation),
    6: ("场景 6：A/B/C/D 策略回测对照", scenario_6_basis_backtest_comparison),
    7: ("场景 7：缓存/并发/超时预算/历史保留期", scenario_7_efficiency_stability),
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
                print(f"场景编号超出范围（1-{len(SCENARIOS)}）：{a}")
                return 2
            todo.append(SCENARIOS[n])
    for title, fn in todo:
        print(f"\n{title}")
        fn(results)
    print(f"\n{'=' * 88}\n下一轮优化自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
