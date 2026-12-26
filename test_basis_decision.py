"""基差预测收益接入决策验收自检（14 项，全离线：纯函数 + 纸面客户端 + 假时钟，不联网不下真单）。

覆盖：正向/负向基差预测、样本不足、低可信度折扣、不利尾部惩罚、预测不可用回退、
旧仓持有基差收益、新仓不利降低轮换、同窗口口径、实际收益不重复记账、合约乘数差异、
方向反转符号、极端基差风控不被正向预测阻止、资费仓基差超额止盈与旧仓结算表估值。

用法：python test_basis_decision.py [场景编号 1-14 | all]
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core import basis as B
from core.basis_history import BasisHistoryService, BasisHistoryStore
from core.ledger import EVENTS_FILE, LEDGER_FILE, AuditLedger
from core.policy import RotationPolicy, trade_cost_pct
from core.state import Position, StateStore
from executor.atomic_order import CLOSED, CloseReport
from executor.clients.base import BUY, SELL, OrderResult
from test_basis_model import A_IDENT, B_IDENT, _points_basis
from test_engine import (BASE_T, Clock, build_engine, expect, is_flat, make_opp, make_quote)
from test_optimizations import ENTRY_DEFAULTS, settings_override

_SETTINGS = dict(
    TAKER_FEE_BPS={"binance": 5.0, "bybit": 5.5, "gate": 7.5, "bitget": 6.0, "okx": 5.0},
    BASIS_MODEL_ENABLED=True, BASIS_BACKFILL_ENABLED=False,
    BASIS_HISTORY_DAYS=30.0, BASIS_BAR_MIN=60.0, BASIS_CACHE_S=900.0,
    BASIS_LIVE_RECORD_INTERVAL_S=300.0, BASIS_BACKFILL_RETRY_S=900.0,
    BASIS_MIN_STATS_SAMPLES_24H=12, BASIS_MIN_STATS_SAMPLES_7D=48, BASIS_MIN_STATS_SAMPLES_30D=120,
    BASIS_PRED_MIN_SAMPLES=24, BASIS_PRED_MIN_COND_SAMPLES=8,
    BASIS_VELOCITY_WINDOW_H=1.0, BASIS_EXPECTED_HORIZON_H=24.0,
    BASIS_DECISION_ENABLED=True, BASIS_DECISION_TOP_N=10, BASIS_DECISION_MIN_SAMPLES=24,
    BASIS_DECISION_MIN_CREDIBILITY="medium", BASIS_DECISION_CRED_FLOOR=0.35,
    BASIS_DECISION_CRED_POWER=1.0, BASIS_DECISION_MIN_FAV_PROB=0.55,
    BASIS_DECISION_TAIL_PENALTY_MULT=0.5, BASIS_DECISION_VOL_PENALTY_COEF=0.10,
    BASIS_DECISION_HORIZON_WEIGHTS="1h:0.4,4h:0.7,8h:0.85,12h:0.95,24h:1.0",
    BASIS_DECISION_BOOK_LIMIT=20, BASIS_DECISION_PRICE_MODE=False,
    CASHFLOW_LOG=True, HEDGE_BASIS_WARN_PCT=2.5, HEDGE_BASIS_STOP_LOSS_PCT=5.0,
    HEDGE_BASIS_RISK_ENABLED=True, HEDGE_GAP_EXTREME_PCT=8.0,
    DELEVER_ENABLED=False, MAX_FUNDING_AGE_S=180.0,
)


def _settings():
    return settings_override(**ENTRY_DEFAULTS, **_SETTINGS)


def _approx(a, b, tol: float = 1e-6) -> bool:
    if a is None or b is None:
        return a is None and b is None
    try:
        return abs(float(a) - float(b)) <= tol
    except Exception:  # noqa: BLE001
        return False


def _has(text: str, *subs: str) -> bool:
    return all(s in str(text or "") for s in subs)


def _pred(*, exp: float = 5.0, exp_vs_entry: float | None = None, cred: str = "high",
          score: float = 0.9, fav: float | None = 0.8, tail: float = 1.0,
          samples: int = 200, cond: int = 40, available: bool = True, h: float = 24.0) -> dict:
    return {
        "available": available, "status": "ok" if available else "insufficient",
        "reason": "" if available else "insufficient", "horizon_h": h, "horizon_key": f"{h:g}h",
        "expected_pnl_usd": exp, "expected_pnl_vs_entry_usd": (exp if exp_vs_entry is None else exp_vs_entry),
        "expected_change_pct": (exp / 250.0 / 1.0 * 100.0) if exp is not None else None,
        "adverse_scenario_loss_usd": tail, "favorable_probability": fav,
        "adverse_probability": (None if fav is None else max(0.0, 1.0 - fav)),
        "neutral_probability": 0.0, "model_credibility": cred, "model_credibility_score": score,
        "sample_count": samples, "conditional_sample_count": cond,
        "model": {"lookahead_free": True, "method": "test"},
    }


def _cfg(**kw) -> dict:
    cfg = {"min_samples": 24, "min_credibility": "medium", "cred_floor": 0.35, "cred_power": 1.0,
           "min_fav_prob": 0.55, "tail_penalty_mult": 0.5, "vol_penalty_coef": 0.10,
           "horizon_weights": "1h:0.4,4h:0.7,8h:0.85,12h:0.95,24h:1.0"}
    cfg.update(kw)
    return cfg


def _decision(raw: float, *, notional: float = 250.0, horizon_h: float = 24.0,
              std_pct: float = 0.05, pred_kw: dict | None = None, cfg_kw: dict | None = None) -> dict:
    pred = _pred(exp=raw, h=horizon_h, **(pred_kw or {}))
    d = B.conservative_basis_expected_pnl(
        pred, raw_pnl_usd=raw, qty_base=notional, reference_price_long=1.0,
        std_pct=std_pct, horizon_h=horizon_h, config=_cfg(**(cfg_kw or {})),
    )
    d.update({"notional_usd": notional, "horizon_key": f"{horizon_h:g}h", "horizon_h": horizon_h})
    return d


def _policy(**kw) -> RotationPolicy:
    base = dict(fee_bps=settings.TAKER_FEE_BPS, slippage_bps=2.0, horizon_h=24.0,
                exit_min_apr=0.0, exit_confirm_cycles=1, min_hold_min=0.0,
                max_positions=1, max_opens_per_day=12)
    base.update(kw)
    return RotationPolicy(**base)


def _pos_a(**kw) -> Position:
    d = dict(
        id="pA", coin="A", long_exchange="binance", long_symbol="AUSDT",
        short_exchange="bybit", short_symbol="AUSDT", qty=250.0, notional_usd=250.0,
        entry_ts=BASE_T, entry_price_long=1.0, entry_price_short=1.0,
        entry_gap_8h_pct=1.0, entry_apr_pct=1095.0, qty_long_base=250.0, qty_short_base=250.0,
        last_gap_8h_pct=1.0, last_apr_pct=1095.0,
        last_long_rate_8h_pct=-1.0, last_short_rate_8h_pct=0.0,
        last_quote_ts=BASE_T + 60.0,
    )
    d.update(kw)
    return Position(**d)


def _seeded(pts: list[dict], ident: dict = A_IDENT) -> BasisHistoryService:
    st = BasisHistoryStore(None)
    st.add_points(ident, pts, source="test_seed")
    return BasisHistoryService(store=st, provider=None, enabled=True, backfill_enabled=False)


def _order(ex: str, sym: str, side: str, qty: float, avg_price: float) -> OrderResult:
    return OrderResult(ok=True, exchange=ex, symbol=sym, side=side, qty=qty,
                       filled_qty=qty, avg_price=avg_price, order_id=f"o-{ex}-{side}")


# ====================================================================== 1
def scenario_1_positive_basis(results: list[bool]) -> None:
    print("\n场景 1：正向基差预测正确增加预期收益（含可信度折扣/尾部/波动惩罚）")
    d = _decision(5.0)
    expect(results, "保守模型：raw=5、cred=0.9、fav=0.8 → 权重 0.9、正向 4.5、尾部 0.5、波动 0.0125、调整 3.9875",
           d["available"] is True and d["applied"] is True and d["fallback"] is False
           and _approx(d["raw_expected_pnl_usd"], 5.0, 1e-9)
           and _approx(d["credibility_weight"], 0.9, 1e-9)
           and _approx(d["positive_part_usd"], 4.5, 1e-9)
           and _approx(d["tail_penalty_usd"], 0.5, 1e-9)
           and _approx(d["vol_penalty_usd"], 0.0125, 1e-9)
           and _approx(d["adjusted_expected_pnl_usd"], 3.9875, 1e-6),
           f"adj={d.get('adjusted_expected_pnl_usd')} w={d.get('credibility_weight')}")
    expect(results, "正向调整严格小于原始预测（不确定性不被忽略）",
           0.0 < float(d["adjusted_expected_pnl_usd"]) < 5.0)

    pol = _policy()
    opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    base = pol.net_horizon_pct(opp)
    expect(results, "未挂载基差决策：净收益=原资金费模型（3.0−0.29=2.71%）",
           _approx(base, 2.71, 1e-9), f"base={base:.6f}")
    opp._basis_decision = d
    with_b = pol.net_horizon_pct(opp)
    expect(results, "挂载正向决策后：净收益增加 3.9875/250×100=1.595% → 4.305%",
           _approx(with_b, 2.71 + 3.9875 / 250.0 * 100.0, 1e-6) and with_b > base,
           f"with={with_b:.6f} base={base:.6f}")

    # 引擎级：决策前按需挂载（run_once 1.75 步），开仓前已可用
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = _seeded(_points_basis(lambda i: -1.44 + 0.002 * i))
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        act = out["actions"][0] if out["actions"] else None
        dec = getattr(act.candidate, "_basis_decision", None) if act and act.candidate else None
        expect(results, "引擎：policy 决策前已为候选挂载可用保守基差决策（正向）",
               act is not None and act.type == "OPEN" and isinstance(dec, dict)
               and dec.get("available") is True and dec.get("applied") is True
               and float(dec.get("adjusted_expected_pnl_usd") or 0) > 0
               and any("基差决策：决策前按需计算" in x for x in logs),
               f"dec={dec and {k: dec.get(k) for k in ('available','adjusted_expected_pnl_usd','raw_expected_pnl_usd')}}")
        expect(results, "引擎：开仓仓位记录入场保守基差决策与持仓前向决策（均为正向）",
               pos is not None
               and isinstance(pos.last_basis_decision, dict)
               and pos.last_basis_decision.get("applied") is True
               and float(pos.last_basis_decision.get("adjusted_expected_pnl_usd") or 0) > 0
               and isinstance((pos.entry_expected_net or {}).get("basis_decision"), dict))


# ====================================================================== 2
def scenario_2_negative_basis(results: list[bool]) -> None:
    print("\n场景 2：负向基差预测正确降低预期收益（A 资金费 10+基差 5 vs B 资金费 12+基差 −8）")
    d = _decision(-8.0, pred_kw={"fav": 0.1, "tail": 2.0})
    expect(results, "负向全额计入：−8 − 尾部 1.0 − 波动 0.0125 = −9.0125，正向分量为 0",
           d["available"] is True and d["applied"] is True
           and _approx(d["positive_part_usd"], 0.0, 1e-9)
           and _approx(d["negative_part_usd"], -8.0, 1e-9)
           and _approx(d["adjusted_expected_pnl_usd"], -9.0125, 1e-6),
           f"adj={d.get('adjusted_expected_pnl_usd')}")

    pol = _policy(basis_tail_penalty_mult=0.0, basis_vol_penalty_coef=0.0)
    # 资金费 24h：gap×3/100×250 → 10 USD 需 gap=1.3333；12 USD 需 gap=1.6；同交易所组合成本相同 0.725
    opp_a = make_opp("A", "binance", -1.3333333, "bybit", 0.0, price=1.0)
    opp_b = make_opp("B", "binance", -1.6, "bybit", 0.0, price=1.0)
    base_a, base_b = pol.expected_net_pct(opp_a), pol.expected_net_pct(opp_b)
    opp_a._basis_decision = _decision(5.0, cfg_kw={"tail_penalty_mult": 0.0, "vol_penalty_coef": 0.0})
    opp_b._basis_decision = _decision(-8.0, pred_kw={"fav": 0.1, "tail": 0.0},
                                      cfg_kw={"tail_penalty_mult": 0.0, "vol_penalty_coef": 0.0})
    net_a, net_b = pol.expected_net_pct(opp_a), pol.expected_net_pct(opp_b)
    usd_a = net_a / 100.0 * 250.0
    usd_b = net_b / 100.0 * 250.0
    expect(results, "只看资金费 B 更高；接入基差后 A 净收益显著高于 B",
           base_b > base_a and net_a > net_b
           and _approx(usd_a, 10.0 - 0.725 + 4.5, 1e-3)
           and _approx(usd_b, 12.0 - 0.725 - 8.0, 1e-3),
           f"base A/B={base_a:.3f}/{base_b:.3f} net A/B={net_a:.3f}/{net_b:.3f} usd={usd_a:.3f}/{usd_b:.3f}")
    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        cands = pol.eligible_candidates([opp_b, opp_a], [], store, BASE_T)
        expect(results, "候选排序：A（含正向基差）排在 B（负向基差）之前，不再按资金费 APR 选 B",
               len(cands) == 2 and cands[0].coin == "A" and cands[1].coin == "B",
               str([c.coin for c in cands]))


# ====================================================================== 3
def scenario_3_insufficient(results: list[bool]) -> None:
    print("\n场景 3：预测数据不足 → 不产生虚假正向收益（安全退化）")
    d_none = B.conservative_basis_expected_pnl(_pred(available=False), raw_pnl_usd=None,
                                               qty_base=250.0, reference_price_long=1.0,
                                               std_pct=0.05, horizon_h=24.0, config=_cfg())
    expect(results, "预测不可用 → available=False、adjusted=None、fallback=True",
           d_none["available"] is False and d_none["applied"] is False
           and d_none["adjusted_expected_pnl_usd"] is None and d_none["fallback"] is True)
    d_low = _decision(5.0, pred_kw={"samples": 10})
    expect(results, "样本 10 < 24：正向加成被拦截为 0，仍扣尾部/波动 → 调整 ≤ 0",
           d_low["applied"] is True and _approx(d_low["positive_part_usd"], 0.0, 1e-9)
           and d_low.get("positive_bonus_blocked") is True
           and "samples" in str(d_low.get("gate_reason"))
           and float(d_low["adjusted_expected_pnl_usd"]) <= 0.0,
           f"adj={d_low.get('adjusted_expected_pnl_usd')} gate={d_low.get('gate_reason')}")
    d_unavail = _decision(5.0, pred_kw={"available": False})
    expect(results, "带不可用预测的决策 → adjusted None、applied False",
           d_unavail["available"] is False and d_unavail["adjusted_expected_pnl_usd"] is None
           and d_unavail["applied"] is False)

    pol = _policy()
    opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    base = pol.expected_net_pct(opp)
    opp._basis_decision = d_unavail
    expect(results, "不可用决策：净收益与原资金费模型完全一致（回退）",
           _approx(pol.expected_net_pct(opp), base, 1e-12), f"{pol.expected_net_pct(opp)} vs {base}")
    opp2 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    opp2._basis_decision = d_low
    expect(results, "样本不足的正向预测不会提高净收益（≤ 原模型）",
           pol.expected_net_pct(opp2) <= base + 1e-12,
           f"{pol.expected_net_pct(opp2):.6f} vs {base:.6f}")

    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = BasisHistoryService(store=BasisHistoryStore(None), provider=None,
                                        enabled=True, backfill_enabled=False)
        c = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
        n_att = eng._basis_attach_candidates_for_decision([c], clock.now())
        dec = getattr(c, "_basis_decision", {})
        expect(results, "引擎空历史（决策前路径）：跳过行情请求、不伪造收益，返回 no_history 回退决策",
               n_att == 0 and dec.get("available") is False and dec.get("applied") is False
               and dec.get("reason") == "no_history" and dec.get("adjusted_expected_pnl_usd") is None
               and pol.net_horizon_pct(c) == base,
               f"n={n_att} dec={dec.get('reason')}")


# ====================================================================== 4
def scenario_4_low_credibility(results: list[bool]) -> None:
    print("\n场景 4：低可信度模型正确执行收益折扣（不靠提高预测掩盖不确定性）")
    d_high = _decision(5.0, pred_kw={"cred": "high", "score": 0.9})
    d_med = _decision(5.0, pred_kw={"cred": "medium", "score": 0.6})
    d_low = _decision(5.0, pred_kw={"cred": "low", "score": 0.3}, cfg_kw={"min_credibility": "low"})
    d_block = _decision(5.0, pred_kw={"cred": "low", "score": 0.3})   # 默认 min_credibility=medium
    expect(results, "可信度权重：high 0.9 > medium 0.6 > low(下限 0.35)",
           _approx(d_high["credibility_weight"], 0.9, 1e-9)
           and _approx(d_med["credibility_weight"], 0.6, 1e-9)
           and _approx(d_low["credibility_weight"], 0.35, 1e-9)
           and float(d_high["adjusted_expected_pnl_usd"]) > float(d_med["adjusted_expected_pnl_usd"])
           > float(d_low["adjusted_expected_pnl_usd"]),
           f"w={d_high['credibility_weight']}/{d_med['credibility_weight']}/{d_low['credibility_weight']}")
    expect(results, "低可信度（低于 medium 门槛）→ 正向加成 0（拦截），仅扣风险惩罚",
           _approx(d_block["positive_part_usd"], 0.0, 1e-9)
           and d_block.get("positive_bonus_blocked") is True
           and "credibility" in str(d_block.get("gate_reason"))
           and float(d_block["adjusted_expected_pnl_usd"]) <= 0.0)
    d_favlow = _decision(5.0, pred_kw={"fav": 0.5})
    expect(results, "有利概率 0.5 < 0.55 → 正向加成 0（不允许仅凭预测收益提高排名）",
           _approx(d_favlow["positive_part_usd"], 0.0, 1e-9)
           and "fav_prob" in str(d_favlow.get("gate_reason"))
           and float(d_favlow["adjusted_expected_pnl_usd"]) <= 0.0)
    d_h1 = _decision(5.0, horizon_h=1.0)
    d_h24 = _decision(5.0, horizon_h=24.0)
    expect(results, "周期可靠度权重：1h=0.4 < 24h=1.0 → 1h 折扣更大",
           _approx(d_h1["horizon_weight"], 0.4, 1e-9) and _approx(d_h24["horizon_weight"], 1.0, 1e-9)
           and float(d_h1["adjusted_expected_pnl_usd"]) < float(d_h24["adjusted_expected_pnl_usd"]),
           f"1h={d_h1['adjusted_expected_pnl_usd']} 24h={d_h24['adjusted_expected_pnl_usd']}")


# ====================================================================== 5
def scenario_5_tail_risk(results: list[bool]) -> None:
    print("\n场景 5：不利尾部风险大 → 正确降低预期收益与候选排名")
    d_small = _decision(5.0, pred_kw={"tail": 0.2})
    d_big = _decision(5.0, pred_kw={"tail": 5.0})
    expect(results, "相同原始预测/可信度：尾部损失 0.2 vs 5.0 → 调整差 0.5×(5.0−0.2)=2.4",
           _approx(float(d_small["adjusted_expected_pnl_usd"]) - float(d_big["adjusted_expected_pnl_usd"]),
                   2.4, 1e-6),
           f"small={d_small['adjusted_expected_pnl_usd']} big={d_big['adjusted_expected_pnl_usd']}")
    pol = _policy()
    a = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    b = make_opp("B", "binance", -1.0, "bybit", 0.0, price=1.0)
    a._basis_decision = d_small
    b._basis_decision = d_big
    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        cands = pol.eligible_candidates([b, a], [], store, BASE_T)
        expect(results, "同资金费候选：尾部风险小的 A 排名高于尾部大的 B",
               len(cands) == 2 and cands[0].coin == "A" and cands[1].coin == "B"
               and pol.expected_net_pct(a) > pol.expected_net_pct(b),
               str([c.coin for c in cands]))


# ====================================================================== 6
def scenario_6_fallback(results: list[bool]) -> None:
    print("\n场景 6：基差预测不可用 → 安全退化为原资金费收益模型")
    pol = _policy()
    opp = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    base = pol.net_horizon_pct(opp)
    expect(results, "基准：3.0% − 0.29% = 2.71%，与基差无关",
           _approx(base, 2.71, 1e-9))
    variants = []
    o1 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)   # 无任何决策
    o2 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    o2._basis_decision = _decision(5.0, pred_kw={"available": False})
    o3 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    o3._basis_decision = {"available": False, "applied": False, "adjusted_expected_pnl_usd": None,
                          "horizon_key": "24h", "reason": "no_history"}
    o4 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0)
    o4._basis_decision = _decision(5.0)   # 可用但策略禁用
    pol_off = _policy(basis_decision_enabled=False)
    variants = [pol.net_horizon_pct(o1), pol.net_horizon_pct(o2), pol.net_horizon_pct(o3),
                pol_off.net_horizon_pct(o4)]
    expect(results, "无决策/预测不可用/no_history/策略关闭：净收益全部等于原模型 2.71%",
           all(_approx(v, base, 1e-12) for v in variants), str(variants))
    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        expect(results, "不可用候选不被错误剔除/提升（expected_net_pct > 0 照常保留）",
               len(pol.eligible_candidates([o1, o2, o3], [], store, BASE_T)) == 3)


# ====================================================================== 7
def scenario_7_hold_basis(results: list[bool]) -> None:
    print("\n场景 7：旧仓基差继续向有利方向变化 → 正确计入持有收益（历史沉没项不重复计）")
    pol = _policy()
    pos = _pos_a()
    hold0 = pol.hold_window_usd(pos)
    exit_cost = 250.0 * pol.exit_cost_pct(pos) / 100.0
    expect(results, "持有基准 = 未来资金费 7.5 − 未来退出成本 0.3625 = 7.1375（无基差决策）",
           _approx(hold0, 7.5 - exit_cost, 1e-9), f"hold0={hold0:.6f} exit={exit_cost:.6f}")
    dec_pos = _decision(3.0)
    adj_pos = float(dec_pos["adjusted_expected_pnl_usd"])
    pos.last_basis_decision = dec_pos
    hold1 = pol.hold_window_usd(pos)
    expect(results, "旧仓未来基差保守调整 +2.1875 计入持有收益：hold 增加恰好该调整值",
           _approx(hold1 - hold0, adj_pos, 1e-9) and adj_pos > 0,
           f"hold1={hold1:.6f} diff={hold1 - hold0:.6f} adj={adj_pos:.6f}")
    pos2 = _pos_a()
    pos2.last_basis_decision = _decision(-2.0, pred_kw={"fav": 0.2})
    hold2 = pol.hold_window_usd(pos2)
    expect(results, "旧仓未来基差预期为负 → 持有收益降低（−2 − 尾部/波动）",
           hold2 < hold0 and _approx(hold2, hold0 + float(pos2.last_basis_decision["adjusted_expected_pnl_usd"]), 1e-9),
           f"hold2={hold2:.6f} adj={pos2.last_basis_decision['adjusted_expected_pnl_usd']}")

    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = _seeded(_points_basis(lambda i: -1.44 + 0.002 * i))
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        pos_e = store.positions[0]
        # 入场基差与当前观察不同：验证持仓决策只用「相对当前的前瞻变化」，不用 vs_entry 历史浮盈
        pos_e.entry_basis_pct = -1.0
        clock.advance(120)
        eng._refresh_positions(clock.now())
        dec = pos_e.last_basis_decision or {}
        expect(results, "盯市刷新：持仓决策用 expected_pnl_usd（前向），不使用 vs_entry 历史浮盈",
               dec.get("available") is True and dec.get("applied") is True
               and str(dec.get("raw_source", "")).startswith("expected_pnl_usd(forward_from_current)")
               and "vs_entry" not in str(dec.get("raw_source", ""))
               and _approx(dec.get("raw_expected_pnl_usd"), dec.get("raw_forward_pnl_usd"), 1e-5)
               and float(dec.get("adjusted_expected_pnl_usd") or 0) > 0,
               f"src={dec.get('raw_source')} raw={dec.get('raw_expected_pnl_usd')} fwd={dec.get('raw_forward_pnl_usd')}")
        expect(results, "引擎持有窗口收益包含该基差预期（> 仅资金费−退出成本）",
               eng.policy.hold_window_usd(pos_e) > eng.policy.current_funding_hourly_usd(pos_e) * 24.0
               - float(pos_e.notional_usd) * eng.policy.exit_cost_pct(pos_e) / 100.0)


# ====================================================================== 8
def scenario_8_rotate_new_adverse(results: list[bool]) -> None:
    print("\n场景 8：新仓基差预期不利 → 降低轮换吸引力（原本会换的变成继续持有）")
    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        now = BASE_T + 3600.0
        cand = make_opp("B", "gate", -1.0, "bybit", 0.2, price=2.0)
        pol = _policy()
        act0 = pol.decide([_pos_a()], [cand], store, now)[0]
        expect(results, "无基差预测：B 共同窗口增量 1.0125 ≥ 最小优势 0.25 → ROTATE",
               act0.type == "ROTATE" and act0.candidate is not None and act0.candidate.coin == "B",
               f"{act0.type} adv={act0.advantage_usd} reason={act0.reason}")
        cand2 = make_opp("B", "gate", -1.0, "bybit", 0.2, price=2.0)
        cand2._basis_decision = _decision(-5.0, pred_kw={"fav": 0.1})
        act1 = pol.decide([_pos_a()], [cand2], store, now)[0]
        expect(results, "新仓基差预期不利（调整 ≈ −6.0）→ switch 降低、增量 < 0 → HOLD 继续持有",
               act1.type == "HOLD" and act1.candidate is None
               and act1.switch_basis_usd is not None and act1.switch_basis_usd < 0
               and act1.hold_basis_usd == 0.0
               and act1.advantage_usd is not None and act1.advantage_usd < 0
               and _approx(act1.switch_window_usd,
                           (1.2 * 3.0 - 0.34) / 100.0 * 250.0
                           + cand2._basis_decision["adjusted_expected_pnl_usd"]
                           - pol.old_exit_cost_usd(_pos_a()), 1e-6),
               f"{act1.type} adv={act1.advantage_usd} sw={act1.switch_window_usd} sb={act1.switch_basis_usd} reason={act1.reason}")
        cand3 = make_opp("B", "gate", -1.0, "bybit", 0.2, price=2.0)
        cand3._basis_decision = _decision(5.0)
        act2 = pol.decide([_pos_a()], [cand3], store, now)[0]
        expect(results, "对照：新仓基差预期有利 → switch 增加、仍 ROTATE（方向正确）",
               act2.type == "ROTATE" and act2.switch_basis_usd is not None
               and act2.switch_basis_usd > 0 and act2.advantage_usd > act0.advantage_usd,
               f"{act2.type} adv={act2.advantage_usd} sb={act2.switch_basis_usd}")


# ====================================================================== 9
def scenario_9_same_window(results: list[bool]) -> None:
    print("\n场景 9：新旧仓相同未来窗口比较（时间口径不混用）")
    expect(results, "策略周期 → 预测窗口映射：24→24h、12→12h、8→8h、4→4h、1→1h",
           B.decision_horizon(24.0) == ("24h", 24.0) and B.decision_horizon(12.0) == ("12h", 12.0)
           and B.decision_horizon(8.0) == ("8h", 8.0) and B.decision_horizon(4.0) == ("4h", 4.0)
           and B.decision_horizon(1.0) == ("1h", 1.0))
    pol = _policy(horizon_h=24.0)
    expect(results, "策略 horizon_h=24 → 决策周期 24h",
           pol.basis_decision_horizon() == ("24h", 24.0))
    d4 = _decision(4.0, horizon_h=24.0)
    adj4 = float(d4["adjusted_expected_pnl_usd"])
    pos = _pos_a(last_basis_decision=d4)
    exit_cost = 250.0 * pol.exit_cost_pct(pos) / 100.0
    h24 = pol.hold_window_usd(pos, 24.0)
    h12 = pol.hold_window_usd(pos, 12.0)
    expect(results, "24h 窗口持有收益 = 7.5 + 基差保守调整 − 退出成本；12h 窗口不混用 24h 基差决策",
           _approx(h24, 7.5 + adj4 - exit_cost, 1e-9)
           and _approx(h12, 3.75 - exit_cost, 1e-9),
           f"h24={h24:.6f} h12={h12:.6f} adj4={adj4:.6f}")
    cand = make_opp("B", "gate", -1.0, "bybit", 0.2, price=2.0)
    cand._basis_decision = _decision(4.0, horizon_h=24.0)
    sw24 = pol.switch_window_usd(pos, cand, 24.0)
    sw12 = pol.switch_window_usd(pos, cand, 12.0)
    base_sw24 = (1.2 * 3.0 - 0.34) / 100.0 * 250.0 - exit_cost
    base_sw12 = (1.2 * 1.5 - 0.34) / 100.0 * 250.0 - exit_cost
    expect(results, "同窗口：24h 切换收益 = 资金费(24h) + 基差保守调整 − 往返成本 − 旧仓退出成本；12h 不混用 24h 基差",
           _approx(sw24, base_sw24 + adj4, 1e-6) and _approx(sw12, base_sw12, 1e-6),
           f"sw24={sw24:.6f}(base+adj={base_sw24 + adj4:.6f}) sw12={sw12:.6f}(base={base_sw12:.6f})")
    # 周期不匹配的决策必须被忽略（防时间口径错配）
    bad = make_opp("B", "gate", -1.0, "bybit", 0.2, price=2.0)
    bad._basis_decision = _decision(4.0, horizon_h=12.0)
    expect(results, "候选决策周期 12h 与策略 24h 不匹配 → 忽略（不误加收益）",
           pol.candidate_basis_pct(bad) == 0.0
           and _approx(pol.switch_window_usd(pos, bad, 24.0), base_sw24, 1e-6))
    expect(results, "两分支使用同一 horizon_h 参数（hold/switch 均按传入窗口；12h 不含 24h 基差）",
           _approx(pol.hold_window_usd(pos, 24.0) - pol.hold_window_usd(pos, 12.0),
                   (7.5 - 3.75) + adj4, 1e-9)
           and _approx(pol.switch_window_usd(pos, cand, 24.0) - pol.switch_window_usd(pos, cand, 12.0),
                       (base_sw24 + adj4) - base_sw12, 1e-6))


# ====================================================================== 10
def scenario_10_no_double_count(results: list[bool]) -> None:
    print("\n场景 10：基差收益不重复计入实际总收益（仅归因）")
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        pos = Position(
            id="p-close-1", coin="L", long_exchange="binance", long_symbol="LUSDT",
            short_exchange="bybit", short_symbol="LUSDT", qty=100.0, notional_usd=1000.0,
            entry_ts=BASE_T, entry_price_long=10.0, entry_price_short=10.1,
            entry_gap_8h_pct=1.0, entry_apr_pct=400.0, qty_long=100.0, qty_short=100.0,
            qty_long_base=100.0, qty_short_base=100.0, entry_fee_usd=1.0, funding_est_usd=0.5,
            entry_expected_basis_usd=4.0, entry_expected_net_usd=8.0,
        )
        pos.last_basis_decision = _decision(4.0)
        pos.entry_expected_net = {"basis_decision": _decision(4.0, horizon_h=24.0)}
        eng._realize(pos, CloseReport(
            state=CLOSED, coin="L", long_exchange="binance", short_exchange="bybit",
            long_symbol="LUSDT", short_symbol="LUSDT",
            long_close=_order("binance", "LUSDT", SELL, 100.0, 10.2),
            short_close=_order("bybit", "LUSDT", BUY, 100.0, 10.0),
        ), BASE_T, "TestClose")
        tr = store.trades[-1]
        price_pnl = (10.2 - 10.0) * 100.0 + (10.1 - 10.0) * 100.0   # 30
        exit_notional = (100.0 * 10.2 + 100.0 * 10.0) / 2.0
        exit_fee = exit_notional * 0.105 / 100.0
        fee_total = 1.0 + exit_fee
        expect_total = price_pnl - fee_total + 0.5
        expect(results, "实际总收益 = 两腿价格盈亏 30 − 手续费 2.0605 + 资金费 0.5 = 28.4395",
               _approx(tr["price_pnl_usd"], price_pnl, 1e-9)
               and _approx(tr["fee_usd"], fee_total, 1e-6)
               and _approx(tr["total_est_usd"], expect_total, 1e-6),
               f"total={tr['total_est_usd']} price={tr['price_pnl_usd']} fee={tr['fee_usd']}")
        expect(results, "基差收益仅归因（basis_pnl_usd == price_pnl_usd），未在总收益中再加一次",
               _approx(tr["basis_pnl_usd"], price_pnl, 1e-9)
               and tr.get("basis_pnl_attribution_only") is True
               and tr.get("basis_pnl_included_in_price_pnl") is True
               and not _approx(tr["total_est_usd"], expect_total + price_pnl, 1e-6)
               and not _approx(tr["total_est_usd"], expect_total + 4.0, 1e-6),
               f"basis={tr['basis_pnl_usd']} total={tr['total_est_usd']} expect={expect_total:.5f}")
        rows = [__import__("json").loads(l) for l in (Path(tmp) / "audit" / LEDGER_FILE).read_text().splitlines() if l.strip()]
        close = [r for r in rows if r.get("type") == "CLOSE"]
        data = close[-1]["data"] if close else {}
        expect(results, "审计 CLOSE：声明不重复记账、保留基差决策但 predicted_basis_not_realized=True",
               data.get("basis_pnl_double_counted") is False
               and data.get("predicted_basis_not_realized") is True
               and "basis_pnl_usd == price_pnl_usd" in str(data.get("net_formula"))
               and _approx(data.get("final_net_usd"), expect_total, 1e-6)
               and isinstance(data.get("basis_decision_last"), dict),
               f"double={data.get('basis_pnl_double_counted')} final={data.get('final_net_usd')}")
        expect(results, "store.record_trade 累计口径不变（realized=total，不含额外基差）",
               _approx(store.realized_usd, expect_total, 1e-6)
               and _approx(store.funding_usd, 0.5, 1e-6))


# ====================================================================== 11
def scenario_11_multipliers(results: list[bool]) -> None:
    print("\n场景 11：合约/价格乘数不同的交易所组合计算结果正确（归一为每币口径）")
    obs = B.observation_basis(1.0, 1000.5, price_mult_long=1.0, price_mult_short=1000.0)
    expect(results, "观察基差：多 1.0 / 空原始 1000.5(乘数 1000) → 每币 1.0005、spread −0.0005",
           obs["available"] is True and _approx(obs["price_short"], 1.0005, 1e-12)
           and _approx(obs["spread"], -0.0005, 1e-12))
    pts = _points_basis(lambda i: -1.44 + 0.002 * i)
    pred = B.predict_basis(pts, current_basis_pct=-0.004, now=BASE_T, horizon_h=24.0,
                           qty_base=250.0, reference_price_long=1.0,
                           current_spread=-0.00004, entry_spread=-0.00004)
    expect(results, "预测 USD 按每币数量 250 × 每币价差变化计算（非按原始千倍报价放大）",
           pred["available"] is True
           and _approx(pred["expected_pnl_usd"], 250.0 * float(pred["expected_change_pct"]) / 100.0 * 1.0, 1e-6)
           and abs(float(pred["expected_pnl_usd"])) < 1.0,
           f"pnl={pred.get('expected_pnl_usd')} chg={pred.get('expected_change_pct')}")

    ident_m = B.basis_identity("A", "binance", "AUSDT", "bybit", "AUSDT", 1.0, 1000.0, 1.0, 1000.0)
    ident_1 = B.basis_identity("A", "binance", "AUSDT", "bybit", "AUSDT", 1.0, 1.0, 1.0, 1.0)
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = _seeded(pts, ident_m)
        clients["binance"].set_price(1.0, symbol="AUSDT")
        clients["bybit"].set_price(1000.0, symbol="AUSDT")
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0,
                        long_price=1.0, short_price=1000.0, long_mult=1.0, short_mult=1000.0)
        dec = eng._basis_attach_candidate_decision(cand, 250.0, clock.now(), fetch_books=True)
        eb = getattr(cand, "_basis_executable", {}) or {}
        expect(results, "引擎(乘数 1/1000)：可执行基差归一为每币 ~1.0、数量 250 币，决策 raw 为个位数 USD",
               dec.get("available") is True and dec.get("applied") is True
               and eb.get("available") is True
               and _approx(eb.get("price_short"), 1.0, 1e-3) and _approx(eb.get("price_long"), 1.0, 1e-3)
               and _approx(dec.get("qty_base"), 250.0, 1e-3)
               and abs(float(dec.get("raw_expected_pnl_usd") or 0)) < 1.0
               and abs(float(dec.get("adjusted_expected_pnl_usd") or 0)) < 1.0,
               f"raw={dec.get('raw_expected_pnl_usd')} qty={dec.get('qty_base')} eb={eb.get('price_short')}")
        # 同币但乘数不同（1/1）→ 历史隔离，不得复用 1/1000 序列
        clients["bybit"].set_price(1.0, symbol="AUSDT")
        cand2 = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0,
                         long_price=1.0, short_price=1.0, long_mult=1.0, short_mult=1.0)
        dec2 = eng._basis_attach_candidate_decision(cand2, 250.0, clock.now(), fetch_books=True,
                                                    skip_without_history=True)
        expect(results, "乘数不同（1/1）不复用 1/1000 的历史 → no_history 回退",
               dec2.get("available") is False and dec2.get("reason") == "no_history",
               f"dec2={dec2.get('reason')}")
        expect(results, "历史键含乘数：两个 identity 的 basis_key 不同",
               B.basis_key(ident_m) != B.basis_key(ident_1))


# ====================================================================== 12
def scenario_12_direction_reversal(results: list[bool]) -> None:
    print("\n场景 12：基差方向反转的组合计算符号正确")
    rev_ident = B.basis_identity("A", "bybit", "AUSDT", "binance", "AUSDT", 1.0, 1.0, 1.0, 1.0)
    up = _points_basis(lambda i: -1.44 + 0.002 * i)     # long(B) − short(A) 上升
    down = _points_basis(lambda i: 1.44 - 0.002 * i)    # 下降
    for label, pts, sign in (("上升", up, 1.0), ("下降", down, -1.0)):
        p = B.predict_basis(pts, current_basis_pct=0.0, now=BASE_T, horizon_h=24.0,
                            qty_base=250.0, reference_price_long=1.0,
                            current_spread=0.0, entry_spread=0.0)
        raw = p.get("expected_pnl_usd") if p.get("available") else None
        d = B.conservative_basis_expected_pnl(p, raw_pnl_usd=raw, qty_base=250.0,
                                              reference_price_long=1.0, std_pct=0.05,
                                              horizon_h=24.0, config=_cfg())
        ok = (d["available"] is True and d["applied"] is True
              and (float(d["adjusted_expected_pnl_usd"]) > 0 if sign > 0
                   else float(d["adjusted_expected_pnl_usd"]) < 0))
        expect(results, f"反向组合(B 多 / A 空) 历史基差{label} → 保守调整符号 {'正' if sign > 0 else '负'}",
               ok, f"adj={d.get('adjusted_expected_pnl_usd')} raw={raw}")
    # 方向反转的纯价差收益：long_spread vs short_spread 符号相反
    a = B.directional_basis_pnl(qty_base=10.0, spread_entry=-0.002, spread_exit=0.004, direction="long_spread")
    b = B.directional_basis_pnl(qty_base=10.0, spread_entry=-0.002, spread_exit=0.004, direction="short_spread")
    expect(results, "价差扩大：long_spread +0.06、short_spread −0.06（方向反转符号相反）",
           _approx(a, 0.06, 1e-12) and _approx(b, -0.06, 1e-12))
    attr = B.basis_pnl_attribution(entry_price_long=1.0, entry_price_short=1.002,
                                   exit_price_long=1.004, exit_price_short=1.0,
                                   qty_long_base=10.0, qty_short_base=10.0)
    expect(results, "反向组合成交归因：价差 −0.002→+0.004、Q=10 → price_pnl/basis_pnl +0.06",
           attr["available"] is True and _approx(attr["price_pnl_usd"], 0.06, 1e-12)
           and _approx(attr["basis_pnl_usd"], 0.06, 1e-12)
           and _approx(attr["spread_change"], 0.006, 1e-12))
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.basis = _seeded(down, rev_ident)
        cand = make_opp("A", "bybit", 0.0, "binance", -1.0, price=1.0, price_gap=0.0)
        dec = eng._basis_attach_candidate_decision(cand, 250.0, clock.now(), fetch_books=True)
        expect(results, "引擎反向组合(多 bybit / 空 binance) 接入下降序列 → 保守调整为负",
               dec.get("available") is True and float(dec.get("adjusted_expected_pnl_usd") or 0) < 0,
               f"adj={dec.get('adjusted_expected_pnl_usd')}")


# ====================================================================== 13
def scenario_13_risk_overrides_forecast(results: list[bool]) -> None:
    print("\n场景 13：极端基差风险触发时，正向收益预测不能阻止紧急退出")
    with _settings(), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        eng.ledger = AuditLedger(Path(tmp) / "audit", enabled=True, clock=clock.now)
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        eng.run_once()
        pos = store.positions[0]
        # 注入极高的正向基差预测收益与正向基差决策（模拟模型极度看多基差）
        pos.last_basis_decision = _decision(100.0, cfg_kw={"tail_penalty_mult": 0.0, "vol_penalty_coef": 0.0})
        pos.last_basis_decision["adjusted_expected_pnl_usd"] = 100.0
        pos.entry_expected_net = {"basis_decision": dict(pos.last_basis_decision)}
        # 价差极端逆向扩张（空腿 1.02、多腿 0.95）→ 触发极端风控
        clients["binance"].set_price(0.95, symbol=pos.long_symbol)
        clients["bybit"].set_price(1.02, symbol=pos.short_symbol)
        out = eng.run_guard_once()
        chk = out["results"][0]
        expect(results, "巡检识别极端价差/浮亏 → EMERGENCY（不受正向基差预测影响）",
               chk.level == "EMERGENCY"
               and (any("价差逆向浮亏" in s for s in chk.issues)
                    or any("价差极端变动" in s for s in chk.issues)),
               f"level={chk.level} issues={chk.issues}")
        expect(results, "紧急双腿市价平仓完成：仓位清零、无残余、记录为紧急风控、进入风险暂停",
               len(store.positions) == 0 and is_flat(clients) and len(store.trades) == 1
               and str(store.trades[0].get("reason", "")).startswith("紧急风控")
               and store.risk_pause_until > clock.now() and not store.halted,
               f"pos={len(store.positions)} trades={len(store.trades)} reason={store.trades[0].get('reason') if store.trades else None}")
        ev_path = Path(tmp) / "audit" / EVENTS_FILE
        ev_types = [__import__("json").loads(l).get("type") for l in ev_path.read_text().splitlines() if l.strip()] if ev_path.exists() else []
        expect(results, "审计记录 EMERGENCY_CLOSE 事件", "EMERGENCY_CLOSE" in ev_types, str(ev_types))
        tr = store.trades[0]
        expect(results, "紧急平仓成交记录 total = price_pnl − fee + funding，未额外叠加 +100 预测基差",
               _approx(tr["total_est_usd"],
                       float(tr["price_pnl_usd"]) - float(tr["fee_usd"]) + float(tr["funding_est_usd"]), 1e-4)
               and tr["total_est_usd"] < 0,
               f"total={tr['total_est_usd']} price={tr['price_pnl_usd']}")
        # 风控告警期：即使市场有高正向基差候选也不允许新开/轮换
        clock.advance(5.0)
        pos2 = _pos_a(id="pB", coin="B", long_exchange="gate", long_symbol="B_USDT",
                      short_exchange="bybit", short_symbol="BUSDT", entry_price_long=2.0,
                      entry_price_short=2.0, basis_warn_until=clock.now() + 300.0)
        cand = make_opp("C", "binance", -1.0, "bybit", 0.0, price=1.0)
        cand._basis_decision = _decision(50.0, cfg_kw={"tail_penalty_mult": 0.0, "vol_penalty_coef": 0.0})
        pol = _policy()
        with tempfile.TemporaryDirectory() as tmp2:
            store2 = StateStore(Path(tmp2) / "state.json")
            acts = pol.decide([pos2], [cand], store2, clock.now())
            expect(results, "基差风险告警期内，正向预测再高也禁止轮换/新开（HOLD）",
                   acts and acts[0].type == "HOLD" and "基差风险告警" in acts[0].reason,
                   f"{acts[0].type if acts else None} {acts[0].reason if acts else ''}")


# ====================================================================== 14
def scenario_14_basis_take_profit(results: list[bool]) -> None:
    print("\n场景 14：资费仓基差超额止盈（扣平仓成本、倍数门槛、最短持有期）与旧仓真实结算表")
    pol = _policy(horizon_h=24.0, min_hold_min=15.0)
    now = BASE_T + 3600.0
    with tempfile.TemporaryDirectory() as tmp:
        store = StateStore(Path(tmp) / "state.json")
        pos = _pos_a(entry_ts=BASE_T, last_basis_pnl_usd=12.0)
        exit_cost = pol.old_exit_cost_usd(pos)
        expected_funding = pol.position_funding_window_usd(pos, pol.horizon_h, now=now)
        tp = pol.basis_take_profit_usd(pos, now=now)
        act = pol.decide([pos], [], store, now)[0]
        expect(results, "浮盈净额 $11.64 ≥ max($0.30, 24h资费$7.50×1.5=$11.25) → CLOSE 并标记跳过结算保护",
               _approx(expected_funding, 7.5, 1e-9)
               and tp is not None and _approx(tp, 12.0 - exit_cost, 1e-9)
               and act.type == "CLOSE" and act.bypass_exit_guard is True
               and "基差超额止盈" in act.reason,
               f"tp={tp} act={act.type} reason={act.reason}")
        pos_low = _pos_a(entry_ts=BASE_T, last_basis_pnl_usd=11.0)
        tp_low = pol.basis_take_profit_usd(pos_low, now=now)
        act_low = pol.decide([pos_low], [], store, now)[0]
        expect(results, "浮盈净额 $10.64 < $11.25 → 不触发止盈，按正常规则 HOLD",
               tp_low is None and act_low.type == "HOLD"
               and "基差超额止盈" not in act_low.reason,
               f"tp={tp_low} act={act_low.type} reason={act_low.reason}")
        with settings_override(BASIS_TAKE_PROFIT_ENABLED=False):
            act_off = pol.decide([pos], [], store, now)[0]
        expect(results, "BASIS_TAKE_PROFIT_ENABLED=false → 关闭止盈",
               act_off.type == "HOLD" and "基差超额止盈" not in act_off.reason,
               f"act={act_off.type} reason={act_off.reason}")
        pos_young = _pos_a(entry_ts=now - 60.0, last_basis_pnl_usd=12.0)
        act_young = pol.decide([pos_young], [], store, now)[0]
        expect(results, "未满最短持有期（1/15 分钟）→ 即使浮盈超阈值也不止盈",
               act_young.type == "HOLD" and "最短持有期" in act_young.reason
               and "基差超额止盈" not in act_young.reason,
               f"act={act_young.type} reason={act_young.reason}")
        # 旧仓未来窗口资费按真实结算时间表：距 8h 结算 30 分钟、horizon=1h → 吃到完整一笔 $2.50
        pos_sched = _pos_a(entry_ts=BASE_T, next_funding_long_ts=now + 1800.0,
                           next_funding_short_ts=now + 1800.0,
                           funding_interval_long_h=8.0, funding_interval_short_h=8.0)
        h1 = pol.hold_window_usd(pos_sched, 1.0, now=now)
        h1_funding = pol.position_funding_window_usd(pos_sched, 1.0, now=now)
        expect(results, "旧仓 hold 估值：窗口内真实结算一笔 → 资金费 $2.50（旧线性仅 $0.3125），扣退出成本",
               _approx(h1_funding, 2.5, 1e-9)
               and _approx(h1, 2.5 - pol.old_exit_cost_usd(pos_sched), 1e-9),
               f"funding={h1_funding} hold1h={h1} linear={pol.current_funding_hourly_usd(pos_sched)}")


SCENARIOS = {
    1: ("场景 1：正向基差预测增加预期收益", scenario_1_positive_basis),
    2: ("场景 2：负向基差预测降低预期收益与排名", scenario_2_negative_basis),
    3: ("场景 3：数据不足不产生虚假收益", scenario_3_insufficient),
    4: ("场景 4：低可信度执行收益折扣", scenario_4_low_credibility),
    5: ("场景 5：不利尾部风险降低排名", scenario_5_tail_risk),
    6: ("场景 6：预测不可用安全回退", scenario_6_fallback),
    7: ("场景 7：旧仓有利基差计入持有收益", scenario_7_hold_basis),
    8: ("场景 8：新仓基差不利降低轮换吸引力", scenario_8_rotate_new_adverse),
    9: ("场景 9：新旧仓同窗口口径", scenario_9_same_window),
    10: ("场景 10：基差收益不重复计入实际总收益", scenario_10_no_double_count),
    11: ("场景 11：不同合约乘数组合", scenario_11_multipliers),
    12: ("场景 12：方向反转组合符号", scenario_12_direction_reversal),
    13: ("场景 13：极端风控不被正向预测阻止", scenario_13_risk_overrides_forecast),
    14: ("场景 14：资费仓基差超额止盈与旧仓真实结算表", scenario_14_basis_take_profit),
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
                print(f"场景编号超出范围（1-14）：{a}")
                return 2
            todo.append(SCENARIOS[n])
    for title, fn in todo:
        print(f"\n{title}")
        fn(results)
    print(f"\n{'=' * 88}\n基差决策自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
