"""微观结构与摩擦覆盖入场门自检（全离线，不联网、不下真单）。

覆盖基于第四轮 GALA 实盘磨损（手续费 1.0502U + 价差/tick 1.1892U = 2.2393U）落地的四道门：
  A. 纯函数：单腿盘口宽度、往返硬摩擦（4 笔 taker + 两腿宽度）
  B. 粗 tick 门（MAX_TICK_RATIO_BPS）：GALA 形态拒绝，正常山寨放行并可真实开仓
  C. 单腿盘口宽度门（MAX_LEG_SPREAD_PCT 默认 0.35%）
  D. 资费模式负可执行价差下限（ENTRY_MAX_NEG_SPREAD_PCT）
  E. 资费收益覆盖往返硬摩擦（MIN_FUNDING_FRICTION_RATIO）：普通高资费放行，低资费宽盘口拒绝
  F. 三个开关置 0 可分别关闭；第四轮实盘磨损数字与公式对账
"""
from __future__ import annotations

import sys
import tempfile
import time

from config import settings
from config.console import ensure_utf8_stdout
from core.policy import horizon_yield_pct, leg_spread_pct, roundtrip_friction_pct
from test_engine import (Clock, build_engine, expect, make_opp, make_quote, settings_override)

FILTER_DEFAULTS = dict(
    CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=0.0, MARGIN_BUFFER_PCT=0.0,
    ENTRY_REQUIRE_BOOK=True, ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT=1.0,
    ENTRY_DEPTH_CHECK=False, ENTRY_BLACKLIST_COINS=[], ENTRY_BLACKLIST_SYMBOLS=[],
    MAX_LEG_SPREAD_PCT=0.35, MAX_TICK_RATIO_BPS=10.0,
    ENTRY_MAX_NEG_SPREAD_PCT=0.15, MIN_FUNDING_FRICTION_RATIO=1.3,
    MAX_BOOK_AGE_MS=2000.0, MAX_CROSS_EXCHANGE_SKEW_MS=1000.0,
)
NOTIONAL = 100.0


def _set_book(client, bid: float, ask: float) -> None:
    def _ba(symbol: str):
        now_w = time.time()
        client._record_quote_meta(symbol, now_w, now_w, "test")
        return (bid, ask)
    client.best_bid_ask = _ba



# ====================================================================== A 纯函数
def scenario_pure_functions(results: list[bool]) -> None:
    print("\nA：单腿盘口宽度与往返硬摩擦纯函数")
    expect(results, "leg_spread_pct：GALA bybit 0.000888/0.000889 ≈ 0.1125%；非法盘口返回 0",
           abs(leg_spread_pct(0.000888, 0.000889) - 0.1125) < 0.001
           and abs(leg_spread_pct(0.000888, 0.000890) - 0.225) < 0.001
           and leg_spread_pct(0, 1.0) == 0.0 and leg_spread_pct(1.1, 1.0) == 0.0,
           f"bybit={leg_spread_pct(0.000888, 0.000889):.4f}% "
           f"gate={leg_spread_pct(0.000888, 0.000890):.4f}%")

    fee_bps = {"binance": 5.0, "bybit": 5.5, "gate": 5.0}
    fric = roundtrip_friction_pct("binance", "bybit", fee_bps, 0.10, 0.20)
    expect(results, "roundtrip_friction_pct：4 笔 taker 费 + 两腿盘口宽度",
           abs(fric - (2 * 0.105 + 0.10 + 0.20)) < 1e-9
           and abs(roundtrip_friction_pct("binance", "bybit", fee_bps) - 0.21) < 1e-9
           and abs(roundtrip_friction_pct("binance", "bybit", fee_bps, -1.0, -2.0) - 0.21) < 1e-9,
           f"friction={fric:.4f}%")
    expect(results, "horizon_yield_pct：gap_8h 0.19% × 24h/8 = 0.57%",
           abs(horizon_yield_pct(0.19, 24.0) - 0.57) < 1e-9)


# ====================================================================== B 粗 tick
def scenario_tick_gate(results: list[bool]) -> None:
    print("\nB：粗 tick 结构性摩擦门（GALA 形态拒绝，正常山寨放行）")
    with settings_override(**FILTER_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)

        # GALA 形态：价格 0.000889，tick 1e-6 → 11.25bps > 10bps
        gala = make_opp("GALA", "binance", -1.0, "bybit", 0.0, price=0.000889, price_gap=0.0)
        _set_book(clients["binance"], 0.000888, 0.000889)
        _set_book(clients["bybit"], 0.000888, 0.000889)
        clients["binance"].price_tick = 1e-6
        clients["bybit"].price_tick = 1e-6
        why = eng._preflight(gala, NOTIONAL)
        expect(results, "GALA（tick 11.26bps）即使高资费也被粗 tick 门拒绝",
               "最小价格跳动" in why and "11.26bps" in why and "粗 tick" in why and "拒绝开仓" in why,
               why)
        with settings_override(MAX_TICK_RATIO_BPS=0.0):
            why_off = eng._preflight(gala, NOTIONAL)
        expect(results, "MAX_TICK_RATIO_BPS=0 关闭粗 tick 门后放行", why_off == "", why_off)

        # 正常山寨：BTW 形态 价格 0.9068，tick 0.0001 → 1.1bps；正常盘口
        _set_book(clients["binance"], 0.9067, 0.9069)
        _set_book(clients["bybit"], 0.9067, 0.9069)
        clients["binance"].price_tick = 0.0001
        clients["bybit"].price_tick = 0.0001
        btw = make_opp("BTW", "binance", -1.0, "bybit", 0.0, price=0.9068, price_gap=0.0)
        why_btw = eng._preflight(btw, NOTIONAL)
        expect(results, "正常山寨（tick 1.1bps）通过全部入场门，不被误杀",
               why_btw == "", why_btw)

        # 端到端 run_once：粗 tick 候选被拒（不进持仓、不下单）
        clients["binance"].price_tick = 1e-6
        clients["bybit"].price_tick = 1e-6
        _set_book(clients["binance"], 0.000888, 0.000889)
        _set_book(clients["bybit"], 0.000888, 0.000889)
        clients["binance"].set_price(0.000889, symbol="GALAUSDT")
        clients["bybit"].set_price(0.000889, symbol="GALAUSDT")
        src.opps = [make_opp("GALA", "binance", -1.0, "bybit", 0.0,
                             price=0.000889, price_gap=0.0)]
        src.quotes = {"GALA": [make_quote("GALA", [("binance", -1.0, 0.000889),
                                                    ("bybit", 0.0, 0.000889)])]}
        logs.clear()
        out = eng.run_once()
        expect(results, "run_once：GALA 粗 tick 在预检被拒，不开仓且未下任何单",
               len(store.positions) == 0
               and any("粗 tick" in l for l in logs)
               and all(len(c.calls) == 0 for c in clients.values()),
               f"pos={len(store.positions)} act={[(a.type, a.reason[:60]) for a in out['actions']]}")

    # 正常 tick 端到端可开仓（不误杀正常机会）
    with settings_override(**FILTER_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["binance"].price_tick = 0.0001
        clients["bybit"].price_tick = 0.0001
        clients["binance"].set_price(0.9068, symbol="BTWUSDT")
        clients["bybit"].set_price(0.9068, symbol="BTWUSDT")
        _set_book(clients["binance"], 0.9067, 0.9069)
        _set_book(clients["bybit"], 0.9067, 0.9069)
        src.opps = [make_opp("BTW", "binance", -1.0, "bybit", 0.0, price=0.9068, price_gap=0.0)]
        src.quotes = {"BTW": [make_quote("BTW", [("binance", -1.0, 0.9068),
                                                 ("bybit", 0.0, 0.9068)])]}
        out = eng.run_once()
        expect(results, "run_once：正常 tick + 正常盘口的高资费山寨正常开仓",
               out["actions"] and out["actions"][0].type == "OPEN"
               and len(store.positions) == 1 and store.positions[0].coin == "BTW",
               str([(a.type, a.reason[:80]) for a in out["actions"]]))


# ====================================================================== C 单腿宽度
def scenario_leg_width(results: list[bool]) -> None:
    print("\nC：单腿盘口宽度门（默认 0.35%）")
    with settings_override(**FILTER_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=0.0)
        _set_book(clients["binance"], 1.0, 1.004)   # 0.40% > 0.35%
        _set_book(clients["bybit"], 1.0, 1.0)
        why = eng._preflight(cand, NOTIONAL)
        expect(results, "单腿盘口 0.40% > 0.35%：拒绝开仓",
               "盘口价差" in why and "0.399%" in why and "0.35%" in why and "拒绝开仓" in why, why)

        _set_book(clients["binance"], 0.9995, 1.0005)   # 0.10% ≤ 0.35%
        _set_book(clients["bybit"], 0.9995, 1.0005)
        cand_ok = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.10)
        why_ok = eng._preflight(cand_ok, NOTIONAL)
        expect(results, "两腿盘口各 0.10% ≤ 0.35%、可执行价差 -0.10%：正常通过",
               why_ok == "", why_ok)


# ====================================================================== D 负可执行价差
def scenario_negative_spread(results: list[bool]) -> None:
    print("\nD：资费模式负可执行交叉价差下限（默认 0.15%）")
    with settings_override(**FILTER_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.22)
        _set_book(clients["binance"], 1.0, 1.0015)    # 单腿 0.15%
        _set_book(clients["bybit"], 0.9993, 1.0)      # 单腿 0.07%
        why = eng._preflight(cand, NOTIONAL)
        expect(results, "可执行价差 -0.22% < -0.15%：拒绝开仓",
               "实时可执行交叉价差" in why and "-0.15%" in why
               and "负基差" in why and "拒绝开仓" in why, why)
        with settings_override(ENTRY_MAX_NEG_SPREAD_PCT=0.0):
            why_off = eng._preflight(cand, NOTIONAL)
        expect(results, "ENTRY_MAX_NEG_SPREAD_PCT=0 关闭后放行", why_off == "", why_off)


# ====================================================================== E 摩擦覆盖
def scenario_friction_coverage(results: list[bool]) -> None:
    print("\nE：资费收益覆盖往返硬摩擦（预期资费 ≥ 硬摩擦 × 1.3）")
    with settings_override(**FILTER_DEFAULTS), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        # 低资费候选：gap_8h 0.19% → 24h 预期 0.57%；宽盘口 0.12%+0.13%
        # 硬摩擦 = 2×0.105 + 0.12 + 0.13 = 0.46%；门槛 0.46×1.3 = 0.598% > 0.57% → 拒绝
        low = make_opp("L", "binance", -0.19, "bybit", 0.0, price=1.0, price_gap=-0.125)
        _set_book(clients["binance"], 0.9994, 1.0006)
        _set_book(clients["bybit"], 0.99935, 1.00065)
        why = eng._preflight(low, NOTIONAL)
        expect(results, "24h 预期 0.57% < 硬摩擦 0.46%×1.3=0.598%：拒绝开仓",
               "资费收益不足以覆盖往返硬摩擦" in why and "0.5700%" in why
               and "0.4600%" in why and "0.5980%" in why and "拒绝开仓" in why, why)

        with settings_override(MIN_FUNDING_FRICTION_RATIO=0.0):
            why_off = eng._preflight(low, NOTIONAL)
        expect(results, "MIN_FUNDING_FRICTION_RATIO=0 关闭后放行", why_off == "", why_off)

        # 高资费候选：gap_8h 0.40% → 24h 预期 1.20% ≥ 0.598% → 放行
        high = make_opp("H", "binance", -0.40, "bybit", 0.0, price=1.0, price_gap=-0.125)
        logs.clear()
        why_high = eng._preflight(high, NOTIONAL)
        expect(results, "高资费山寨（24h 预期 1.20% ≥ 0.598%）通过，不被摩擦覆盖门误杀",
               why_high == "" and any("摩擦覆盖 H" in l and "1.2000%" in l for l in logs),
               f"why={why_high!r} logs={[l for l in logs if '摩擦覆盖' in l]}")

    # 第三档：只有硬摩擦刚好超过预期才会拒；调低比例 1.3→1.0 也能放行（确认边界来自比例）
    with settings_override(**{**FILTER_DEFAULTS, "MIN_FUNDING_FRICTION_RATIO": 1.0}), \
            tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        low = make_opp("L", "binance", -0.19, "bybit", 0.0, price=1.0, price_gap=-0.125)
        _set_book(clients["binance"], 0.9994, 1.0006)
        _set_book(clients["bybit"], 0.99935, 1.00065)
        why = eng._preflight(low, NOTIONAL)
        expect(results, "比例为 1.0 时 0.57% ≥ 0.46%：放行（门槛随比例变化）",
               why == "", why)


# ====================================================================== F 实盘对账
def scenario_round4_calibration(results: list[bool]) -> None:
    print("\nF：第四轮 GALA 实盘磨损与公式对账 / 开关独立性")
    fee_bps = {"bybit": 5.5, "gate": 5.0}
    sp_bybit = leg_spread_pct(0.000888, 0.000889)
    sp_gate = leg_spread_pct(0.000888, 0.000890)
    fric = roundtrip_friction_pct("bybit", "gate", fee_bps, sp_bybit, sp_gate)
    expect(results, "Round4 GALA：250U × 0.5475% = 1.369U（与实测 1.3691U 吻合）",
           abs(fric - 0.5475) < 0.001 and abs(fric / 100.0 * 250.0 - 1.3691) < 0.002,
           f"friction={fric:.4f}% ×250U={fric / 100.0 * 250.0:.4f}U")

    # Round3：Bybit/GALA/OKX（tick 1e-6，价格 0.000889 → 11.25bps）在开仓前就会被拦
    expect(results, "Round3 GALA 在 Binance/Bybit/OKX 任一腿 tick 11.25bps 均超过 10bps 上限",
           leg_spread_pct(0.000888, 0.000889) < 0.35
           and 1e-6 / 0.000889 * 10000.0 > 10.0,
           f"tick_ratio={1e-6 / 0.000889 * 10000.0:.2f}bps")

    # 正常山寨样本标定：tick 占比与盘口宽度均远低于门限
    samples = [("BTW", 0.0001, 0.9068, 0.9067, 0.9069),
               ("INIT", 1e-5, 0.1799, 0.17989, 0.17991),
               ("PLAY", 1e-6, 0.008614, 0.00861, 0.008615)]
    ok = True
    detail = []
    for name, tick, px, bid, ask in samples:
        ratio = tick / px * 10000.0
        width = leg_spread_pct(bid, ask)
        detail.append(f"{name}:{ratio:.2f}bps/{width:.2f}%")
        if ratio > 10.0 or width > 0.35:
            ok = False
    expect(results, "正常山寨样本（BTW/INIT/PLAY）tick 与盘口宽度均通过默认门限", ok,
           " ".join(detail))


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_pure_functions, scenario_tick_gate, scenario_leg_width,
               scenario_negative_spread, scenario_friction_coverage,
               scenario_round4_calibration):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
