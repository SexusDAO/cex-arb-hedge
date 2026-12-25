"""整数名义仓位 + 余额略不足自动提高交易所杠杆（全离线纸面客户端/假时钟）。"""
from __future__ import annotations

import sys
import tempfile

from config import settings
from config.console import ensure_utf8_stdout
from test_engine import (Clock, build_engine, expect, make_opp, make_quote,
                         settings_override)


def scenario_rounding(results: list[bool]) -> None:
    print("\n场景 1：每腿名义按 NOTIONAL_ROUND_USD 取整")
    with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=0.0,
                           NOTIONAL_ROUND_USD=50.0):
        expect(results, "默认 100U/5x → 每腿 250U（取整后不变）",
               abs(settings.per_leg_notional_usd() - 250.0) < 1e-9,
               f"{settings.per_leg_notional_usd()}")
    with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=0.0,
                           NOTIONAL_ROUND_USD=0.0):
        expect(results, "NOTIONAL_ROUND_USD=0 → 不取整，保留原始 250U",
               abs(settings.per_leg_notional_usd() - 250.0) < 1e-9,
               f"{settings.per_leg_notional_usd()}")
    with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.6, ORDER_SIZE_USD=0.0,
                           NOTIONAL_ROUND_USD=50.0):
        expect(results, "原始 280U → 四舍五入到 300U",
               abs(settings.per_leg_notional_usd() - 300.0) < 1e-9,
               f"{settings.per_leg_notional_usd()}")
    with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=225.0,
                           NOTIONAL_ROUND_USD=50.0):
        expect(results, "显式 225U → 常规四舍五入到 250U（非银行家舍入）",
               abs(settings.per_leg_notional_usd() - 250.0) < 1e-9,
               f"{settings.per_leg_notional_usd()}")
    with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=500.0,
                           NOTIONAL_ROUND_USD=50.0):
        expect(results, "显式 500U → 保持 500U",
               abs(settings.per_leg_notional_usd() - 500.0) < 1e-9,
               f"{settings.per_leg_notional_usd()}")
    with settings_override(CAPITAL_USD=10.0, LEVERAGE=2.0, ORDER_SIZE_USD=0.0,
                           NOTIONAL_ROUND_USD=50.0):
        expect(results, "原始 10U 小于步长 → 不取整为 0，保留 10U",
               abs(settings.per_leg_notional_usd() - 10.0) < 1e-9,
               f"{settings.per_leg_notional_usd()}")


def scenario_auto_leverage(results: list[bool]) -> None:
    print("\n场景 2：余额略不足时保持名义不变、自动提高交易所杠杆")
    overrides = dict(CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=0.0,
                     NOTIONAL_ROUND_USD=50.0, MAX_LEVERAGE=10.0, MARGIN_BUFFER_PCT=0.0)
    with settings_override(**overrides), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        notional = settings.per_leg_notional_usd()
        expect(results, "目标每腿名义 250U", abs(notional - 250.0) < 1e-9, f"{notional}")
        clients["binance"].balance = 50.0
        clients["bybit"].balance = 49.99
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        why = eng._preflight(cand, notional)
        expect(results, "50U / 49.99U 可用 → 检查通过，杠杆由 5x 自动升到 6x（两腿统一）",
               why == "" and clients["binance"].leverage.get("AUSDT") == 6.0
               and clients["bybit"].leverage.get("AUSDT") == 6.0
               and eng._pending_leverages.get("A") == 6.0,
               f"why={why!r} lev={clients['binance'].leverage}/{clients['bybit'].leverage}")

    with settings_override(**overrides), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        why = eng._preflight(
            make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1), 250.0)
        expect(results, "余额充足 → 维持基础 5x，不上调",
               why == "" and clients["binance"].leverage.get("AUSDT") == 5.0
               and clients["bybit"].leverage.get("AUSDT") == 5.0,
               f"why={why!r} lev={clients['binance'].leverage}/{clients['bybit'].leverage}")

    with settings_override(**overrides), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["bybit"].balance = 20.0
        why = eng._preflight(
            make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1), 250.0)
        expect(results, "余额过低超过 MAX_LEVERAGE=10x → 拦截并提示需划转",
               "可用余额" in why and "划转" in why and "bybit" in why
               and "最高杠杆 10x" in why,
               why)

    with settings_override(**overrides), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        clients["binance"].balance = 50.0
        clients["bybit"].balance = 49.99
        src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
        src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
        out = eng.run_once()
        pos = store.positions[0] if store.positions else None
        expect(results, "完整开仓：仍按每腿 250U 成交，仓位记录实际杠杆 6x",
               len(out["reports"]) == 1 and out["reports"][0].ok
               and pos is not None and abs(pos.notional_usd - 250.0) < 4.0
               and abs(float(pos.leverage) - 6.0) < 1e-9,
               f"state={out['reports'][0].state if out['reports'] else None} "
               f"notional={pos.notional_usd:.2f} lev={pos.leverage}" if pos else "no pos")
        expect(results, "开仓日志记录实际 6x 与自动提高杠杆说明",
               any("6x" in line and "自动提高杠杆" in line for line in logs),
               "\n".join(line for line in logs if "6x" in line)[:240])


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_rounding, scenario_auto_leverage):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
