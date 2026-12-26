"""动态每腿本金 + 固定 6x 交易所杠杆硬上限（全离线纸面客户端/假时钟）。"""
from __future__ import annotations

import sys
import tempfile

from config import settings
from config.console import ensure_utf8_stdout
from test_engine import (Clock, build_engine, expect, make_opp, make_quote,
                         settings_override)


def rb_tasks(store):
    return [t for t in store.transfers if str(t.get("position_id") or "").startswith("rebalance")]


def scenario_dynamic_formula(results: list[bool]) -> None:
    print("\n场景 1：动态每腿本金 M=floor((B-F)/2)，名义=M×5；旧固定/取整配置不再生效")
    for B, F, exp_m in ((97.9, 0.06, 48), (101.0, 0.06, 50), (88.06, 0.06, 44)):
        got = settings.dynamic_per_leg_principal(B, F)
        expect(results, f"B=${B:.2f} F=${F:.2f} → M=${exp_m}，名义 ${exp_m * 5}",
               abs(got - exp_m) < 1e-9
               and abs(settings.dynamic_per_leg_notional(B, F) - exp_m * 5.0) < 1e-9,
               f"M={got} notional={settings.dynamic_per_leg_notional(B, F)}")
    with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.0, ORDER_SIZE_USD=225.0,
                           NOTIONAL_ROUND_USD=50.0):
        expect(results, "ORDER_SIZE_USD/NOTIONAL_ROUND_USD 不再覆盖/取整：100U/5x 仍为每腿 250U",
               abs(settings.per_leg_notional_usd() - 250.0) < 1e-9,
               f"{settings.per_leg_notional_usd()}")
    with settings_override(EXCHANGE_LEVERAGE=10.0, MAX_LEVERAGE=10.0):
        expect(results, "交易所杠杆固定 6x 硬上限：配置 10x 也被钳制为 6x，MAX_LEVERAGE 不参与",
               abs(settings.open_exchange_leverage() - 6.0) < 1e-9,
               f"{settings.open_exchange_leverage()}")


def scenario_fixed_leverage_preflight(results: list[bool]) -> None:
    print("\n场景 2：固定 6x 硬上限，不再自动升杠杆；余额不足直接拒绝并提示需划转")
    overrides = dict(CAPITAL_USD=100.0, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0,
                     MAX_LEVERAGE=10.0, MARGIN_BUFFER_PCT=0.0,
                     REBALANCE_ENABLED=True, TRANSFER_ENABLED=True)
    with settings_override(**overrides), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        for c in clients.values():
            c.balance = 0.0
        clients["binance"].balance = 50.0
        clients["bybit"].balance = 49.99
        cand = make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)
        why = eng._preflight(cand, 245.0)
        expect(results, "余额 50/49.99 覆盖 245U 名义（保证金 40.83+预留）→ 通过，两腿固定 6x",
               why == "" and clients["binance"].leverage.get("AUSDT") == 6.0
               and clients["bybit"].leverage.get("AUSDT") == 6.0
               and eng._pending_leverages.get("A") == 6.0,
               f"why={why!r} lev={clients['binance'].leverage}/{clients['bybit'].leverage}")

    with settings_override(**overrides), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        for c in clients.values():
            c.balance = 0.0
        clients["binance"].balance = 100.0
        clients["bybit"].balance = 100.0
        why = eng._preflight(
            make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1), 240.0)
        expect(results, "余额充足 → 仍固定 6x（不会退回 5x 或自动上调）",
               why == "" and clients["binance"].leverage.get("AUSDT") == 6.0
               and clients["bybit"].leverage.get("AUSDT") == 6.0,
               f"why={why!r} lev={clients['binance'].leverage}/{clients['bybit'].leverage}")

    with settings_override(**overrides), tempfile.TemporaryDirectory() as tmp:
        clock = Clock()
        eng, src, clients, store, logs = build_engine(tmp, clock)
        for c in clients.values():
            c.balance = 0.0
        clients["binance"].balance = 100.0
        clients["bybit"].balance = 40.0
        why = eng._preflight(
            make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1), 245.0)
        expect(results, "bybit 40U < 需要 43.98U → 不自动升杠杆、拒绝并提示需划转（固定 6x 上限）",
               "bybit" in why and "余额不足" in why and "划转" in why
               and "固定 6x 上限" in why and "自动提高杠杆" not in why
               and "bybit" not in clients["bybit"].leverage,
               why)


def scenario_dynamic_open_funded(results: list[bool]) -> None:
    print("\n场景 3：50/49.99 先归拢到 hub 再分配（binance 本身是腿）→ 每腿 49 / 名义 245，按 6x 开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0,
                               MAX_LEVERAGE=10.0, MARGIN_BUFFER_PCT=0.0,
                               REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            for c in clients.values():
                c.balance = 0.0
            clients["binance"].balance = 50.0
            clients["bybit"].balance = 49.99
            def signal():
                src.opps = [make_opp("A", "binance", -1.0, "bybit", 0.0, price=1.0, price_gap=-0.1)]
                src.quotes = {"A": [make_quote("A", [("binance", -1.0, 1.0), ("bybit", 0.0, 1.0)])]}
            signal()
            out1 = eng.run_once()
            t1 = rb_tasks(store)
            expect(results, "第1轮：先归拢 bybit $49.99 → binance 现货（hub 合约 50 同步转现货），不开仓",
                   len(t1) == 1 and t1[0]["rebalance_kind"] == "sweep"
                   and abs(float(t1[0]["amount_usd"]) - 49.99) < 1e-9
                   and len(store.positions) == 0
                   and abs(clients["binance"].spot_available_usd() - 50.0) < 1e-9,
                   f"actions={[(a.type, a.reason[:60]) for a in out1['actions']]} "
                   f"spot={clients['binance'].spot_available_usd():.4f}")
            clock.advance(60); signal()
            eng.run_once()
            t2 = [t for t in rb_tasks(store) if t.get("rebalance_kind") != "sweep"]
            expect(results, "第2轮：到账后 hub 现货 99.92 → 每腿净 49，中心腿内部划入 49，bybit 转 49.03",
                   len(t2) == 1 and t2[0]["dest_exchange"] == "bybit"
                   and t2[0]["source_exchange"] == "binance"
                   and abs(float(t2[0]["amount_usd"]) - 49.03) < 1e-9
                   and abs(float(t2[0]["net_est_usd"]) - 49.0) < 1e-9
                   and float(t2[0].get("plan_principal_usd") or 0) == 49.0
                   and float(t2[0].get("plan_notional_usd") or 0) == 245.0
                   and abs(clients["binance"].available_usd() - 49.0) < 1e-9
                   and abs(clients["binance"].spot_available_usd() - 50.92) < 0.02,
                   str([(t["source_exchange"], t["dest_exchange"], t["amount_usd"], t["state"])
                        for t in t2]))
            clock.advance(60); signal()
            out3 = eng.run_once()
            pos = store.positions[0] if store.positions else None
            expect(results, "第3轮：到账后自动按动态名义 245U 开仓（6x），Binance 现货余 1.89、两腿均 49.00",
                   len(out3["reports"]) == 1 and out3["reports"][0].ok
                   and pos is not None and abs(pos.notional_usd - 245.0) < 1.0
                   and abs(float(pos.leverage) - 6.0) < 1e-9
                   and all(t["state"] == "COMPLETED" for t in rb_tasks(store))
                   and abs(clients["binance"].available_usd() - 49.0) < 1e-9
                   and abs(clients["binance"].spot_available_usd() - 1.89) < 0.02
                   and abs(clients["bybit"].available_usd() - 49.0) < 1e-9,
                   f"pos={pos.notional_usd if pos else None} lev={pos.leverage if pos else None} "
                   f"spot={clients['binance'].spot_available_usd():.4f} "
                   f"bybit={clients['bybit'].available_usd():.4f}")
            expect(results, "开仓日志记录 6x 固定杠杆与实际敞口 5x",
                   any("6x" in line and "固定" in line for line in logs),
                   "\n".join(line for line in logs if "6x" in line)[:240])


def scenario_dynamic_allocation_open(results: list[bool]) -> None:
    print("\n场景 4：hub 现货 97.9 → 每腿分配 48.03（净 48）/名义 240 → 到账后自动开仓")
    with tempfile.TemporaryDirectory() as tmp:
        with settings_override(CAPITAL_USD=100.0, LEVERAGE=5.0, EXCHANGE_LEVERAGE=6.0,
                               MAX_LEVERAGE=10.0, MARGIN_BUFFER_PCT=0.0,
                               REBALANCE_ENABLED=True, TRANSFER_ENABLED=True,
                               REBALANCE_HUB_EXCHANGE="binance", REBALANCE_SWEEP_ENABLED=True):
            clock = Clock()
            eng, src, clients, store, logs = build_engine(tmp, clock)
            for c in clients.values():
                c.balance = 0.0
            clients["binance"].spot_balance = 97.9
            clients["bybit"].balance = 0.0048
            clients["gate"].balance = 0.0048
            def signal():
                src.opps = [make_opp("G", "gate", -1.5, "bybit", 0.5, price=1.0, price_gap=-0.05)]
                src.quotes = {"G": [make_quote("G", [("gate", -1.5, 1.0), ("bybit", 0.5, 1.0)])]}
            signal()
            out1 = eng.run_once()
            t1 = rb_tasks(store)
            expect(results, "第1轮：按动态本金 48 发起两笔 $48.03 分配（plan 48/240），暂不开仓",
                   len(t1) == 2 and all(t["state"] == "CREATED" for t in t1)
                   and {t["dest_exchange"] for t in t1} == {"gate", "bybit"}
                   and all(t["source_exchange"] == "binance"
                           and abs(float(t["amount_usd"]) - 48.03) < 1e-9
                           and abs(float(t["net_est_usd"]) - 48.0) < 1e-9
                           and float(t.get("plan_principal_usd") or 0) == 48.0
                           and float(t.get("plan_notional_usd") or 0) == 240.0
                           for t in t1)
                   and len(store.positions) == 0,
                   str([(t["source_exchange"], t["dest_exchange"], t["amount_usd"], t["state"])
                        for t in t1]))
            clock.advance(60)
            signal()
            out2 = eng.run_once()
            pos = store.positions[0] if store.positions else None
            expect(results, "第2轮：到账后自动按动态名义 240U 开仓（6x），hub 现货仅余 1.84、两腿≈48.00",
                   len(out2["reports"]) == 1 and out2["reports"][0].ok
                   and pos is not None and abs(pos.notional_usd - 240.0) < 1.0
                   and abs(float(pos.leverage) - 6.0) < 1e-9
                   and all(t["state"] == "COMPLETED" for t in rb_tasks(store))
                   and abs(clients["binance"].spot_available_usd() - 1.84) < 0.02
                   and abs(clients["binance"].available_usd()) < 1e-9
                   and abs(clients["bybit"].available_usd() - 48.0048) < 0.01
                   and abs(clients["gate"].available_usd() - 48.0048) < 0.01,
                   f"pos={pos.notional_usd if pos else None} lev={pos.leverage if pos else None} "
                   f"spot={clients['binance'].spot_available_usd():.4f} "
                   f"bybit={clients['bybit'].available_usd():.4f} gate={clients['gate'].available_usd():.4f}")


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_dynamic_formula, scenario_fixed_leverage_preflight,
               scenario_dynamic_open_funded, scenario_dynamic_allocation_open):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
