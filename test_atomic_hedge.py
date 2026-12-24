"""原子对冲执行器自检（全部跑纸面客户端，不下真单）。

覆盖四个场景：
  1. 双腿成交            -> HEDGED
  2. 空头腿被拒          -> RECOVERED（1 秒内平掉多头，仓位归零）
  3. 双腿都被拒          -> NO_FILL
  4. 两腿价格不同量不齐  -> RECOVERED_PARTIAL（自动削减多余那部分）
"""
from __future__ import annotations

import sys

from config.console import ensure_utf8_stdout
from executor.atomic_order import (AtomicHedgeExecutor, HEDGED, NAKED, NO_FILL,
                                   RECOVERED, RECOVERED_PARTIAL)
from executor.clients.base import BUY, SELL
from executor.clients.paper import PaperClient

SYM = {"binance": "BTWUSDT", "gate": "BTW_USDT"}
SYMBOL = "BTW"


def build(lat_long=40.0, lat_short=55.0):
    return {
        "binance": PaperClient("binance", price=0.9397, latency_ms=lat_long),
        "gate": PaperClient("gate", price=0.8937, latency_ms=lat_short),
    }


def case(title: str, clients, *, price_map, size=200.0, expect: str, size_mode: str = "base_qty",
         mult: dict[str, float] | None = None) -> bool:
    print(f"\n{'=' * 88}\n场景：{title}")
    ex = AtomicHedgeExecutor(clients, size_mode=size_mode, logger=print)
    rep = ex.execute(SYMBOL, "binance", "gate", size, symbol_map=SYM, price_map=price_map, mult_map=mult)
    print(f"  -> {rep.summary()}")
    # 净敞口 = 两腿持仓按合约乘数折算成币本位后之和（一多一空，对冲成立时应为 0）
    m_long = (mult or {}).get("binance", 1.0)
    m_short = (mult or {}).get("gate", 1.0)
    q_long = clients["binance"].position_qty(SYM["binance"])
    q_short = clients["gate"].position_qty(SYM["gate"])
    net = q_long * m_long + q_short * m_short
    print(f"  净敞口（币本位）：{net:+.6g}（多头 {q_long:+.4g}×{m_long:g} / 空头 {q_short:+.4g}×{m_short:g}）")
    tol = max(1e-9, abs(q_long * m_long) * 1e-12)
    ok = rep.state == expect and abs(net) <= tol
    if expect == RECOVERED and rep.unwind_ms is not None and rep.unwind_ms > 1000:
        print("  ✗ 回撤耗时超过 1 秒目标")
        ok = False
    print(f"  {'✓ 通过' if ok else '✗ 失败'}（期望 {expect}，实际 {rep.state}）")
    return ok


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []

    # 1. 正常对冲：两边同价 -> 数量一致
    c = build()
    results.append(case("双腿成交，正常对冲", c, price_map={"binance": 0.94, "gate": 0.94}, expect=HEDGED))

    # 2. 空头腿被拒 -> 1 秒内回撤
    c = build()
    c["gate"].reject(SELL, times=1)
    results.append(case("空头腿被交易所拒单 → 单腿保护网", c,
                        price_map={"binance": 0.94, "gate": 0.94}, expect=RECOVERED))

    # 3. 双腿都被拒
    c = build()
    c["binance"].reject(BUY, times=1)
    c["gate"].reject(SELL, times=1)
    results.append(case("两腿同时失败 → 不产生仓位", c,
                        price_map={"binance": 0.94, "gate": 0.94}, expect=NO_FILL))

    # 4. 两所价格不同且按美元换算 -> 数量不齐 -> 自动削减
    c = build()
    results.append(case("两腿按美元各自换算导致量不齐 → 自动削减", c,
                        price_map={"binance": 0.9397, "gate": 0.8937}, expect=RECOVERED_PARTIAL,
                        size_mode="notional"))

    # 5. 合约乘数不同（bybit 1000TOSHIUSDT = 1000 个 TOSHI）：按币本位对齐数量
    c = {
        "binance": PaperClient("binance", price=6.77e-05, latency_ms=40.0),
        "gate": PaperClient("gate", price=0.0678, latency_ms=55.0),
    }
    results.append(case("合约乘数 1000 倍差异 → 两腿币本位数量仍对齐", c,
                        price_map={"binance": 6.77e-05, "gate": 0.0678}, expect=HEDGED,
                        mult={"binance": 1.0, "gate": 1000.0}))

    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
