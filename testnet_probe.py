"""模拟盘联调探针：只打各交易所模拟盘（testnet / demo），不碰实盘。

用法：
  python testnet_probe.py                    # 只读检查：连通 / 合约规格 / 盘口 / 余额 / 费率档 / 设杠杆
  python testnet_probe.py --order            # 追加：最小数量 IOC 限价开仓（买入）→ reduce-only 市价平仓
  python testnet_probe.py --exchanges bybit,okx --order
  python testnet_probe.py --symbols okx=BTC-USDT-SWAP,gate=BTC_USDT --order

密钥只从 .env 的 *_SANDBOX_API_* 读取（与实盘密钥分开），没填的交易所自动跳过。
"""
from __future__ import annotations

import argparse
import sys
import time

from config import settings
from config.console import ensure_utf8_stdout
from executor.clients import build_clients
from executor.clients.base import BUY, SELL

DEFAULT_SYMBOLS = {
    "binance": "BTCUSDT",
    "bybit": "BTCUSDT",
    "gate": "BTC_USDT",
    "bitget": "BTCUSDT",
    "okx": "BTC-USDT-SWAP",
}


def _parse_overrides(items: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for it in items or []:
        for part in it.split(","):
            if not part.strip():
                continue
            k, _, v = part.partition("=")
            if k.strip() and v.strip():
                out[k.strip().lower()] = v.strip()
    return out


def _min_order_qty(client, rules, price: float) -> tuple[float, float]:
    """最小测试下单量：≥25U 名义且满足最小数量/最小名义额。返回 (张数, 每张币数)。"""
    mult = client.contract_mult(rules.symbol) or 1.0
    target = max(rules.min_notional * 1.5, 25.0)
    raw = target / (price * mult) if price > 0 and mult > 0 else 0.0
    qty = rules.round_qty(raw)
    if qty < rules.min_qty:
        qty = rules.min_qty
    step = rules.qty_step if rules.qty_step > 0 else 0.0
    guard = 0
    while rules.min_notional and qty * mult * price < rules.min_notional and guard < 10000:
        qty = round(qty + step, 10) if step > 0 else qty * 1.1
        guard += 1
    return qty, mult


def probe_exchange(ex: str, symbol: str, do_order: bool) -> tuple[str, list[str]]:
    """返回 (状态, 明细)。状态：OK / WARN / FAIL / ORDER_OK / ORDER_FAIL。"""
    lines: list[str] = []
    try:
        client = build_clients([ex], dry_run=False, sandbox=True, mainnet_market_data=False)[ex]
    except Exception as exc:  # noqa: BLE001
        return "FAIL", [f"初始化失败：{str(exc)[:180]}"]
    lines.append(f"模拟盘地址：{getattr(client, 'base', settings.sandbox_base(ex))}")

    t0 = time.perf_counter()
    ok, msg = client.ping()
    lines.append(f"ping: {'OK' if ok else 'FAIL ' + msg}（{(time.perf_counter() - t0) * 1000:.0f}ms）")
    if not ok:
        return "FAIL", lines

    failures: list[str] = []
    warnings: list[str] = []

    rules = None
    try:
        rules = client.instrument(symbol)
        mult = client.contract_mult(symbol)
        lines.append(f"instrument({symbol}): step={rules.qty_step:g} min_qty={rules.min_qty:g} "
                     f"min_notional={rules.min_notional:g} tick={rules.price_tick:g} mult={mult:g}")
    except Exception as exc:  # noqa: BLE001
        failures.append("instrument")
        lines.append(f"instrument({symbol}): FAIL {str(exc)[:160]}")

    bid = ask = 0.0
    try:
        quote = client.best_bid_ask(symbol)
        if quote:
            bid, ask = quote
            lines.append(f"盘口: bid={bid:g} ask={ask:g} spread={(ask - bid) / bid * 100:.3f}%")
        else:
            failures.append("盘口")
            lines.append("盘口: FAIL 返回空")
    except Exception as exc:  # noqa: BLE001
        failures.append("盘口")
        lines.append(f"盘口: FAIL {str(exc)[:160]}")

    try:
        avail = client.available_usd()
        lines.append(f"可用余额: {avail:.2f} USDT")
        if avail <= 0:
            warnings.append("余额为 0 或取不到")
    except Exception as exc:  # noqa: BLE001
        warnings.append("余额")
        lines.append(f"余额: FAIL {str(exc)[:160]}")

    try:
        fee = client.fee_bps(symbol)
        if fee is None:
            lines.append("实时 taker 费率档: 未取到（引擎将回退 .env 配置值）")
        else:
            lines.append(f"实时 taker 费率档: {fee:.2f} bps")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"费率档: FAIL {str(exc)[:160]}")

    try:
        lev_ok = client.set_leverage(symbol, settings.LEVERAGE)
        lines.append(f"set_leverage({settings.LEVERAGE:g}x): {'OK' if lev_ok else 'FAIL'}")
        if not lev_ok:
            warnings.append("杠杆")
    except Exception as exc:  # noqa: BLE001
        warnings.append("杠杆")
        lines.append(f"set_leverage: FAIL {str(exc)[:160]}")

    if failures:
        return "FAIL", lines
    if not do_order:
        return ("WARN" if warnings else "OK"), lines

    # ---------------- 下单测试 ----------------
    lines.append(f"下单测试：symbol={symbol}")
    qty, mult = _min_order_qty(client, rules, ask)
    ok_rule, why = rules.check(qty, ask, mult)
    lines.append(f"  测试数量 {qty:g} 张（每张 {mult:g} 币，名义≈${qty * mult * ask:.2f}）")
    if not ok_rule:
        lines.append(f"  下单量不合法：{why}")
        return "ORDER_FAIL", lines

    try:
        pre_pos = client.position_qty(symbol)
    except Exception:  # noqa: BLE001
        pre_pos = 0.0
    if abs(pre_pos) > 1e-12:
        lines.append(f"  已有残留持仓 {pre_pos:g} 张，测试前先平掉")
        for _ in range(3):
            try:
                rc = client.place_ioc_market(symbol, SELL if pre_pos > 0 else BUY, abs(pre_pos), reduce_only=True)
            except Exception as exc:  # noqa: BLE001
                lines.append(f"  清理残留异常：{str(exc)[:140]}")
                break
            lines.append(f"  清理残留：{rc.brief()}")
            if not rc.ok:
                break
            time.sleep(0.3)
            try:
                pre_pos = client.position_qty(symbol)
            except Exception:  # noqa: BLE001
                break
            if abs(pre_pos) <= 1e-12:
                break
        if abs(pre_pos) > 1e-12:
            lines.append(f"  残留持仓无法清除（{pre_pos:g} 张），放弃下单测试")
            return "ORDER_FAIL", lines

    order_ok = True

    # (a) 非交叉 IOC 限价：买单挂在买一下方 0.5%，应不成交并立即撤销
    try:
        non_cross = rules.round_price(bid * 0.995, BUY)
        r0 = client.place_ioc_limit(symbol, BUY, qty, non_cross)
        lines.append(f"  (a) 非交叉 IOC 限价买 {qty:g}@{non_cross:g}: {'成交了' if r0.ok else '未成交（预期）'} | {r0.brief()}")
        if not r0.ok:
            lines.append(f"      raw={str(r0.raw)[:160]}")
        pos_after = client.position_qty(symbol)
        if abs(pos_after) > 1e-12:
            lines.append(f"      非交叉单意外成交 {pos_after:g} 张，将一并平掉")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"  (a) 非交叉 IOC 限价: FAIL {str(exc)[:160]}")
        order_ok = False

    # (b) 交叉 IOC 限价买入
    cross = rules.round_price(ask * 1.005, BUY)
    if cross < ask:
        cross = rules.round_price(ask * 1.01, BUY)
    r1 = None
    try:
        r1 = client.place_ioc_limit(symbol, BUY, qty, cross)
        lines.append(f"  (b) 交叉 IOC 限价买 {qty:g}@{cross:g}: {r1.brief()}"
                     + (f" | orderId={r1.order_id}" if r1.order_id else ""))
        if not r1.ok:
            lines.append(f"      raw={str(r1.raw)[:200]}")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"  (b) 交叉 IOC 限价: FAIL {str(exc)[:160]}")

    try:
        pos_after = client.position_qty(symbol)
        lines.append(f"      成交后持仓：{pos_after:g} 张")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"      查持仓 FAIL {str(exc)[:160]}")
        pos_after = 0.0

    # (c) reduce-only 市价平仓；有残留就补单
    for attempt in range(1, 4):
        if abs(pos_after) <= 1e-12:
            break
        side = SELL if pos_after > 0 else BUY
        try:
            rc = client.place_ioc_market(symbol, side, abs(pos_after), reduce_only=True)
        except Exception as exc:  # noqa: BLE001
            lines.append(f"  (c) 平仓({attempt}): FAIL {str(exc)[:160]}")
            break
        lines.append(f"  (c) reduce-only 市价{side} {abs(pos_after):g}: {rc.brief()}")
        time.sleep(0.3)
        try:
            pos_after = client.position_qty(symbol)
            lines.append(f"      平仓后持仓：{pos_after:g} 张")
        except Exception as exc:  # noqa: BLE001
            lines.append(f"      查持仓 FAIL {str(exc)[:160]}")
            break

    try:
        final_pos = client.position_qty(symbol)
    except Exception:  # noqa: BLE001
        final_pos = pos_after
    if abs(final_pos) > 1e-12:
        lines.append(f"  结果：FAIL —— 仍有净敞口 {final_pos:g} 张，请到模拟盘手工平仓")
        return "ORDER_FAIL", lines
    if r1 is None or not r1.ok:
        lines.append("  结果：FAIL —— 交叉 IOC 限价未成交，模拟盘适配需排查")
        return "ORDER_FAIL", lines
    if not order_ok:
        lines.append(f"  结果：FAIL —— 开仓 {r1.filled_qty:g}@{r1.avg_price:g}，已平净，但 (a) 非交叉单异常")
        return "ORDER_FAIL", lines
    lines.append(f"  结果：PASS —— 开仓 {r1.filled_qty:g}@{r1.avg_price:g}，已 reduce-only 平净，当前持仓 0")
    return "ORDER_OK", lines


def main(argv: list[str] | None = None) -> int:
    ensure_utf8_stdout()
    ap = argparse.ArgumentParser(description="各交易所模拟盘联调探针（只打模拟盘，不碰实盘）")
    ap.add_argument("--exchanges", default="", help="逗号分隔，默认 TRADING_EXCHANGES 全部")
    ap.add_argument("--symbols", action="append", default=[],
                    help="覆盖测试合约，如 okx=BTC-USDT-SWAP,gate=BTC_USDT")
    ap.add_argument("--order", action="store_true", help="实际发一笔最小 IOC 限价开仓 + reduce-only 市价平仓")
    args = ap.parse_args(argv)

    exchanges = [x.strip().lower() for x in args.exchanges.split(",") if x.strip()] or list(settings.TRADING_EXCHANGES)
    overrides = _parse_overrides(args.symbols)
    print("=" * 100)
    print("模拟盘联调探针 | 仅连接各交易所模拟盘（testnet / demo），不会动实盘资金")
    print("模拟盘地址：" + " | ".join(f"{ex}→{settings.sandbox_base(ex) or '未配置'}" for ex in exchanges))
    print(f"下单测试：{'开启（最小数量开仓 + reduce-only 平仓）' if args.order else '关闭（只读检查；加 --order 才发单）'}")
    print("=" * 100)

    summary: list[tuple[str, str]] = []
    for ex in exchanges:
        sym = overrides.get(ex, DEFAULT_SYMBOLS.get(ex, "BTCUSDT"))
        print(f"\n[{ex.upper()}] 合约 {sym}")
        key, secret, pp = settings.api_credentials(ex, sandbox=True)
        need_pp = ex in settings.SANDBOX_HEADER_EXCHANGES
        if not key or not secret or (need_pp and not pp):
            need = f"{ex.upper()}_SANDBOX_API_KEY / {ex.upper()}_SANDBOX_API_SECRET"
            if need_pp:
                need += f" / {ex.upper()}_SANDBOX_API_PASSPHRASE"
            print(f"  跳过：.env 未填 {need}")
            summary.append((ex, "SKIP"))
            continue
        status, lines = probe_exchange(ex, sym, args.order)
        for ln in lines:
            print("  " + ln)
        summary.append((ex, status))

    print("\n" + "=" * 100)
    print("汇总：" + " | ".join(f"{ex}={st}" for ex, st in summary))
    print("说明：OK=只读全通 | WARN=只读通但有非关键项未取到 | FAIL=连通/规格/盘口失败 | "
          "ORDER_OK=含模拟下单往返成功 | ORDER_FAIL=下单/平仓异常 | SKIP=未填模拟盘密钥")
    bad = [ex for ex, st in summary if st in ("FAIL", "ORDER_FAIL")]
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
