"""第一步验证：从聚合雷达秒级拉取全网极端跨所套利机会。

用法：
    python test_signal_fetch.py                      # funding 模式，APR>=200
    python test_signal_fetch.py --mode price --top 20
    python test_signal_fetch.py --min-apr 500 --pages 2

不涉及任何下单、不调用任何需要 API Key 的接口。
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from signals.listener import SignalListener, format_opportunities, fmt_ts
from signals.sources import ArtemonSource, SourceUnavailable


def show_raw_extremes(source: ArtemonSource, mode: str, top: int = 8) -> None:
    """不过白名单，直接看全网最极端的几条，用来证明抓的是真实市场。"""
    rows = source.fetch(mode=mode, min_apr=0.0, pages=1)
    rows.sort(key=lambda o: (o.apr_pct if mode == "funding" else (o.price_gap_pct or 0)), reverse=True)
    print(f"\n— 全网极端 Top{top}（不限交易所，仅看原始数据）—")
    for i, o in enumerate(rows[:top], 1):
        metric = f"APR {o.apr_pct:>9,.0f}%" if mode == "funding" else f"价差 {o.price_gap_pct:>+7.2f}%"
        print(f"  {i:>2}. {o.coin:<8} 买/多 {o.long.exchange:<9}{o.long.symbol:<14} "
              f"卖/空 {o.short.exchange:<9}{o.short.symbol:<14} {metric}")


def main() -> int:
    ensure_utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="funding", choices=["funding", "price"])
    ap.add_argument("--min-apr", type=float, default=settings.MIN_APR)
    ap.add_argument("--pages", type=int, default=1)
    ap.add_argument("--top", type=int, default=settings.TOP_N)
    ap.add_argument("--source", default="artemontools")
    ap.add_argument("--all-pairs", action="store_true", help="同一币种保留所有交易所组合")
    args = ap.parse_args()

    print("=" * 100)
    print(f"CEX 跨所套利 · 信号抓取测试   {datetime.now():%Y-%m-%d %H:%M:%S}")
    print(f"代理 {settings.PROXY_URL or '（未配置，直连）'} | 白名单 {','.join(settings.TRADING_EXCHANGES)} "
          f"| 阈值 APR>{args.min_apr:.0f}% | 模式 {args.mode}")
    print("=" * 100)

    # 1) 连通性
    print("\n[1/4] 源连通性 …")
    src = ArtemonSource()
    t0 = time.perf_counter()
    ok, msg = src.health()
    dt = (time.perf_counter() - t0) * 1000
    print(f"      {src.name:<14} {'OK ' if ok else 'FAIL'} {msg}  ({dt:.0f}ms, 总机会 {src.last_meta.get('total')})")
    if not ok:
        print("      源不可用，检查代理 7890 是否在跑 / 站点是否改版")
        return 2

    # 2) 带过滤拉取
    print(f"\n[2/4] 抓取 {args.mode} 机会（页数 {args.pages}，服务端已按 APR>={args.min_apr:.0f} 预筛）…")
    listener = SignalListener(sources=[src], min_apr=args.min_apr, top_n=args.top,
                              unique_coin=not args.all_pairs)
    res = listener.poll(mode=args.mode, pages=args.pages)
    print(f"      原始 {res.raw_count} 条；过滤后 {res.kept} 条；耗时 {res.elapsed_ms:.0f}ms")
    if res.dropped:
        print("      丢弃明细：" + "、".join(f"{k} {v}" for k, v in res.dropped.most_common()))
    for err in res.errors:
        print(f"      ! {err}")

    # 3) 输出
    print(f"\n[3/4] 扣费后最优 Top{args.top}（费率已统一折算 8h 基准；净APR按 4 笔 Taker + 持有 1 天摊销）")
    if res.opportunities:
        print(format_opportunities(res.opportunities[: args.top], listener.fee_bps))
        coins = {o.coin for o in res.opportunities}
        watch = [c for c in ("BTW", "FET", "INIT", "NVD") if c in coins]
        print(f"\n      命中关注币种：{', '.join(watch) if watch else '（本轮未出现在前 N）'}")
        legs = sorted({f"{o.long.exchange}/{o.short.exchange}" for o in res.opportunities})
        print(f"      交易所组合：{', '.join(legs)}")
        best = res.opportunities[0]
        print(f"      最佳机会：{best.coin} 多{best.long.exchange}({best.long.rate_8h_pct:+.4f}%/8h) vs "
              f"空{best.short.exchange}({best.short.rate_8h_pct:+.4f}%/8h) → APR {best.apr_pct:,.0f}%，"
              f"下次结算 {fmt_ts(best.short.next_funding_ts)}")
    else:
        print("      本轮无满足条件的机会（可降 --min-apr 或放宽白名单）")

    if args.mode == "funding":
        show_raw_extremes(src, args.mode)

    # 4) 落盘
    out_dir = Path(settings.DATA_DIR)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    payload = {
        "ts": datetime.now().isoformat(timespec="seconds"),
        "mode": args.mode,
        "whitelist": settings.TRADING_EXCHANGES,
        "min_apr": args.min_apr,
        "raw_count": res.raw_count,
        "kept": res.kept,
        "dropped": dict(res.dropped),
        "items": [
            {
                "coin": o.coin,
                "long": {"exchange": o.long.exchange, "symbol": o.long.symbol,
                         "rate_8h": round(o.long.rate_8h_pct, 6),
                         "next": o.long.next_funding_ts},
                "short": {"exchange": o.short.exchange, "symbol": o.short.symbol,
                          "rate_8h": round(o.short.rate_8h_pct, 6),
                          "next": o.short.next_funding_ts},
                "gap_8h": round(o.gap_8h_pct, 6),
                "apr": round(o.apr_pct, 2),
                "net_apr_1d": round(o.net_apr_pct(listener.fee_bps), 2),
                "price_gap": o.price_gap_pct,
                "transfer": o.transfer,
                "key": o.key,
            }
            for o in res.opportunities[: args.top]
        ],
    }
    path = out_dir / f"signals_{args.mode}_{stamp}.json"
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[4/4] 快照已保存 -> {path}")
    print("=" * 100)
    return 0 if res.kept else 1


if __name__ == "__main__":
    raise SystemExit(main())
