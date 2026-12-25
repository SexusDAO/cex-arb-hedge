"""信号监听：拉聚合雷达 → 过滤 → 排序 →（可选）回调执行器。

过滤链（顺序即 dropped 计数口径）：
  1) 交易所白名单 / 剔现货腿   2) 成交额下限   3) APR 阈值
  4) 8h 归一化费率差下限        5) 信号时效      6) 充提锁死
  7) 组合身份去重（币种+多腿交易所/合约+空腿交易所/合约，保留最优；同币不同组合均保留，
     由策略层单仓约束防同币冲突）
"""
from __future__ import annotations

import argparse
import json
import time
import unicodedata
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterable

from config import settings
from signals.models import Opportunity, opportunity_identity
from signals.sources import SOURCE_CLASSES, SignalSource, SourceUnavailable


# ---------------------------------------------------------------- 输出工具
def dwidth(s: str) -> int:
    """终端显示宽度（中文/全角算 2 列）。"""
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in str(s))


def pad(s: str, width: int, align: str = "left") -> str:
    s = str(s)
    gap = max(0, width - dwidth(s))
    if align == "right":
        return " " * gap + s
    if align == "center":
        left = gap // 2
        return " " * left + s + " " * (gap - left)
    return s + " " * gap


def fmt_ts(ts: float | None) -> str:
    if not ts:
        return "—"
    dt = datetime.fromtimestamp(ts)
    mins = (dt - datetime.now()).total_seconds() / 60.0
    if mins < 0:
        return dt.strftime("%H:%M")
    if mins < 60:
        return f"{dt.strftime('%H:%M')}(+{mins:.0f}m)"
    if mins < 24 * 60:
        return f"{dt.strftime('%H:%M')}(+{mins / 60:.1f}h)"
    return dt.strftime("%m-%d %H:%M")


def render_table(headers: list[str], rows: list[list[str]], aligns: list[str] | None = None) -> str:
    widths = [dwidth(h) for h in headers]
    for r in rows:
        for i, cell in enumerate(r):
            widths[i] = max(widths[i], dwidth(cell))
    aligns = aligns or ["left"] * len(headers)
    top = "┌" + "┬".join("─" * (w + 2) for w in widths) + "┐"
    mid = "├" + "┼".join("─" * (w + 2) for w in widths) + "┤"
    bot = "└" + "┴".join("─" * (w + 2) for w in widths) + "┘"
    head = "│ " + " │ ".join(pad(h, widths[i], "center") for i, h in enumerate(headers)) + " │"
    lines = [top, head, mid]
    for r in rows:
        lines.append("│ " + " │ ".join(pad(c, widths[i], aligns[i]) for i, c in enumerate(r)) + " │")
    lines.append(bot)
    return "\n".join(lines)


def format_opportunities(opps: Iterable[Opportunity], fee_bps: dict[str, float] | None = None) -> str:
    fee_bps = fee_bps or settings.TAKER_FEE_BPS
    headers = ["#", "模式", "币种", "多头所", "费率/8h", "下次结算", "空头所", "费率/8h", "下次结算",
               "盘口价差", "APR", "已实现7d APR", "净APR(1d)", "充提"]
    rows: list[list[str]] = []
    for i, o in enumerate(opps, 1):
        rows.append([
            str(i),
            "价差" if o.mode == "price" else "资费",
            o.coin + ("⚠" if o.note.startswith("疑似") else ""),
            o.long.exchange,
            f"{o.long.rate_8h_pct:+.4f}%",
            fmt_ts(o.long.next_funding_ts),
            o.short.exchange,
            f"{o.short.rate_8h_pct:+.4f}%",
            fmt_ts(o.short.next_funding_ts),
            "—" if o.price_gap_pct is None else f"{o.price_gap_pct:+.3f}%",
            f"{o.apr_pct:,.0f}%",
            "—" if o.realized_7d_apr_pct is None else f"{o.realized_7d_apr_pct:,.0f}%",
            f"{o.net_apr_pct(fee_bps):,.0f}%",
            {"ok": "✓", "locked": "✗锁", "unknown": "?"}.get(o.transfer, o.transfer),
        ])
    aligns = ["right", "center", "left", "left", "right", "left", "left", "right", "left",
              "right", "right", "right", "right", "center"]
    return render_table(headers, rows, aligns)


# ---------------------------------------------------------------- 结果结构
@dataclass
class PollResult:
    opportunities: list[Opportunity] = field(default_factory=list)
    raw_count: int = 0
    dropped: Counter = field(default_factory=Counter)
    errors: list[str] = field(default_factory=list)
    elapsed_ms: float = 0.0
    ts: float = field(default_factory=lambda: time.time())
    source_meta: dict = field(default_factory=dict)

    @property
    def kept(self) -> int:
        return len(self.opportunities)

    def summary(self) -> str:
        drop_txt = "、".join(f"{k}:{v}" for k, v in self.dropped.most_common()) or "无"
        return (f"原始 {self.raw_count} 条 → 保留 {self.kept} 条 | 丢弃[{drop_txt}] | "
                f"耗时 {self.elapsed_ms:.0f}ms")


class SignalListener:
    def __init__(
        self,
        sources: list[SignalSource] | None = None,
        exchanges: list[str] | None = None,
        min_apr: float | None = None,
        min_vol_usd: float | None = None,
        min_gap_8h: float | None = None,
        require_transfer_ok: bool | None = None,
        fee_bps: dict[str, float] | None = None,
        top_n: int | None = None,
        max_age_s: float | None = None,
        unique_coin: bool | None = None,
        max_entry_cost_pct: float | None = None,
        suspect_gap_pct: float | None = None,
        drop_suspect: bool | None = None,
        min_realized_7d_apr_pct: float | None = None,
        avoid_fast_pay_leg: bool | None = None,
        price_require_positive_funding: bool | None = None,
        price_suspect_gap_pct: float | None = None,
        price_spread_haircut: float | None = None,
        price_score_horizon_h: float | None = None,
    ) -> None:
        self.sources = sources if sources is not None else [SOURCE_CLASSES["artemontools"]()]
        self.exchanges = set(exchanges or settings.TRADING_EXCHANGES)
        self.min_apr = settings.MIN_APR if min_apr is None else min_apr
        self.min_vol_usd = settings.MIN_VOL_USD if min_vol_usd is None else min_vol_usd
        self.min_gap_8h = settings.MIN_GAP_8H if min_gap_8h is None else min_gap_8h
        self.require_transfer_ok = settings.REQUIRE_TRANSFER_OK if require_transfer_ok is None else require_transfer_ok
        self.fee_bps = fee_bps or settings.TAKER_FEE_BPS
        self.top_n = settings.TOP_N if top_n is None else top_n
        self.max_age_s = settings.SIGNAL_MAX_AGE_S if max_age_s is None else max_age_s
        # 兼容旧参数保留；去重已改为按组合身份（同币不同组合均保留）
        self.unique_coin = settings.UNIQUE_COIN if unique_coin is None else unique_coin
        self.max_entry_cost_pct = settings.MAX_ENTRY_COST_PCT if max_entry_cost_pct is None else max_entry_cost_pct
        self.suspect_gap_pct = settings.SUSPECT_GAP_PCT if suspect_gap_pct is None else suspect_gap_pct
        self.drop_suspect = settings.DROP_SUSPECT if drop_suspect is None else drop_suspect
        self.min_realized_7d_apr_pct = (settings.MIN_REALIZED_7D_APR_PCT
                                        if min_realized_7d_apr_pct is None else min_realized_7d_apr_pct)
        self.avoid_fast_pay_leg = (settings.AVOID_FAST_PAY_LEG
                                   if avoid_fast_pay_leg is None else avoid_fast_pay_leg)
        self.price_require_positive_funding = (
            settings.PRICE_REQUIRE_POSITIVE_FUNDING if price_require_positive_funding is None
            else bool(price_require_positive_funding))
        self.price_suspect_gap_pct = (settings.PRICE_SUSPECT_GAP_PCT
                                      if price_suspect_gap_pct is None else float(price_suspect_gap_pct))
        self.price_spread_haircut = (settings.PRICE_SPREAD_HAIRCUT if price_spread_haircut is None
                                     else float(price_spread_haircut))
        self.price_spread_haircut = max(0.0, min(1.0, self.price_spread_haircut))
        self.price_score_horizon_h = (settings.ROTATE_HORIZON_H if price_score_horizon_h is None
                                      else float(price_score_horizon_h))

    def _price_score(self, o: Opportunity) -> float:
        # 价差模式严格按接口价差排名（价差最大优先）去重/排序；
        # 资费正负与收敛收益统一交给策略按年化净收益比较，不在这里预筛
        return float(o.price_gap_pct or 0.0)

    # ---------------- 过滤 ----------------
    def filter(self, opps: list[Opportunity]) -> tuple[list[Opportunity], Counter]:
        dropped: Counter = Counter()
        best: dict[tuple[str, frozenset], tuple[float, Opportunity]] = {}

        for o in opps:
            legs = (o.long, o.short)
            if o.long.exchange == o.short.exchange:
                dropped["同一交易所"] += 1
                continue
            if any(l.is_spot or l.exchange not in self.exchanges for l in legs):
                dropped["非白名单/现货腿"] += 1
                continue
            vols = [l.volume_usd for l in legs]
            if any(v is not None and v < self.min_vol_usd for v in vols):
                dropped["成交额不足"] += 1
                continue

            if o.mode == "funding":
                if o.apr_pct < self.min_apr:
                    dropped["APR不足"] += 1
                    continue
                if o.gap_8h_pct < self.min_gap_8h:
                    dropped["费率差不足"] += 1
                    continue
                # 实收历史过滤：避免把一次性飙升当成稳定收益（无历史数据时不拦）
                if (self.min_realized_7d_apr_pct > 0 and o.realized_7d_apr_pct is not None
                        and o.realized_7d_apr_pct < self.min_realized_7d_apr_pct):
                    dropped["已实现资费不足"] += 1
                    continue
                # 付费腿结算快于收款腿（如 1h 付、8h 收）：费率一翻会先持续失血
                if self.avoid_fast_pay_leg and o.fast_pay_leg:
                    dropped["付费腿结算过快"] += 1
                    continue
                score = o.apr_pct
            else:
                if o.price_gap_pct is None or o.price_gap_pct <= 0:
                    dropped["价差无空间"] += 1
                    continue
                # 兼容旧硬门槛：仅当显式开启时才要求正资费，且在同币去重前过滤
                if self.price_require_positive_funding and o.gap_8h_pct <= 0:
                    dropped["价差无正向资费"] += 1
                    continue
                score = self._price_score(o)

            if o.age_s > self.max_age_s:
                dropped["信号过期"] += 1
                continue
            if o.transfer == "locked":
                dropped["充提锁死"] += 1
                continue
            if o.transfer == "unknown" and self.require_transfer_ok:
                dropped["充提未知"] += 1
                continue
            # 可选基差风险上限：只做负价差初筛（默认 0 不启用），不把价差当已实现成本扣减
            if (self.max_entry_cost_pct > 0 and o.price_gap_pct is not None
                    and o.price_gap_pct < -self.max_entry_cost_pct):
                dropped["基差负偏离过大"] += 1
                continue
            # 两条腿盘口差太多，多半是同名不同标的（假机会），至少标出来；
            # 资费模式价差是噪音（2%），价差模式价差是信号（单独更高阈值，如 10%）
            suspect_limit = (self.suspect_gap_pct if o.mode == "funding"
                             else self.price_suspect_gap_pct)
            if o.price_gap_pct is not None and abs(o.price_gap_pct) > suspect_limit:
                if self.drop_suspect:
                    dropped["疑似同名不同标的"] += 1
                    continue
                o.note = f"疑似同名不同标的（价差 {o.price_gap_pct:+.2f}%）"

            # 组合身份去重：同币不同交易所/方向/合约组合均保留并参与竞争，
            # 仅同一模式下的完全相同组合保留得分最高的一条；同币冲突由策略层单仓约束
            sig = (o.mode, *opportunity_identity(o))
            prev = best.get(sig)
            if prev is not None:
                dropped["重复"] += 1
                if score <= prev[0]:
                    continue
            best[sig] = (score, o)

        result = [o for _, o in best.values()]
        result.sort(key=lambda x: (x.apr_pct if x.mode == "funding" else self._price_score(x)), reverse=True)
        return result, dropped

    # ---------------- 拉取 ----------------
    def _fetch_mode(self, mode: str, pages: int, res: PollResult) -> list[Opportunity]:
        raw: list[Opportunity] = []
        for src in self.sources:
            try:
                got = src.fetch(mode=mode, min_apr=self.min_apr if mode == "funding" else 0.0, pages=pages)
                raw.extend(got)
                res.source_meta[src.name] = getattr(src, "last_meta", {}) or {}
            except SourceUnavailable as exc:
                res.errors.append(f"{src.name}: {exc}")
            except Exception as exc:  # noqa: BLE001
                res.errors.append(f"{src.name}: 未预期错误 {type(exc).__name__}: {exc}")
        return raw

    def _poll(self, modes: list[str], pages: int) -> PollResult:
        t0 = time.perf_counter()
        res = PollResult()
        raw: list[Opportunity] = []
        for mode in modes:
            raw.extend(self._fetch_mode(mode, pages, res))
        res.raw_count = len(raw)

        # 充提状态（能取到就标注，取不到维持 unknown）
        for src in self.sources:
            fn = getattr(src, "transfer_status", None)
            if not callable(fn) or not raw:
                continue
            try:
                status = fn([o.key for o in raw])
                for o in raw:
                    if o.source == src.name and o.key in status:
                        o.transfer = status[o.key]
            except Exception as exc:  # noqa: BLE001
                res.errors.append(f"{src.name}: 充提状态查询失败 {exc}")

        res.opportunities, res.dropped = self.filter(raw)
        res.elapsed_ms = (time.perf_counter() - t0) * 1000.0
        res.ts = time.time()
        return res

    def poll(self, mode: str = "funding", pages: int = 1) -> PollResult:
        return self._poll([mode], pages)

    def poll_all(self, pages: int = 1) -> PollResult:
        """同时拉资费模式和价差模式，合并过滤（同币不同组合均保留，仅同一组合去重）。"""
        return self._poll(["funding", "price"], pages)

    # ---------------- 循环 ----------------
    def watch(
        self,
        mode: str = "funding",
        interval: float | None = None,
        iterations: int | None = None,
        on_signal: Callable[[Opportunity], None] | None = None,
    ) -> None:
        interval = settings.POLL_INTERVAL if interval is None else interval
        n = 0
        while iterations is None or n < iterations:
            n += 1
            res = self.poll(mode=mode)
            print(f"\n[{datetime.now():%H:%M:%S}] 第 {n} 轮 | {res.summary()}")
            for err in res.errors:
                print(f"  ! {err}")
            if res.opportunities:
                print(format_opportunities(res.opportunities[: self.top_n], self.fee_bps))
                if on_signal:
                    for o in res.opportunities[: self.top_n]:
                        on_signal(o)
            else:
                print("  本轮无满足条件的机会")
            if iterations is not None and n >= iterations:
                break
            time.sleep(interval)


def _main() -> None:
    from config.console import ensure_utf8_stdout
    ensure_utf8_stdout()
    ap = argparse.ArgumentParser(description="CEX 跨所套利信号监听")
    ap.add_argument("--mode", default="funding", choices=["funding", "price"])
    ap.add_argument("--min-apr", type=float, default=settings.MIN_APR)
    ap.add_argument("--pages", type=int, default=1)
    ap.add_argument("--interval", type=float, default=settings.POLL_INTERVAL)
    ap.add_argument("--iterations", type=int, default=1)
    ap.add_argument("--top", type=int, default=settings.TOP_N)
    ap.add_argument("--require-transfer-ok", action="store_true")
    ap.add_argument("--all-pairs", action="store_true", help="同一币种保留所有交易所组合")
    ap.add_argument("--max-entry-cost", type=float, default=settings.MAX_ENTRY_COST_PCT,
                    help="负基差风险上限 %%（仅初筛、不扣成本；0=不限制）")
    ap.add_argument("--json-out", default="")
    args = ap.parse_args()

    listener = SignalListener(
        min_apr=args.min_apr,
        top_n=args.top,
        require_transfer_ok=args.require_transfer_ok,
        unique_coin=not args.all_pairs,
        max_entry_cost_pct=args.max_entry_cost,
    )
    res = listener.poll(mode=args.mode, pages=args.pages)
    print(res.summary())
    for err in res.errors:
        print(f"  ! {err}")
    if res.opportunities:
        print(format_opportunities(res.opportunities[: args.top], listener.fee_bps))
    if args.json_out:
        payload = [
            {
                "coin": o.coin,
                "long": o.long.exchange,
                "long_symbol": o.long.symbol,
                "long_rate_8h": round(o.long.rate_8h_pct, 6),
                "short": o.short.exchange,
                "short_symbol": o.short.symbol,
                "short_rate_8h": round(o.short.rate_8h_pct, 6),
                "gap_8h": round(o.gap_8h_pct, 6),
                "apr": round(o.apr_pct, 2),
                "net_apr_1d": round(o.net_apr_pct(listener.fee_bps), 2),
                "realized_24h": o.realized_24h_pct,
                "realized_7d": o.realized_7d_pct,
                "realized_7d_apr": (None if o.realized_7d_apr_pct is None
                                    else round(o.realized_7d_apr_pct, 2)),
                "payback_h": o.payback_h,
                "price_gap": o.price_gap_pct,
                "transfer": o.transfer,
                "key": o.key,
            }
            for o in res.opportunities
        ]
        Path(args.json_out).write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"已写入 {args.json_out}")


if __name__ == "__main__":
    _main()
