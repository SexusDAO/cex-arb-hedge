"""24 小时资费套利引擎：信号 → 决策 → 原子执行 → 持仓盯市 → 轮换 / 退出。

每轮（默认 60 秒）：
  1. 拉信号：listener 过滤链 → 候选机会
  2. 持仓盯市：按币查实时双边报价（不受入场阈值影响），更新持仓 gap / APR / 预估资费
  3. policy.decide()：OPEN / HOLD / CLOSE（优势消失）/ ROTATE（更优机会）
  4. executor 执行：OPEN → execute()；CLOSE → close_position()；ROTATE → 先平后开
  5. 状态落盘 data/state.json，日志写 logs/engine_YYYYMMDD.log

安全闸：
  - 默认 DRY_RUN=true 全纸面（PaperClient）
  - 任何操作出现裸仓（NAKED / CLOSE_NAKED）→ 立即停机并落盘 halted，需人工 --clear-halt
  - 单日开仓上限、平仓后冷却、最短持有、退出确认轮数、疑似假机会禁开
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

from config import settings
from config.console import ensure_utf8_stdout
from core.policy import RotationPolicy, oneway_fee_pct
from core.state import Position, StateStore
from executor.atomic_order import (CLOSE_NAKED, NAKED, AtomicHedgeExecutor, CloseReport, HedgeReport)
from executor.clients import build_clients, describe
from signals.listener import SignalListener, format_opportunities
from signals.models import Opportunity, match_pair_quote


class ArbEngine:
    def __init__(
        self,
        listener: SignalListener,
        executor: AtomicHedgeExecutor,
        clients: dict,
        store: StateStore,
        policy: RotationPolicy | None = None,
        *,
        source=None,
        now_fn=time.time,
        log_fn=print,
        log_file: str | Path | None = None,
        pages: int | None = None,
    ) -> None:
        self.listener = listener
        self.executor = executor
        self.clients = {k.lower(): v for k, v in clients.items()}
        self.store = store
        self.policy = policy or RotationPolicy(fee_bps=listener.fee_bps)
        self.source = source if source is not None else (listener.sources[0] if listener.sources else None)
        self._now = now_fn
        self._print = log_fn
        self.log_file = Path(log_file) if log_file else None
        self.pages = settings.PAGES if pages is None else int(pages)

    # ------------------------------------------------------------------ 日志
    def _log(self, msg: str = "") -> None:
        line = f"[{datetime.now():%H:%M:%S}] {msg}" if msg else ""
        try:
            self._print(line)
        except Exception:  # noqa: BLE001
            pass
        if self.log_file:
            try:
                self.log_file.parent.mkdir(parents=True, exist_ok=True)
                with self.log_file.open("a", encoding="utf-8") as fh:
                    fh.write(line + "\n")
            except Exception:  # noqa: BLE001
                pass

    def _sync_mark(self, exchange: str, symbol: str, price: float | None) -> None:
        """纸面客户端同步标记价（真实客户端没有 set_price，自动跳过）。"""
        client = self.clients.get(exchange.lower())
        setter = getattr(client, "set_price", None)
        if setter is None or not price:
            return
        try:
            setter(float(price), symbol=symbol)
        except TypeError:
            setter(float(price))

    # ------------------------------------------------------------------ 单轮
    def run_once(self) -> dict:
        now = self._now()
        if self.store.halted:
            self._log(f"[已停机] {self.store.halt_reason or '需人工处理'}（排查后加 --clear-halt 恢复）")
            return {"ts": now, "halted": True, "actions": [], "reports": [], "kept": 0}

        # ---------- 1. 拉信号 ----------
        res = self.listener.poll(mode="funding", pages=self.pages)
        self._log(f"信号：{res.summary()}")
        for err in res.errors:
            self._log(f"  ! {err}")
        if res.opportunities:
            self._log(format_opportunities(res.opportunities[: min(5, len(res.opportunities))], self.listener.fee_bps))

        # ---------- 2. 持仓盯市 ----------
        self._refresh_positions(now)

        # ---------- 3. 决策 ----------
        positions = list(self.store.positions)
        actions = self.policy.decide(positions=positions, opps=res.opportunities, store=self.store, now=now)

        # ---------- 4. 执行 ----------
        reports: list = []
        for act in actions:
            if act.type in ("HOLD", "NONE"):
                prefix = f"{act.coin} " if act.coin else ""
                self._log(f"决策 {act.type}：{prefix}{act.reason}")
                continue
            self._log(f"决策 {act.type}：{act.reason}")
            if act.type == "OPEN" and act.candidate is not None:
                reports.append(self._open(act.candidate, now))
            elif act.type == "CLOSE":
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    reports.append(self._close(pos, now, act.reason))
            elif act.type == "ROTATE" and act.candidate is not None:
                pos = self.store.get_position(act.position_id)
                if pos is not None:
                    rep_close = self._close(pos, now, act.reason)
                    reports.append(rep_close)
                    if not self.store.halted and rep_close.closed:
                        rep_open = self._open(act.candidate, now)
                        reports.append(rep_open)
                        if rep_open.ok:
                            self.store.bump("rotations", now)
            self.store.save()
            if self.store.halted:
                break

        self.store.save()
        self._log_status(now)
        return {"ts": now, "halted": self.store.halted, "actions": actions,
                "reports": reports, "kept": res.kept}

    # ------------------------------------------------------------------ 盯市
    def _refresh_positions(self, now: float) -> None:
        positions = [p for p in self.store.positions if p.status == "OPEN"]
        if not positions:
            return
        fetcher = getattr(self.source, "fetch_pair_quotes", None)
        if fetcher is None:
            self._log("  ! 当前信号源不支持 fetch_pair_quotes，持仓无法盯市（本轮跳过仓位决策）")
            for pos in positions:
                pos.last_quote_ts = 0.0
            return
        coins = sorted({p.coin for p in positions})
        try:
            quotes = fetcher(coins)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ! 持仓报价拉取失败：{exc}（本轮跳过仓位决策）")
            for pos in positions:
                pos.last_quote_ts = 0.0
            return

        for pos in positions:
            pq = match_pair_quote(quotes.get(pos.coin) or [], pos.long_exchange, pos.short_exchange)
            if pq is None:
                self._log(f"  ! {pos.coin} 未取到 {pos.long_exchange}/{pos.short_exchange} 的实时报价，本轮跳过该仓位")
                pos.last_quote_ts = 0.0
                continue
            ll = pq.legs[pos.long_exchange.lower()]
            sl = pq.legs[pos.short_exchange.lower()]
            gap = sl.rate_8h_pct - ll.rate_8h_pct
            apr = gap * 3.0 * 365.0

            # 用上一轮的费率差累计本段间隔的预估资费（模拟实收）
            prev_ts = pos.funding_accrued_until or pos.entry_ts
            dt_h = min(max(0.0, now - prev_ts) / 3600.0, 24.0)   # 超过 24h 视为休眠，不补记
            if dt_h > 0:
                pos.funding_est_usd += (pos.last_gap_8h_pct / 100.0) * pos.notional_usd * dt_h / 8.0
            pos.funding_accrued_until = now
            pos.last_gap_8h_pct = gap
            pos.last_apr_pct = apr
            pos.last_quote_ts = now
            pos.low_apr_streak = pos.low_apr_streak + 1 if apr < self.policy.exit_min_apr else 0

            if ll.price:
                self._sync_mark(pos.long_exchange, pos.long_symbol, ll.price)
            if sl.price:
                self._sync_mark(pos.short_exchange, pos.short_symbol, sl.price)
            self._log(
                f"盯市 {pos.coin}：gap {gap:+.4f}%/8h → APR {apr:,.0f}% | "
                f"多@{pos.long_exchange} {ll.price}（{ll.rate_8h_pct:+.4f}%/8h） "
                f"空@{pos.short_exchange} {sl.price}（{sl.rate_8h_pct:+.4f}%/8h） | "
                f"累计预估资费 ${pos.funding_est_usd:+.4f}"
            )

    # ------------------------------------------------------------------ 开仓
    def _open(self, cand: Opportunity, now: float) -> HedgeReport:
        lx, sx = cand.long.exchange.lower(), cand.short.exchange.lower()
        self._sync_mark(lx, cand.long.symbol, cand.long.price)
        self._sync_mark(sx, cand.short.symbol, cand.short.price)
        self._log(
            f"→ 开仓 {cand.coin}：多 {lx} {cand.long.symbol} @{cand.long.price}（{cand.long.rate_8h_pct:+.4f}%/8h） / "
            f"空 {sx} {cand.short.symbol} @{cand.short.price}（{cand.short.rate_8h_pct:+.4f}%/8h） | "
            f"费率差 {cand.gap_8h_pct:+.4f}%/8h APR {cand.apr_pct:,.0f}% | 规模 ${settings.ORDER_SIZE_USD:g}"
        )
        report = self.executor.execute(
            cand.coin, lx, sx, settings.ORDER_SIZE_USD,
            symbol_map={lx: cand.long.symbol, sx: cand.short.symbol},
            price_map={lx: cand.long.price, sx: cand.short.price},
            mult_map={lx: cand.long.mult, sx: cand.short.mult},
        )
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.ok:
            qty_long_n = abs(self.clients[lx].position_qty(cand.long.symbol))
            qty_short_n = abs(self.clients[sx].position_qty(cand.short.symbol))
            px_l = (report.long_result.avg_price if report.long_result and report.long_result.avg_price
                    else cand.long.price) or 0.0
            px_s = (report.short_result.avg_price if report.short_result and report.short_result.avg_price
                    else cand.short.price) or 0.0
            base_qty = min(qty_long_n * (cand.long.mult or 1.0), qty_short_n * (cand.short.mult or 1.0))
            notional = (qty_long_n * px_l + qty_short_n * px_s) / 2.0
            fee_pct = oneway_fee_pct(lx, sx, self.listener.fee_bps)
            pos = Position(
                id=f"pos-{cand.coin}-{int(now)}",
                coin=cand.coin.upper(),
                long_exchange=lx, long_symbol=cand.long.symbol,
                short_exchange=sx, short_symbol=cand.short.symbol,
                qty=base_qty, qty_long=qty_long_n, qty_short=qty_short_n,
                notional_usd=notional, entry_ts=now,
                entry_price_long=px_l, entry_price_short=px_s,
                entry_gap_8h_pct=cand.gap_8h_pct, entry_apr_pct=cand.apr_pct,
                entry_price_gap_pct=cand.price_gap_pct,
                entry_fee_usd=notional * fee_pct / 100.0,
                last_gap_8h_pct=cand.gap_8h_pct, last_apr_pct=cand.apr_pct,
                last_quote_ts=now, funding_accrued_until=now,
            )
            self.store.add_position(pos)
            self.store.bump("opens", now)
            self._log(f"  ✓ 已建仓 {pos.coin} 币本位 qty={base_qty:g} notional≈${notional:.2f} "
                      f"入场费≈${pos.entry_fee_usd:.3f}（预估）")
            return report

        if report.state == NAKED:
            self.store.halt(f"开仓 {cand.coin} 出现裸仓：{report.detail}")
            self._log("  ❗出现裸仓，引擎停机，需人工处理")
            return report

        self.store.set_cooldown(cand.coin, settings.OPEN_FAIL_COOLDOWN_MIN, now)
        self._log(f"  ✗ 未建仓（{report.state}），{cand.coin} 冷却 {settings.OPEN_FAIL_COOLDOWN_MIN:g} 分钟")
        return report

    # ------------------------------------------------------------------ 平仓
    def _close(self, pos: Position, now: float, reason: str) -> CloseReport:
        self._log(
            f"→ 平仓 {pos.coin}：多 {pos.long_exchange} {pos.long_symbol} / "
            f"空 {pos.short_exchange} {pos.short_symbol} | 原因：{reason}"
        )
        report = self.executor.close_position(
            pos.coin, pos.long_exchange, pos.long_symbol, pos.short_exchange, pos.short_symbol
        )
        self._log("  " + report.summary().replace("\n", "\n  "))

        if report.closed:
            self._realize(pos, report, now, reason)
            self.store.remove_position(pos.id)
            self.store.set_cooldown(pos.coin, settings.COOLDOWN_MIN, now)
            self.store.bump("closes", now)
            self._log(f"  ✓ {pos.coin} 已平仓，冷却 {settings.COOLDOWN_MIN:g} 分钟")
        elif report.state == CLOSE_NAKED:
            pos.status = "CLOSE_NAKED"
            pos.note = f"平仓残余 多 {report.residual_long:+g} / 空 {report.residual_short:+g}"
            self.store.halt(f"{pos.coin} 平仓未完成：{report.detail}")
            self._log("  ❗平仓未完成有残余仓位，引擎停机，需人工处理")
        else:
            self._log(f"  ✗ 平仓未执行（{report.state}）：{report.detail}")
        return report

    def _realize(self, pos: Position, report: CloseReport, now: float, reason: str) -> None:
        ql = pos.qty_long or abs(pos.qty)
        qs = pos.qty_short or abs(pos.qty)
        exit_l = (report.long_close.avg_price if report.long_close and report.long_close.avg_price
                  else pos.entry_price_long)
        exit_s = (report.short_close.avg_price if report.short_close and report.short_close.avg_price
                  else pos.entry_price_short)
        price_pnl = (exit_l - pos.entry_price_long) * ql + (pos.entry_price_short - exit_s) * qs
        exit_notional = (ql * exit_l + qs * exit_s) / 2.0
        exit_fee = exit_notional * oneway_fee_pct(pos.long_exchange, pos.short_exchange, self.listener.fee_bps) / 100.0
        fee_total = pos.entry_fee_usd + exit_fee
        total = price_pnl - fee_total + pos.funding_est_usd
        trade = {
            "id": pos.id,
            "coin": pos.coin,
            "long_exchange": pos.long_exchange,
            "short_exchange": pos.short_exchange,
            "opened_at": round(pos.entry_ts, 1),
            "closed_at": round(now, 1),
            "held_min": round((now - pos.entry_ts) / 60.0, 2),
            "entry_gap_8h_pct": round(pos.entry_gap_8h_pct, 5),
            "last_gap_8h_pct": round(pos.last_gap_8h_pct, 5),
            "entry_apr_pct": round(pos.entry_apr_pct, 1),
            "live_apr_pct": round(pos.last_apr_pct, 1),
            "entry_price_long": pos.entry_price_long,
            "exit_price_long": exit_l,
            "entry_price_short": pos.entry_price_short,
            "exit_price_short": exit_s,
            "price_pnl_usd": round(price_pnl, 5),
            "fee_usd": round(fee_total, 5),
            "funding_est_usd": round(pos.funding_est_usd, 5),
            "total_est_usd": round(total, 5),
            "reason": reason,
        }
        self.store.record_trade(trade)
        self._log(
            f"  $ 已实现（预估）{pos.coin}：价差 {price_pnl:+.4f} + 资费 {pos.funding_est_usd:+.4f} "
            f"− 手续费 {fee_total:.4f} = {total:+.4f} USD | 持有 {(now - pos.entry_ts) / 60.0:.1f} 分钟"
        )

    # ------------------------------------------------------------------ 状态
    def _log_status(self, now: float) -> None:
        extra = f" | 停机：{self.store.halt_reason}" if self.store.halted else ""
        self._log(
            f"状态：持仓 {len(self.store.positions)} | 今日开仓 {self.store.opens_today(now)}/{self.policy.max_opens_per_day}"
            f" | 已平仓 {len(self.store.trades)} 笔 | 累计预估 {self.store.realized_usd:+.4f} USD"
            f"（资费 {self.store.funding_usd:+.4f}）{extra}"
        )

    # ------------------------------------------------------------------ 常驻
    def run_forever(self, iterations: int | None = None, interval: float | None = None) -> None:
        interval = settings.POLL_INTERVAL if interval is None else float(interval)
        n = 0
        while iterations is None or n < iterations:
            n += 1
            self._log(f"===== 第 {n} 轮 =====")
            out = self.run_once()
            if out.get("halted"):
                self._log("引擎已停机：人工排查后加 --clear-halt 再启动")
                break
            if iterations is not None and n >= iterations:
                break
            time.sleep(interval)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="CEX 跨所资费套利 24/7 引擎（默认 DRY_RUN 纸面）")
    ap.add_argument("--iterations", type=int, default=0, help="运行轮数，0=常驻")
    ap.add_argument("--interval", type=float, default=settings.POLL_INTERVAL, help="轮询间隔秒")
    ap.add_argument("--pages", type=int, default=settings.PAGES, help="每轮信号拉取页数")
    ap.add_argument("--min-apr", type=float, default=None, help="覆盖 MIN_APR")
    ap.add_argument("--max-positions", type=int, default=None, help="覆盖 MAX_POSITIONS")
    ap.add_argument("--exit-min-apr", type=float, default=None, help="覆盖 EXIT_MIN_APR")
    ap.add_argument("--state", default="", help="状态文件路径（默认 data/state.json）")
    ap.add_argument("--reset-state", action="store_true", help="启动前清空状态文件（仅纸面用）")
    ap.add_argument("--clear-halt", action="store_true", help="清除停机标志后启动")
    ap.add_argument("--no-log-file", action="store_true", help="不写 logs/engine_*.log")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    ensure_utf8_stdout()
    args = _parse_args(argv)
    state_path = Path(args.state) if args.state else settings.DATA_DIR / "state.json"
    if args.reset_state and state_path.exists():
        state_path.unlink()

    store = StateStore(state_path)
    if args.clear_halt:
        store.clear_halt()
        store.save()

    listener = SignalListener(min_apr=args.min_apr)
    clients = build_clients()
    executor = AtomicHedgeExecutor(clients)
    policy = RotationPolicy(fee_bps=listener.fee_bps, max_positions=args.max_positions,
                            exit_min_apr=args.exit_min_apr)
    log_file = None if args.no_log_file else settings.LOG_DIR / f"engine_{datetime.now():%Y%m%d}.log"
    engine = ArbEngine(listener, executor, clients, store, policy,
                       log_fn=print, log_file=log_file, pages=args.pages)

    live = any(c.live for c in clients.values())
    print("=" * 100)
    print(f"CEX 跨所资费套利引擎  {datetime.now():%Y-%m-%d %H:%M:%S}  |  "
          f"{'真实下单 LIVE' if live else '纸面 DRY_RUN（不碰真钱）'}")
    print(f"客户端：{describe(clients)} | 交易所：{','.join(settings.TRADING_EXCHANGES)}")
    print(f"入场：APR≥{listener.min_apr:.0f}% 成交额≥${listener.min_vol_usd:,.0f} 费率差≥{listener.min_gap_8h:g}%/8h")
    print(f"退出：APR<{policy.exit_min_apr:g}%×{policy.exit_confirm_cycles}轮确认 | "
          f"轮换：{policy.horizon_h:g}h 多赚 > 成本×{policy.cost_mult:g} | "
          f"最短持有 {policy.min_hold_min:g}min | 最多持仓 {policy.max_positions} | "
          f"单日开仓上限 {policy.max_opens_per_day}")
    print(f"下单规模 ${settings.ORDER_SIZE_USD:g} | 状态文件 {store.path} | 间隔 {args.interval:g}s")
    print("=" * 100)
    if store.halted:
        engine._log(f"[已停机] {store.halt_reason} —— 排查后加 --clear-halt 恢复")

    try:
        engine.run_forever(iterations=args.iterations or None, interval=args.interval)
    except KeyboardInterrupt:
        engine._log("收到 Ctrl+C，保存状态退出")
    finally:
        store.save()
    return 0


if __name__ == "__main__":
    sys.exit(main())
