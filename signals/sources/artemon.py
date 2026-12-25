"""ArtemonTools 公开数据接口适配器。

实测（2026-12-25，走本地代理）：
  GET https://artemontools.com/api/opportunities?mode=funding&ex=binance,bybit&page=1&f={...}
    -> {"rows": [...50 条...], "total": 3285, "ts": ..., "mode": "funding"}
  GET https://artemontools.com/api/exchanges  -> 交易所元数据（含 maker/taker 费率）
  GET https://artemontools.com/api/networks_multi?keys=a|b -> 充提网络（匿名访问常返回空 {}）

单行结构（两个腿 a / b）：
  {"c":"BTW","a":{"v":"bybit","sym":"BTWUSDT","mark":0.94775,"fr":-0.01106,"fr_h":1.0,
                  "next_ts":1798142400.0,"vol":81006699.0},
   "b":{"v":"gate","sym":"BTW_USDT",...},
   "in":-5.51,"out":...,"fsp":3.16,"fsp_h":1,"apr":6920.9,"k":"bybit:BTWUSDT|gate:BTW_USDT"}
  fr 为小数（-0.01106 = -1.106%），fsp_h 为结算周期小时数。
"""
from __future__ import annotations

import json
import time
from typing import Any

import requests

from config import settings
from signals.models import Leg, Opportunity, PairQuote
from signals.sources.base import SignalSource, SourceUnavailable

_UA = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://artemontools.com/",
}


class ArtemonSource(SignalSource):
    name = "artemontools"
    PAGE_SIZE = 50

    def __init__(
        self,
        base: str | None = None,
        proxies: dict | None = None,
        exchanges: list[str] | None = None,
        timeout: float | None = None,
        retries: int = 2,
        nodl: bool = True,
    ) -> None:
        self.base = (base or settings.ARTEMON_BASE).rstrip("/")
        self.proxies = proxies if proxies is not None else settings.PROXIES
        self.exchanges = exchanges or settings.TRADING_EXCHANGES
        self.timeout = timeout or settings.HTTP_TIMEOUT
        self.retries = retries
        self.nodl = nodl
        self.session = requests.Session()
        self.session.headers.update(_UA)
        self.last_meta: dict[str, Any] = {}

    # ---------------- HTTP ----------------
    def _get(self, path: str, params: dict | None = None) -> dict:
        url = f"{self.base}{path}"
        last: Exception | None = None
        for attempt in range(self.retries + 1):
            try:
                resp = self.session.get(url, params=params or {}, proxies=self.proxies, timeout=self.timeout)
                if resp.status_code != 200:
                    raise SourceUnavailable(f"{path} HTTP {resp.status_code}: {resp.text[:120]}")
                return resp.json()
            except Exception as exc:  # noqa: BLE001
                last = exc
                if attempt < self.retries:
                    time.sleep(0.4 * (attempt + 1))
        raise SourceUnavailable(f"{self.name} 拉取失败: {last}") from last

    # ---------------- 解析 ----------------
    @staticmethod
    def _leg(d: dict) -> Leg:
        return Leg(
            exchange=str(d.get("v", "")).lower(),
            symbol=str(d.get("sym", "")),
            price=d.get("mark") or d.get("last"),
            funding_rate=d.get("fr"),
            funding_interval_h=d.get("fr_h"),
            next_funding_ts=d.get("next_ts"),
            volume_usd=d.get("vol"),
            mult=float(d.get("mult") or 1.0),
        )

    def _row_to_opp(self, row: dict, mode: str) -> Opportunity | None:
        try:
            a = self._leg(row["a"])
            b = self._leg(row["b"])
        except (KeyError, TypeError):
            return None
        if not a.exchange or not b.exchange:
            return None

        if mode == "funding":
            # 方向按费率高低自动定：做多低费率腿（少付/多收），做空高费率腿（收资金费）
            long_leg, short_leg = (a, b) if a.rate_8h_pct <= b.rate_8h_pct else (b, a)
            raw_gap = row.get("in")
            # 源里的 in 以「买 a / 卖 b」计，方向翻转后取反
            gap = None if raw_gap is None else (raw_gap if long_leg is a else -raw_gap)
        else:
            # 价格模式：源已按「买 a / 卖 b」排列，in>0 即有利
            long_leg, short_leg = a, b
            gap = row.get("in")

        # 雷达 Real 列：24h / 7d / 30d 两条腿实际结算资金费之和（%，方向按推荐配对）
        real = row.get("real") if isinstance(row.get("real"), dict) else {}

        def _real(key: str) -> float | None:
            v = real.get(key)
            try:
                return None if v is None else float(v)
            except (TypeError, ValueError):
                return None

        def _pb() -> float | None:
            v = row.get("pb")
            try:
                return None if v is None else float(v)
            except (TypeError, ValueError):
                return None

        return Opportunity(
            coin=str(row.get("c", "")).upper(),
            long=long_leg,
            short=short_leg,
            source=self.name,
            key=str(row.get("k", "")),
            mode=mode,
            price_gap_pct=gap,
            realized_24h_pct=_real("r24"),
            realized_7d_pct=_real("r7"),
            realized_30d_pct=_real("r30"),
            payback_h=_pb(),
            ts=float(row.get("_ts") or self.last_meta.get("ts") or time.time()),
            raw=row,
        )

    # ---------------- 对外 ----------------
    def fetch(self, mode: str = "funding", min_apr: float = 0.0, pages: int = 1) -> list[Opportunity]:
        # 价差模式不能带 apr_min：接口的 apr 是资费 APR，会连带过滤掉负资费价差机会；
        # 负资费应作为成本参与年化净额比较，是否开仓交给策略决定
        f: dict[str, Any] = {}
        if self.nodl:
            f["nodl"] = True
        if mode != "price":
            f["apr_min"] = max(0.0, float(min_apr))
        out: list[Opportunity] = []
        seen_total = 0
        for page in range(1, max(1, pages) + 1):
            params = {"mode": mode, "ex": ",".join(self.exchanges), "page": page, "f": json.dumps(f)}
            data = self._get("/api/opportunities", params)
            rows = data.get("rows") or []
            ts = float(data.get("ts") or time.time())
            self.last_meta = {"ts": ts, "total": data.get("total"), "mode": data.get("mode"), "next_in": data.get("next_in")}
            if not rows:
                break
            seen_total = int(data.get("total") or len(rows))
            for row in rows:
                row["_ts"] = ts
                opp = self._row_to_opp(row, mode)
                if opp:
                    out.append(opp)
            if len(rows) < self.PAGE_SIZE or len(out) >= seen_total:
                break
        return out

    def fetch_pair_quotes(self, coins: list[str]) -> dict[str, list[PairQuote]]:
        """按币种查全部交易所对报价（q= 参数，不带 APR 阈值），用于持仓盯市。

        与 fetch() 的区别：不加 f 过滤，负 APR / 费率翻转的行也会返回——
        持仓的实时费率差变负时必须能看到，才能触发平仓。
        """
        out: dict[str, list[PairQuote]] = {}
        for coin in coins:
            out[coin] = []
            try:
                data = self._get("/api/opportunities",
                                 {"mode": "funding", "ex": ",".join(self.exchanges), "q": coin})
            except SourceUnavailable:
                continue
            ts = float(data.get("ts") or time.time())
            for row in data.get("rows") or []:
                legs: dict[str, Leg] = {}
                for key in ("a", "b"):
                    d = row.get(key)
                    if not isinstance(d, dict):
                        continue
                    leg = self._leg(d)
                    if leg.exchange in self.exchanges and leg.funding_rate is not None:
                        legs[leg.exchange] = leg
                if len(legs) >= 2:
                    out[coin].append(PairQuote(coin=str(row.get("c", coin)).upper(), legs=legs, ts=ts))
        return out

    def transfer_status(self, keys: list[str]) -> dict[str, str]:
        """批量查充提网络状态。匿名访问通常返回空，取不到就标 unknown。"""
        status = {k: "unknown" for k in keys}
        if not keys:
            return status
        try:
            data = self._get("/api/networks_multi", {"keys": ",".join(keys[:100])})
        except SourceUnavailable:
            return status
        nets = data.get("nets") or {}
        for key, info in nets.items():
            if key not in status or not isinstance(info, dict):
                continue
            ready = info.get("ready")
            if ready is False:
                status[key] = "locked"
            elif ready is True:
                status[key] = "ok"
        return status

    def exchange_fees(self) -> dict[str, float]:
        """真实 taker 费率（bps），用于扣费后收益估算。"""
        try:
            data = self._get("/api/exchanges")
        except SourceUnavailable:
            return {}
        fees: dict[str, float] = {}
        for row in data.get("rows") or []:
            tid = str(row.get("id", "")).lower()
            taker = (row.get("fees") or {}).get("taker")
            if tid and taker:
                fees[tid] = float(taker)
        return fees
