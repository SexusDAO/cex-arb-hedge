"""Arbitron 适配器（占位）。

实测 2026-12-25：arbitron.io 是产品落地页，没有可匿名访问的 JSON 接口
（/api/opportunities、/api/data、api.arbitron.io 全部无响应/404），
该产品按订阅提供数据，需要账号 Cookie 或付费 token。

因此这里只保留接入骨架：一旦拿到可用的接口地址与字段，只需改 _endpoint 和 _row_to_opp。
"""
from __future__ import annotations

import requests

from config import settings
from signals.models import Leg, Opportunity
from signals.sources.base import SignalSource, SourceUnavailable


class ArbitronSource(SignalSource):
    name = "arbitron"
    needs_auth = True

    def __init__(
        self,
        base: str | None = None,
        endpoint: str = "/api/opportunities",
        token: str = "",
        cookie: str = "",
        proxies: dict | None = None,
        timeout: float | None = None,
    ) -> None:
        self.base = (base or settings.ARBITRON_BASE).rstrip("/")
        self.endpoint = endpoint
        self.token = token
        self.cookie = cookie
        self.proxies = proxies if proxies is not None else settings.PROXIES
        self.timeout = timeout or settings.HTTP_TIMEOUT

    def _headers(self) -> dict:
        h = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        if self.cookie:
            h["Cookie"] = self.cookie
        return h

    def fetch(self, mode: str = "funding", min_apr: float = 0.0, pages: int = 1) -> list[Opportunity]:
        if not (self.token or self.cookie):
            raise SourceUnavailable(
                "arbitron: 无公开 JSON 接口，需订阅账号的 token/cookie；"
                "未配置凭证时跳过该源（用 artemontools 即可）"
            )
        url = f"{self.base}{self.endpoint}"
        try:
            resp = requests.get(
                url,
                params={"mode": mode, "min_apr": min_apr, "page": 1},
                headers=self._headers(),
                proxies=self.proxies,
                timeout=self.timeout,
            )
        except Exception as exc:  # noqa: BLE001
            raise SourceUnavailable(f"arbitron 请求失败: {exc}") from exc
        if resp.status_code != 200:
            raise SourceUnavailable(f"arbitron HTTP {resp.status_code}: {resp.text[:120]}")
        payload = resp.json()
        rows = payload.get("rows") or payload.get("data") or []
        out: list[Opportunity] = []
        for row in rows:
            opp = self._row_to_opp(row, mode)
            if opp:
                out.append(opp)
        if not out and rows:
            raise SourceUnavailable("arbitron: 返回结构未匹配，请按实际字段改 _row_to_opp()")
        return out[: pages * 50]

    @staticmethod
    def _row_to_opp(row: dict, mode: str) -> Opportunity | None:
        """字段名按常见命名猜测，联调时以真实返回为准。"""
        try:
            a = Leg(
                exchange=str(row.get("buy_exchange") or row.get("a", {}).get("v", "")).lower(),
                symbol=str(row.get("buy_symbol") or row.get("a", {}).get("sym", "")),
                price=row.get("buy_price"),
                funding_rate=row.get("buy_funding"),
                funding_interval_h=row.get("funding_interval"),
            )
            b = Leg(
                exchange=str(row.get("sell_exchange") or row.get("b", {}).get("v", "")).lower(),
                symbol=str(row.get("sell_symbol") or row.get("b", {}).get("sym", "")),
                price=row.get("sell_price"),
                funding_rate=row.get("sell_funding"),
                funding_interval_h=row.get("funding_interval"),
            )
        except AttributeError:
            return None
        if not a.exchange or not b.exchange:
            return None
        return Opportunity(
            coin=str(row.get("coin") or row.get("symbol") or "").upper(),
            long=a,
            short=b,
            source="arbitron",
            key=str(row.get("id") or f"{a.exchange}:{a.symbol}|{b.exchange}:{b.symbol}"),
            mode=mode,
            price_gap_pct=row.get("spread_pct"),
            raw=row,
        )
