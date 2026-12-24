"""客户端注册：DRY_RUN 时全部走纸面客户端，否则装配真实客户端。"""
from __future__ import annotations

from config import settings
from executor.clients.base import TradingClient
from executor.clients.binance import BinanceClient
from executor.clients.bybit import BybitClient
from executor.clients.paper import PaperClient
from executor.clients.pending import BitgetClient, BitunixClient, GateClient

LIVE_CLASSES = {
    "binance": BinanceClient,
    "bybit": BybitClient,
    "gate": GateClient,
    "bitunix": BitunixClient,
    "bitget": BitgetClient,
}


def build_clients(
    exchanges: list[str] | None = None,
    dry_run: bool | None = None,
    prices: dict[str, float] | None = None,
) -> dict[str, TradingClient]:
    exchanges = exchanges or settings.TRADING_EXCHANGES
    dry_run = settings.DRY_RUN if dry_run is None else dry_run
    clients: dict[str, TradingClient] = {}
    for ex in exchanges:
        if dry_run:
            clients[ex] = PaperClient(ex, price=(prices or {}).get(ex))
            continue
        key, secret = settings.API_KEYS.get(ex, ("", ""))
        cls = LIVE_CLASSES.get(ex)
        if cls is None:
            raise KeyError(f"没有 {ex} 的客户端实现")
        clients[ex] = cls(key, secret, proxies=settings.PROXIES)
    return clients


def describe(clients: dict[str, TradingClient]) -> str:
    return " | ".join(f"{c.name}({'LIVE' if c.live else 'paper'})" for c in clients.values())
