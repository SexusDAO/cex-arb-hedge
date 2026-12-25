"""客户端注册：DRY_RUN 时全部走纸面客户端；否则按 SANDBOX 装配真实/模拟盘客户端。"""
from __future__ import annotations

from config import settings
from executor.clients.base import TradingClient
from executor.clients.binance import BinanceClient
from executor.clients.bitget import BitgetClient
from executor.clients.bybit import BybitClient
from executor.clients.gate import GateClient
from executor.clients.okx import OkxClient
from executor.clients.paper import PaperClient
from executor.clients.pending import BitunixClient

LIVE_CLASSES = {
    "binance": BinanceClient,
    "bybit": BybitClient,
    "gate": GateClient,
    "bitget": BitgetClient,
    "okx": OkxClient,
    "bitunix": BitunixClient,
}

# 需要 passphrase 的交易所
_NEED_PASSPHRASE = {"okx", "bitget"}


def build_clients(
    exchanges: list[str] | None = None,
    dry_run: bool | None = None,
    prices: dict[str, float] | None = None,
    sandbox: bool | None = None,
) -> dict[str, TradingClient]:
    """sandbox=True 时强制走模拟盘（用 SANDBOX_* 密钥和模拟盘地址），与 .env 的 SANDBOX 无关。"""
    exchanges = exchanges or settings.TRADING_EXCHANGES
    dry_run = settings.DRY_RUN if dry_run is None else dry_run
    sandbox = settings.SANDBOX if sandbox is None else sandbox
    clients: dict[str, TradingClient] = {}
    for ex in exchanges:
        ex = ex.lower()
        if dry_run:
            clients[ex] = PaperClient(ex, price=(prices or {}).get(ex))
            continue
        key, secret, passphrase = settings.api_credentials(ex, sandbox=sandbox)
        cls = LIVE_CLASSES.get(ex)
        if cls is None:
            raise KeyError(f"没有 {ex} 的客户端实现")
        kwargs: dict = {"proxies": settings.PROXIES,
                        "timeout": settings.QUERY_TIMEOUT_S,
                        "order_timeout": settings.ORDER_TIMEOUT_S}
        if sandbox:
            kwargs["base_url"] = settings.sandbox_base(ex)
            if ex in settings.SANDBOX_HEADER_EXCHANGES:
                kwargs["demo"] = True
        if ex in _NEED_PASSPHRASE:
            clients[ex] = cls(key, secret, passphrase=passphrase, **kwargs)
        else:
            clients[ex] = cls(key, secret, **kwargs)
    return clients


def describe(clients: dict[str, TradingClient], sandbox: bool | None = None) -> str:
    sandbox = settings.SANDBOX if sandbox is None else sandbox
    out = []
    for c in clients.values():
        tag = "paper" if not c.live else ("DEMO" if sandbox else "LIVE")
        out.append(f"{c.name}({tag})")
    return " | ".join(out)
