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

# 支持「模拟盘交易 + 主网公开行情」混合模式的客户端
_HYBRID_MARKET_CLASSES = {BinanceClient, BybitClient, GateClient, BitgetClient, OkxClient}


def build_clients(
    exchanges: list[str] | None = None,
    dry_run: bool | None = None,
    prices: dict[str, float] | None = None,
    sandbox: bool | None = None,
    mainnet_market_data: bool | None = None,
) -> dict[str, TradingClient]:
    """sandbox=True 时强制走模拟盘（用 SANDBOX_* 密钥和模拟盘地址），与 .env 的 SANDBOX 无关。

    mainnet_market_data=True 时模拟盘的公开盘口/深度改走主网只读接口（默认跟随配置
    SANDBOX_MAINNET_MARKET_DATA）；传 False 可强制纯模拟盘行情。
    """
    exchanges = exchanges or settings.TRADING_EXCHANGES
    dry_run = settings.DRY_RUN if dry_run is None else dry_run
    sandbox = settings.SANDBOX if sandbox is None else sandbox
    if mainnet_market_data is None:
        mainnet_market_data = getattr(settings, "SANDBOX_MAINNET_MARKET_DATA", True)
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
            if mainnet_market_data and cls in _HYBRID_MARKET_CLASSES:
                # 只把公开盘口/深度切到主网；下单、账户、持仓、划转仍走模拟盘
                kwargs["market_data_base"] = cls.BASE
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
        if sandbox and getattr(c, "market_data_source", "") == "mainnet_public":
            tag += "+主网行情"
        out.append(f"{c.name}({tag})")
    return " | ".join(out)
