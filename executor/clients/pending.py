"""Bitunix 真实下单客户端（预留，未实现）。

不在默认交易所名单内；以后要接入时再按 Bitunix 文档实现签名与下单：
  POST /api/v1/futures/trade/place_order
  body: {symbol, side: OPEN_LONG/CLOSE_LONG/OPEN_SHORT/CLOSE_SHORT, orderType:"MARKET", qty, reduceOnly}
  sign = SHA256(nonce + timestamp + api-key + queryParams + body)
  header: api-key / timestamp / nonce / sign
"""
from __future__ import annotations

from executor.clients.base import InstrumentRules, LiveClientUnavailable, OrderResult, TradingClient


class BitunixClient(TradingClient):
    name = "bitunix"
    live = True
    live_tested = False

    def __init__(self, *_: object, **__: object) -> None:
        raise LiveClientUnavailable("bitunix: 真实下单客户端尚未实现（当前接入名单不含 bitunix）")

    def instrument(self, symbol: str) -> InstrumentRules:  # pragma: no cover
        raise LiveClientUnavailable("bitunix: 未实现")

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False) -> OrderResult:  # pragma: no cover
        raise LiveClientUnavailable("bitunix: 未实现")

    def position_qty(self, symbol: str) -> float:  # pragma: no cover
        raise LiveClientUnavailable("bitunix: 未实现")
