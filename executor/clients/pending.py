"""Gate.io / Bitunix 真实下单客户端（预留）。

为什么不直接写：这两家的下单协议细节（Gate 的 contract 张数换算、Bitunix 的
nonce+sign 组合与仓位模式）必须先拿小额真实账户联调才能确认签名与字段正确，
未验证的签名代码最容易出的问题是「看起来能跑，实际一直 401/参数错误」，
所以这里明确抛错，避免误以为已经能下线。

接下一步（都已确认的要点，实现时照此填）：
  Gate v4 USDT 永续：
    POST /api/v4/futures/usdt/orders
    body: {contract, size(张，带符号: 正=多 负=空), price:"0", tif:"ioc", reduce_only, text}
    张数 = 名义额 / (价格 × quanto_multiplier)，multiplier 取自 GET /api/v4/futures/usdt/contracts
    签名: SIGN = HMAC_SHA512(secret, f"{method}\n{path}\n{query}\n{sha512(body)}\n{ts}")
  Bitunix：
    POST /api/v1/futures/trade/place_order
    body: {symbol, side: OPEN_LONG/CLOSE_LONG/OPEN_SHORT/CLOSE_SHORT, orderType:"MARKET", qty, reduceOnly}
    签名: sign = SHA256(nonce + timestamp + api-key + queryParams + body)
    header: api-key / timestamp / nonce / sign
"""
from __future__ import annotations

from executor.clients.base import InstrumentRules, LiveClientUnavailable, OrderResult, TradingClient


class _PendingLiveClient(TradingClient):
    live = True
    live_tested = False

    def __init__(self, *_: object, **__: object) -> None:
        raise LiveClientUnavailable(
            f"{self.name}: 真实下单客户端尚未联调（DRY_RUN=false 时请改用 PaperClient 或先实现 {type(self).__name__}）"
        )

    def instrument(self, symbol: str) -> InstrumentRules:  # pragma: no cover
        raise LiveClientUnavailable(f"{self.name}: 未实现")

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False) -> OrderResult:  # pragma: no cover
        raise LiveClientUnavailable(f"{self.name}: 未实现")

    def position_qty(self, symbol: str) -> float:  # pragma: no cover
        raise LiveClientUnavailable(f"{self.name}: 未实现")


class GateClient(_PendingLiveClient):
    name = "gate"


class BitunixClient(_PendingLiveClient):
    name = "bitunix"


class BitgetClient(_PendingLiveClient):
    name = "bitget"
