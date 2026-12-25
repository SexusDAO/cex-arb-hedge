"""Bitget UTA 统一交易账户 v3 USDT 永续真实下单客户端（未实盘联调，live_tested=False）。

签名：ACCESS-SIGN = base64(HMAC_SHA256(secret, timestamp + METHOD + requestPath + body))
header 带 ACCESS-KEY / ACCESS-PASSPHRASE。仅单向持仓模式（one_way_mode），reduceOnly=yes 平仓。
数量单位：v3 下单 qty 与持仓 total 均为「币」，不是张。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from urllib.parse import urlencode

import requests

from executor.clients.base import BUY, InstrumentRules, LiveClientUnavailable, OrderResult, RiskInfo, TradingClient


class BitgetClient(TradingClient):
    name = "bitget"
    live = True
    live_tested = False
    BASE = "https://api.bitget.com"
    CATEGORY = "USDT-FUTURES"
    ANCHOR = "BTCUSDT"

    def __init__(self, api_key: str, api_secret: str, passphrase: str = "",
                 proxies: dict | None = None, timeout: float = 5.0,
                 base_url: str | None = None, demo: bool = False) -> None:
        if not api_key or not api_secret or not passphrase:
            raise LiveClientUnavailable(
                "bitget: 缺少 API Key/Secret/Passphrase（BITGET_API_KEY / BITGET_API_SECRET / BITGET_API_PASSPHRASE）")
        self.base = (base_url or self.BASE).rstrip("/")
        self.demo = bool(demo)  # 模拟盘：同域名 + 请求头 paptrading: 1 + 模拟盘专用 API Key
        self.api_key = api_key
        self.api_secret = api_secret.encode()
        self.passphrase = passphrase
        self.proxies = proxies
        self.timeout = timeout
        self.session = requests.Session()
        self._rules: dict[str, InstrumentRules] = {}
        self._fees: dict[str, float] = {}
        self._mult: dict[str, float] = {}

    # ---------------- 基础 ----------------
    def _request(self, method: str, path: str, query: dict | None = None,
                 body: dict | None = None, signed: bool = False):
        qs = urlencode(query or {})
        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        request_path = path + (f"?{qs}" if qs and method.upper() == "GET" else "")
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if signed:
            ts = str(int(time.time() * 1000))
            payload = f"{ts}{method.upper()}{request_path}{body_str}"
            sign = base64.b64encode(hmac.new(self.api_secret, payload.encode(), hashlib.sha256).digest()).decode()
            headers.update({"ACCESS-KEY": self.api_key, "ACCESS-SIGN": sign,
                            "ACCESS-TIMESTAMP": ts, "ACCESS-PASSPHRASE": self.passphrase})
            if self.demo:
                # 仅签名请求带 paptrading: 1（模拟盘网关不提供公开时间接口，ping 用 v3 行情）
                headers["paptrading"] = "1"
        url = f"{self.base}{path}" + (f"?{qs}" if qs else "")
        resp = self.session.request(method, url, data=body_str if body is not None else None,
                                    headers=headers, proxies=self.proxies, timeout=self.timeout)
        try:
            payload = resp.json()
        except ValueError:
            raise LiveClientUnavailable(f"bitget {path} 非 JSON 响应: {resp.text[:120]}") from None
        if resp.status_code >= 400 or str(payload.get("code", "00000")) not in ("00000", "0"):
            raise LiveClientUnavailable(f"bitget {path} HTTP {resp.status_code} code={payload.get('code')}: {payload.get('msg')}")
        return payload.get("data")

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        if symbol in self._rules:
            return self._rules[symbol]
        data = self._request("GET", "/api/v3/market/instruments",
                             query={"category": self.CATEGORY, "symbol": symbol})
        rows = data if isinstance(data, list) else ([data] if isinstance(data, dict) else [])
        for d in rows:
            if d.get("symbol") != symbol:
                continue
            self._mult[symbol] = 1.0
            min_qty = float(d.get("minOrderQty") or 0)
            qprec = d.get("quantityPrecision")
            step = (10.0 ** -int(float(qprec))) if qprec not in (None, "") else (min_qty or 1.0)
            pprec = d.get("pricePrecision")
            tick = (10.0 ** -int(float(pprec))) if pprec not in (None, "") else float(d.get("priceMultiplier") or 0)
            self._rules[symbol] = InstrumentRules(
                symbol=symbol,
                qty_step=step,
                min_qty=min_qty,
                min_notional=float(d.get("minOrderAmount") or 0),
                price_tick=tick,
            )
            taker = float(d.get("takerFeeRate") or 0)
            if taker > 0:
                self._fees[symbol] = abs(taker) * 10000.0
        if symbol not in self._rules:
            raise LiveClientUnavailable(f"bitget: 找不到合约 {symbol}")
        return self._rules[symbol]

    def contract_mult(self, symbol: str) -> float:
        return self._mult.get(symbol, 1.0)

    def _submit(self, symbol: str, side: str, qty: float, price: float | None,
                reduce_only: bool) -> OrderResult:
        t0 = time.perf_counter()
        is_limit = price is not None and price > 0
        body = {
            "category": self.CATEGORY,
            "symbol": symbol,
            "qty": f"{qty:.8f}".rstrip("0").rstrip("."),
            "side": "buy" if side.upper() == BUY else "sell",
            "orderType": "limit" if is_limit else "market",
        }
        if is_limit:
            body["price"] = f"{price:.10f}".rstrip("0").rstrip(".")
            body["timeInForce"] = "ioc"
        if reduce_only:
            body["reduceOnly"] = "yes"
        try:
            placed = self._request("POST", "/api/v3/trade/place-order", body=body, signed=True)
            order_id = str((placed or {}).get("orderId", "")) if isinstance(placed, dict) else ""
            detail = self._request("GET", "/api/v3/trade/order-info",
                                   query={"orderId": order_id}, signed=True) or {}
            if isinstance(detail, list):
                detail = detail[0] if detail else {}
            filled = float(detail.get("cumExecQty") or 0)
            avg = float(detail.get("avgPrice") or 0) or (
                float(detail.get("cumExecValue") or 0) / filled if filled else 0.0
            )
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, ts=time.time())
        return OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=order_id,
                           error="" if filled > 0 else f"未成交 status={detail.get('orderStatus')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, raw=detail, ts=time.time())

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False) -> OrderResult:
        return self._submit(symbol, side, qty, None, reduce_only)

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False) -> OrderResult:
        return self._submit(symbol, side, qty, price, reduce_only)

    def _positions(self, symbol: str) -> list[dict]:
        data = self._request("GET", "/api/v3/position/current-position",
                             query={"category": self.CATEGORY, "symbol": symbol}, signed=True)
        if isinstance(data, dict):
            rows = data.get("list") or []
        elif isinstance(data, list):
            rows = data
        else:
            rows = []
        return rows

    def position_qty(self, symbol: str) -> float:
        total = 0.0
        for r in self._positions(symbol):
            qty = abs(float(r.get("total") or 0))
            total += qty if str(r.get("posSide", "long")).lower() == "long" else -qty
        return total

    def ping(self) -> tuple[bool, str]:
        try:
            self._request("GET", "/api/v3/market/tickers",
                          query={"category": self.CATEGORY, "symbol": self.ANCHOR})
            return True, "ok"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:160]

    def available_usd(self) -> float:
        d = self._request("GET", "/api/v3/account/assets", signed=True) or {}
        if isinstance(d, list):
            d = d[0] if d else {}
        for a in d.get("assets") or []:
            if str(a.get("coin", "")).upper() == "USDT":
                return float(a.get("available") or a.get("equity") or 0)
        return 0.0

    def fee_bps(self, symbol: str) -> float | None:
        if symbol in self._fees:
            return self._fees[symbol]
        try:
            d = self._request("GET", "/api/v3/account/all-fee-rate",
                              query={"category": self.CATEGORY, "symbol": symbol}, signed=True) or []
        except Exception:  # noqa: BLE001
            return None
        rows = d if isinstance(d, list) else ([d] if isinstance(d, dict) else [])
        for r in rows:
            if r.get("symbol") == symbol and r.get("takerFeeRate") not in (None, ""):
                self._fees[symbol] = abs(float(r["takerFeeRate"])) * 10000.0
                return self._fees[symbol]
        return None

    def set_leverage(self, symbol: str, leverage: float) -> bool:
        try:
            # 引擎按单向净持仓管理，hedge_mode 下不带 posSide 会被拒，先切单向
            self._request("POST", "/api/v3/account/set-hold-mode", body={"holdMode": "one_way_mode"}, signed=True)
        except Exception:  # noqa: BLE001
            pass  # 有持仓时可能不允许切换，忽略
        try:
            self._request("POST", "/api/v3/account/set-leverage",
                          body={"symbol": symbol, "leverage": f"{float(leverage):g}",
                                "coin": "USDT", "category": self.CATEGORY}, signed=True)
            return True
        except Exception:  # noqa: BLE001
            return False

    def position_risk(self, symbol: str) -> RiskInfo | None:
        try:
            rows = self._positions(symbol)
        except Exception:  # noqa: BLE001
            return None
        rows = [r for r in rows if abs(float(r.get("total") or 0)) > 0] or rows
        if not rows:
            return None
        r = rows[0]
        qty = abs(float(r.get("total") or 0))
        signed = qty if str(r.get("posSide", "long")).lower() == "long" else -qty
        return RiskInfo(
            exchange=self.name, symbol=symbol, position_qty=signed,
            leverage=float(r.get("leverage") or 0),
            mark_price=float(r.get("markPrice") or 0) or None,
            liq_price=float(r.get("liquidationPrice") or 0) or None,
            margin_usd=float(r.get("positionBalance") or 0) or None,
            maintenance_usd=float(r.get("mmr") or 0) or None,
        )

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        try:
            data = self._request("GET", "/api/v3/market/tickers",
                                 query={"category": self.CATEGORY, "symbol": symbol})
            if isinstance(data, list):
                data = data[0] if data else {}
            d = data or {}
            bid = float(d.get("bid1Price") or d.get("bidPr") or 0)
            ask = float(d.get("ask1Price") or d.get("askPr") or 0)
            return (bid, ask) if bid > 0 and ask > 0 else None
        except Exception:  # noqa: BLE001
            return None
