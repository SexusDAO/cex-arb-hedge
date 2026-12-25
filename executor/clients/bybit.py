"""Bybit v5 线性永续真实下单客户端。IOC 市价单，成交结果需回查一次订单。"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import time

import requests

from executor.clients.base import (HttpGetRetryable, InstrumentRules, LiveClientUnavailable,
                                   OrderResult, OrderState, TradingClient, is_uncertain_error,
                                   make_client_order_id, request_get_with_retry,
                                   retry_after_seconds)


class BybitClient(TradingClient):
    name = "bybit"
    live = True
    live_tested = False
    BASE = "https://api.bybit.com"
    RECV_WINDOW = "5000"
    PUBLIC_MARKET_PATHS = frozenset({"/v5/market/tickers", "/v5/market/orderbook"})

    def __init__(self, api_key: str, api_secret: str, proxies: dict | None = None, timeout: float = 5.0,
                 base_url: str | None = None, order_timeout: float | None = None,
                 market_data_base: str | None = None) -> None:
        if not api_key or not api_secret:
            raise LiveClientUnavailable("bybit: 缺少 API Key/Secret（BYBIT_API_KEY / BYBIT_API_SECRET）")
        self.base = (base_url or self.BASE).rstrip("/")
        self.market_data_base = (market_data_base or "").rstrip("/")
        self.market_data_source = "mainnet_public" if self.market_data_base else "direct"
        self.api_key = api_key
        self.api_secret = api_secret
        self.proxies = proxies
        self.timeout = timeout
        self.order_timeout = float(order_timeout) if order_timeout else float(timeout)
        self.session = requests.Session()
        self._rules: dict[str, InstrumentRules] = {}
        self._mult: dict[str, float] = {}
        self._offset = 0.0
        self._sync_time()

    def _sync_time(self) -> None:
        try:
            r = self.session.get(f"{self.base}/v5/market/time", proxies=self.proxies, timeout=self.timeout)
            self._offset = int(r.json()["time"]) / 1000.0 - time.time()
        except Exception:  # noqa: BLE001
            self._offset = 0.0

    def _sign(self, ts_ms: str, payload: str) -> str:
        raw = f"{ts_ms}{self.api_key}{self.RECV_WINDOW}{payload}"
        return hmac.new(self.api_secret.encode(), raw.encode(), hashlib.sha256).hexdigest()

    def _call(self, method: str, path: str, params: dict | None = None,
              timeout: float | None = None, use_market_data: bool = True) -> dict:
        params = params or {}
        method_u = method.upper()
        is_get = method_u == "GET"
        qs = "&".join(f"{k}={v}" for k, v in params.items()) if is_get else ""
        # 沙盒混合行情：只读盘口/深度走主网公开接口，不签名、不带模拟盘 API Key
        public = is_get and use_market_data and bool(self.market_data_base) and path in self.PUBLIC_MARKET_PATHS

        def send() -> dict:
            if public:
                url = f"{self.market_data_base}{path}" + (f"?{qs}" if qs else "")
                body = None
                headers = {"Content-Type": "application/json"}
            else:
                ts = str(int((time.time() + self._offset) * 1000))
                if is_get:
                    sign = self._sign(ts, qs)
                    url = f"{self.base}{path}" + (f"?{qs}" if qs else "")
                    body = None
                else:
                    body = json.dumps(params, separators=(",", ":"))
                    sign = self._sign(ts, body)
                    url = f"{self.base}{path}"
                headers = {
                    "X-BAPI-API-KEY": self.api_key,
                    "X-BAPI-TIMESTAMP": ts,
                    "X-BAPI-RECV-WINDOW": self.RECV_WINDOW,
                    "X-BAPI-SIGN": sign,
                    "Content-Type": "application/json",
                }
            resp = self.session.request(method, url, data=body, headers=headers,
                                        proxies=self.proxies,
                                        timeout=self.timeout if timeout is None else timeout)
            status = int(getattr(resp, "status_code", 0) or 0)
            if is_get and (status == 429 or 500 <= status <= 599):
                raise HttpGetRetryable(f"bybit {path} HTTP {status}", retry_after_seconds(resp))
            try:
                payload = resp.json()
            except ValueError:
                raise LiveClientUnavailable(f"bybit {path} 非 JSON 响应: {resp.text[:120]}") from None
            ret_code = payload.get("retCode")
            if str(ret_code) != "0":
                if is_get and str(ret_code) == "10006":
                    raise HttpGetRetryable(
                        f"bybit {path} retCode=10006 限流: {payload.get('retMsg')}",
                        retry_after_seconds(resp))
                raise LiveClientUnavailable(f"bybit {path} retCode={ret_code} {payload.get('retMsg')}")
            self._last_server_ts = payload.get("time") or ""
            return payload.get("result") or {}

        if is_get:
            return request_get_with_retry(send, label=f"bybit {path}")
        return send()

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        if symbol in self._rules:
            return self._rules[symbol]
        res = self._call("GET", "/v5/market/instruments-info", {"category": "linear", "symbol": symbol})
        for item in res.get("list", []):
            lot = item.get("lotSizeFilter", {})
            base = str(item.get("baseCoin") or "")
            mm = re.match(r"^(\d+(?:\.\d+)?)", base)
            self._mult[item["symbol"]] = float(mm.group(1)) if mm and float(mm.group(1)) > 1 else 1.0
            self._rules[item["symbol"]] = InstrumentRules(
                symbol=item["symbol"],
                qty_step=float(lot.get("qtyStep") or 0),
                min_qty=float(lot.get("minOrderQty") or 0),
                min_notional=float(lot.get("minNotionalValue") or 0),
                price_tick=float((item.get("priceFilter") or {}).get("tickSize") or 0),
            )
        if symbol not in self._rules:
            raise LiveClientUnavailable(f"bybit: 找不到合约 {symbol}")
        return self._rules[symbol]

    def contract_mult(self, symbol: str) -> float:
        return self._mult.get(symbol, 1.0)

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        try:
            res = self._call("POST", "/v5/order/create", {
                "category": "linear",
                "symbol": symbol,
                "side": side.upper(),
                "orderType": "Market",
                "qty": f"{qty:.8f}".rstrip("0").rstrip("."),
                "timeInForce": "Ioc",
                "reduceOnly": bool(reduce_only),
                "orderLinkId": cid,
            }, timeout=self.order_timeout)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, client_order_id=cid,
                               uncertain=is_uncertain_error(exc), ts=time.time())
        order_id = str(res.get("orderId", ""))
        try:
            detail = self._call("GET", "/v5/order/realtime",
                                {"category": "linear", "symbol": symbol, "orderId": order_id})
            od = (detail.get("list") or [{}])[0]
            filled = float(od.get("cumExecQty") or 0)
            avg = float(od.get("avgPrice") or 0)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               order_id=order_id, client_order_id=cid,
                               error=f"订单已提交但回查失败：{str(exc)[:140]}",
                               latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, uncertain=True, ts=time.time())
        return OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=order_id,
                           error="" if filled > 0 else f"未成交 status={od.get('orderStatus')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, client_order_id=cid, raw=od, ts=time.time())

    @staticmethod
    def _signed_position(r: dict) -> float:
        size = float(r.get("size") or 0)
        if size == 0:
            return 0.0
        side = str(r.get("side") or "").lower()
        if side == "sell":
            return -abs(size)
        if side == "buy":
            return abs(size)
        pos_side = str(r.get("posSide") or "").lower()
        if pos_side == "short":
            return -abs(size)
        if pos_side == "long":
            return abs(size)
        return size

    def position_qty(self, symbol: str) -> float:
        res = self._call("GET", "/v5/position/list", {"category": "linear", "symbol": symbol})
        rows = res.get("list") or []
        return sum(self._signed_position(r) for r in rows)

    # ---------------- 分批建仓 / 风控 ----------------
    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        try:
            res = self._call("POST", "/v5/order/create", {
                "category": "linear",
                "symbol": symbol,
                "side": side.upper(),
                "orderType": "Limit",
                "qty": f"{qty:.8f}".rstrip("0").rstrip("."),
                "price": f"{price:.10f}".rstrip("0").rstrip("."),
                "timeInForce": "Ioc",
                "reduceOnly": bool(reduce_only),
                "orderLinkId": cid,
            }, timeout=self.order_timeout)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, client_order_id=cid,
                               uncertain=is_uncertain_error(exc), ts=time.time())
        order_id = str(res.get("orderId", ""))
        try:
            detail = self._call("GET", "/v5/order/realtime",
                                {"category": "linear", "symbol": symbol, "orderId": order_id})
            od = (detail.get("list") or [{}])[0]
            filled = float(od.get("cumExecQty") or 0)
            avg = float(od.get("avgPrice") or 0)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               order_id=order_id, client_order_id=cid,
                               error=f"订单已提交但回查失败：{str(exc)[:140]}",
                               latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, uncertain=True, ts=time.time())
        return OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=order_id,
                           error="" if filled > 0 else f"限价未成交 status={od.get('orderStatus')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, client_order_id=cid, raw=od, ts=time.time())

    @staticmethod
    def _order_state(row: dict, symbol: str, cid: str) -> OrderState:
        return OrderState(
            found=True, exchange="bybit", symbol=str(row.get("symbol") or symbol),
            client_order_id=str(row.get("orderLinkId") or cid),
            order_id=str(row.get("orderId") or ""), status=str(row.get("orderStatus") or ""),
            qty=float(row.get("qty") or 0), filled_qty=float(row.get("cumExecQty") or 0),
            avg_price=float(row.get("avgPrice") or 0),
            reduce_only=bool(row.get("reduceOnly")),
            raw=row, ts=time.time(),
        )

    def query_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        try:
            res = self._call("GET", "/v5/order/realtime",
                             {"category": "linear", "symbol": symbol, "orderLinkId": client_order_id})
        except Exception as exc:  # noqa: BLE001
            t = str(exc).lower()
            if "110001" in t or "not exist" in t or "not found" in t:
                return OrderState(found=False, exchange=self.name, symbol=symbol,
                                  client_order_id=client_order_id, ts=time.time())
            raise
        rows = res.get("list") or []
        if not rows:
            return OrderState(found=False, exchange=self.name, symbol=symbol,
                              client_order_id=client_order_id, ts=time.time())
        return self._order_state(rows[0], symbol, client_order_id)

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        try:
            self._call("POST", "/v5/order/cancel",
                       {"category": "linear", "symbol": symbol, "orderLinkId": client_order_id})
        except Exception as exc:  # noqa: BLE001
            t = str(exc).lower()
            if "110001" in t or "not exist" in t or "not found" in t:
                return self.query_order(client_order_id, symbol)
            raise
        return self.query_order(client_order_id, symbol)

    def ping(self) -> tuple[bool, str]:
        try:
            self._call("GET", "/v5/market/time", {})
            return True, "ok"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:160]

    def available_usd(self) -> float:
        res = self._call("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
        rows = res.get("list") or []
        if not rows:
            return 0.0
        row = rows[0]
        if row.get("totalAvailableBalance") not in (None, ""):
            return float(row.get("totalAvailableBalance") or 0)
        for c in row.get("coin") or []:
            if str(c.get("coin", "")).upper() == "USDT":
                return float(c.get("availableToWithdraw") or c.get("walletBalance") or 0)
        return 0.0

    def fee_bps(self, symbol: str) -> float | None:
        cache = getattr(self, "_fees", None)
        if cache is None:
            cache = self._fees = {}
        if symbol in cache:
            return cache[symbol]
        try:
            res = self._call("GET", "/v5/account/fee-rate", {"category": "linear", "symbol": symbol})
        except Exception:  # noqa: BLE001
            return None  # 模拟盘不提供 fee-rate 接口，回退配置费率
        rows = res.get("list") or []
        if not rows or rows[0].get("takerFeeRate") in (None, ""):
            return None
        cache[symbol] = float(rows[0]["takerFeeRate"]) * 10000.0
        return cache[symbol]

    def set_leverage(self, symbol: str, leverage: float) -> bool:
        lev = f"{float(leverage):g}"
        try:
            self._call("POST", "/v5/position/set-leverage",
                       {"category": "linear", "symbol": symbol, "buyLeverage": lev, "sellLeverage": lev})
            return True
        except Exception as exc:  # noqa: BLE001
            # 110043 = leverage not modified（已是目标杠杆），视为成功
            return "110043" in str(exc)

    def position_risk(self, symbol: str):
        from executor.clients.base import RiskInfo
        res = self._call("GET", "/v5/position/list", {"category": "linear", "symbol": symbol})
        rows = res.get("list") or []
        if not rows:
            return None
        r = rows[0]
        qty = self._signed_position(r)
        return RiskInfo(
            exchange=self.name, symbol=symbol, position_qty=qty,
            leverage=float(r.get("leverage") or 0),
            mark_price=float(r.get("markPrice") or 0) or None,
            liq_price=float(r.get("liqPrice") or 0) or None,
            margin_usd=float(r.get("positionIM") or 0) or None,
            maintenance_usd=float(r.get("positionMM") or 0) or None,
        )

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        try:
            res = self._call("GET", "/v5/market/tickers", {"category": "linear", "symbol": symbol})
            received = time.time()
            rows = res.get("list") or []
            if not rows:
                return None
            row = rows[0]
            bid, ask = float(row.get("bid1Price") or 0), float(row.get("ask1Price") or 0)
            if bid > 0 and ask > 0:
                self._record_quote_meta(
                    symbol, row.get("time") or res.get("time") or getattr(self, "_last_server_ts", ""),
                    received, "tickers")
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def execution_best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        """执行侧盘口：固定走模拟盘端点签名只读查询，用于计算 IOC 限价；不写主网 quote_meta。"""
        try:
            res = self._call("GET", "/v5/market/tickers",
                             {"category": "linear", "symbol": symbol},
                             use_market_data=False)
            rows = res.get("list") or []
            if not rows:
                return None
            row = rows[0]
            bid, ask = float(row.get("bid1Price") or 0), float(row.get("ask1Price") or 0)
            if bid > 0 and ask > 0:
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        try:
            res = self._call("GET", "/v5/market/orderbook",
                             {"category": "linear", "symbol": symbol, "limit": int(limit)})
            received = time.time()
            bids = [(float(p), float(q)) for p, q in (res.get("b") or []) if float(p) > 0 and float(q) > 0]
            asks = [(float(p), float(q)) for p, q in (res.get("a") or []) if float(p) > 0 and float(q) > 0]
            if bids and asks:
                self._record_quote_meta(symbol, res.get("ts") or getattr(self, "_last_server_ts", ""),
                                        received, "orderbook")
                return (bids, asks)
            return None
        except Exception:  # noqa: BLE001
            return None

    def open_positions(self) -> dict[str, float] | None:
        try:
            res = self._call("GET", "/v5/position/list",
                             {"category": "linear", "settleCoin": "USDT", "limit": 200})
        except Exception:  # noqa: BLE001
            return None
        out: dict[str, float] = {}
        for r in res.get("list") or []:
            sym = str(r.get("symbol") or "")
            qty = self._signed_position(r)
            if sym and abs(qty) > 1e-12:
                out[sym] = out.get(sym, 0.0) + qty
        return out
