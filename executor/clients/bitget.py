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

from executor.clients.base import (BUY, HttpGetRetryable, InstrumentRules, LiveClientUnavailable,
                                   OrderResult, OrderState, RiskInfo, TradingClient,
                                   is_uncertain_error, make_client_order_id,
                                   request_get_with_retry, retry_after_seconds)


class BitgetClient(TradingClient):
    name = "bitget"
    live = True
    live_tested = False
    BASE = "https://api.bitget.com"
    CATEGORY = "USDT-FUTURES"
    ANCHOR = "BTCUSDT"
    PUBLIC_MARKET_PATHS = frozenset({"/api/v3/market/tickers", "/api/v3/market/orderbook"})

    def __init__(self, api_key: str, api_secret: str, passphrase: str = "",
                 proxies: dict | None = None, timeout: float = 5.0,
                 base_url: str | None = None, demo: bool = False,
                 order_timeout: float | None = None,
                 market_data_base: str | None = None) -> None:
        if not api_key or not api_secret or not passphrase:
            raise LiveClientUnavailable(
                "bitget: 缺少 API Key/Secret/Passphrase（BITGET_API_KEY / BITGET_API_SECRET / BITGET_API_PASSPHRASE）")
        self.base = (base_url or self.BASE).rstrip("/")
        self.market_data_base = (market_data_base or "").rstrip("/")
        self.market_data_source = "mainnet_public" if self.market_data_base else "direct"
        self.demo = bool(demo)  # 模拟盘：同域名 + 请求头 paptrading: 1 + 模拟盘专用 API Key
        self.api_key = api_key
        self.api_secret = api_secret.encode()
        self.passphrase = passphrase
        self.proxies = proxies
        self.timeout = timeout
        self.order_timeout = float(order_timeout) if order_timeout else float(timeout)
        self.session = requests.Session()
        self._rules: dict[str, InstrumentRules] = {}
        self._fees: dict[str, float] = {}
        self._mult: dict[str, float] = {}
        self._cid_oid: dict[str, str] = {}

    # ---------------- 基础 ----------------
    def _request(self, method: str, path: str, query: dict | None = None,
                 body: dict | None = None, signed: bool = False,
                 timeout: float | None = None, use_market_data: bool = True):
        qs = urlencode(query or {})
        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        method_u = method.upper()
        request_path = path + (f"?{qs}" if qs and method_u == "GET" else "")
        # 沙盒混合行情：只读盘口/深度走主网公开接口，不带模拟盘 paptrading 头与 API Key
        public = (not signed and method_u == "GET" and use_market_data
                  and bool(self.market_data_base) and path in self.PUBLIC_MARKET_PATHS)

        def send():
            headers = {"Content-Type": "application/json", "Accept": "application/json"}
            if self.demo and not public:
                # 模拟盘网关的公开行情/合约列表同样要带 paptrading: 1，否则会拿到主站标的（模拟盘并不支持）
                headers["paptrading"] = "1"
            if signed:
                ts = str(int(time.time() * 1000))
                payload = f"{ts}{method_u}{request_path}{body_str}"
                sign = base64.b64encode(
                    hmac.new(self.api_secret, payload.encode(), hashlib.sha256).digest()).decode()
                headers.update({"ACCESS-KEY": self.api_key, "ACCESS-SIGN": sign,
                                "ACCESS-TIMESTAMP": ts, "ACCESS-PASSPHRASE": self.passphrase})
            base = self.market_data_base if public else self.base
            url = f"{base}{path}" + (f"?{qs}" if qs else "")
            resp = self.session.request(method, url, data=body_str if body is not None else None,
                                        headers=headers, proxies=self.proxies,
                                        timeout=self.timeout if timeout is None else timeout)
            status = int(getattr(resp, "status_code", 0) or 0)
            if method_u == "GET" and (status == 429 or 500 <= status <= 599):
                raise HttpGetRetryable(f"bitget {path} HTTP {status}", retry_after_seconds(resp))
            try:
                payload = resp.json()
            except ValueError:
                raise LiveClientUnavailable(f"bitget {path} 非 JSON 响应: {resp.text[:120]}") from None
            if not isinstance(payload, dict):
                payload = {}
            code = str(payload.get("code", "00000"))
            if status >= 400 or code not in ("00000", "0"):
                if method_u == "GET" and code in ("42910", "429"):
                    raise HttpGetRetryable(
                        f"bitget {path} HTTP {status} code={code} 限流: {payload.get('msg')}",
                        retry_after_seconds(resp))
                raise LiveClientUnavailable(
                    f"bitget {path} HTTP {status} code={payload.get('code')}: {payload.get('msg')}")
            return payload.get("data")

        if method_u == "GET":
            return request_get_with_retry(send, label=f"bitget {path}")
        return send()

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
                reduce_only: bool, client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        is_limit = price is not None and price > 0
        body = {
            "category": self.CATEGORY,
            "symbol": symbol,
            "qty": f"{qty:.8f}".rstrip("0").rstrip("."),
            "side": "buy" if side.upper() == BUY else "sell",
            "orderType": "limit" if is_limit else "market",
            "clientOid": cid,
        }
        if is_limit:
            body["price"] = f"{price:.10f}".rstrip("0").rstrip(".")
            body["timeInForce"] = "ioc"
        if reduce_only:
            body["reduceOnly"] = "yes"
        try:
            placed = self._request("POST", "/api/v3/trade/place-order", body=body, signed=True,
                                   timeout=self.order_timeout)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, client_order_id=cid,
                               uncertain=is_uncertain_error(exc), ts=time.time())
        order_id = str((placed or {}).get("orderId", "")) if isinstance(placed, dict) else ""
        if order_id:
            self._cid_oid[cid] = order_id
        try:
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
                               order_id=order_id, client_order_id=cid,
                               error=f"订单已提交但回查失败：{str(exc)[:140]}",
                               latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, uncertain=True, ts=time.time())
        return OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=order_id,
                           error="" if filled > 0 else f"未成交 status={detail.get('orderStatus')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, client_order_id=cid, raw=detail, ts=time.time())

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        return self._submit(symbol, side, qty, None, reduce_only, client_order_id)

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        return self._submit(symbol, side, qty, price, reduce_only, client_order_id)

    def _positions(self, symbol: str | None = None) -> list[dict]:
        query = {"category": self.CATEGORY}
        if symbol:
            query["symbol"] = symbol
        data = self._request("GET", "/api/v3/position/current-position",
                             query=query, signed=True)
        if isinstance(data, dict):
            rows = data.get("list") or []
        elif isinstance(data, list):
            rows = data
        else:
            rows = []
        return rows

    @staticmethod
    def _signed_qty(r: dict) -> float:
        raw = float(r.get("total") or 0)
        if abs(raw) <= 1e-12:
            return 0.0
        side = ""
        for key in ("posSide", "holdSide"):
            val = str(r.get(key) or "").lower()
            if val and val != "net":
                side = val
                break
        if side in ("short", "sell"):
            return -abs(raw)
        if side in ("long", "buy"):
            return abs(raw)
        return raw

    def position_qty(self, symbol: str) -> float:
        return sum(self._signed_qty(r) for r in self._positions(symbol))

    @staticmethod
    def _order_state(row: dict, symbol: str, cid: str) -> OrderState:
        filled = float(row.get("cumExecQty") or 0)
        avg = float(row.get("avgPrice") or 0) or (
            float(row.get("cumExecValue") or 0) / filled if filled else 0.0
        )
        ro = row.get("reduceOnly")
        return OrderState(
            found=True, exchange="bitget", symbol=str(row.get("symbol") or symbol),
            client_order_id=str(row.get("clientOid") or cid),
            order_id=str(row.get("orderId") or ""), status=str(row.get("orderStatus") or ""),
            qty=float(row.get("qty") or 0), filled_qty=filled, avg_price=avg,
            reduce_only=bool(ro) if isinstance(ro, bool) else str(ro).lower() in ("yes", "true"),
            raw=row, ts=time.time(),
        )

    @staticmethod
    def _not_found(exc: BaseException) -> bool:
        t = str(exc).lower()
        return ("not exist" in t or "not found" in t or "does not exist" in t
                or "order_not_found" in t or "43025" in t)

    def query_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        oid = self._cid_oid.get(client_order_id, "")
        query = ({"orderId": oid} if oid else
                 {"clientOid": client_order_id, "category": self.CATEGORY, "symbol": symbol})
        try:
            data = self._request("GET", "/api/v3/trade/order-info", query=query, signed=True)
        except Exception as exc:  # noqa: BLE001
            if self._not_found(exc):
                return OrderState(found=False, exchange=self.name, symbol=symbol,
                                  client_order_id=client_order_id, ts=time.time())
            raise
        if isinstance(data, list):
            data = data[0] if data else None
        if not data:
            return OrderState(found=False, exchange=self.name, symbol=symbol,
                              client_order_id=client_order_id, ts=time.time())
        st = self._order_state(data, symbol, client_order_id)
        if st.order_id:
            self._cid_oid[client_order_id] = st.order_id
        return st

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        oid = self._cid_oid.get(client_order_id, "")
        body: dict = {"category": self.CATEGORY, "symbol": symbol}
        if oid:
            body["orderId"] = oid
        else:
            body["clientOid"] = client_order_id
        try:
            self._request("POST", "/api/v3/trade/cancel-order", body=body, signed=True)
        except Exception as exc:  # noqa: BLE001
            if self._not_found(exc):
                return self.query_order(client_order_id, symbol)
            raise
        return self.query_order(client_order_id, symbol)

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
        return RiskInfo(
            exchange=self.name, symbol=symbol, position_qty=self._signed_qty(r),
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
            received = time.time()
            if isinstance(data, list):
                data = data[0] if data else {}
            d = data or {}
            bid = float(d.get("bid1Price") or d.get("bidPr") or 0)
            ask = float(d.get("ask1Price") or d.get("askPr") or 0)
            if bid > 0 and ask > 0:
                self._record_quote_meta(symbol, d.get("ts") or d.get("timestamp"),
                                        received, "tickers")
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def execution_best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        """执行侧盘口：固定走模拟盘端点（带 demo 头），用于计算 IOC 限价；不写主网 quote_meta。"""
        try:
            data = self._request("GET", "/api/v3/market/tickers",
                                 query={"category": self.CATEGORY, "symbol": symbol},
                                 use_market_data=False)
            if isinstance(data, list):
                data = data[0] if data else {}
            d = data if isinstance(data, dict) else {}
            bid = float(d.get("bid1Price") or d.get("bidPr") or 0)
            ask = float(d.get("ask1Price") or d.get("askPr") or 0)
            if bid > 0 and ask > 0:
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        try:
            d = self._request("GET", "/api/v3/market/orderbook",
                              query={"category": self.CATEGORY, "symbol": symbol, "limit": str(int(limit))})
            received = time.time()
        except Exception:  # noqa: BLE001
            return None
        if isinstance(d, list):
            d = d[0] if d else {}
        if not isinstance(d, dict):
            return None

        def _levels(rows) -> list[tuple[float, float]]:
            out: list[tuple[float, float]] = []
            for row in rows or []:
                try:
                    if isinstance(row, dict):
                        p = float(row.get("p") or row.get("price") or 0)
                        q = abs(float(row.get("s") or row.get("size") or 0))
                    else:
                        p, q = float(row[0]), abs(float(row[1]))
                    if p > 0 and q > 0:
                        out.append((p, q))
                except (TypeError, ValueError, IndexError):
                    continue
            return out

        bids = _levels(d.get("bids") or d.get("buy") or d.get("b"))
        asks = _levels(d.get("asks") or d.get("sell") or d.get("a"))
        if bids and asks:
            self._record_quote_meta(symbol, d.get("ts") or d.get("timestamp"),
                                    received, "orderbook")
            return (bids, asks)
        return None

    def open_positions(self) -> dict[str, float] | None:
        try:
            rows = self._positions(None)
        except Exception:  # noqa: BLE001
            return None
        out: dict[str, float] = {}
        for r in rows:
            sym = str(r.get("symbol") or "")
            if not sym:
                continue
            signed = self._signed_qty(r)
            if abs(signed) <= 1e-12:
                continue
            out[sym] = out.get(sym, 0.0) + signed
        return out
