"""Gate.io v4 USDT 永续真实下单客户端（未实盘联调，live_tested=False）。

数量单位：Gate 的 size 是「张」的整数，1 张 = quanto_multiplier 个币；
合约规格里的 1 张 = mult 个币由信号源 Leg.mult 传入（引擎换算），这里只负责原生张数。
"""
from __future__ import annotations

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


class GateClient(TradingClient):
    name = "gate"
    live = True
    live_tested = False
    BASE = "https://api.gateio.ws"
    SETTLE = "usdt"

    def __init__(self, api_key: str, api_secret: str, proxies: dict | None = None,
                 timeout: float = 5.0, base_url: str | None = None,
                 order_timeout: float | None = None,
                 market_data_base: str | None = None) -> None:
        if not api_key or not api_secret:
            raise LiveClientUnavailable("gate: 缺少 API Key/Secret（GATE_API_KEY / GATE_API_SECRET）")
        self.base = (base_url or self.BASE).rstrip("/")
        self.market_data_base = (market_data_base or "").rstrip("/")
        self.market_data_source = "mainnet_public" if self.market_data_base else "direct"
        self.api_key = api_key
        self.api_secret = api_secret.encode()
        self.proxies = proxies
        self.timeout = timeout
        self.order_timeout = float(order_timeout) if order_timeout else float(timeout)
        self.session = requests.Session()
        self._rules: dict[str, InstrumentRules] = {}
        self._fees: dict[str, float] = {}
        self._mult: dict[str, float] = {}

    # ---------------- 基础 ----------------
    def _request(self, method: str, path: str, query: dict | None = None,
                 body: dict | None = None, signed: bool = False,
                 timeout: float | None = None, use_market_data: bool = True) -> dict:
        qs = urlencode(query or {})
        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        method_u = method.upper()
        # 沙盒混合行情：只读盘口/深度走主网公开接口（无需 Key、不签名）
        public = (not signed and method_u == "GET" and use_market_data and bool(self.market_data_base)
                  and path == f"/api/v4/futures/{self.SETTLE}/order_book")

        def send() -> dict:
            headers = {"Accept": "application/json", "Content-Type": "application/json"}
            if signed:
                ts = str(int(time.time()))
                payload = (f"{method_u}\n{path}\n{qs}\n"
                           f"{hashlib.sha512(body_str.encode()).hexdigest()}\n{ts}")
                sign = hmac.new(self.api_secret, payload.encode(), hashlib.sha512).hexdigest()
                headers.update({"KEY": self.api_key, "Timestamp": ts, "SIGN": sign})
            base = self.market_data_base if public else self.base
            url = f"{base}{path}" + (f"?{qs}" if qs else "")
            resp = self.session.request(method, url, data=body_str if body is not None else None,
                                        headers=headers, proxies=self.proxies,
                                        timeout=self.timeout if timeout is None else timeout)
            status = int(getattr(resp, "status_code", 0) or 0)
            if method_u == "GET" and (status == 429 or 500 <= status <= 599):
                raise HttpGetRetryable(f"gate {path} HTTP {status}", retry_after_seconds(resp))
            try:
                payload = resp.json()
            except ValueError:
                raise LiveClientUnavailable(f"gate {path} 非 JSON 响应: {resp.text[:120]}") from None
            if status >= 400:
                raise LiveClientUnavailable(f"gate {path} HTTP {status}: {payload}")
            return payload

        if method_u == "GET":
            return request_get_with_retry(send, label=f"gate {path}")
        return send()

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        if symbol in self._rules:
            return self._rules[symbol]
        d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/contracts/{symbol}")
        self._mult[symbol] = float(d.get("quanto_multiplier") or 1.0)
        self._rules[symbol] = InstrumentRules(
            symbol=symbol,
            qty_step=1.0,
            min_qty=float(d.get("order_size_min") or 1),
            min_notional=0.0,
            price_tick=float(d.get("order_price_round") or 0) or 0.0,
        )
        return self._rules[symbol]

    def contract_mult(self, symbol: str) -> float:
        return self._mult.get(symbol, 1.0)

    def _submit(self, symbol: str, side: str, qty: float, price: float | None,
                reduce_only: bool, client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        signed_size = int(round(qty)) * (1 if side.upper() == BUY else -1)
        body = {
            "contract": symbol,
            "size": signed_size,
            "price": f"{price:.10f}".rstrip("0").rstrip(".") if price else "0",
            "tif": "ioc",
            "reduce_only": bool(reduce_only),
            "text": f"t-{cid}"[:28],
        }
        try:
            data = self._request("POST", f"/api/v4/futures/{self.SETTLE}/orders", body=body,
                                 signed=True, timeout=self.order_timeout)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, client_order_id=cid,
                               uncertain=is_uncertain_error(exc), ts=time.time())
        total = abs(float(data.get("size") or 0))
        left = abs(float(data.get("left") or 0))
        filled = max(0.0, total - left)
        avg = float(data.get("fill_price") or 0)
        ok = filled > 0
        return OrderResult(ok=ok, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=str(data.get("id", "")),
                           error="" if ok else f"未成交 status={data.get('status')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, client_order_id=cid, raw=data, ts=time.time())

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        return self._submit(symbol, side, qty, None, reduce_only, client_order_id)

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        return self._submit(symbol, side, qty, price, reduce_only, client_order_id)

    def position_qty(self, symbol: str) -> float:
        d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/positions/{symbol}", signed=True)
        return float(d.get("size") or 0)

    @staticmethod
    def _gate_text(cid: str) -> str:
        return f"t-{cid}"[:28]

    def _order_state(self, data: dict, symbol: str, cid: str) -> OrderState:
        total = abs(float(data.get("size") or 0))
        left = abs(float(data.get("left") or 0))
        filled = max(0.0, total - left)
        raw_status = str(data.get("status") or "").lower()
        finish_as = str(data.get("finish_as") or "").lower()
        if raw_status == "open":
            status = "open"
        elif raw_status == "finished" or finish_as:
            if finish_as in ("filled", "reduce_only") or (not finish_as and left <= 0 and filled > 0):
                status = "filled"
            elif finish_as:
                status = finish_as
            else:
                status = "finished"
        else:
            status = raw_status or ("filled" if filled > 0 and left <= 0 else "open")
        return OrderState(
            found=True, exchange=self.name, symbol=str(data.get("contract") or symbol),
            client_order_id=str(data.get("text") or "").removeprefix("t-") or cid,
            order_id=str(data.get("id") or ""), status=status, qty=total, filled_qty=filled,
            avg_price=float(data.get("fill_price") or 0),
            reduce_only=bool(data.get("is_reduce_only")), raw=data, ts=time.time(),
        )

    def query_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        want = self._gate_text(client_order_id)
        for st in ("open", "finished"):
            try:
                rows = self._request("GET", f"/api/v4/futures/{self.SETTLE}/orders",
                                     query={"contract": symbol, "status": st, "limit": 100},
                                     signed=True) or []
            except Exception:  # noqa: BLE001
                if st == "open":
                    continue
                raise
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if str(row.get("text") or "") == want:
                    return self._order_state(row, symbol, client_order_id)
        return OrderState(found=False, exchange=self.name, symbol=symbol,
                          client_order_id=client_order_id, ts=time.time())

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        st = self.query_order(client_order_id, symbol)
        if st is None or not st.found or st.terminal:
            return st
        try:
            data = self._request("DELETE",
                                 f"/api/v4/futures/{self.SETTLE}/orders/{st.order_id}",
                                 signed=True)
        except Exception as exc:  # noqa: BLE001
            t = str(exc).lower()
            if "order_not_found" in t or "not found" in t or "not exist" in t:
                return self.query_order(client_order_id, symbol)
            raise
        if not isinstance(data, dict):
            return self.query_order(client_order_id, symbol)
        return self._order_state(data, symbol, client_order_id)

    def ping(self) -> tuple[bool, str]:
        try:
            self._request("GET", f"/api/v4/futures/{self.SETTLE}/contracts/BTC_USDT")
            return True, "ok"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:160]

    def available_usd(self) -> float:
        d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/accounts", signed=True)
        return float(d.get("available") or 0)

    def fee_bps(self, symbol: str) -> float | None:
        if symbol in self._fees:
            return self._fees[symbol]
        try:
            d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/fee", query={"contract": symbol}, signed=True)
        except Exception:  # noqa: BLE001
            return None
        row = d.get(symbol) if isinstance(d.get(symbol), dict) else d
        rate = row.get("taker_fee")
        if rate is None:
            return None
        self._fees[symbol] = abs(float(rate)) * 10000.0
        return self._fees[symbol]

    def set_leverage(self, symbol: str, leverage: float) -> bool:
        try:
            self._request("POST", f"/api/v4/futures/{self.SETTLE}/positions/{symbol}/leverage",
                          query={"leverage": f"{float(leverage):g}"}, signed=True)
            return True
        except Exception:  # noqa: BLE001
            return False

    def position_risk(self, symbol: str) -> RiskInfo | None:
        try:
            d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/positions/{symbol}", signed=True)
        except Exception:  # noqa: BLE001
            return None
        return RiskInfo(
            exchange=self.name, symbol=symbol, position_qty=float(d.get("size") or 0),
            leverage=float(d.get("leverage") or 0),
            liq_price=float(d.get("liq_price") or 0) or None,
            margin_usd=float(d.get("margin") or 0) or None,
            maintenance_usd=float(d.get("maintenance_margin") or 0) or None,
        )

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        try:
            d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/order_book",
                              query={"contract": symbol, "limit": "1"})
            received = time.time()
            bids, asks = d.get("bids") or [], d.get("asks") or []
            if not bids or not asks:
                return None

            def _price(row) -> float:
                if isinstance(row, dict):
                    return float(row.get("p") or row.get("price") or 0)
                return float(row[0])

            bid, ask = _price(bids[0]), _price(asks[0])
            if bid > 0 and ask > 0:
                self._record_quote_meta(symbol, d.get("current") or d.get("update"),
                                        received, "order_book")
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def execution_best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        """执行侧盘口：固定走模拟盘端点，用于计算 IOC 限价；不写主网 quote_meta。"""
        try:
            d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/order_book",
                              query={"contract": symbol, "limit": "1"},
                              use_market_data=False)
            bids, asks = (d or {}).get("bids") or [], (d or {}).get("asks") or []
            if not bids or not asks:
                return None

            def _price(row) -> float:
                if isinstance(row, dict):
                    return float(row.get("p") or row.get("price") or 0)
                return float(row[0])

            bid, ask = _price(bids[0]), _price(asks[0])
            if bid > 0 and ask > 0:
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        try:
            d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/order_book",
                              query={"contract": symbol, "limit": str(int(limit))})
            received = time.time()
        except Exception:  # noqa: BLE001
            return None

        def _level(row) -> tuple[float, float] | None:
            if isinstance(row, dict):
                p = float(row.get("p") or row.get("price") or 0)
                q = float(row.get("s") or row.get("size") or 0)
            else:
                p, q = float(row[0]), float(row[1])
            q = abs(q)
            return (p, q) if p > 0 and q > 0 else None

        bids = [x for x in (_level(r) for r in (d.get("bids") or [])) if x]
        asks = [x for x in (_level(r) for r in (d.get("asks") or [])) if x]
        if bids and asks:
            self._record_quote_meta(symbol, d.get("current") or d.get("update"),
                                    received, "order_book")
            return (bids, asks)
        return None

    def open_positions(self) -> dict[str, float] | None:
        try:
            rows = self._request("GET", f"/api/v4/futures/{self.SETTLE}/positions", signed=True)
        except Exception:  # noqa: BLE001
            return None
        if isinstance(rows, dict):
            rows = rows.get("positions") or [rows]
        out: dict[str, float] = {}
        for r in rows if isinstance(rows, list) else []:
            sym = str(r.get("contract") or "")
            qty = float(r.get("size") or 0)
            if sym and abs(qty) > 1e-12:
                out[sym] = out.get(sym, 0.0) + qty
        return out
