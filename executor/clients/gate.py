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

from executor.clients.base import (BUY, InstrumentRules, LiveClientUnavailable, OrderResult, RiskInfo,
                                   TradingClient, is_uncertain_error, make_client_order_id)


class GateClient(TradingClient):
    name = "gate"
    live = True
    live_tested = False
    BASE = "https://api.gateio.ws"
    SETTLE = "usdt"

    def __init__(self, api_key: str, api_secret: str, proxies: dict | None = None,
                 timeout: float = 5.0, base_url: str | None = None,
                 order_timeout: float | None = None) -> None:
        if not api_key or not api_secret:
            raise LiveClientUnavailable("gate: 缺少 API Key/Secret（GATE_API_KEY / GATE_API_SECRET）")
        self.base = (base_url or self.BASE).rstrip("/")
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
                 timeout: float | None = None) -> dict:
        qs = urlencode(query or {})
        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if signed:
            ts = str(int(time.time()))
            payload = f"{method.upper()}\n{path}\n{qs}\n{hashlib.sha512(body_str.encode()).hexdigest()}\n{ts}"
            sign = hmac.new(self.api_secret, payload.encode(), hashlib.sha512).hexdigest()
            headers.update({"KEY": self.api_key, "Timestamp": ts, "SIGN": sign})
        url = f"{self.base}{path}" + (f"?{qs}" if qs else "")
        resp = self.session.request(method, url, data=body_str if body is not None else None,
                                    headers=headers, proxies=self.proxies,
                                    timeout=self.timeout if timeout is None else timeout)
        try:
            payload = resp.json()
        except ValueError:
            raise LiveClientUnavailable(f"gate {path} 非 JSON 响应: {resp.text[:120]}") from None
        if resp.status_code >= 400:
            raise LiveClientUnavailable(f"gate {path} HTTP {resp.status_code}: {payload}")
        return payload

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
            bids, asks = d.get("bids") or [], d.get("asks") or []
            if not bids or not asks:
                return None

            def _price(row) -> float:
                if isinstance(row, dict):
                    return float(row.get("p") or row.get("price") or 0)
                return float(row[0])

            bid, ask = _price(bids[0]), _price(asks[0])
            return (bid, ask) if bid > 0 and ask > 0 else None
        except Exception:  # noqa: BLE001
            return None

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        try:
            d = self._request("GET", f"/api/v4/futures/{self.SETTLE}/order_book",
                              query={"contract": symbol, "limit": str(int(limit))})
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
        return (bids, asks) if bids and asks else None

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
