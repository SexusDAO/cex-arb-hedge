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
import uuid
from urllib.parse import urlencode

import requests

from executor.clients.base import (BUY, DEPOSIT_MATCH_LOOKBACK_S, HttpGetRetryable, InstrumentRules,
                                   LiveClientUnavailable, OrderResult, OrderState, RiskInfo,
                                   TRANSFER_FAILED, TRANSFER_PENDING, TRANSFER_SUCCESS, TradingClient,
                                   TransferResult, deposit_amount_matches, is_uncertain_error,
                                   make_client_order_id, map_transfer_chain, normalize_exchange_ts,
                                   request_get_with_retry, retry_after_seconds)


class BitgetClient(TradingClient):
    name = "bitget"
    live = True
    live_tested = False
    BASE = "https://api.bitget.com"
    CATEGORY = "USDT-FUTURES"
    ANCHOR = "BTCUSDT"
    PUBLIC_MARKET_PATHS = frozenset({"/api/v3/market/tickers", "/api/v3/market/orderbook"})
    NETWORK_CHAINS = {
        "TRC20": "trc20", "TRON": "trc20", "TRX": "trc20",
        "ERC20": "erc20", "ETH": "erc20", "ETHEREUM": "erc20",
        "BEP20": "bep20", "BSC": "bep20", "BNB": "bep20",
        "POLYGON": "polygon", "MATIC": "polygon", "POL": "polygon",
        "OPTIMISM": "optimism", "OP": "optimism",
        "SOL": "sol", "SOLANA": "sol",
    }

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
        self._claimed_deposit_ids: set[str] = set()
        self._hold_mode: str | None = None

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

    def _is_hedge_mode(self) -> bool:
        if self._hold_mode is None:
            try:
                d = self._request("GET", "/api/v3/account/settings", signed=True) or {}
                self._hold_mode = str(d.get("holdMode") or d.get("posMode") or "").lower()
            except Exception:  # noqa: BLE001
                self._hold_mode = ""
        return self._hold_mode == "hedge_mode"

    def _pos_side(self, side: str, reduce_only: bool) -> str | None:
        if not self._is_hedge_mode():
            return None
        is_buy = side.upper() == BUY
        if reduce_only:
            return "long" if not is_buy else "short"
        return "long" if is_buy else "short"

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
        pos_side = self._pos_side(side, reduce_only)
        if pos_side:
            body["posSide"] = pos_side
        if is_limit:
            body["price"] = f"{price:.10f}".rstrip("0").rstrip(".")
            body["timeInForce"] = "ioc"
        if reduce_only and not pos_side:
            # 双向持仓模式下平/减仓由 side + posSide 表达，无需 reduceOnly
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

    def funding_income_history(self, symbol: str, start_ts: float, end_ts: float,
                               limit: int = 100) -> list[dict] | None:
        data = self._request("GET", "/api/v3/account/bills", query={
            "category": self.CATEGORY,
            "symbol": symbol,
            "startTime": int(float(start_ts) * 1000),
            "endTime": int(float(end_ts) * 1000),
            "limit": int(limit),
        }, signed=True)
        if isinstance(data, dict):
            rows = data.get("list") or data.get("bills") or data.get("rows") or []
        elif isinstance(data, list):
            rows = data
        else:
            rows = []
        out: list[dict] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            typ = str(r.get("billType") or r.get("type") or r.get("bizType") or "")
            typ_l = typ.lower()
            if typ and not any(k in typ_l for k in ("fund", "settle")):
                continue
            raw_inc = None
            for key in ("income", "amount", "balChg", "balanceChange", "change", "sz"):
                if r.get(key) not in (None, ""):
                    raw_inc = r.get(key)
                    break
            if raw_inc is None:
                continue
            try:
                inc = float(raw_inc)
            except (TypeError, ValueError):
                continue
            ts = normalize_exchange_ts(r.get("cTime") or r.get("ts") or r.get("time")
                                       or r.get("createTime") or r.get("uTime"))
            if ts <= 0:
                continue
            out.append({"ts": ts, "income": inc,
                        "symbol": str(r.get("symbol") or symbol),
                        "type": typ or "funding", "asset": str(r.get("coin") or ""),
                        "income_id": str(r.get("billId") or r.get("id") or "")})
        out.sort(key=lambda x: x["ts"])
        return out

    def get_positions(self, symbols: list[str] | None = None) -> dict[str, float] | None:
        if symbols is None:
            return self.open_positions()
        out: dict[str, float] = {}
        try:
            for sym in [str(s) for s in symbols]:
                for r in self._positions(sym):
                    s = str(r.get("symbol") or sym)
                    signed = self._signed_qty(r)
                    if s and abs(signed) > 1e-12:
                        out[s] = out.get(s, 0.0) + signed
        except Exception:  # noqa: BLE001
            return None
        return out

    # ---------------- 直连划转 / 提现 / 到账 ----------------
    def _chain(self, network: str) -> str:
        return map_transfer_chain(network, self.NETWORK_CHAINS, lower=True)

    def withdraw_network_available(self, network: str) -> bool | None:
        raw = str(network or "").strip().upper()
        return False if raw not in self.NETWORK_CHAINS else None

    def _uta_usdt_available(self) -> float:
        try:
            d = self._request("GET", "/api/v3/account/assets", signed=True) or {}
        except Exception:  # noqa: BLE001
            return 0.0
        if isinstance(d, list):
            d = d[0] if d else {}
        for a in (d.get("assets") or []) if isinstance(d, dict) else []:
            if str(a.get("coin", "")).upper() == "USDT":
                return max(float(a.get("available") or 0), float(a.get("equity") or 0))
        return 0.0

    def transfer_futures_to_spot(self, amount: float) -> TransferResult:
        # UTA 统一账户现货/合约共享余额，提现直接从 UTA 扣款，无需内部划转
        amount = float(amount)
        return TransferResult(True, self.name, "futures_to_spot", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS, raw={"uta_noop": True})

    def transfer_spot_to_futures(self, amount: float) -> TransferResult:
        amount = float(amount)
        try:
            funding = self._request("GET", "/api/v3/account/funding-assets",
                                    query={"coin": "USDT"}, signed=True)
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "spot_to_futures", amount,
                                  error=f"bitget 资金账户查询失败：{str(exc)[:180]}")
        funding_avail = 0.0
        for row in funding if isinstance(funding, list) else []:
            if isinstance(row, dict) and str(row.get("coin") or "").upper() == "USDT":
                funding_avail += float(row.get("available") or 0.0)
        if funding_avail + 1e-9 >= amount:
            cid = uuid.uuid4().hex
            try:
                data = self._request("POST", "/api/v3/account/transfer", body={
                    "fromType": "spot", "toType": "uta",
                    "amount": f"{amount:.8f}".rstrip("0").rstrip("."),
                    "coin": "USDT", "clientOid": cid,
                }, signed=True)
            except Exception as exc:  # noqa: BLE001
                return TransferResult(False, self.name, "spot_to_futures", amount,
                                      error=f"bitget spot→UTA 划转失败：{str(exc)[:180]}")
            raw = data if isinstance(data, dict) else {}
            return TransferResult(True, self.name, "spot_to_futures", amount, net_amount=amount,
                                  transfer_id=str(raw.get("transferId") or cid),
                                  status=TRANSFER_SUCCESS, raw=dict(raw))
        if self._uta_usdt_available() + 1e-9 >= amount:
            return TransferResult(True, self.name, "spot_to_futures", amount, net_amount=amount,
                                  status=TRANSFER_SUCCESS, raw={"uta_noop": True})
        return TransferResult(False, self.name, "spot_to_futures", amount,
                              error="bitget 资金账户与 UTA 可用 USDT 均不足，无法划转")

    def withdraw_usdt(self, amount: float, network: str, address: str, memo: str = "") -> TransferResult:
        amount = float(amount)
        body = {
            "coin": "USDT",
            "transferType": "on_chain",
            "address": address,
            "size": f"{amount:.8f}".rstrip("0").rstrip("."),
            "chain": self._chain(network),
            "clientOid": uuid.uuid4().hex,
            "accountType": "uta",
        }
        if memo:
            body["tag"] = memo
        try:
            data = self._request("POST", "/api/v3/account/withdrawal", body=body, signed=True)
        except Exception as exc:  # noqa: BLE001
            if is_uncertain_error(exc):
                raise
            return TransferResult(False, self.name, "withdraw", amount,
                                  error=f"bitget 提现被拒绝：{str(exc)[:180]}")
        raw = data if isinstance(data, dict) else {}
        return TransferResult(True, self.name, "withdraw", amount,
                              transfer_id=str(raw.get("orderId") or ""),
                              status=TRANSFER_PENDING, raw=dict(raw))

    def withdraw_status(self, transfer_id: str) -> TransferResult:
        now_ms = int(time.time() * 1000)
        start_ms = now_ms - 7 * 86400 * 1000
        try:
            data = self._request("GET", "/api/v3/account/withdrawal-records", query={
                "startTime": str(start_ms), "endTime": str(now_ms), "coin": "USDT",
                "orderId": transfer_id, "limit": "20",
            }, signed=True)
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error=f"bitget 提现状态查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        rows = data if isinstance(data, list) else []
        row = next((r for r in rows if isinstance(r, dict)
                    and str(r.get("orderId") or "") == str(transfer_id)), None)
        if row is None and rows and isinstance(rows[0], dict):
            row = rows[0]
        if row is None:
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error="bitget 暂未查询到提现记录", status=TRANSFER_PENDING)
        status_txt = str(row.get("status") or "").strip().lower()
        amount = float(row.get("size") or 0.0)
        fee = float(row.get("fee") or 0.0)
        net = max(0.0, amount - fee) if amount > 0 else 0.0
        raw = dict(row)
        if status_txt == "success":
            return TransferResult(True, self.name, "withdraw_status", amount, fee_usd=fee,
                                  net_amount=net, transfer_id=transfer_id,
                                  status=TRANSFER_SUCCESS, raw=raw)
        if status_txt in ("fail", "cancel"):
            return TransferResult(False, self.name, "withdraw_status", amount, fee_usd=fee,
                                  transfer_id=transfer_id, status=TRANSFER_FAILED, final=True,
                                  error=f"bitget 提现失败/取消 status={row.get('status')}", raw=raw)
        return TransferResult(True, self.name, "withdraw_status", amount, fee_usd=fee,
                              net_amount=net, transfer_id=transfer_id,
                              status=TRANSFER_PENDING, raw=raw)

    def credit_spot_deposit(self, amount: float, since_ts: float | None = None,
                            gross_amount: float | None = None) -> TransferResult:
        amount = float(amount)
        now = time.time()
        since = float(since_ts) if since_ts else now - 3600.0
        start_s = max(0.0, since - DEPOSIT_MATCH_LOOKBACK_S)
        start_ms = int(start_s * 1000)
        end_ms = int((now + 60.0) * 1000)
        try:
            data = self._request("GET", "/api/v3/account/deposit-records", query={
                "startTime": str(start_ms), "endTime": str(end_ms),
                "coin": "USDT", "limit": "100",
            }, signed=True)
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error=f"bitget 充值记录查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        rows = data if isinstance(data, list) else []
        candidates: list[tuple[float, dict, float]] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            if str(r.get("status") or "").strip().lower() != "success":
                continue
            if str(r.get("coin") or "USDT").upper() != "USDT":
                continue
            rid = str(r.get("recordId") or r.get("orderId") or "")
            if rid and rid in self._claimed_deposit_ids:
                continue
            ts = normalize_exchange_ts(r.get("updatedTime") or r.get("createdTime"))
            if ts and ts < start_s - 60.0:
                continue
            credited = float(r.get("size") or 0.0)
            if not deposit_amount_matches(credited, amount, gross_amount):
                continue
            candidates.append((ts, r, credited))
        if not candidates:
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error="bitget 尚未查询到匹配的 USDT 充值到账记录",
                                  status=TRANSFER_PENDING)
        candidates.sort(key=lambda x: (abs(x[2] - amount), x[0]))
        row = candidates[0][1]
        rid = str(row.get("recordId") or row.get("orderId") or "")
        if rid:
            self._claimed_deposit_ids.add(rid)
        credited = float(row.get("size") or 0.0)
        return TransferResult(True, self.name, "deposit_credit", amount, fee_usd=0.0,
                              net_amount=credited, transfer_id=str(row.get("orderId") or rid),
                              status=TRANSFER_SUCCESS, raw=dict(row))
