"""Binance USDⓈ-M 永续真实下单客户端（MARKET 单本身就是 IOC 语义）。

注意：默认 DRY_RUN，只有在 .env 里 DRY_RUN=false 且配好密钥时才会走到这里。
live_tested=False 表示尚未用真实账户跑通小额验证，第一次务必 $20 级别试单。
"""
from __future__ import annotations

import hashlib
import hmac
import time
from urllib.parse import urlencode

import requests

from executor.clients.base import (BUY, DEPOSIT_MATCH_LOOKBACK_S, HttpGetRetryable, InstrumentRules,
                                   LiveClientUnavailable, OrderResult, OrderState, TRANSFER_FAILED,
                                   TRANSFER_PENDING, TRANSFER_SUCCESS, TradingClient, TransferResult,
                                   deposit_amount_matches, is_uncertain_error,
                                   make_client_order_id, map_transfer_chain, normalize_exchange_ts,
                                   request_get_with_retry, retry_after_seconds)


class BinanceClient(TradingClient):
    name = "binance"
    live = True
    live_tested = False
    BASE = "https://fapi.binance.com"
    SAPI_BASE = "https://api.binance.com"
    PUBLIC_MARKET_PATHS = frozenset({"/fapi/v1/ticker/bookTicker", "/fapi/v1/depth",
                                     "/fapi/v1/premiumIndex"})
    NETWORK_CHAINS = {
        "TRC20": "TRX", "TRON": "TRX", "TRX": "TRX",
        "ERC20": "ETH", "ETH": "ETH", "ETHEREUM": "ETH",
        "BEP20": "BSC", "BSC": "BSC", "BNB": "BSC",
        "POLYGON": "MATIC", "MATIC": "MATIC", "POL": "MATIC",
        "OPTIMISM": "OPTIMISM", "OP": "OPTIMISM",
        "SOL": "SOL", "SOLANA": "SOL",
    }

    def __init__(self, api_key: str, api_secret: str, proxies: dict | None = None,
                 timeout: float = 5.0, recv_window: int = 5000, base_url: str | None = None,
                 order_timeout: float | None = None,
                 market_data_base: str | None = None,
                 sapi_base: str | None = None) -> None:
        if not api_key or not api_secret:
            raise LiveClientUnavailable("binance: 缺少 API Key/Secret（BINANCE_API_KEY / BINANCE_API_SECRET）")
        self.base = (base_url or self.BASE).rstrip("/")
        self.sapi_base = (sapi_base or (self.SAPI_BASE if not base_url else base_url)).rstrip("/")
        self.market_data_base = (market_data_base or "").rstrip("/")
        self.market_data_source = "mainnet_public" if self.market_data_base else "direct"
        self.api_key = api_key
        self.api_secret = api_secret.encode()
        self.proxies = proxies
        self.timeout = timeout
        self.order_timeout = float(order_timeout) if order_timeout else float(timeout)
        self.recv_window = recv_window
        self.session = requests.Session()
        self.session.headers.update({"X-MBX-APIKEY": api_key})
        self._rules: dict[str, InstrumentRules] = {}
        self._rules_loaded = False
        self._offset = 0.0
        self._claimed_deposit_ids: set[str] = set()
        self._dual_side: bool | None = None
        self._sync_time()

    # ---------------- 基础 ----------------
    def _sync_time(self) -> None:
        try:
            r = self.session.get(f"{self.base}/fapi/v1/time", proxies=self.proxies, timeout=self.timeout)
            self._offset = r.json()["serverTime"] / 1000.0 - time.time()
        except Exception:  # noqa: BLE001
            self._offset = 0.0

    def _request(self, method: str, path: str, params: dict, signed: bool,
                 timeout: float | None = None, use_market_data: bool = True,
                 host: str | None = None) -> dict:
        params = dict(params)
        method_u = method.upper()
        # 沙盒混合行情：只读盘口/深度走主网公开接口，不带模拟盘 API Key、不签名
        public = (not signed and use_market_data and bool(self.market_data_base)
                  and path in self.PUBLIC_MARKET_PATHS)

        def send() -> dict:
            base = host or (self.market_data_base if public else self.base)
            if signed:
                p = dict(params)
                p["timestamp"] = int((time.time() + self._offset) * 1000)
                p["recvWindow"] = self.recv_window
                qs = urlencode(p)
                sig = hmac.new(self.api_secret, qs.encode(), hashlib.sha256).hexdigest()
                qs = f"{qs}&signature={sig}"
                url = f"{base}{path}?{qs}"
                body = None
                query = None
            else:
                p = dict(params)
                url = f"{base}{path}"
                body = None
                query = p
            resp = self.session.request(method, url, data=body, params=query,
                                        headers={"X-MBX-APIKEY": ""} if public else None,
                                        proxies=self.proxies,
                                        timeout=self.timeout if timeout is None else timeout)
            status = int(getattr(resp, "status_code", 0) or 0)
            if method_u == "GET" and (status == 429 or 500 <= status <= 599):
                raise HttpGetRetryable(f"binance {path} HTTP {status}", retry_after_seconds(resp))
            try:
                payload = resp.json()
            except ValueError:
                raise LiveClientUnavailable(f"binance {path} 非 JSON 响应: {resp.text[:120]}") from None
            if status >= 400:
                raise LiveClientUnavailable(f"binance {path} HTTP {status}: {payload.get('msg', payload)}")
            return payload

        if method_u == "GET":
            return request_get_with_retry(send, label=f"binance {path}")
        return send()

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        if symbol in self._rules:
            return self._rules[symbol]
        if not self._rules_loaded:
            data = self._request("GET", "/fapi/v1/exchangeInfo", {}, signed=False)
            for s in data.get("symbols", []):
                filters = {f["filterType"]: f for f in s.get("filters", [])}
                lot = filters.get("LOT_SIZE", {})
                market_lot = filters.get("MARKET_LOT_SIZE", {})
                notional = filters.get("MIN_NOTIONAL", {})
                rules = InstrumentRules(
                    symbol=s["symbol"],
                    qty_step=float(market_lot.get("stepSize") or lot.get("stepSize") or 0) or 0.0,
                    min_qty=float(lot.get("minQty") or 0) or 0.0,
                    min_notional=float(notional.get("notional") or 0) or 0.0,
                    price_tick=float(filters.get("PRICE_FILTER", {}).get("tickSize") or 0) or 0.0,
                    contract_type=str(s.get("contractType") or ""),
                    underlying_type=str(s.get("underlyingType") or ""),
                    underlying_subtypes=tuple(str(x) for x in (s.get("underlyingSubType") or ())),
                )
                self._rules[s["symbol"]] = rules
            self._rules_loaded = True
        if symbol not in self._rules:
            raise LiveClientUnavailable(f"binance: 找不到合约 {symbol}")
        return self._rules[symbol]

    def _fill_price(self, data: dict, filled: float) -> float:
        avg = float(data.get("avgPrice") or 0) or (
            float(data.get("cumQuote") or 0) / filled if filled else 0.0
        )
        if avg > 0 or filled <= 0 or not data.get("orderId"):
            return avg
        try:
            d = self._request("GET", "/fapi/v1/order",
                              {"symbol": data.get("symbol"), "orderId": data["orderId"]}, signed=True)
        except Exception:  # noqa: BLE001
            return avg
        return float(d.get("avgPrice") or 0) or (
            float(d.get("cumQuote") or 0) / filled if filled else 0.0
        )

    def _is_dual_side(self) -> bool:
        if self._dual_side is None:
            try:
                d = self._request("GET", "/fapi/v1/positionSide/dual", {}, signed=True)
                self._dual_side = str((d or {}).get("dualSidePosition")).lower() == "true"
            except Exception:  # noqa: BLE001
                self._dual_side = False
        return self._dual_side

    def _position_side(self, side: str, reduce_only: bool) -> str | None:
        if not self._is_dual_side():
            return None
        is_buy = side.upper() == BUY
        return "LONG" if (is_buy != bool(reduce_only)) else "SHORT"

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        pos_side = self._position_side(side, reduce_only)
        params = {
            "symbol": symbol,
            "side": side.upper(),
            "type": "MARKET",
            "quantity": f"{qty:.8f}".rstrip("0").rstrip("."),
            "newOrderRespType": "RESULT",
            "newClientOrderId": cid,
        }
        if pos_side:
            # 双向持仓模式下不能携带 reduceOnly，平仓由反向 side + positionSide 完成
            params["positionSide"] = pos_side
        else:
            params["reduceOnly"] = "true" if reduce_only else "false"
        try:
            data = self._request("POST", "/fapi/v1/order", params,
                                 signed=True, timeout=self.order_timeout)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, client_order_id=cid,
                               uncertain=is_uncertain_error(exc), ts=time.time())
        filled = float(data.get("executedQty") or 0)
        avg = self._fill_price(data, filled)
        ok = filled > 0
        return OrderResult(ok=ok, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=str(data.get("orderId", "")),
                           error="" if ok else f"未成交 status={data.get('status')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, client_order_id=cid, raw=data, ts=time.time())

    def position_qty(self, symbol: str) -> float:
        data = self._request("GET", "/fapi/v2/positionRisk", {"symbol": symbol}, signed=True)
        rows = data if isinstance(data, list) else [data]
        return sum(float(r.get("positionAmt") or 0) for r in rows)

    # ---------------- 分批建仓 / 风控 ----------------
    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        pos_side = self._position_side(side, reduce_only)
        params = {
            "symbol": symbol,
            "side": side.upper(),
            "type": "LIMIT",
            "timeInForce": "IOC",
            "quantity": f"{qty:.8f}".rstrip("0").rstrip("."),
            "price": f"{price:.10f}".rstrip("0").rstrip("."),
            "newOrderRespType": "RESULT",
            "newClientOrderId": cid,
        }
        if pos_side:
            params["positionSide"] = pos_side
        else:
            params["reduceOnly"] = "true" if reduce_only else "false"
        try:
            data = self._request("POST", "/fapi/v1/order", params,
                                 signed=True, timeout=self.order_timeout)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, client_order_id=cid,
                               uncertain=is_uncertain_error(exc), ts=time.time())
        filled = float(data.get("executedQty") or 0)
        avg = self._fill_price(data, filled)
        ok = filled > 0
        return OrderResult(ok=ok, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=str(data.get("orderId", "")),
                           error="" if ok else f"限价未成交 status={data.get('status')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, client_order_id=cid, raw=data, ts=time.time())

    @staticmethod
    def _order_state(data: dict, symbol: str, cid: str) -> OrderState:
        filled = float(data.get("executedQty") or 0)
        avg = float(data.get("avgPrice") or 0) or (
            float(data.get("cumQuote") or 0) / filled if filled else 0.0
        )
        ro = data.get("reduceOnly")
        return OrderState(
            found=True, exchange="binance", symbol=str(data.get("symbol") or symbol),
            client_order_id=str(data.get("clientOrderId") or cid),
            order_id=str(data.get("orderId") or ""), status=str(data.get("status") or ""),
            qty=float(data.get("origQty") or 0), filled_qty=filled, avg_price=avg,
            reduce_only=bool(ro) if isinstance(ro, bool) else str(ro).lower() == "true",
            raw=data, ts=time.time(),
        )

    @staticmethod
    def _not_found(exc: BaseException) -> bool:
        t = str(exc).lower()
        return "-2013" in t or "does not exist" in t or "unknown order" in t

    def query_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        try:
            data = self._request("GET", "/fapi/v1/order",
                                 {"symbol": symbol, "origClientOrderId": client_order_id}, signed=True)
        except Exception as exc:  # noqa: BLE001
            if self._not_found(exc):
                return OrderState(found=False, exchange=self.name, symbol=symbol,
                                  client_order_id=client_order_id, ts=time.time())
            raise
        if not isinstance(data, dict):
            raise LiveClientUnavailable(f"binance 查单响应异常: {str(data)[:120]}")
        return self._order_state(data, symbol, client_order_id)

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        try:
            data = self._request("DELETE", "/fapi/v1/order",
                                 {"symbol": symbol, "origClientOrderId": client_order_id}, signed=True)
        except Exception as exc:  # noqa: BLE001
            if self._not_found(exc):
                return OrderState(found=False, exchange=self.name, symbol=symbol,
                                  client_order_id=client_order_id, ts=time.time())
            raise
        if not isinstance(data, dict):
            raise LiveClientUnavailable(f"binance 撤单响应异常: {str(data)[:120]}")
        return self._order_state(data, symbol, client_order_id)

    def ping(self) -> tuple[bool, str]:
        try:
            self._request("GET", "/fapi/v1/ping", {}, signed=False)
            return True, "ok"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:160]

    def available_usd(self) -> float:
        rows = self._request("GET", "/fapi/v2/balance", {}, signed=True)
        for r in rows if isinstance(rows, list) else []:
            if str(r.get("asset", "")).upper() == "USDT":
                return float(r.get("availableBalance") or 0)
        return 0.0

    def spot_available_usd(self) -> float:
        """Binance 现货账户可用 USDT（中心所 hub 统一归拢/分配口径；走 SAPI 签名接口）。"""
        data = self._request("GET", "/api/v3/account", {}, signed=True, host=self.sapi_base)
        for b in (data.get("balances") or []) if isinstance(data, dict) else []:
            if str(b.get("asset", "")).upper() == "USDT":
                return float(b.get("free") or 0.0)
        return 0.0

    def live_derivatives_snapshot(self, symbol: str) -> dict | None:
        """实时标记价/指数价/资金费率（公开 premiumIndex；转账前复验与实时 gate 用）。"""
        try:
            d = self._request("GET", "/fapi/v1/premiumIndex", {"symbol": symbol}, signed=False)
            if not isinstance(d, dict):
                return None
            mark = float(d.get("markPrice") or 0)
            if mark <= 0:
                return None
            funding = d.get("lastFundingRate")
            return {
                "exchange": self.name, "symbol": symbol,
                "mark_price": mark,
                "index_price": float(d.get("indexPrice") or 0) or None,
                "funding_rate": float(funding) if funding is not None and str(funding) != "" else None,
                "funding_interval_h": None,
                "next_funding_ts": normalize_exchange_ts(d.get("nextFundingTime")),
                "ts": time.time(), "live": True,
            }
        except Exception:  # noqa: BLE001
            return None

    def fee_bps(self, symbol: str) -> float | None:
        cache = getattr(self, "_fees", None)
        if cache is None:
            cache = self._fees = {}
        if symbol in cache:
            return cache[symbol]
        data = self._request("GET", "/fapi/v1/commissionRate", {"symbol": symbol}, signed=True)
        rate = data.get("takerCommissionRate")
        if rate is None:
            return None
        cache[symbol] = float(rate) * 10000.0
        return cache[symbol]

    def set_leverage(self, symbol: str, leverage: float) -> bool:
        try:
            self._request("POST", "/fapi/v1/leverage", {"symbol": symbol, "leverage": int(round(leverage))}, signed=True)
            return True
        except Exception:  # noqa: BLE001
            return False

    def position_risk(self, symbol: str):
        from executor.clients.base import RiskInfo
        data = self._request("GET", "/fapi/v2/positionRisk", {"symbol": symbol}, signed=True)
        rows = data if isinstance(data, list) else [data]
        if not rows:
            return None
        r = rows[0]
        qty = float(r.get("positionAmt") or 0)
        mark = float(r.get("markPrice") or 0) or None
        liq = float(r.get("liquidationPrice") or 0) or None
        return RiskInfo(
            exchange=self.name, symbol=symbol, position_qty=qty,
            leverage=float(r.get("leverage") or 0),
            mark_price=mark, liq_price=liq,
            margin_usd=float(r.get("positionInitialMargin") or r.get("margin") or 0) or None,
            maintenance_usd=float(r.get("maintMargin") or 0) or None,
        )

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        try:
            d = self._request("GET", "/fapi/v1/ticker/bookTicker", {"symbol": symbol}, signed=False)
            received = time.time()
            bid, ask = float(d.get("bidPrice") or 0), float(d.get("askPrice") or 0)
            if bid > 0 and ask > 0:
                self._record_quote_meta(symbol, d.get("time"), received, "bookTicker")
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def execution_best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        """执行侧盘口：固定走模拟盘端点（demo/testnet），用于计算 IOC 限价；不写主网 quote_meta。"""
        try:
            d = self._request("GET", "/fapi/v1/ticker/bookTicker", {"symbol": symbol},
                              signed=False, use_market_data=False)
            if not isinstance(d, dict):
                return None
            bid, ask = float(d.get("bidPrice") or 0), float(d.get("askPrice") or 0)
            if bid > 0 and ask > 0:
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        try:
            d = self._request("GET", "/fapi/v1/depth", {"symbol": symbol, "limit": int(limit)}, signed=False)
            received = time.time()
            bids = [(float(p), float(q)) for p, q in (d.get("bids") or []) if float(p) > 0 and float(q) > 0]
            asks = [(float(p), float(q)) for p, q in (d.get("asks") or []) if float(p) > 0 and float(q) > 0]
            if bids and asks:
                self._record_quote_meta(symbol, d.get("E") or d.get("T"), received, "depth")
                return (bids, asks)
            return None
        except Exception:  # noqa: BLE001
            return None

    def open_positions(self) -> dict[str, float] | None:
        try:
            rows = self._request("GET", "/fapi/v2/positionRisk", {}, signed=True)
        except Exception:  # noqa: BLE001
            return None
        out: dict[str, float] = {}
        for r in rows if isinstance(rows, list) else [rows]:
            sym = str(r.get("symbol") or "")
            qty = float(r.get("positionAmt") or 0)
            if sym and abs(qty) > 1e-12:
                out[sym] = out.get(sym, 0.0) + qty
        return out

    def funding_income_history(self, symbol: str, start_ts: float, end_ts: float,
                               limit: int = 100) -> list[dict] | None:
        data = self._request("GET", "/fapi/v1/income", {
            "symbol": symbol,
            "incomeType": "FUNDING_FEE",
            "startTime": int(float(start_ts) * 1000),
            "endTime": int(float(end_ts) * 1000),
            "limit": int(limit),
        }, signed=True)
        rows = data if isinstance(data, list) else (
            (data.get("rows") if isinstance(data, dict) else None) or [])
        out: list[dict] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            try:
                inc = float(r.get("income") or 0.0)
            except (TypeError, ValueError):
                continue
            ts = normalize_exchange_ts(r.get("time"))
            if ts <= 0:
                continue
            out.append({"ts": ts, "income": inc,
                        "symbol": str(r.get("symbol") or symbol),
                        "type": str(r.get("incomeType") or "FUNDING_FEE"),
                        "asset": str(r.get("asset") or ""),
                        "income_id": str(r.get("tranId") or "")})
        out.sort(key=lambda x: x["ts"])
        return out

    def get_positions(self, symbols: list[str] | None = None) -> dict[str, float] | None:
        if symbols is None:
            return self.open_positions()
        out: dict[str, float] = {}
        try:
            for sym in [str(s) for s in symbols]:
                rows = self._request("GET", "/fapi/v2/positionRisk", {"symbol": sym}, signed=True)
                for r in rows if isinstance(rows, list) else [rows]:
                    s = str(r.get("symbol") or sym)
                    qty = float(r.get("positionAmt") or 0)
                    if s and abs(qty) > 1e-12:
                        out[s] = out.get(s, 0.0) + qty
        except Exception:  # noqa: BLE001
            return None
        return out

    # ---------------- 直连划转 / 提现 / 到账 ----------------
    def _chain(self, network: str) -> str:
        return map_transfer_chain(network, self.NETWORK_CHAINS)

    def withdraw_network_available(self, network: str) -> bool | None:
        """Binance USDT 链级提现开关（/capital/config/getall 的 networkList.withdrawEnable）。"""
        raw = str(network or "").strip().upper()
        if raw not in self.NETWORK_CHAINS:
            return False
        chain = self._chain(network)
        try:
            rows = self._request("GET", "/sapi/v1/capital/config/getall", {}, True,
                                 host=self.sapi_base) or []
        except Exception:  # noqa: BLE001
            return None
        coin = next((r for r in rows if isinstance(r, dict)
                     and str(r.get("coin") or "").strip().upper() == "USDT"), None)
        if coin is None:
            return False
        row = next((r for r in (coin.get("networkList") or []) if isinstance(r, dict)
                    and str(r.get("network") or "").strip().upper() == chain.upper()), None)
        if row is None:
            return False
        en = row.get("withdrawEnable")
        if en is None:
            return None
        return bool(en) if isinstance(en, bool) else str(en).strip().lower() in ("true", "1")

    def deposit_network_available(self, network: str) -> bool | None:
        """Binance USDT 链级充值开关（/capital/config/getall 的 networkList.depositEnable）。"""
        raw = str(network or "").strip().upper()
        if raw not in self.NETWORK_CHAINS:
            return False
        chain = self._chain(network)
        try:
            rows = self._request("GET", "/sapi/v1/capital/config/getall", {}, True,
                                 host=self.sapi_base) or []
        except Exception:  # noqa: BLE001
            return None
        coin = next((r for r in rows if isinstance(r, dict)
                     and str(r.get("coin") or "").strip().upper() == "USDT"), None)
        if coin is None:
            return False
        row = next((r for r in (coin.get("networkList") or []) if isinstance(r, dict)
                    and str(r.get("network") or "").strip().upper() == chain.upper()), None)
        if row is None:
            return False
        en = row.get("depositEnable")
        if en is None:
            return None
        return bool(en) if isinstance(en, bool) else str(en).strip().lower() in ("true", "1")

    def _futures_transfer(self, amount: float, move_type: int, action: str) -> TransferResult:
        amount = float(amount)
        try:
            data = self._request("POST", "/sapi/v1/futures/transfer", {
                "asset": "USDT",
                "amount": f"{amount:.8f}".rstrip("0").rstrip("."),
                "type": move_type,
            }, signed=True, host=self.sapi_base)
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, action, amount,
                                  error=f"binance {action} 失败：{str(exc)[:180]}")
        raw = data if isinstance(data, dict) else {}
        return TransferResult(True, self.name, action, amount, net_amount=amount,
                              transfer_id=str(raw.get("tranId") or ""),
                              status=TRANSFER_SUCCESS, raw=dict(raw))

    def transfer_futures_to_spot(self, amount: float) -> TransferResult:
        return self._futures_transfer(amount, 2, "futures_to_spot")

    def transfer_spot_to_futures(self, amount: float) -> TransferResult:
        return self._futures_transfer(amount, 1, "spot_to_futures")

    def withdraw_usdt(self, amount: float, network: str, address: str, memo: str = "") -> TransferResult:
        amount = float(amount)
        cid = make_client_order_id("bin")
        params = {
            "coin": "USDT",
            "withdrawOrderId": cid,
            "network": self._chain(network),
            "address": address,
            "amount": f"{amount:.8f}".rstrip("0").rstrip("."),
        }
        if memo:
            params["addressTag"] = memo
        data = None
        for attempt in range(3):
            try:
                data = self._request("POST", "/sapi/v1/capital/withdraw/apply", params,
                                     signed=True, host=self.sapi_base)
                break
            except Exception as exc:  # noqa: BLE001
                if is_uncertain_error(exc):
                    raise
                # 031031：期货→现货划转后币安提现侧余额可见性短暂滞后，明确 400 未受理，可安全延后重试
                if "031031" in str(exc) and attempt < 2:
                    time.sleep(1.0)
                    continue
                return TransferResult(False, self.name, "withdraw", amount,
                                      error=f"binance 提现被拒绝：{str(exc)[:180]}")
        raw = dict(data) if isinstance(data, dict) else {}
        raw.setdefault("withdrawOrderId", cid)
        return TransferResult(True, self.name, "withdraw", amount, transfer_id=cid,
                              status=TRANSFER_PENDING, raw=raw)

    def withdraw_status(self, transfer_id: str) -> TransferResult:
        try:
            rows = self._request("GET", "/sapi/v1/capital/withdraw/history",
                                 {"coin": "USDT", "withdrawOrderId": transfer_id},
                                 signed=True, host=self.sapi_base)
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error=f"binance 提现状态查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        rows = rows if isinstance(rows, list) else []
        row = next((r for r in rows if isinstance(r, dict)
                    and str(r.get("withdrawOrderId") or "") == str(transfer_id)), None)
        if row is None and rows and isinstance(rows[0], dict):
            row = rows[0]
        if row is None:
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error="binance 暂未查询到提现记录", status=TRANSFER_PENDING)
        try:
            code = int(float(row.get("status") or 0))
        except (TypeError, ValueError):
            code = 0
        amount = float(row.get("amount") or 0.0)
        fee = float(row.get("transactionFee") or 0.0)
        net = max(0.0, amount - fee) if amount > 0 else 0.0
        raw = dict(row)
        if code == 6:
            return TransferResult(True, self.name, "withdraw_status", amount, fee_usd=fee,
                                  net_amount=net, transfer_id=transfer_id,
                                  status=TRANSFER_SUCCESS, raw=raw)
        if code in (1, 3, 5):
            return TransferResult(False, self.name, "withdraw_status", amount, fee_usd=fee,
                                  transfer_id=transfer_id, status=TRANSFER_FAILED, final=True,
                                  error=f"binance 提现失败/取消 status={code}", raw=raw)
        return TransferResult(True, self.name, "withdraw_status", amount, fee_usd=fee,
                              net_amount=net, transfer_id=transfer_id,
                              status=TRANSFER_PENDING, raw=raw)

    def credit_spot_deposit(self, amount: float, since_ts: float | None = None,
                            gross_amount: float | None = None) -> TransferResult:
        amount = float(amount)
        now = time.time()
        since = float(since_ts) if since_ts else now - 3600.0
        start_ms = max(0, int((since - DEPOSIT_MATCH_LOOKBACK_S) * 1000))
        end_ms = int((now + 60.0) * 1000)
        try:
            rows = self._request("GET", "/sapi/v1/capital/deposit/hisrec", {
                "coin": "USDT", "startTime": start_ms, "endTime": end_ms, "limit": 100,
            }, signed=True, host=self.sapi_base)
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error=f"binance 充值记录查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        rows = rows if isinstance(rows, list) else []
        start_s = max(0.0, since - DEPOSIT_MATCH_LOOKBACK_S)
        candidates: list[tuple[float, dict, float]] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            try:
                if int(float(r.get("status") or 0)) != 1:
                    continue
            except (TypeError, ValueError):
                continue
            if str(r.get("coin") or "USDT").upper() != "USDT":
                continue
            rid = str(r.get("id") or r.get("txId") or "")
            if rid and rid in self._claimed_deposit_ids:
                continue
            ts = normalize_exchange_ts(r.get("completeTime") or r.get("insertTime"))
            if ts and ts < start_s - 60.0:
                continue
            credited = float(r.get("amount") or 0.0)
            if not deposit_amount_matches(credited, amount, gross_amount):
                continue
            candidates.append((ts, r, credited))
        if not candidates:
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error="binance 尚未查询到匹配的 USDT 充值到账记录",
                                  status=TRANSFER_PENDING)
        candidates.sort(key=lambda x: (abs(x[2] - amount), x[0]))
        row = candidates[0][1]
        rid = str(row.get("id") or row.get("txId") or "")
        if rid:
            self._claimed_deposit_ids.add(rid)
        credited = float(row.get("amount") or 0.0)
        return TransferResult(True, self.name, "deposit_credit", amount, fee_usd=0.0,
                              net_amount=credited, transfer_id=str(row.get("txId") or rid),
                              status=TRANSFER_SUCCESS, raw=dict(row))
