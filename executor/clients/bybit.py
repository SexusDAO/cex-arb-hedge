"""Bybit v5 线性永续真实下单客户端。IOC 市价单，成交结果需回查一次订单。"""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import time
import uuid

import requests

from executor.clients.base import (DEPOSIT_MATCH_LOOKBACK_S, HttpGetRetryable, InstrumentRules,
                                   LiveClientUnavailable, OrderResult, OrderState, TRANSFER_FAILED,
                                   TRANSFER_PENDING, TRANSFER_SUCCESS, TradingClient, TransferResult,
                                   deposit_amount_matches, is_uncertain_error,
                                   make_client_order_id, map_transfer_chain, normalize_exchange_ts,
                                   request_get_with_retry, retry_after_seconds)


class BybitClient(TradingClient):
    name = "bybit"
    live = True
    live_tested = False
    BASE = "https://api.bybit.com"
    RECV_WINDOW = "5000"
    PUBLIC_MARKET_PATHS = frozenset({"/v5/market/tickers", "/v5/market/orderbook"})
    NETWORK_CHAINS = {
        "TRC20": "TRX", "TRON": "TRX", "TRX": "TRX",
        "ERC20": "ETH", "ETH": "ETH", "ETHEREUM": "ETH",
        "BEP20": "BSC", "BSC": "BSC", "BNB": "BSC",
        "POLYGON": "MATIC", "MATIC": "MATIC", "POL": "MATIC",
        "OPTIMISM": "OP.E", "OP": "OP.E",  # OP 是 USDT0；OP.E 才是与币安互通的原生/bridged USDT
        "SOL": "SOL", "SOLANA": "SOL",
    }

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
        self._claimed_deposit_ids: set[str] = set()
        self._hedge_mode = False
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
                contract_type=str(item.get("contractType") or ""),
                symbol_type=str(item.get("symbolType") or ""),
                market_region=str(item.get("marketRegion") or ""),
            )
        if symbol not in self._rules:
            raise LiveClientUnavailable(f"bybit: 找不到合约 {symbol}")
        return self._rules[symbol]

    def contract_mult(self, symbol: str) -> float:
        return self._mult.get(symbol, 1.0)

    @staticmethod
    def _position_idx_for(side: str, reduce_only: bool) -> int:
        is_buy = side.upper() == "BUY"
        if reduce_only:
            return 1 if not is_buy else 2
        return 1 if is_buy else 2

    def _create_order(self, body: dict, side: str, reduce_only: bool) -> dict:
        """下单；首次遇到“position idx not match position mode”时识别为对冲模式并带 positionIdx 重试。"""
        if self._hedge_mode:
            body = dict(body)
            body["positionIdx"] = self._position_idx_for(side, reduce_only)
        try:
            return self._call("POST", "/v5/order/create", body, timeout=self.order_timeout)
        except Exception as exc:  # noqa: BLE001
            msg = str(exc).lower()
            if (not self._hedge_mode) and "position idx not match position mode" in msg:
                self._hedge_mode = True
                retry_body = dict(body)
                retry_body["positionIdx"] = self._position_idx_for(side, reduce_only)
                return self._call("POST", "/v5/order/create", retry_body,
                                  timeout=self.order_timeout)
            raise

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        try:
            res = self._create_order({
                "category": "linear",
                "symbol": symbol,
                "side": side.upper(),
                "orderType": "Market",
                "qty": f"{qty:.8f}".rstrip("0").rstrip("."),
                "timeInForce": "Ioc",
                "reduceOnly": bool(reduce_only),
                "orderLinkId": cid,
            }, side, reduce_only)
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
            res = self._create_order({
                "category": "linear",
                "symbol": symbol,
                "side": side.upper(),
                "orderType": "Limit",
                "qty": f"{qty:.8f}".rstrip("0").rstrip("."),
                "price": f"{price:.10f}".rstrip("0").rstrip("."),
                "timeInForce": "Ioc",
                "reduceOnly": bool(reduce_only),
                "orderLinkId": cid,
            }, side, reduce_only)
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
        # USDT 本位永续的保证金门槛按 USDT 计；totalAvailableBalance 会按 USDT/USD
        # 指数折价（实测 50 USDT 显示 49.979），优先取 USDT 钱包余额避免 1 分钱误拒。
        for c in row.get("coin") or []:
            if str(c.get("coin", "")).upper() == "USDT":
                raw = c.get("availableToWithdraw") or c.get("walletBalance")
                if raw not in (None, ""):
                    try:
                        return max(0.0, float(raw) - float(c.get("locked") or 0))
                    except (TypeError, ValueError):
                        pass
        if row.get("totalAvailableBalance") not in (None, ""):
            return float(row.get("totalAvailableBalance") or 0)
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

    def live_derivatives_snapshot(self, symbol: str) -> dict | None:
        """实时标记价/资金费率（tickers 公开行情；转账前复验与实时 gate 用）。"""
        try:
            res = self._call("GET", "/v5/market/tickers", {"category": "linear", "symbol": symbol})
            rows = res.get("list") or []
            if not rows:
                return None
            row = rows[0]
            mark = float(row.get("markPrice") or 0)
            if mark <= 0:
                return None
            fr = row.get("fundingRate")
            return {
                "exchange": self.name, "symbol": symbol,
                "mark_price": mark,
                "index_price": float(row.get("indexPrice") or 0) or None,
                "funding_rate": float(fr) if fr not in (None, "") else None,
                "funding_interval_h": None,
                "next_funding_ts": normalize_exchange_ts(row.get("nextFundingTime")),
                "ts": time.time(), "live": True,
            }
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

    def funding_income_history(self, symbol: str, start_ts: float, end_ts: float,
                               limit: int = 100) -> list[dict] | None:
        # Bybit 统一交易账户流水：资金费体现在 funding 字段（正=收到，负=支付）
        res = self._call("GET", "/v5/account/transaction-log", {
            "accountType": "UNIFIED",
            "category": "linear",
            "symbol": symbol,
            "startTime": int(float(start_ts) * 1000),
            "endTime": int(float(end_ts) * 1000),
            "limit": int(limit),
        })
        rows = (res.get("list") if isinstance(res, dict) else None) or []
        out: list[dict] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            typ = str(r.get("type") or "")
            typ_u = typ.upper()
            raw_f = r.get("funding")
            if raw_f in (None, ""):
                continue
            try:
                inc = float(raw_f)
            except (TypeError, ValueError):
                continue
            if abs(inc) <= 1e-12:
                continue
            if typ_u and not any(k in typ_u for k in ("FUND", "SETTLE")):
                continue
            ts = normalize_exchange_ts(r.get("transactionTime") or r.get("tradeTime"))
            if ts <= 0:
                continue
            out.append({"ts": ts, "income": inc,
                        "symbol": str(r.get("symbol") or symbol),
                        "type": typ or "FUNDING",
                        "asset": str(r.get("currency") or r.get("feeCurrency") or ""),
                        "income_id": str(r.get("id") or "")})
        out.sort(key=lambda x: x["ts"])
        return out

    def get_positions(self, symbols: list[str] | None = None) -> dict[str, float] | None:
        if symbols is None:
            return self.open_positions()
        out: dict[str, float] = {}
        try:
            for sym in [str(s) for s in symbols]:
                res = self._call("GET", "/v5/position/list",
                                 {"category": "linear", "symbol": sym})
                for r in res.get("list") or []:
                    s = str(r.get("symbol") or sym)
                    qty = self._signed_position(r)
                    if s and abs(qty) > 1e-12:
                        out[s] = out.get(s, 0.0) + qty
        except Exception:  # noqa: BLE001
            return None
        return out

    # ---------------- 直连划转 / 提现 / 到账 ----------------
    def _chain(self, network: str) -> str:
        return map_transfer_chain(network, self.NETWORK_CHAINS)

    def withdraw_network_available(self, network: str) -> bool | None:
        # Bybit 原生 USDT 只映射 OP.E（OP Mainnet bridged），USDT0 的 OP/ARBI 不映射；未映射网络一律不支持回退
        raw = str(network or "").strip().upper()
        return False if raw not in self.NETWORK_CHAINS else None

    def transfer_futures_to_spot(self, amount: float) -> TransferResult:
        # UTA 统一交易账户现货/衍生品共享余额，无需内部划转
        amount = float(amount)
        return TransferResult(True, self.name, "futures_to_spot", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS, raw={"uta_noop": True})

    def transfer_spot_to_futures(self, amount: float) -> TransferResult:
        amount = float(amount)
        return TransferResult(True, self.name, "spot_to_futures", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS, raw={"uta_noop": True})

    def withdraw_usdt(self, amount: float, network: str, address: str, memo: str = "") -> TransferResult:
        amount = float(amount)
        body = {
            "coin": "USDT",
            "chain": self._chain(network),
            "address": address,
            "amount": f"{amount:.8f}".rstrip("0").rstrip("."),
            "timestamp": int((time.time() + self._offset) * 1000),
            "forceChain": 1,
            "accountType": "UTA",
            "feeType": 1,
            "requestId": uuid.uuid4().hex,
        }
        if memo:
            body["tag"] = memo
        try:
            res = self._call("POST", "/v5/asset/withdraw/create", body)
        except Exception as exc:  # noqa: BLE001
            if is_uncertain_error(exc):
                raise
            return TransferResult(False, self.name, "withdraw", amount,
                                  error=f"bybit 提现被拒绝：{str(exc)[:180]}")
        res = res if isinstance(res, dict) else {}
        wid = str(res.get("id") or "")
        return TransferResult(True, self.name, "withdraw", amount, transfer_id=wid,
                              status=TRANSFER_PENDING, raw=dict(res))

    def withdraw_status(self, transfer_id: str) -> TransferResult:
        try:
            res = self._call("GET", "/v5/asset/withdraw/query-record",
                             {"withdrawID": transfer_id, "coin": "USDT", "limit": 50})
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error=f"bybit 提现状态查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        res = res if isinstance(res, dict) else {}
        rows = res.get("rows") or []
        row = next((r for r in rows if isinstance(r, dict)
                    and str(r.get("withdrawId") or "") == str(transfer_id)), None)
        if row is None and rows and isinstance(rows[0], dict):
            row = rows[0]
        if row is None:
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error="bybit 暂未查询到提现记录", status=TRANSFER_PENDING)
        status_txt = str(row.get("status") or "").strip().lower()
        amount = float(row.get("amount") or 0.0)
        fee = float(row.get("withdrawFee") or 0.0)
        net = max(0.0, amount - fee) if amount > 0 else 0.0
        raw = dict(row)
        if status_txt in ("success", "blockchainconfirmed"):
            return TransferResult(True, self.name, "withdraw_status", amount, fee_usd=fee,
                                  net_amount=net, transfer_id=transfer_id,
                                  status=TRANSFER_SUCCESS, raw=raw)
        if status_txt in ("cancelbyuser", "reject", "fail"):
            return TransferResult(False, self.name, "withdraw_status", amount, fee_usd=fee,
                                  transfer_id=transfer_id, status=TRANSFER_FAILED, final=True,
                                  error=f"bybit 提现失败/取消 status={row.get('status')}", raw=raw)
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
            res = self._call("GET", "/v5/asset/deposit/query-record", {
                "coin": "USDT", "startTime": start_ms, "endTime": end_ms, "limit": 50,
            })
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error=f"bybit 充值记录查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        res = res if isinstance(res, dict) else {}
        rows = res.get("rows") or []
        start_s = max(0.0, since - DEPOSIT_MATCH_LOOKBACK_S)
        candidates: list[tuple[float, dict, float]] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            try:
                if int(float(r.get("status") or 0)) != 3:
                    continue
            except (TypeError, ValueError):
                continue
            if str(r.get("coin") or "USDT").upper() != "USDT":
                continue
            rid = str(r.get("id") or r.get("txID") or "")
            if rid and rid in self._claimed_deposit_ids:
                continue
            ts = normalize_exchange_ts(r.get("successAt"))
            if ts and ts < start_s - 60.0:
                continue
            credited = float(r.get("amount") or 0.0) - max(0.0, float(r.get("depositFee") or 0.0))
            if not deposit_amount_matches(credited, amount, gross_amount):
                continue
            candidates.append((ts, r, credited))
        if not candidates:
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error="bybit 尚未查询到匹配的 USDT 充值到账记录",
                                  status=TRANSFER_PENDING)
        candidates.sort(key=lambda x: (abs(x[2] - amount), x[0]))
        row = candidates[0][1]
        rid = str(row.get("id") or row.get("txID") or "")
        if rid:
            self._claimed_deposit_ids.add(rid)
        credited = float(row.get("amount") or 0.0) - max(0.0, float(row.get("depositFee") or 0.0))
        return TransferResult(True, self.name, "deposit_credit", amount, fee_usd=0.0,
                              net_amount=credited, transfer_id=str(row.get("txID") or rid),
                              status=TRANSFER_SUCCESS, raw=dict(row))
