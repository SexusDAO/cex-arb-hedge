"""OKX v5 永续（SWAP）真实下单客户端（未实盘联调，live_tested=False）。

数量单位：OKX 的 sz 是「张」，1 张 = ctVal × ctMult 个币；账户需为单向持仓（net）模式。
签名：OK-ACCESS-SIGN = base64(HMAC_SHA256(secret, timestamp + METHOD + requestPath + body))。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import urlencode

import requests

from executor.clients.base import (BUY, DEPOSIT_MATCH_LOOKBACK_S, HttpGetRetryable, InstrumentRules,
                                   LiveClientUnavailable, OrderResult, OrderState, RiskInfo,
                                   TRANSFER_FAILED, TRANSFER_PENDING, TRANSFER_SUCCESS, TradingClient,
                                   TransferResult, deposit_amount_matches, is_uncertain_error,
                                   make_client_order_id, normalize_exchange_ts,
                                   request_get_with_retry, retry_after_seconds)


class OkxClient(TradingClient):
    name = "okx"
    live = True
    live_tested = False
    BASE = "https://www.okx.com"
    PUBLIC_MARKET_PATHS = frozenset({"/api/v5/market/ticker", "/api/v5/market/books",
                                     "/api/v5/public/funding-rate", "/api/v5/public/mark-price"})
    NETWORK_CHAINS = {
        "TRC20": "USDT-TRC20", "TRON": "USDT-TRC20", "TRX": "USDT-TRC20",
        "ERC20": "USDT-ERC20", "ETH": "USDT-ERC20", "ETHEREUM": "USDT-ERC20",
        "BEP20": "USDT-BEP20", "BSC": "USDT-BEP20", "BNB": "USDT-BEP20",
        "POLYGON": "USDT-Polygon", "MATIC": "USDT-Polygon", "POL": "USDT-Polygon",
        "OPTIMISM": "USDT-Optimism", "OP": "USDT-Optimism",
        "SOL": "USDT-Solana", "SOLANA": "USDT-Solana",
    }
    FUNDING_ACCOUNT = "6"
    TRADING_ACCOUNT = "18"

    def __init__(self, api_key: str, api_secret: str, passphrase: str = "",
                 proxies: dict | None = None, timeout: float = 5.0,
                 base_url: str | None = None, demo: bool = False,
                 order_timeout: float | None = None,
                 market_data_base: str | None = None) -> None:
        if not api_key or not api_secret or not passphrase:
            raise LiveClientUnavailable(
                "okx: 缺少 API Key/Secret/Passphrase（OKX_API_KEY / OKX_API_SECRET / OKX_API_PASSPHRASE）")
        self.base = (base_url or self.BASE).rstrip("/")
        self.market_data_base = (market_data_base or "").rstrip("/")
        self.market_data_source = "mainnet_public" if self.market_data_base else "direct"
        self.demo = bool(demo)  # 模拟盘：同域名 + 请求头 x-simulated-trading: 1 + 模拟盘专用 API Key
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
        self._pos_mode: str | None = None
        self._claimed_deposit_ids: set[str] = set()
        self._deposit_to_account: dict[str, str] = {}
        self._last_deposit_chain: str = ""

    # ---------------- 基础 ----------------
    @staticmethod
    def _timestamp() -> str:
        # 使用 time.time() 派生，确保进程内交易所时钟校准对 OKX 签名同样生效
        return datetime.fromtimestamp(time.time(), timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    def _request(self, method: str, path: str, query: dict | None = None,
                 body: dict | None = None, signed: bool = False,
                 timeout: float | None = None, use_market_data: bool = True):
        qs = urlencode(query or {})
        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        method_u = method.upper()
        request_path = path + (f"?{qs}" if qs and method_u == "GET" else "")
        # 沙盒混合行情：只读盘口/深度走主网公开接口，不带模拟盘 x-simulated-trading 头与 API Key
        public = (not signed and method_u == "GET" and use_market_data
                  and bool(self.market_data_base) and path in self.PUBLIC_MARKET_PATHS)

        def send():
            headers = {"Content-Type": "application/json", "Accept": "application/json"}
            if self.demo and not public:
                headers["x-simulated-trading"] = "1"
            if signed:
                ts = self._timestamp()
                payload = f"{ts}{method_u}{request_path}{body_str}"
                sign = base64.b64encode(
                    hmac.new(self.api_secret, payload.encode(), hashlib.sha256).digest()).decode()
                headers.update({"OK-ACCESS-KEY": self.api_key, "OK-ACCESS-SIGN": sign,
                                "OK-ACCESS-TIMESTAMP": ts, "OK-ACCESS-PASSPHRASE": self.passphrase})
            base = self.market_data_base if public else self.base
            url = f"{base}{path}" + (f"?{qs}" if qs else "")
            resp = self.session.request(method, url, data=body_str if body is not None else None,
                                        headers=headers, proxies=self.proxies,
                                        timeout=self.timeout if timeout is None else timeout)
            status = int(getattr(resp, "status_code", 0) or 0)
            if method_u == "GET" and (status == 429 or 500 <= status <= 599):
                raise HttpGetRetryable(f"okx {path} HTTP {status}", retry_after_seconds(resp))
            try:
                payload = resp.json()
            except ValueError:
                raise LiveClientUnavailable(f"okx {path} 非 JSON 响应: {resp.text[:120]}") from None
            if not isinstance(payload, dict):
                payload = {}
            code = str(payload.get("code", "0"))
            if status >= 400 or code != "0":
                detail = ""
                rows = payload.get("data")
                if isinstance(rows, list) and rows and isinstance(rows[0], dict):
                    detail = f" ({rows[0].get('sCode')}: {rows[0].get('sMsg')})"
                if method_u == "GET" and code in ("50011", "50013"):
                    raise HttpGetRetryable(
                        f"okx {path} HTTP {status} code={code} 限流: {payload.get('msg')}{detail}",
                        retry_after_seconds(resp))
                raise LiveClientUnavailable(
                    f"okx {path} HTTP {status} code={payload.get('code')}: {payload.get('msg')}{detail}")
            return payload.get("data")

        if method_u == "GET":
            return request_get_with_retry(send, label=f"okx {path}")
        return send()

    # ---------------- 接口 ----------------
    def instrument(self, symbol: str) -> InstrumentRules:
        if symbol in self._rules:
            return self._rules[symbol]
        data = self._request("GET", "/api/v5/public/instruments", query={"instType": "SWAP", "instId": symbol})
        for d in data or []:
            if d.get("instId") != symbol:
                continue
            self._mult[symbol] = float(d.get("ctVal") or 1.0) * float(d.get("ctMult") or 1.0)
            self._rules[symbol] = InstrumentRules(
                symbol=symbol,
                qty_step=float(d.get("lotSz") or 0),
                min_qty=float(d.get("minSz") or 0),
                min_notional=0.0,
                price_tick=float(d.get("tickSz") or 0),
            )
        if symbol not in self._rules:
            raise LiveClientUnavailable(f"okx: 找不到合约 {symbol}")
        return self._rules[symbol]

    def contract_mult(self, symbol: str) -> float:
        return self._mult.get(symbol, 1.0)

    def _pos_side(self, side: str, reduce_only: bool) -> str | None:
        if self._pos_mode is None:
            try:
                cfg = self._request("GET", "/api/v5/account/config", signed=True) or [{}]
                self._pos_mode = str(cfg[0].get("posMode") or "net_mode")
            except Exception:  # noqa: BLE001
                self._pos_mode = "net_mode"
        if self._pos_mode != "long_short_mode":
            return None
        is_buy = side.upper() == BUY
        if reduce_only:
            return "long" if not is_buy else "short"
        return "long" if is_buy else "short"

    def _submit(self, symbol: str, side: str, qty: float, price: float | None,
                reduce_only: bool, client_order_id: str = "") -> OrderResult:
        t0 = time.perf_counter()
        cid = client_order_id or make_client_order_id(self.name)
        body: dict = {
            "instId": symbol,
            "tdMode": "cross",
            "side": "buy" if side.upper() == BUY else "sell",
            "ordType": "ioc" if price else "market",
            "sz": f"{qty:.8f}".rstrip("0").rstrip("."),
            "clOrdId": cid,
        }
        pos_side = self._pos_side(side, reduce_only)
        if pos_side:
            body["posSide"] = pos_side
        if price:
            body["px"] = f"{price:.10f}".rstrip("0").rstrip(".")
        if reduce_only and not pos_side:
            # 双向持仓模式下 reduceOnly 不适用，平/减仓由反向 side + posSide 表达
            body["reduceOnly"] = True
        try:
            data = self._request("POST", "/api/v5/trade/order", body=body, signed=True,
                                 timeout=self.order_timeout) or [{}]
            row = data[0]
            if str(row.get("sCode", "0")) != "0":
                raise LiveClientUnavailable(f"okx 下单被拒 sCode={row.get('sCode')}: {row.get('sMsg')}")
            order_id = str(row.get("ordId", ""))
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               error=str(exc)[:180], latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, client_order_id=cid,
                               uncertain=is_uncertain_error(exc), ts=time.time())
        try:
            detail = self._request("GET", "/api/v5/trade/order",
                                   query={"instId": symbol, "ordId": order_id}, signed=True) or [{}]
            od = detail[0]
            filled = float(od.get("accFillSz") or 0)
            avg = float(od.get("avgPx") or od.get("fillPx") or 0)
        except Exception as exc:  # noqa: BLE001
            return OrderResult(ok=False, exchange=self.name, symbol=symbol, side=side, qty=qty,
                               order_id=order_id, client_order_id=cid,
                               error=f"订单已提交但回查失败：{str(exc)[:140]}",
                               latency_ms=(time.perf_counter() - t0) * 1000.0,
                               reduce_only=reduce_only, uncertain=True, ts=time.time())
        return OrderResult(ok=filled > 0, exchange=self.name, symbol=symbol, side=side, qty=qty,
                           filled_qty=filled, avg_price=avg, order_id=order_id,
                           error="" if filled > 0 else f"未成交 state={od.get('state')}",
                           latency_ms=(time.perf_counter() - t0) * 1000.0,
                           reduce_only=reduce_only, client_order_id=cid, raw=od, ts=time.time())

    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        return self._submit(symbol, side, qty, None, reduce_only, client_order_id)

    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        return self._submit(symbol, side, qty, price, reduce_only, client_order_id)

    @staticmethod
    def _signed_position(r: dict) -> float:
        pos = float(r.get("pos") or 0)
        if pos == 0:
            return 0.0
        pos_side = str(r.get("posSide") or "net").lower()
        if pos_side == "short":
            return -abs(pos)
        if pos_side == "long":
            return abs(pos)
        return pos

    def position_qty(self, symbol: str) -> float:
        data = self._request("GET", "/api/v5/account/positions", query={"instId": symbol}, signed=True) or []
        return sum(self._signed_position(r) for r in data)

    @staticmethod
    def _order_state(row: dict, symbol: str, cid: str) -> OrderState:
        ro = row.get("reduceOnly")
        return OrderState(
            found=True, exchange="okx", symbol=str(row.get("instId") or symbol),
            client_order_id=str(row.get("clOrdId") or cid),
            order_id=str(row.get("ordId") or ""), status=str(row.get("state") or ""),
            qty=float(row.get("sz") or 0), filled_qty=float(row.get("accFillSz") or 0),
            avg_price=float(row.get("avgPx") or row.get("fillPx") or 0),
            reduce_only=bool(ro) if isinstance(ro, bool) else str(ro).lower() == "true",
            raw=row, ts=time.time(),
        )

    @staticmethod
    def _not_found(exc: BaseException) -> bool:
        t = str(exc).lower()
        return "51603" in t or "does not exist" in t or "not found" in t or "51400" in t

    def query_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        try:
            data = self._request("GET", "/api/v5/trade/order",
                                 query={"instId": symbol, "clOrdId": client_order_id}, signed=True)
        except Exception as exc:  # noqa: BLE001
            if self._not_found(exc):
                return OrderState(found=False, exchange=self.name, symbol=symbol,
                                  client_order_id=client_order_id, ts=time.time())
            raise
        rows = data or []
        if not rows:
            return OrderState(found=False, exchange=self.name, symbol=symbol,
                              client_order_id=client_order_id, ts=time.time())
        return self._order_state(rows[0], symbol, client_order_id)

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        try:
            self._request("POST", "/api/v5/trade/cancel-order",
                          body={"instId": symbol, "clOrdId": client_order_id}, signed=True)
        except Exception as exc:  # noqa: BLE001
            if self._not_found(exc):
                return self.query_order(client_order_id, symbol)
            raise
        return self.query_order(client_order_id, symbol)

    def ping(self) -> tuple[bool, str]:
        try:
            self._request("GET", "/api/v5/public/time")
            return True, "ok"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:160]

    def available_usd(self) -> float:
        data = self._request("GET", "/api/v5/account/balance", query={"ccy": "USDT"}, signed=True) or []
        if not data:
            return 0.0
        for d in data[0].get("details") or []:
            if str(d.get("ccy", "")).upper() == "USDT":
                return float(d.get("availEq") or d.get("availBal") or d.get("cashBal") or 0)
        return 0.0

    def fee_bps(self, symbol: str) -> float | None:
        if symbol in self._fees:
            return self._fees[symbol]
        try:
            family = symbol.rsplit("-", 1)[0]
            data = self._request("GET", "/api/v5/account/trade-fee",
                                 query={"instType": "SWAP", "instFamily": family}, signed=True) or []
        except Exception:  # noqa: BLE001
            return None
        if not data:
            return None
        row = data[0]
        rate = row.get("taker") or next(
            (g.get("taker") for g in row.get("feeGroup") or [] if g.get("taker") not in (None, "")), None)
        if rate in (None, ""):
            return None
        self._fees[symbol] = abs(float(rate)) * 10000.0
        return self._fees[symbol]

    def set_leverage(self, symbol: str, leverage: float) -> bool:
        try:
            self._request("POST", "/api/v5/account/set-leverage",
                          body={"instId": symbol, "lever": f"{float(leverage):g}", "mgnMode": "cross"}, signed=True)
            return True
        except Exception:  # noqa: BLE001
            return False

    def position_risk(self, symbol: str) -> RiskInfo | None:
        try:
            data = self._request("GET", "/api/v5/account/positions", query={"instId": symbol}, signed=True) or []
        except Exception:  # noqa: BLE001
            return None
        if not data:
            return None
        r = data[0]
        return RiskInfo(
            exchange=self.name, symbol=symbol, position_qty=self._signed_position(r),
            leverage=float(r.get("lever") or 0),
            mark_price=float(r.get("markPx") or 0) or None,
            liq_price=float(r.get("liqPx") or 0) or None,
            margin_usd=float(r.get("margin") or r.get("imr") or 0) or None,
            maintenance_usd=float(r.get("mmr") or 0) or None,
        )

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        try:
            data = self._request("GET", "/api/v5/market/ticker", query={"instId": symbol}) or []
            received = time.time()
            if not data:
                return None
            row = data[0]
            bid, ask = float(row.get("bidPx") or 0), float(row.get("askPx") or 0)
            if bid > 0 and ask > 0:
                self._record_quote_meta(symbol, row.get("ts"), received, "ticker")
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def live_derivatives_snapshot(self, symbol: str) -> dict | None:
        """实时标记价/资金费率（公开 funding-rate + mark-price；转账前复验与实时 gate 用）。"""
        try:
            fr_rows = self._request("GET", "/api/v5/public/funding-rate",
                                    query={"instId": symbol}) or []
            mk_rows = self._request("GET", "/api/v5/public/mark-price",
                                    query={"instId": symbol, "instType": "SWAP"}) or []
            if not mk_rows:
                return None
            mk = mk_rows[0]
            mark = float(mk.get("markPx") or 0)
            if mark <= 0:
                return None
            fr_row = fr_rows[0] if fr_rows else {}
            fr = fr_row.get("fundingRate")
            next_ts = normalize_exchange_ts(fr_row.get("nextFundingTime") or fr_row.get("fundingTime"))
            interval_h = None
            try:
                ft = normalize_exchange_ts(fr_row.get("fundingTime"))
                nf = normalize_exchange_ts(fr_row.get("nextFundingTime"))
                if ft and nf and nf > ft:
                    interval_h = (nf - ft) / 3600.0
            except Exception:  # noqa: BLE001
                interval_h = None
            return {
                "exchange": self.name, "symbol": symbol,
                "mark_price": mark,
                "index_price": float(mk.get("idxPx") or 0) or None,
                "funding_rate": float(fr) if fr not in (None, "") else None,
                "funding_interval_h": interval_h,
                "next_funding_ts": next_ts,
                "ts": normalize_exchange_ts(mk.get("ts")) or time.time(), "live": True,
            }
        except Exception:  # noqa: BLE001
            return None

    def execution_best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        """执行侧盘口：固定走模拟盘端点（带 demo 头），用于计算 IOC 限价；不写主网 quote_meta。"""
        try:
            data = self._request("GET", "/api/v5/market/ticker",
                                 query={"instId": symbol}, use_market_data=False) or []
            if not data:
                return None
            row = data[0]
            bid, ask = float(row.get("bidPx") or 0), float(row.get("askPx") or 0)
            if bid > 0 and ask > 0:
                return (bid, ask)
            return None
        except Exception:  # noqa: BLE001
            return None

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        try:
            data = self._request("GET", "/api/v5/market/books",
                                 query={"instId": symbol, "sz": str(int(limit))}) or []
            received = time.time()
        except Exception:  # noqa: BLE001
            return None
        if not data:
            return None
        d = data[0]

        def _levels(rows) -> list[tuple[float, float]]:
            out: list[tuple[float, float]] = []
            for row in rows or []:
                try:
                    p, q = float(row[0]), float(row[1])
                    if p > 0 and q > 0:
                        out.append((p, q))
                except (TypeError, ValueError, IndexError):
                    continue
            return out

        bids = _levels(d.get("bids"))
        asks = _levels(d.get("asks"))
        if bids and asks:
            self._record_quote_meta(symbol, d.get("ts"), received, "books")
            return (bids, asks)
        return None

    def open_positions(self) -> dict[str, float] | None:
        try:
            rows = self._request("GET", "/api/v5/account/positions",
                                 query={"instType": "SWAP"}, signed=True) or []
        except Exception:  # noqa: BLE001
            return None
        out: dict[str, float] = {}
        for r in rows:
            sym = str(r.get("instId") or "")
            qty = self._signed_position(r)
            if sym and abs(qty) > 1e-12:
                out[sym] = out.get(sym, 0.0) + qty
        return out

    def funding_income_history(self, symbol: str, start_ts: float, end_ts: float,
                               limit: int = 100) -> list[dict] | None:
        # OKX 账单 type=8 即资金费；balChg 带符号（正=收到，负=支付）
        rows = self._request("GET", "/api/v5/account/bills", query={
            "instId": symbol,
            "type": "8",
            "begin": int(float(start_ts) * 1000),
            "end": int(float(end_ts) * 1000),
            "limit": int(limit),
        }, signed=True)
        out: list[dict] = []
        for r in rows if isinstance(rows, list) else []:
            if not isinstance(r, dict):
                continue
            raw_inc = r.get("balChg")
            if raw_inc in (None, ""):
                raw_inc = r.get("pnl") if r.get("pnl") not in (None, "") else r.get("sz")
            try:
                inc = float(raw_inc or 0.0)
            except (TypeError, ValueError):
                continue
            ts = normalize_exchange_ts(r.get("ts"))
            if ts <= 0:
                continue
            out.append({"ts": ts, "income": inc,
                        "symbol": str(r.get("instId") or symbol),
                        "type": str(r.get("type") or "8"), "asset": str(r.get("ccy") or ""),
                        "income_id": str(r.get("billId") or "")})
        out.sort(key=lambda x: x["ts"])
        return out

    def get_positions(self, symbols: list[str] | None = None) -> dict[str, float] | None:
        if symbols is None:
            return self.open_positions()
        out: dict[str, float] = {}
        try:
            for sym in [str(s) for s in symbols]:
                rows = self._request("GET", "/api/v5/account/positions",
                                     query={"instId": sym}, signed=True) or []
                for r in rows:
                    s = str(r.get("instId") or sym)
                    qty = self._signed_position(r)
                    if s and abs(qty) > 1e-12:
                        out[s] = out.get(s, 0.0) + qty
        except Exception:  # noqa: BLE001
            return None
        return out

    # ---------------- 直连划转 / 提现 / 到账 ----------------
    @staticmethod
    def _fmt(amount: float) -> str:
        return f"{float(amount):.8f}".rstrip("0").rstrip(".")

    def _chain(self, network: str) -> str:
        raw = str(network or "").strip().upper()
        if raw.startswith("USDT-"):
            return raw
        return self.NETWORK_CHAINS.get(raw) or (f"USDT-{raw}" if raw else "")

    def withdraw_network_available(self, network: str) -> bool | None:
        """OKX USDT 链级提现开关（/asset/currencies 的 canWd）；查询失败返回 None 不阻断。"""
        chain = self._chain(network)
        if not chain:
            return False
        try:
            rows = self._request("GET", "/api/v5/asset/currencies",
                                 query={"ccy": "USDT"}, signed=True) or []
        except Exception:  # noqa: BLE001
            return None
        row = next((r for r in rows if isinstance(r, dict)
                    and str(r.get("chain") or "").strip().upper() == chain.strip().upper()), None)
        if row is None:
            return False
        can_wd = row.get("canWd")
        if can_wd is None:
            return None
        return not (can_wd is False or str(can_wd).strip().lower() == "false")

    def deposit_network_available(self, network: str) -> bool | None:
        """OKX USDT 链级充值开关（/asset/currencies 的 canDep）；无该链返回 False，查询失败返回 None。"""
        chain = self._chain(network)
        if not chain:
            return False
        try:
            rows = self._request("GET", "/api/v5/asset/currencies",
                                 query={"ccy": "USDT"}, signed=True) or []
        except Exception:  # noqa: BLE001
            return None
        row = next((r for r in rows if isinstance(r, dict)
                    and str(r.get("chain") or "").strip().upper() == chain.strip().upper()), None)
        if row is None:
            return False
        can_dep = row.get("canDep")
        if can_dep is None:
            return None
        return not (can_dep is False or str(can_dep).strip().lower() == "false")

    def _transfer_asset(self, amount: float, from_acct: str, to_acct: str,
                        action: str) -> TransferResult:
        amount = float(amount)
        cid = uuid.uuid4().hex
        body = {"ccy": "USDT", "amt": self._fmt(amount), "from": from_acct, "to": to_acct,
                "clientId": cid}
        try:
            data = self._request("POST", "/api/v5/asset/transfer", body=body, signed=True) or []
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, action, amount,
                                  error=f"okx {action} 失败：{str(exc)[:180]}")
        row = data[0] if isinstance(data, list) and data and isinstance(data[0], dict) else (
            data if isinstance(data, dict) else {})
        raw = dict(row)
        trans_id = str(raw.get("transId") or "")
        state = ""
        if trans_id:
            try:
                st = self._request("GET", "/api/v5/asset/transfer-state",
                                   query={"transId": trans_id}, signed=True) or []
                srow = st[0] if isinstance(st, list) and st and isinstance(st[0], dict) else (
                    st if isinstance(st, dict) else {})
                state = str(srow.get("state") or "").lower()
            except Exception:  # noqa: BLE001
                state = ""
        raw["state"] = state
        if state == "failed":
            return TransferResult(False, self.name, action, amount,
                                  error=f"okx {action} 划转状态 failed transId={trans_id}", raw=raw)
        return TransferResult(True, self.name, action, amount, net_amount=amount,
                              transfer_id=trans_id, status=TRANSFER_SUCCESS, raw=raw)

    def transfer_futures_to_spot(self, amount: float) -> TransferResult:
        # OKX 交易账户(18) → 资金账户(6)，提现只能从资金账户发起
        return self._transfer_asset(amount, self.TRADING_ACCOUNT, self.FUNDING_ACCOUNT,
                                    "futures_to_spot")

    def transfer_spot_to_futures(self, amount: float) -> TransferResult:
        # 充值若直接进入交易账户(18)则无需划转；否则从资金账户(6)划入交易账户(18)
        to_acct = self._deposit_to_account.get(self._last_deposit_chain, "")
        if to_acct == self.TRADING_ACCOUNT:
            amount = float(amount)
            return TransferResult(True, self.name, "spot_to_futures", amount, net_amount=amount,
                                  status=TRANSFER_SUCCESS,
                                  raw={"account_to": to_acct, "chain": self._last_deposit_chain})
        return self._transfer_asset(amount, self.FUNDING_ACCOUNT, self.TRADING_ACCOUNT,
                                    "spot_to_futures")

    def withdraw_usdt(self, amount: float, network: str, address: str, memo: str = "") -> TransferResult:
        amount = float(amount)
        chain = self._chain(network)
        try:
            rows = self._request("GET", "/api/v5/asset/currencies",
                                 query={"ccy": "USDT"}, signed=True) or []
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "withdraw", amount,
                                  error=f"okx 提现手续费查询失败：{str(exc)[:180]}")
        row = next((r for r in rows if isinstance(r, dict)
                    and str(r.get("chain") or "").strip().upper() == chain.strip().upper()), None)
        if row is None:
            return TransferResult(False, self.name, "withdraw", amount,
                                  error=f"okx 未找到 USDT 链 {chain} 的提现配置")
        can_wd = row.get("canWd")
        if can_wd is False or str(can_wd).strip().lower() == "false":
            return TransferResult(False, self.name, "withdraw", amount,
                                  error=f"okx 链 {chain} 当前暂停提现")
        fee = float(row.get("fee") or row.get("minFee") or 0.0)
        amt = amount - fee
        if amt <= 0:
            return TransferResult(False, self.name, "withdraw", amount,
                                  error="提现金额不足以覆盖 OKX 提现手续费")
        cid = uuid.uuid4().hex
        body = {"ccy": "USDT", "amt": self._fmt(amt), "dest": "4", "chain": chain,
                "toAddr": f"{address}:{memo}" if memo else address, "clientId": cid}
        try:
            data = self._request("POST", "/api/v5/asset/withdrawal", body=body, signed=True) or []
        except Exception as exc:  # noqa: BLE001
            if is_uncertain_error(exc):
                raise
            return TransferResult(False, self.name, "withdraw", amount,
                                  error=f"okx 提现被拒绝：{str(exc)[:180]}")
        wrow = data[0] if isinstance(data, list) and data and isinstance(data[0], dict) else (
            data if isinstance(data, dict) else {})
        raw = dict(wrow)
        return TransferResult(True, self.name, "withdraw", amount, fee_usd=fee, net_amount=amt,
                              transfer_id=str(raw.get("wdId") or ""),
                              status=TRANSFER_PENDING, raw=raw)

    def withdraw_status(self, transfer_id: str) -> TransferResult:
        try:
            rows = self._request("GET", "/api/v5/asset/withdrawal-history",
                                 query={"wdId": transfer_id}, signed=True) or []
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error=f"okx 提现状态查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        rows = rows if isinstance(rows, list) else []
        row = next((r for r in rows if isinstance(r, dict)
                    and str(r.get("wdId") or "") == str(transfer_id)), None)
        if row is None and rows and isinstance(rows[0], dict):
            row = rows[0]
        if row is None:
            return TransferResult(False, self.name, "withdraw_status", transfer_id=transfer_id,
                                  error="okx 暂未查询到提现记录", status=TRANSFER_PENDING)
        state = str(row.get("state") or "").strip()
        amt = float(row.get("amt") or 0.0)
        fee = float(row.get("fee") or 0.0)
        raw = dict(row)
        if state == "2":
            return TransferResult(True, self.name, "withdraw_status", amt, fee_usd=fee,
                                  net_amount=amt, transfer_id=transfer_id,
                                  status=TRANSFER_SUCCESS, raw=raw)
        if state in ("-1", "-2"):
            return TransferResult(False, self.name, "withdraw_status", amt, fee_usd=fee,
                                  transfer_id=transfer_id, status=TRANSFER_FAILED, final=True,
                                  error=f"okx 提现失败/取消 state={state}", raw=raw)
        return TransferResult(True, self.name, "withdraw_status", amt, fee_usd=fee,
                              net_amount=amt, transfer_id=transfer_id,
                              status=TRANSFER_PENDING, raw=raw)

    def _load_deposit_destinations(self) -> None:
        try:
            rows = self._request("GET", "/api/v5/asset/deposit-address",
                                 query={"ccy": "USDT"}, signed=True) or []
        except Exception:  # noqa: BLE001
            return
        for a in rows if isinstance(rows, list) else []:
            if isinstance(a, dict) and a.get("chain"):
                self._deposit_to_account[str(a["chain"])] = str(a.get("to") or "")

    def credit_spot_deposit(self, amount: float, since_ts: float | None = None,
                            gross_amount: float | None = None) -> TransferResult:
        amount = float(amount)
        now = time.time()
        since = float(since_ts) if since_ts else now - 3600.0
        start_s = max(0.0, since - DEPOSIT_MATCH_LOOKBACK_S)
        start_ms = int(start_s * 1000)
        end_ms = int((now + 60.0) * 1000)
        try:
            rows = self._request("GET", "/api/v5/asset/deposit-history", query={
                "ccy": "USDT", "before": str(start_ms), "after": str(end_ms), "limit": "100",
            }, signed=True) or []
        except Exception as exc:  # noqa: BLE001
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error=f"okx 充值记录查询失败：{str(exc)[:180]}",
                                  status=TRANSFER_PENDING)
        rows = rows if isinstance(rows, list) else []
        candidates: list[tuple[float, dict, float]] = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            if str(r.get("state") or "").strip() != "2":
                continue
            if str(r.get("ccy") or "USDT").upper() != "USDT":
                continue
            rid = str(r.get("depId") or r.get("txId") or "")
            if rid and rid in self._claimed_deposit_ids:
                continue
            ts = normalize_exchange_ts(r.get("ts"))
            if ts and ts < start_s - 60.0:
                continue
            credited = float(r.get("amt") or 0.0)
            if not deposit_amount_matches(credited, amount, gross_amount):
                continue
            candidates.append((ts, r, credited))
        if not candidates:
            return TransferResult(False, self.name, "deposit_credit", amount,
                                  error="okx 尚未查询到匹配的 USDT 充值到账记录",
                                  status=TRANSFER_PENDING)
        candidates.sort(key=lambda x: (abs(x[2] - amount), x[0]))
        row = candidates[0][1]
        rid = str(row.get("depId") or row.get("txId") or "")
        if rid:
            self._claimed_deposit_ids.add(rid)
        self._last_deposit_chain = str(row.get("chain") or "")
        if self._last_deposit_chain and self._last_deposit_chain not in self._deposit_to_account:
            self._load_deposit_destinations()
        credited = float(row.get("amt") or 0.0)
        return TransferResult(True, self.name, "deposit_credit", amount, fee_usd=0.0,
                              net_amount=credited, transfer_id=str(row.get("txId") or rid),
                              status=TRANSFER_SUCCESS, raw=dict(row))
