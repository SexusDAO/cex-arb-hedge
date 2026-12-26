"""交易所下单客户端抽象。真实客户端与纸面客户端共享同一套接口，
执行器（atomic_order / scale_in）只依赖这里，不关心是真实还是模拟。
"""
from __future__ import annotations

import math
import secrets
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable

from config import settings

BUY = "BUY"
SELL = "SELL"

TRANSFER_SUCCESS = "SUCCESS"
TRANSFER_PENDING = "PENDING"
TRANSFER_FAILED = "FAILED"


def opposite(side: str) -> str:
    return SELL if side.upper() == BUY else BUY


def make_client_order_id(tag: str = "arb") -> str:
    """生成各所通用、仅字母数字的短幂等单号（<=24 字符）。"""
    clean = "".join(ch for ch in str(tag or "").lower() if ch.isalnum())[:4] or "arb"
    return f"{clean}{int(time.time() * 1000):x}{secrets.token_hex(3)}"


def normalize_exchange_ts(value) -> float:
    """把交易所时间戳归一化为 epoch 秒（兼容秒/毫秒/微秒/字符串）。"""
    try:
        ts = float(value)
    except (TypeError, ValueError):
        return 0.0
    if ts <= 0:
        return 0.0
    if ts > 1e14:
        ts /= 1_000_000.0
    elif ts > 1e11:
        ts /= 1000.0
    return ts


class HttpGetRetryable(RuntimeError):
    """只读 GET 的可重试失败（网络异常 / 429 / 5xx / 限流业务码）。"""

    def __init__(self, message: str, retry_after_s: float = 0.0):
        super().__init__(message)
        self.retry_after_s = max(0.0, float(retry_after_s or 0.0))


def retry_after_seconds(resp_or_exc: Any) -> float:
    headers = getattr(resp_or_exc, "headers", None)
    if headers is None:
        headers = getattr(getattr(resp_or_exc, "response", None), "headers", None)
    if headers is None:
        return 0.0
    try:
        raw = headers.get("Retry-After")
        if raw is None:
            raw = headers.get("retry-after")
        if raw in (None, ""):
            return 0.0
        return max(0.0, float(raw))
    except Exception:  # noqa: BLE001
        return 0.0


def is_retryable_get_error(exc: BaseException) -> tuple[bool, float]:
    if isinstance(exc, HttpGetRetryable):
        return True, float(exc.retry_after_s or 0.0)
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True, 0.0
    try:
        import requests
        if isinstance(exc, (requests.exceptions.Timeout, requests.exceptions.ConnectionError,
                            requests.exceptions.SSLError, requests.exceptions.ProxyError,
                            requests.exceptions.ChunkedEncodingError,
                            requests.exceptions.ContentDecodingError)):
            return True, retry_after_seconds(exc)
    except Exception:  # noqa: BLE001
        pass
    resp = getattr(exc, "response", None)
    try:
        status = int(getattr(resp, "status_code", 0) or 0)
    except Exception:  # noqa: BLE001
        status = 0
    if status == 429 or 500 <= status <= 599:
        return True, retry_after_seconds(exc)
    return False, 0.0


def request_get_with_retry(send: Callable[[], Any], *, attempts: int | None = None,
                           backoff_s: float | None = None, max_backoff_s: float | None = None,
                           sleep: Callable[[float], None] | None = None,
                           label: str = "GET") -> Any:
    """仅用于只读 GET 的有限重试；每次重试重新调用 send() 以重算时间戳与签名。"""
    n = max(1, int(settings.HTTP_GET_ATTEMPTS if attempts is None else attempts))
    base = max(0.0, float(settings.HTTP_GET_BACKOFF_S if backoff_s is None else backoff_s))
    cap = max(0.0, float(settings.HTTP_GET_MAX_BACKOFF_S if max_backoff_s is None else max_backoff_s))
    wait = time.sleep if sleep is None else sleep
    last: BaseException | None = None
    for i in range(n):
        try:
            return send()
        except Exception as exc:  # noqa: BLE001
            last = exc
            retryable, retry_after = is_retryable_get_error(exc)
            if not retryable or i + 1 >= n:
                raise
            delay = base * (2 ** i)
            if retry_after > 0:
                delay = max(delay, retry_after)
            if cap > 0:
                delay = min(cap, delay)
            if delay > 0 and wait is not None:
                wait(delay)
    if last is not None:
        raise last
    raise RuntimeError(f"{label} 请求失败")


_NETWORK_UNAVAILABLE_HINTS = (
    "暂停", "维护", "停服",
    "suspended", "suspension", "maintenance", "temporarily unavailable",
    "temporarily closed", "temporarily disabled", "chain unavailable",
    "chain disabled", "network unavailable", "network disabled",
    "withdrawal is not available", "withdraw is not available",
    "withdrawal is closed", "withdraw is closed", "withdraw disabled",
    "withdrawal disabled", "canwd", "withdrawenable",
)


def is_network_unavailable_error(err: object) -> bool:
    """提现被明确拒绝时，错误文本是否指向「该链暂停/维护导致暂不可提」（可尝试备用链）。"""
    txt = str(err or "").strip().lower()
    if not txt:
        return False
    return any(h in txt for h in _NETWORK_UNAVAILABLE_HINTS)


def is_uncertain_error(exc: BaseException) -> bool:
    """下单/查单异常是否属于「结果不明」（超时、断连、5xx/非 JSON）：禁止盲目重试。"""
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True
    try:
        import requests
        if isinstance(exc, (requests.exceptions.Timeout, requests.exceptions.ConnectionError,
                            requests.exceptions.ChunkedEncodingError)):
            return True
    except Exception:  # noqa: BLE001
        pass
    txt = str(exc)
    return "HTTP 5" in txt or "非 JSON" in txt


class LiveClientUnavailable(RuntimeError):
    """该交易所的真实下单客户端尚未实现/未联调。"""


@dataclass(frozen=True)
class InstrumentRules:
    """合约规格。数量单位一律是「原生张数」（1 张 = mult 个币）。"""
    symbol: str
    qty_step: float = 0.0
    min_qty: float = 0.0
    min_notional: float = 0.0
    price_tick: float = 0.0
    # 合约类型元数据（用于拒绝股票/商品/外汇等非加密合约；fake/旧客户端留空=通过）
    contract_type: str = ""
    symbol_type: str = ""
    underlying_type: str = ""
    underlying_subtypes: tuple[str, ...] = ()
    market_region: str = ""

    def round_qty(self, qty: float) -> float:
        """向下取整到 step 的整数倍。"""
        if qty <= 0:
            return 0.0
        if self.qty_step <= 0:
            return qty
        steps = math.floor(qty / self.qty_step + 1e-9)
        return round(steps * self.qty_step, 10)

    def round_price(self, price: float, side: str = BUY) -> float:
        """按最小变动价位取整：买单向下、卖单向上（宁可少让，不多让）。"""
        if self.price_tick <= 0 or price <= 0:
            return price
        ticks = price / self.price_tick
        n = math.floor(ticks + 1e-9) if side.upper() == BUY else math.ceil(ticks - 1e-9)
        return round(n * self.price_tick, 12)

    def check(self, qty: float, price: float | None = None, mult: float = 1.0) -> tuple[bool, str]:
        if qty <= 0:
            return False, "数量为 0"
        if self.min_qty and qty < self.min_qty - 1e-12:
            return False, f"低于最小下单量 {self.min_qty}"
        if self.min_notional and price and qty * mult * price < self.min_notional - 1e-9:
            return False, f"低于最小名义额 {self.min_notional}"
        return True, ""


@dataclass
class OrderResult:
    ok: bool
    exchange: str
    symbol: str
    side: str
    qty: float
    filled_qty: float = 0.0
    avg_price: float = 0.0
    order_id: str = ""
    error: str = ""
    latency_ms: float = 0.0
    reduce_only: bool = False
    client_order_id: str = ""
    #: True=网络超时/连接中断等导致「订单是否已提交/成交」无法确认，禁止盲目重试
    uncertain: bool = False
    raw: dict = field(default_factory=dict)
    ts: float = 0.0

    @property
    def filled(self) -> bool:
        return self.ok and self.filled_qty > 0

    def brief(self) -> str:
        if self.ok:
            return f"{self.exchange}:{self.side} {self.filled_qty:g}@{self.avg_price:g} ({self.latency_ms:.0f}ms)"
        return f"{self.exchange}:{self.side} FAIL[{self.error}] ({self.latency_ms:.0f}ms)"


@dataclass
class OrderState:
    """按幂等单号回查到的订单状态（各所统一归一化）。"""
    found: bool
    exchange: str = ""
    symbol: str = ""
    client_order_id: str = ""
    order_id: str = ""
    status: str = ""
    qty: float = 0.0
    filled_qty: float = 0.0
    avg_price: float = 0.0
    reduce_only: bool = False
    error: str = ""
    raw: dict = field(default_factory=dict)
    ts: float = 0.0

    @property
    def kind(self) -> str:
        s = str(self.status or "").strip().lower().replace(" ", "").replace("_", "")
        if s in ("filled", "finished"):
            return "filled" if self.filled_qty > 0 or s == "filled" else "canceled"
        if "filled" in s and "partially" not in s and "cancel" not in s and "expire" not in s:
            return "filled"
        if any(k in s for k in ("cancel", "reject", "expire", "deactivat", "failed")):
            return "canceled"
        if s in ("new", "open", "live", "created", "untriggered", "init", "partiallyfilled",
                 "partiallyfilledremaining"):
            return "open"
        return "unknown"

    @property
    def terminal(self) -> bool:
        return self.kind in ("filled", "canceled")

    @property
    def is_open(self) -> bool:
        return self.kind == "open"

    @property
    def filled(self) -> bool:
        return self.filled_qty > 0


def _append_note(text: str, note: str) -> str:
    text = str(text or "")
    if not note or note in text:
        return text
    return f"{text}；{note}" if text else note


def resolve_uncertain_order_result(client: "TradingClient", result: OrderResult, *,
                                   attempts: int = 2, delay: float = 0.05) -> OrderResult:
    """对「结果不明」的订单按 client_order_id 查单确认；挂单则先撤再查。

    只有拿到明确终态（全部/部分成交后撤销/拒单）才返回确定结果；
    查不到、仍挂单、接口不支持或反复异常时保留 uncertain=True，由上层禁止盲目重试/回撤。
    """
    if not result.uncertain:
        return result
    cid = str(result.client_order_id or "")
    if not cid:
        result.error = _append_note(result.error, "缺少幂等单号，无法查单")
        return result
    query = getattr(client, "query_order", None)
    cancel = getattr(client, "cancel_order", None)
    if query is None:
        result.error = _append_note(result.error, "客户端不支持查单")
        return result
    note = ""
    for i in range(max(1, int(attempts))):
        try:
            st = query(cid, result.symbol)
        except Exception as exc:  # noqa: BLE001
            st = None
            note = f"查单异常:{str(exc)[:60]}"
        if st is not None and st.found:
            if st.is_open and cancel is not None:
                try:
                    st2 = cancel(cid, result.symbol)
                    if st2 is not None and st2.found:
                        st = st2
                except Exception as exc:  # noqa: BLE001
                    note = f"撤单异常:{str(exc)[:60]}"
                if not st.terminal:
                    try:
                        st3 = query(cid, result.symbol)
                        if st3 is not None and st3.found:
                            st = st3
                    except Exception:  # noqa: BLE001
                        pass
            if st.terminal:
                filled = max(0.0, float(st.filled_qty or 0.0))
                ok = filled > 0
                if ok:
                    err = ""
                elif st.kind == "canceled":
                    err = f"查单确认未成交（{st.status or 'canceled'}）"
                else:
                    err = f"查单确认未成交（{st.status or 'unknown'}）"
                return OrderResult(
                    ok=ok, exchange=client.name, symbol=result.symbol, side=result.side,
                    qty=result.qty, filled_qty=filled, avg_price=float(st.avg_price or 0.0),
                    order_id=str(st.order_id or result.order_id or ""),
                    error=err, latency_ms=result.latency_ms, reduce_only=result.reduce_only,
                    client_order_id=cid, uncertain=False, raw={"query": st.raw or {}},
                    ts=time.time(),
                )
            note = f"订单未到终态({st.status or 'open'})"
        elif st is not None and not st.found:
            note = "查无此单"
        else:
            note = "客户端不支持查单"
        if i + 1 < max(1, int(attempts)) and delay > 0:
            time.sleep(delay)
    result.error = _append_note(result.error, f"查单未确认（{note or '无结果'}）")
    return result


@dataclass
class RiskInfo:
    """单个持仓的风险快照（用于保证金监控 / 强平预警）。"""
    exchange: str
    symbol: str
    position_qty: float = 0.0        # 带符号原生张数（正=多，负=空）
    leverage: float = 0.0
    mark_price: float | None = None
    liq_price: float | None = None
    margin_usd: float | None = None  # 占用保证金
    maintenance_usd: float | None = None
    equity_usd: float | None = None  # 账户可用/权益
    margin_ratio: float | None = None


@dataclass
class TransferResult:
    """内部划转 / 提现 / 到账结果。

    final=True 表示交易所已给出明确终态（如提现被取消/拒绝/失败），
    路由可据此终结任务；final=False 的 ok=False 视为暂不可确认（保持待确认并重试）。
    """
    ok: bool
    exchange: str = ""
    action: str = ""
    amount: float = 0.0
    fee_usd: float = 0.0
    net_amount: float = 0.0
    transfer_id: str = ""
    status: str = TRANSFER_FAILED
    error: str = ""
    raw: dict = field(default_factory=dict)
    final: bool = False


#: 到账记录匹配的时间回看缓冲（覆盖本地时钟快于交易所及入账处理延迟）
DEPOSIT_MATCH_LOOKBACK_S = 600.0


def map_transfer_chain(network: str, table: dict[str, str], *, lower: bool = False) -> str:
    """把统一配置的网络名（TRC20/ERC20/BEP20）映射为交易所链名。"""
    raw = str(network or "").strip()
    key = raw.upper()
    out = table.get(key) or raw
    return out.lower() if lower else out.upper()


def deposit_amount_matches(credited: float, net: float, gross: float | None = None) -> bool:
    """判断充值记录金额是否与本笔提现匹配（兼容实际手续费与预估不同）。"""
    try:
        c = float(credited)
    except (TypeError, ValueError):
        return False
    if c <= 0:
        return False
    net_v = max(0.0, float(net or 0.0))
    gross_v = max(net_v, float(gross or net_v))
    lo = net_v - max(2.0, 0.03 * gross_v)
    hi = gross_v + max(0.05, 0.005 * gross_v)
    return lo <= c <= hi


class TradingClient(ABC):
    name: str = "base"
    #: True 表示会对真实账户下单
    live: bool = False
    #: 是否真的用密钥跑过一笔（未联调的客户端不要直接上真钱）
    live_tested: bool = False
    #: 行情来源标记：direct=与交易同端点；mainnet_public=模拟盘交易+主网公开只读行情
    market_data_source: str = "direct"

    @abstractmethod
    def instrument(self, symbol: str) -> InstrumentRules:
        raise NotImplementedError

    @abstractmethod
    def place_ioc_market(self, symbol: str, side: str, qty: float, reduce_only: bool = False,
                         client_order_id: str = "") -> OrderResult:
        """市价 IOC 单：能成交多少吃多少，剩余立即撤销。client_order_id 用于幂等追踪。"""
        raise NotImplementedError

    @abstractmethod
    def position_qty(self, symbol: str) -> float:
        """当前持仓数量，带符号（正=多，负=空）。原生张数。"""
        raise NotImplementedError

    # ---- 分批建仓 / 风控需要的可选能力（真实客户端都应实现）----
    def place_ioc_limit(self, symbol: str, side: str, qty: float, price: float,
                        reduce_only: bool = False, client_order_id: str = "") -> OrderResult:
        """限价 IOC 单：只在该价格或更优价格成交，剩余立即撤销。"""
        raise NotImplementedError(f"{self.name}: 未实现 place_ioc_limit")

    def ping(self) -> tuple[bool, str]:
        """接口连通性检查。"""
        return True, "ok"

    def available_usd(self) -> float:
        """可用保证金（USDT）。0 表示取不到/不足。"""
        return 0.0

    def spot_available_usd(self) -> float:
        """现货账户可用 USDT（中心所 hub 统一归拢/分配口径）。共享账户客户端默认等同可用保证金。"""
        return self.available_usd()

    def live_derivatives_snapshot(self, symbol: str) -> dict | None:
        """只读实时衍生品快照（转账前复验用）：mark_price/index_price/funding_rate/next_funding_ts/ts。

        funding_rate 为交易所原始小数（如 0.0001）；取不到返回 None（实盘调用方 fail-closed）。
        """
        return None

    def fee_bps(self, symbol: str) -> float | None:
        """实时 taker 费率（bps）。None=取不到，调用方回退到配置。"""
        return None

    def set_leverage(self, symbol: str, leverage: float) -> bool:
        """开仓前设置杠杆（逐仓/全仓按各所默认，客户端内部处理）。"""
        return True

    def position_risk(self, symbol: str) -> RiskInfo | None:
        """保证金/强平快照；取不到返回 None。"""
        return None

    def best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        """盘口最优买卖价；取不到返回 None。"""
        return None

    def execution_best_bid_ask(self, symbol: str) -> tuple[float, float] | None:
        """执行侧盘口（用于计算 IOC 限价）：默认与行情盘口一致，模拟盘客户端覆盖为 demo/testnet 盘口。"""
        return self.best_bid_ask(symbol)

    def _record_quote_meta(self, symbol: str, exchange_ts, received_ts: float | None = None,
                           source: str = "") -> dict:
        """记录最近一次行情响应的交易所时间与本地接收时间（用于数据质量/时钟偏差检查）。"""
        recv = float(received_ts if received_ts is not None else time.time())
        meta = {
            "exchange": self.name,
            "symbol": symbol,
            "exchange_ts": normalize_exchange_ts(exchange_ts),
            "received_ts": recv,
            "source": source,
            "market_source": getattr(self, "market_data_source", "direct"),
        }
        store = getattr(self, "_quote_meta", None)
        if not isinstance(store, dict):
            store = {}
            self._quote_meta = store
        store[symbol] = meta
        return meta

    def quote_meta(self, symbol: str) -> dict | None:
        """最近一次行情元数据 {exchange_ts, received_ts, source}；无记录返回 None。"""
        store = getattr(self, "_quote_meta", None)
        if not isinstance(store, dict):
            return None
        meta = store.get(symbol)
        return dict(meta) if meta else None

    def feed_status(self, symbol: str) -> dict | None:
        """行情连接状态（供数据质量硬门槛检查）。
        REST 客户端默认返回 mode=rest（以盘口时间戳兜底）；WebSocket 客户端应返回
        {"mode": "ws", "connected": bool, "last_ts": 最新消息时间}。
        """
        meta = self.quote_meta(symbol) or {}
        return {"mode": "rest", "connected": None,
                "last_ts": meta.get("received_ts") or 0.0}

    def order_book(self, symbol: str, limit: int = 20
                   ) -> tuple[list[tuple[float, float]], list[tuple[float, float]]] | None:
        """盘口档位 (bids, asks)，每档 (价格, 原生张数)；买盘价降序、卖盘价升序。取不到返回 None。"""
        return None

    def open_positions(self) -> dict[str, float] | None:
        """账户全部非零持仓 {symbol: 带符号原生张数}；不支持/查询失败返回 None（实盘对账将 fail-closed）。"""
        return None

    def get_positions(self, symbols: list[str] | None = None) -> dict[str, float] | None:
        """只读查询指定 symbol 的非零持仓 {symbol: 带符号原生张数}；None=全量/查询失败。

        默认实现复用 open_positions 后按 symbols 过滤；真实客户端应覆写为按 symbol 轻量查询。
        """
        rows = self.open_positions()
        if rows is None or symbols is None:
            return rows
        wanted = {str(s) for s in symbols}
        return {str(sym): float(qty) for sym, qty in rows.items() if str(sym) in wanted}

    def funding_income_history(self, symbol: str, start_ts: float, end_ts: float,
                               limit: int = 100) -> list[dict] | None:
        """只读查询资金费收支流水（统一格式 [{"ts","income","symbol","type"}]）。

        income 带符号（正=收到，负=支付），单位 USD；不支持/纸面客户端返回 None。
        """
        return None

    def query_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        """按幂等单号查单。不支持/无记录返回 None，查无此单返回 OrderState(found=False)。"""
        return None

    def cancel_order(self, client_order_id: str, symbol: str) -> OrderState | None:
        """按幂等单号撤单并返回撤单后的状态；不支持返回 None。"""
        return None

    def contract_mult(self, symbol: str) -> float:
        """1 张合约 = 多少个币（instrument() 之后可调用）。"""
        return 1.0

    # ---- 直连白名单划转 / 提现（五所真实客户端均已覆盖；未覆盖的默认安全失败）----
    def transfer_futures_to_spot(self, amount: float) -> TransferResult:
        return TransferResult(False, self.name, "futures_to_spot", float(amount),
                              error="该客户端未实现实盘内部划转")

    def transfer_spot_to_futures(self, amount: float) -> TransferResult:
        return TransferResult(False, self.name, "spot_to_futures", float(amount),
                              error="该客户端未实现实盘内部划转")

    def withdraw_usdt(self, amount: float, network: str, address: str, memo: str = "") -> TransferResult:
        return TransferResult(False, self.name, "withdraw", float(amount),
                              error="该客户端未实现实盘提现")

    def withdraw_network_available(self, network: str) -> bool | None:
        """该链当前是否可提现（USDT）：True=可提，False=被暂停/不支持，None=无法判断（按原逻辑继续）。"""
        return None

    def withdraw_status(self, transfer_id: str) -> TransferResult:
        return TransferResult(False, self.name, "withdraw_status",
                              error="该客户端未实现实盘提现状态查询")

    def credit_spot_deposit(self, amount: float, since_ts: float | None = None,
                            gross_amount: float | None = None) -> TransferResult:
        return TransferResult(False, self.name, "deposit_credit", float(amount),
                              error="该客户端未实现实盘充值到账核对")

    # ---- 复用逻辑 ----
    def qty_for_notional(self, symbol: str, usd: float, price: float, mult: float = 1.0) -> tuple[float, InstrumentRules]:
        """按美元名义额换算原生张数（1 张 = mult 个币）。"""
        rules = self.instrument(symbol)
        mult = mult if mult and mult > 0 else 1.0
        raw_qty = usd / (price * mult) if price > 0 else 0.0
        qty = rules.round_qty(raw_qty)
        ok, why = rules.check(qty, price, mult)
        if not ok:
            raise ValueError(f"{self.name}:{symbol} 下单量不合法：{why}（目标 ${usd:g}, 价 {price:g}, 乘数 {mult:g}）")
        return qty, rules

    def close_position(self, symbol: str, qty_signed: float) -> OrderResult:
        side = SELL if qty_signed > 0 else BUY
        return self.place_ioc_market(symbol, side, abs(qty_signed), reduce_only=True)
