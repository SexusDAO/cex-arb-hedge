"""Polygon 暂停提现 → Optimism 自动回退 自检（全离线，不联网）。

覆盖：链映射别名、各客户端链状态查询、手续费按 (源所, 网络)、
路由创建时回退/全暂停跳过、运行时提交前回退、明确拒绝后回退、普通拒绝不回退。
"""
from __future__ import annotations

import json
import sys
from contextlib import contextmanager
from urllib.parse import urlparse

from config import settings
from config.console import ensure_utf8_stdout
from core.funding import (FundingRouter, TRANSFER_CREATED, TRANSFER_FAILED, TRANSFER_FUTURES_TO_SPOT,
                          TRANSFER_COMPLETED, TRANSFER_SKIPPED, TRANSFER_WITHDRAW_PENDING)
from executor.clients.base import TRANSFER_PENDING, TRANSFER_SUCCESS, TransferResult, is_network_unavailable_error
from executor.clients.binance import BinanceClient
from executor.clients.bitget import BitgetClient
from executor.clients.bybit import BybitClient
from executor.clients.gate import GateClient
from executor.clients.okx import OkxClient


class _FakeResp:
    def __init__(self, payload, status: int = 200):
        self._payload = payload
        self.status_code = status
        self.headers: dict = {}
        self.text = json.dumps(payload, ensure_ascii=False) if not isinstance(payload, str) else payload

    def json(self):
        if isinstance(self._payload, str):
            raise ValueError("not json")
        return self._payload


class _FakeSession:
    def __init__(self, responder):
        self.responder = responder
        self.headers: dict = {}
        self.calls: list[dict] = []

    def request(self, method, url, data=None, params=None, headers=None, proxies=None, timeout=None):
        call = {"method": method.upper(), "url": url, "data": data, "params": dict(params or {}),
                "headers": dict(headers or {})}
        self.calls.append(call)
        return self.responder(call)

    def get(self, url, **kw):
        return self.request("GET", url, **kw)


class _NoNetBinance(BinanceClient):
    def _sync_time(self) -> None:
        self._offset = 0.0


def expect(results: list[bool], label: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    print(f"  {'✓' if cond else '✗'} {label}" + (f"  ({detail})" if detail and not cond else ""))


@contextmanager
def _cfg(**kw):
    old = {k: getattr(settings, k) for k in kw}
    try:
        for k, v in kw.items():
            setattr(settings, k, v)
        yield
    finally:
        for k, v in old.items():
            setattr(settings, k, v)


# ====================================================================== 链映射
def scenario_chain_mapping(results: list[bool]) -> None:
    print("\n1) Optimism 链映射别名（Arbitrum 已排除）")
    expected = {
        OkxClient: "USDT-Optimism",
        GateClient: "OPETH",
        BinanceClient: "OPTIMISM",
        BybitClient: "OP.E",
        BitgetClient: "optimism",
    }
    for cls, want in expected.items():
        c = cls.__new__(cls)
        got = {a: c._chain(a) for a in ("OPTIMISM", "optimism", "OP")}
        expect(results, f"{cls.name} OPTIMISM/OP → {want}",
               all(v == want for v in got.values()), str(got))
    expect(results, "Bybit 原生 USDT 使用 OP.E（不用 USDT0 的 OP）",
           BybitClient.NETWORK_CHAINS.get("OPTIMISM") == "OP.E", str(BybitClient.NETWORK_CHAINS))
    for cls in (OkxClient, GateClient, BinanceClient, BybitClient, BitgetClient):
        c = cls.__new__(cls)
        blocked = True
        if cls is not OkxClient:
            blocked = c.withdraw_network_available("ARBITRUM") is False
        expect(results, f"{cls.name} 已排除 ARBITRUM（不映射且不可回退）",
               "ARBITRUM" not in c.NETWORK_CHAINS and blocked,
               f"{getattr(c, 'NETWORK_CHAINS', {})}")


# ====================================================================== 客户端链状态
def scenario_okx_status(results: list[bool]) -> None:
    print("\n2) OKX withdraw_network_available（/asset/currencies canWd）")

    def responder(call: dict):
        path = urlparse(call["url"]).path
        if path == "/api/v5/asset/currencies":
            return _FakeResp({"code": "0", "msg": "", "data": [
                {"chain": "USDT-Polygon", "ccy": "USDT", "canWd": False, "canDep": True, "fee": "0"},
                {"chain": "USDT-Optimism", "ccy": "USDT", "canWd": True, "canDep": True, "fee": "0.008"},
                {"chain": "USDT-Solana", "ccy": "USDT", "canWd": True, "canDep": True, "fee": "0.5"},
            ]})
        raise AssertionError(f"unexpected okx {call['method']} {call['url']}")

    c = OkxClient("k", "s", "p", base_url="https://okx.test", demo=False)
    c.session = _FakeSession(responder)
    try:
        expect(results, "OKX Polygon canWd=false → False；Optimism canWd=true → True",
               c.withdraw_network_available("POLYGON") is False
               and c.withdraw_network_available("OPTIMISM") is True)
        expect(results, "OKX 目标所充值支持：无 BSC 链 → False；Polygon/SOL → True",
               c.deposit_network_available("BSC") is False
               and c.deposit_network_available("POLYGON") is True
               and c.deposit_network_available("SOL") is True)

        def boom(call):
            raise RuntimeError("timeout")

        c.session.responder = boom
        expect(results, "OKX 查询异常 → None（不误判暂停）", c.withdraw_network_available("POLYGON") is None)
        c2 = OkxClient("k", "s", "p", base_url="https://okx.test", demo=False)
        c2.session = _FakeSession(lambda call: _FakeResp({"code": "0", "msg": "", "data": []}))
        expect(results, "OKX 缺失该链配置 → False", c2.withdraw_network_available("OPTIMISM") is False)
    except Exception as exc:  # noqa: BLE001
        expect(results, "OKX 场景无异常", False, repr(exc))


def scenario_gate_status(results: list[bool]) -> None:
    print("\n3) Gate withdraw_network_available（/wallet/currency_chains）")

    def responder(call: dict):
        path = urlparse(call["url"]).path
        if path == "/api/v4/wallet/currency_chains":
            return _FakeResp([
                {"chain": "MATIC", "is_disabled": 0, "is_withdraw_disabled": 0, "name_en": "Polygon"},
                {"chain": "OPETH", "is_disabled": 0, "is_withdraw_disabled": 1, "name_en": "Optimism"},
                {"chain": "TRX", "is_disabled": 0, "is_withdraw_disabled": 0},
            ])
        raise AssertionError(f"unexpected gate {call['method']} {call['url']}")

    c = GateClient("k", "s", base_url="https://gate.test")
    c.session = _FakeSession(responder)
    try:
        expect(results, "Gate MATIC enabled → True；OPETH is_withdraw_disabled=1 → False",
               c.withdraw_network_available("POLYGON") is True
               and c.withdraw_network_available("OPTIMISM") is False)
        n0 = len(c.session.calls)
        expect(results, "Gate 未映射网络直接 False（不发请求）",
               c.withdraw_network_available("FOOCHAIN") is False and len(c.session.calls) == n0)
        c.session.responder = lambda call: (_ for _ in ()).throw(RuntimeError("timeout"))
        expect(results, "Gate 查询异常 → None", c.withdraw_network_available("POLYGON") is None)
    except Exception as exc:  # noqa: BLE001
        expect(results, "Gate 场景无异常", False, repr(exc))


def scenario_binance_status(results: list[bool]) -> None:
    print("\n4) Binance withdraw_network_available（/capital/config/getall）")

    def responder(call: dict):
        path = urlparse(call["url"]).path
        if path == "/sapi/v1/capital/config/getall":
            return _FakeResp([
                {"coin": "USDT", "networkList": [
                    {"network": "MATIC", "withdrawEnable": True},
                    {"network": "OPTIMISM", "withdrawEnable": False},
                ]},
            ])
        raise AssertionError(f"unexpected binance {call['method']} {call['url']}")

    c = _NoNetBinance("k", "s", base_url="https://fapi.test", sapi_base="https://sapi.test")
    c.session = _FakeSession(responder)
    try:
        expect(results, "Binance MATIC withdrawEnable=true → True；OPTIMISM false → False",
               c.withdraw_network_available("POLYGON") is True
               and c.withdraw_network_available("OPTIMISM") is False
               and c.session.calls[-1]["url"].startswith("https://sapi.test/"))
        c.session.responder = lambda call: (_ for _ in ()).throw(RuntimeError("timeout"))
        expect(results, "Binance 查询异常 → None", c.withdraw_network_available("POLYGON") is None)
    except Exception as exc:  # noqa: BLE001
        expect(results, "Binance 场景无异常", False, repr(exc))


# ====================================================================== 配置/费率
def scenario_fee_and_order(results: list[bool]) -> None:
    print("\n5) 候选网络顺序与按 (源所, 网络) 手续费")
    with _cfg(TRANSFER_NETWORK="POLYGON", TRANSFER_FALLBACK_NETWORKS=["OPTIMISM"],
              TRANSFER_FEE_BY_EXCHANGE={"okx": 0.0031, "gate": 0.05},
              TRANSFER_FEE_BY_EXCHANGE_NETWORK={("okx", "OPTIMISM"): 0.008, ("binance", "OPTIMISM"): 0.04},
              TRANSFER_FEE_USDT=0.07):
        expect(results, "transfer_networks() = [POLYGON, OPTIMISM]",
               settings.transfer_networks() == ["POLYGON", "OPTIMISM"], str(settings.transfer_networks()))
        expect(results, "okx POLYGON 0.0031 / OPTIMISM 0.008；gate OPTIMISM 回落 gate 0.05；未知所 0.07",
               abs(settings.transfer_fee_for("okx", "POLYGON") - 0.0031) < 1e-12
               and abs(settings.transfer_fee_for("okx", "OPTIMISM") - 0.008) < 1e-12
               and abs(settings.transfer_fee_for("gate", "OPTIMISM") - 0.05) < 1e-12
               and abs(settings.transfer_fee_for("unknown") - 0.07) < 1e-12)
        expect(results, "不传 network 时兼容旧调用（按主网络费率）",
               abs(settings.transfer_fee_for("okx") - 0.0031) < 1e-12)
    with _cfg(TRANSFER_NETWORK="optimism", TRANSFER_FALLBACK_NETWORKS=["OPTIMISM", "polygon", ""]):
        expect(results, "大小写与重复去重保持顺序",
               settings.transfer_networks() == ["OPTIMISM", "POLYGON"], str(settings.transfer_networks()))
    with _cfg(TRANSFER_NETWORK="POLYGON", TRANSFER_FALLBACK_NETWORKS=[]):
        expect(results, "未配置备用网络时仅主网络",
               settings.transfer_networks() == ["POLYGON"], str(settings.transfer_networks()))
    with _cfg(TRANSFER_NETWORK="POLYGON", TRANSFER_FALLBACK_NETWORKS=["OPTIMISM"],
              TRANSFER_FALLBACK_NETWORKS_BY_EXCHANGE={"bybit": ["BSC", "SOL"]},
              TRANSFER_FEE_BY_EXCHANGE_NETWORK={("bybit", "BSC"): 0.15, ("bybit", "SOL"): 0.5}):
        expect(results, "Bybit 专用回退 [POLYGON, BSC, SOL]，其它所仍 [POLYGON, OPTIMISM]",
               settings.transfer_networks("bybit") == ["POLYGON", "BSC", "SOL"]
               and settings.transfer_networks("okx") == ["POLYGON", "OPTIMISM"]
               and settings.transfer_networks("binance") == ["POLYGON", "OPTIMISM"],
               f"{settings.transfer_networks('bybit')} / {settings.transfer_networks('okx')}")
        expect(results, "Bybit BSC 0.15 / SOL 0.5；默认仍 POLYGON 0.07",
               abs(settings.transfer_fee_for("bybit", "BSC") - 0.15) < 1e-12
               and abs(settings.transfer_fee_for("bybit", "SOL") - 0.5) < 1e-12
               and abs(settings.transfer_fee_for("bybit", "POLYGON") - 0.07) < 1e-12)


# ====================================================================== 路由回退
class _Src:
    name = "okx"
    live = True

    def __init__(self, avail: dict, on_withdraw=None):
        self.avail = dict(avail)
        self.on_withdraw = on_withdraw or (
            lambda net: TransferResult(True, "okx", "withdraw", 10.0, fee_usd=0.008,
                                       net_amount=9.992, transfer_id="wd-1",
                                       status=TRANSFER_PENDING))
        self.avail_calls: list[str] = []
        self.withdraw_calls: list[dict] = []
        self.rollback_calls: list[float] = []
        self.transfer_calls: list[float] = []

    def withdraw_network_available(self, network):
        self.avail_calls.append(network)
        return self.avail.get(network)

    def transfer_futures_to_spot(self, amount):
        self.transfer_calls.append(amount)
        return TransferResult(True, "okx", "futures_to_spot", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS)

    def transfer_spot_to_futures(self, amount):
        self.rollback_calls.append(amount)
        return TransferResult(True, "okx", "spot_to_futures", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS)

    def withdraw_usdt(self, amount, network, address, memo=""):
        self.withdraw_calls.append({"amount": amount, "network": network, "address": address})
        return self.on_withdraw(network)

    def withdraw_status(self, transfer_id):
        return TransferResult(True, "okx", "withdraw_status", 10.0, fee_usd=0.008,
                              net_amount=9.992, transfer_id=transfer_id, status=TRANSFER_SUCCESS)


class _Dst:
    name = "gate"
    live = True

    def __init__(self, deposit_avail: dict | None = None):
        self.credit_calls: list[dict] = []
        self.transfer_calls = 0
        self.deposit_avail = deposit_avail

    def deposit_network_available(self, network):
        return None if self.deposit_avail is None else self.deposit_avail.get(network)

    def credit_spot_deposit(self, amount, since_ts=None, gross_amount=None):
        self.credit_calls.append({"amount": amount, "since_ts": since_ts,
                                  "gross_amount": gross_amount})
        return TransferResult(True, "gate", "deposit_credit", amount, net_amount=amount,
                              transfer_id="dep-1", status=TRANSFER_SUCCESS)

    def transfer_spot_to_futures(self, amount):
        self.transfer_calls += 1
        return TransferResult(True, "gate", "spot_to_futures", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS)


class _LegacySrc:
    """没有 withdraw_network_available 的旧式客户端：应保持原主网络行为。"""
    name = "bybit"
    live = True

    def __init__(self):
        self.withdraw_calls: list[dict] = []
        self.rollback_calls: list[float] = []

    def transfer_futures_to_spot(self, amount):
        return TransferResult(True, "bybit", "futures_to_spot", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS)

    def transfer_spot_to_futures(self, amount):
        self.rollback_calls.append(amount)
        return TransferResult(True, "bybit", "spot_to_futures", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS)

    def withdraw_usdt(self, amount, network, address, memo=""):
        self.withdraw_calls.append({"amount": amount, "network": network})
        return TransferResult(False, "bybit", "withdraw", amount, error="address not whitelisted")

    def withdraw_status(self, transfer_id):
        return TransferResult(True, "bybit", "withdraw_status", 10.0, status=TRANSFER_SUCCESS)


_BASE_CFG = dict(
    TRANSFER_ENABLED=True,
    TRANSFER_NETWORK="POLYGON",
    TRANSFER_FALLBACK_NETWORKS=["OPTIMISM"],
    TRANSFER_FALLBACK_NETWORKS_BY_EXCHANGE={"bybit": ["BSC", "SOL"]},
    TRANSFER_ADDRESSES={"gate": "0xGateAddr", "binance": "0xBinAddr", "okx": "0xOkxAddr", "bybit": "0xBybitAddr"},
    TRANSFER_MEMOS={"gate": "", "binance": ""},
    TRANSFER_MIN_WITHDRAW_USDT=0.0,
    TRANSFER_FEE_USDT=0.07,
    TRANSFER_FEE_BY_EXCHANGE={"okx": 0.0031, "bybit": 0.07, "gate": 0.05},
    TRANSFER_FEE_BY_EXCHANGE_NETWORK={("okx", "OPTIMISM"): 0.008, ("binance", "OPTIMISM"): 0.04},
)


def scenario_create_task(results: list[bool]) -> None:
    print("\n6) create_task：主网络暂停自动选择备用网络 / 全暂停 SKIPPED")
    now = 1_800_000_000.0
    with _cfg(**_BASE_CFG):
        # 6.1 Polygon 暂停 → 直接创建 OPTIMISM 任务
        src = _Src({"POLYGON": False, "OPTIMISM": True})
        router = FundingRouter({"okx": src, "gate": _Dst()})
        t = router.create_task(position_id="p1", coin="GALA", source_exchange="okx",
                               dest_exchange="gate", amount_usd=10.0, now=now)
        expect(results, "Polygon 暂停 → 任务 network=OPTIMISM、fee_est=0.008、净额 9.992、事件标明自动回退",
               t["state"] == TRANSFER_CREATED and t["network"] == "OPTIMISM"
               and abs(t["fee_est_usd"] - 0.008) < 1e-12
               and abs(t["net_est_usd"] - 9.992) < 1e-9
               and "自动回退" in t["events"][0] and t["tried_networks"] == [],
               f"{t['state']} {t.get('network')} {t.get('events')}")
        expect(results, "创建阶段依次检查 POLYGON→OPTIMISM 链状态",
               src.avail_calls[:2] == ["POLYGON", "OPTIMISM"], str(src.avail_calls))

        # 6.2 全暂停 → SKIPPED，保留减仓状态
        src2 = _Src({"POLYGON": False, "OPTIMISM": False})
        router2 = FundingRouter({"okx": src2, "gate": _Dst()})
        t2 = router2.create_task(position_id="p2", coin="GALA", source_exchange="okx",
                                 dest_exchange="gate", amount_usd=10.0, now=now)
        expect(results, "Polygon 与 Optimism 均暂停 → SKIPPED 且说明原因",
               t2["state"] == TRANSFER_SKIPPED and "暂停" in t2["last_error"]
               and "POLYGON" in t2["last_error"] and "OPTIMISM" in t2["last_error"],
               f"{t2['state']} {t2.get('last_error')}")

        # 6.3 状态未知（None）→ 维持主网络
        src3 = _Src({"POLYGON": None, "OPTIMISM": True})
        router3 = FundingRouter({"okx": src3, "gate": _Dst()})
        t3 = router3.create_task(position_id="p3", coin="GALA", source_exchange="okx",
                                 dest_exchange="gate", amount_usd=10.0, now=now)
        expect(results, "链路状态查询失败(None) → 仍用主网络 POLYGON（不误切换）",
               t3["state"] == TRANSFER_CREATED and t3["network"] == "POLYGON"
               and abs(t3["fee_est_usd"] - 0.0031) < 1e-12,
               f"{t3['state']} {t3.get('network')}")

        # 6.4 备用网络费率高于金额 → 创建时跳过（净额不足）
        src4 = _Src({"POLYGON": False, "OPTIMISM": True})
        router4 = FundingRouter({"okx": src4, "gate": _Dst()})
        with _cfg(TRANSFER_FEE_BY_EXCHANGE_NETWORK={("okx", "OPTIMISM"): 0.2}):
            t4 = router4.create_task(position_id="p4", coin="GALA", source_exchange="okx",
                                     dest_exchange="gate", amount_usd=0.1, now=now)
        expect(results, "备用网络手续费 ≥ 金额 → SKIPPED",
               t4["state"] == TRANSFER_SKIPPED and "手续费" in t4["last_error"],
               f"{t4['state']} {t4.get('last_error')}")

        # 6.5 旧式客户端（无链状态接口）→ 主网络行为不变
        legacy = _LegacySrc()
        router5 = FundingRouter({"bybit": legacy, "binance": _Dst()})
        t5 = router5.create_task(position_id="p5", coin="GALA", source_exchange="bybit",
                                 dest_exchange="binance", amount_usd=10.0, now=now)
        expect(results, "旧式客户端无 withdraw_network_available → 维持 POLYGON",
               t5["state"] == TRANSFER_CREATED and t5["network"] == "POLYGON"
               and abs(t5["fee_est_usd"] - 0.07) < 1e-12,
               f"{t5['state']} {t5.get('network')} {t5.get('fee_est_usd')}")

        # 6.6 目标所地址缺失仍 fail
        router6 = FundingRouter({"okx": _Src({"POLYGON": False, "OPTIMISM": True}),
                                 "bybit": _Dst()})
        with _cfg(TRANSFER_ADDRESSES={"gate": "0xGateAddr", "binance": "0xBinAddr",
                                      "okx": "0xOkxAddr"}):
            t6 = router6.create_task(position_id="p6", coin="GALA", source_exchange="okx",
                                     dest_exchange="bybit", amount_usd=10.0, now=now)
        expect(results, "缺少目标所地址 → FAILED（不受回退影响）",
               t6["state"] == TRANSFER_FAILED and "充值地址" in t6["last_error"],
               f"{t6['state']} {t6.get('last_error')}")

        # 6.7 Bybit 专用回退：Polygon 暂停 → Binance 目标走 BSC（0.15），不走贵的 OP.E
        src7 = _Src({"POLYGON": False, "BSC": True, "SOL": True})
        router7 = FundingRouter({"bybit": src7, "binance": _Dst()})
        with _cfg(TRANSFER_FEE_BY_EXCHANGE_NETWORK={("bybit", "BSC"): 0.15, ("bybit", "SOL"): 0.5},
                  TRANSFER_FEE_BY_EXCHANGE={"bybit": 0.07}):
            t7 = router7.create_task(position_id="p7", coin="GALA", source_exchange="bybit",
                                     dest_exchange="binance", amount_usd=10.0, now=now)
        expect(results, "Bybit→Binance：Polygon 暂停 → BSC、费 0.15、净 9.85",
               t7["state"] == TRANSFER_CREATED and t7["network"] == "BSC"
               and abs(t7["fee_est_usd"] - 0.15) < 1e-12
               and abs(t7["net_est_usd"] - 9.85) < 1e-9,
               f"{t7['state']} {t7.get('network')} {t7.get('fee_est_usd')}")

        # 6.8 Bybit→OKX：目标所不支持 BSC（OKX 无 USDT-BSC）→ 跳过 BSC 选 SOL
        src8 = _Src({"POLYGON": False, "BSC": True, "SOL": True})
        dst8 = _Dst({"POLYGON": True, "BSC": False, "SOL": True})
        router8 = FundingRouter({"bybit": src8, "okx": dst8})
        with _cfg(TRANSFER_FEE_BY_EXCHANGE_NETWORK={("bybit", "BSC"): 0.15, ("bybit", "SOL"): 0.5},
                  TRANSFER_FEE_BY_EXCHANGE={"bybit": 0.07}):
            t8 = router8.create_task(position_id="p8", coin="GALA", source_exchange="bybit",
                                     dest_exchange="okx", amount_usd=10.0, now=now)
        expect(results, "Bybit→OKX：目标所不支持 BSC → 自动跳过选 SOL、费 0.5",
               t8["state"] == TRANSFER_CREATED and t8["network"] == "SOL"
               and abs(t8["fee_est_usd"] - 0.5) < 1e-12,
               f"{t8['state']} {t8.get('network')} {t8.get('fee_est_usd')} calls={src8.avail_calls}")

        # 6.9 Bybit→OKX：Polygon 可用时仍默认 Polygon（不受专用回退影响）
        src9 = _Src({"POLYGON": True, "BSC": True, "SOL": True})
        dst9 = _Dst({"POLYGON": True, "BSC": False, "SOL": True})
        router9 = FundingRouter({"bybit": src9, "okx": dst9})
        t9 = router9.create_task(position_id="p9", coin="GALA", source_exchange="bybit",
                                 dest_exchange="okx", amount_usd=10.0, now=now)
        expect(results, "Bybit→OKX：Polygon 可用 → 仍默认 POLYGON",
               t9["state"] == TRANSFER_CREATED and t9["network"] == "POLYGON",
               f"{t9['state']} {t9.get('network')}")


def scenario_runtime_fallback(results: list[bool]) -> None:
    print("\n7) process_task：提交前复查链状态自动切换")
    now = 1_800_000_000.0
    with _cfg(**_BASE_CFG):
        # 创建时 Polygon 可用；推进前被暂停 → 提交前切换 OPTIMISM
        src = _Src({"POLYGON": True, "OPTIMISM": True})
        dst = _Dst()
        router = FundingRouter({"okx": src, "gate": dst})
        t = router.create_task(position_id="p1", coin="GALA", source_exchange="okx",
                               dest_exchange="gate", amount_usd=10.0, now=now)
        expect(results, "创建时 Polygon 可用 → network=POLYGON", t["network"] == "POLYGON")
        src.avail["POLYGON"] = False
        router.process_task(t, now + 5.0, persist=lambda: None)
        expect(results, "提交前发现 Polygon 暂停 → 自动切换 OPTIMISM 并成功提交",
               t["state"] == TRANSFER_WITHDRAW_PENDING and t["network"] == "OPTIMISM"
               and len(src.withdraw_calls) == 1 and src.withdraw_calls[0]["network"] == "OPTIMISM"
               and not src.rollback_calls
               and abs(t["fee_est_usd"] - 0.008) < 1e-12
               and abs(t["net_est_usd"] - 9.992) < 1e-9
               and any("切换提现网络" in e for e in t["events"])
               and t["withdraw_submitted_ts"] == now + 5.0
               and t["tried_networks"] == ["POLYGON", "OPTIMISM"],
               f"{t['state']} {t.get('network')} {src.withdraw_calls} {t['events']}")
        # 后续到账确认沿用新网络任务正常完成
        router.process_task(t, now + 30.0, persist=lambda: None)
        router.process_task(t, now + 40.0, persist=lambda: None)
        expect(results, "回退后的任务可继续走到 COMPLETED",
               t["state"] == TRANSFER_COMPLETED and dst.transfer_calls == 1,
               f"{t['state']} calls={dst.transfer_calls}")

        # 提交前主网络暂停且无备用网络 → 回滚到期货并 FAILED
        src2 = _Src({"POLYGON": False, "OPTIMISM": False})
        dst2 = _Dst()
        router2 = FundingRouter({"okx": src2, "gate": dst2})
        with _cfg(TRANSFER_FALLBACK_NETWORKS=[]):
            t2 = router2.create_task(position_id="p2", coin="GALA", source_exchange="okx",
                                     dest_exchange="gate", amount_usd=10.0, now=now)
        expect(results, "无备用网络且主网络暂停 → 创建即 SKIPPED", t2["state"] == TRANSFER_SKIPPED)
        # 构造一个「创建时可用、提交时暂停且无候选」的任务
        src3 = _Src({"POLYGON": True, "OPTIMISM": False})
        dst3 = _Dst()
        router3 = FundingRouter({"okx": src3, "gate": dst3})
        t3 = router3.create_task(position_id="p3", coin="GALA", source_exchange="okx",
                                 dest_exchange="gate", amount_usd=10.0, now=now)
        src3.avail["POLYGON"] = False
        router3.process_task(t3, now + 5.0, persist=lambda: None)
        expect(results, "提交前暂停且无可用备用网络 → 不提交提现、回滚现货→期货、FAILED",
               t3["state"] == TRANSFER_FAILED and not src3.withdraw_calls
               and src3.rollback_calls == [10.0] and "暂停" in t3["last_error"],
               f"{t3['state']} {src3.withdraw_calls} {src3.rollback_calls} {t3.get('last_error')}")

        # Bybit→OKX：创建时 Polygon 可用，提交前暂停 → 跳过目标不支持的 BSC，自动切 SOL
        src4 = _Src({"POLYGON": True, "BSC": True, "SOL": True},
                    on_withdraw=lambda net: TransferResult(True, "bybit", "withdraw", 10.0,
                                                           fee_usd=0.5, net_amount=9.5,
                                                           transfer_id="wd-bybit-sol",
                                                           status=TRANSFER_PENDING))
        dst4 = _Dst({"POLYGON": True, "BSC": False, "SOL": True})
        router4 = FundingRouter({"bybit": src4, "okx": dst4})
        with _cfg(TRANSFER_FEE_BY_EXCHANGE_NETWORK={("bybit", "BSC"): 0.15, ("bybit", "SOL"): 0.5},
                  TRANSFER_FEE_BY_EXCHANGE={"bybit": 0.07}):
            t4 = router4.create_task(position_id="p4", coin="GALA", source_exchange="bybit",
                                     dest_exchange="okx", amount_usd=10.0, now=now)
            src4.avail["POLYGON"] = False
            router4.process_task(t4, now + 5.0, persist=lambda: None)
        expect(results, "Bybit→OKX 提交前 Polygon 暂停 → 跳过 BSC 自动切 SOL 成功提交",
               t4["network"] == "SOL" and t4["state"] == TRANSFER_WITHDRAW_PENDING
               and [c["network"] for c in src4.withdraw_calls] == ["SOL"]
               and t4["tried_networks"] == ["POLYGON", "SOL"]
               and abs(t4["fee_est_usd"] - 0.5) < 1e-12,
               f"{t4['state']} {t4.get('network')} {src4.withdraw_calls} {t4.get('tried_networks')}")


def scenario_reject_fallback(results: list[bool]) -> None:
    print("\n8) 提现被明确拒绝：链暂停错误自动回退 / 普通错误不回退")

    def on_withdraw(net):
        if net == "POLYGON":
            return TransferResult(False, "okx", "withdraw", 10.0,
                                  error="okx 链 USDT-Polygon 当前暂停提现")
        return TransferResult(True, "okx", "withdraw", 10.0, fee_usd=0.008, net_amount=9.992,
                              transfer_id="wd-op", status=TRANSFER_PENDING)

    now = 1_800_000_000.0
    with _cfg(**_BASE_CFG):
        src = _Src({"POLYGON": True, "OPTIMISM": True}, on_withdraw=on_withdraw)
        router = FundingRouter({"okx": src, "gate": _Dst()})
        t = router.create_task(position_id="p1", coin="GALA", source_exchange="okx",
                               dest_exchange="gate", amount_usd=10.0, now=now)
        router.process_task(t, now + 5.0, persist=lambda: None)
        expect(results, "Polygon 被拒（暂停提现）→ 自动改走 OPTIMISM 并提交成功，无回滚",
               t["state"] == TRANSFER_WITHDRAW_PENDING
               and [c["network"] for c in src.withdraw_calls] == ["POLYGON", "OPTIMISM"]
               and not src.rollback_calls and t["network"] == "OPTIMISM"
               and t["withdraw_id"] == "wd-op"
               and any("自动回退" in e for e in t["events"]),
               f"{t['state']} {src.withdraw_calls} {t['events']}")

        # 普通拒绝（非链暂停）→ 不回退、回滚、FAILED
        src2 = _Src({"POLYGON": True, "OPTIMISM": True}, on_withdraw=lambda net: TransferResult(
            False, "okx", "withdraw", 10.0, error="okx 提现被拒绝：address not whitelisted"))
        router2 = FundingRouter({"okx": src2, "gate": _Dst()})
        t2 = router2.create_task(position_id="p2", coin="GALA", source_exchange="okx",
                                 dest_exchange="gate", amount_usd=10.0, now=now)
        router2.process_task(t2, now + 5.0, persist=lambda: None)
        expect(results, "普通拒绝（地址不在白名单）→ 不回退备用网络，回滚并 FAILED",
               t2["state"] == TRANSFER_FAILED
               and [c["network"] for c in src2.withdraw_calls] == ["POLYGON"]
               and src2.rollback_calls == [10.0]
               and "提现失败" in t2["last_error"],
               f"{t2['state']} {src2.withdraw_calls} {src2.rollback_calls}")

        # 两条链都报暂停 → 不再回退，回滚并 FAILED
        src3 = _Src({"POLYGON": True, "OPTIMISM": True}, on_withdraw=lambda net: TransferResult(
            False, "okx", "withdraw", 10.0, error=f"okx 链 {net} 当前暂停提现"))
        router3 = FundingRouter({"okx": src3, "gate": _Dst()})
        t3 = router3.create_task(position_id="p3", coin="GALA", source_exchange="okx",
                                 dest_exchange="gate", amount_usd=10.0, now=now)
        router3.process_task(t3, now + 5.0, persist=lambda: None)
        expect(results, "两条链均暂停 → 尝试两次后回滚并 FAILED，不重复提现",
               t3["state"] == TRANSFER_FAILED
               and [c["network"] for c in src3.withdraw_calls] == ["POLYGON", "OPTIMISM"]
               and src3.rollback_calls == [10.0]
               and t3["tried_networks"] == ["POLYGON", "OPTIMISM"],
               f"{t3['state']} {src3.withdraw_calls} {t3['tried_networks']}")

        # 提交异常（结果不明）不得回退/重试：由客户端向上抛出，路由标记 ambiguous
        def raise_timeout(net):
            raise TimeoutError("read timed out")

        src4 = _Src({"POLYGON": True, "OPTIMISM": True}, on_withdraw=raise_timeout)
        router4 = FundingRouter({"okx": src4, "gate": _Dst()})
        t4 = router4.create_task(position_id="p4", coin="GALA", source_exchange="okx",
                                 dest_exchange="gate", amount_usd=10.0, now=now)
        router4.process_task(t4, now + 5.0, persist=lambda: None)
        expect(results, "提现提交异常（结果不明）→ 不回退换链、仅一次尝试、ambiguous FAILED",
               t4["state"] == TRANSFER_FAILED and len(src4.withdraw_calls) == 1
               and src4.rollback_calls == [] and t4.get("ambiguous") is True
               and t4.get("withdraw_inflight") is False
               and "结果不明" in t4["last_error"],
               f"{t4['state']} {src4.withdraw_calls} {src4.rollback_calls} {t4.get('ambiguous')}")


def scenario_error_classifier(results: list[bool]) -> None:
    print("\n9) is_network_unavailable_error 关键词分类")
    yes = ["okx 链 USDT-Polygon 当前暂停提现", "gate 提现被拒绝：[CHAIN_DISABLED] maintenance",
           "withdrawal is temporarily unavailable", "network suspended", "链维护中"]
    no = ["address not whitelisted", "insufficient balance", "提现金额不足", "", None,
          "HTTP 500 internal error"]
    expect(results, "暂停/维护类文本识别为链不可用",
           all(is_network_unavailable_error(x) for x in yes), str([x for x in yes if not is_network_unavailable_error(x)]))
    expect(results, "普通/空错误不误判为链不可用",
           not any(is_network_unavailable_error(x) for x in no), str([x for x in no if is_network_unavailable_error(x)]))


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_chain_mapping, scenario_okx_status, scenario_gate_status, scenario_binance_status,
               scenario_fee_and_order, scenario_create_task, scenario_runtime_fallback,
               scenario_reject_fallback, scenario_error_classifier):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
