"""五所真实客户端划转/提现/到账核对 与 资金路由终态语义自检（全离线，不联网）。"""
from __future__ import annotations

import json
import sys
import time
from urllib.parse import parse_qs, urlparse

import requests

from config import settings
from config.console import ensure_utf8_stdout
from core.funding import (FundingRouter, TRANSFER_COMPLETED, TRANSFER_CREATED, TRANSFER_DEPOSIT_CREDITED,
                          TRANSFER_FAILED, TRANSFER_FUTURES_TO_SPOT, TRANSFER_WITHDRAW_DONE,
                          TRANSFER_WITHDRAW_PENDING)
from executor.clients.base import (TRANSFER_FAILED, TRANSFER_PENDING, TRANSFER_SUCCESS,
                                   TransferResult)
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
                "headers": dict(headers or {}), "timeout": timeout}
        self.calls.append(call)
        return self.responder(call)

    def get(self, url, **kw):
        return self.request("GET", url, **kw)


class _NoNetBinance(BinanceClient):
    def _sync_time(self) -> None:
        self._offset = 0.0


class _NoNetBybit(BybitClient):
    def _sync_time(self) -> None:
        self._offset = 0.0


def expect(results: list[bool], label: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    print(f"  {'✓' if cond else '✗'} {label}" + (f"  ({detail})" if detail and not cond else ""))


def _q(url: str) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}


def _body(call: dict) -> dict:
    try:
        return json.loads(call["data"] or "{}")
    except Exception:  # noqa: BLE001
        return {}


def _now() -> float:
    return time.time()


# ====================================================================== Binance
def scenario_binance(results: list[bool]) -> None:
    print("\n交易所 1：Binance（SAPI 内部划转 + 提现申请/历史 + 充值记录匹配）")
    state = {"wd_code": 2}

    def responder(call: dict):
        url = call["url"]
        path = urlparse(url).path
        if path == "/sapi/v1/futures/transfer":
            return _FakeResp({"tranId": 9001, "status": "SUCCESS"})
        if path == "/sapi/v1/capital/withdraw/apply":
            return _FakeResp({"id": "456"})
        if path == "/sapi/v1/capital/withdraw/history":
            return _FakeResp([{
                "id": "456", "withdrawOrderId": _q(url).get("withdrawOrderId"),
                "amount": "10", "transactionFee": "0.2", "coin": "USDT",
                "status": state["wd_code"], "network": "TRX", "txId": "0xtx",
            }])
        if path == "/sapi/v1/capital/deposit/hisrec":
            now = _now()
            return _FakeResp([
                {"id": "old", "coin": "USDT", "amount": "9.5", "status": 1,
                 "insertTime": int((now - 7200) * 1000)},
                {"id": "other", "coin": "USDT", "amount": "50", "status": 1,
                 "insertTime": int((now - 30) * 1000)},
                {"id": "match-1", "coin": "USDT", "amount": "9.5", "status": 1,
                 "completeTime": int((now - 5) * 1000), "insertTime": int((now - 10) * 1000),
                 "txId": "deptx1"},
            ])
        raise AssertionError(f"unexpected binance {call['method']} {url}")

    c = _NoNetBinance("k", "s", base_url="https://fapi.test", sapi_base="https://sapi.test")
    c.session = _FakeSession(responder)
    try:
        r1 = c.transfer_futures_to_spot(10.0)
        call1 = c.session.calls[-1]
        q1 = _q(call1["url"])
        expect(results, "Binance 期货→现货：POST SAPI /futures/transfer type=2，签名带 timestamp",
               r1.ok and r1.status == TRANSFER_SUCCESS and call1["url"].startswith("https://sapi.test/")
               and q1.get("asset") == "USDT" and q1.get("amount") == "10" and q1.get("type") == "2"
               and "signature=" in call1["url"] and "timestamp=" in call1["url"],
               f"{call1['url']}")
        r2 = c.transfer_spot_to_futures(10.0)
        q2 = _q(c.session.calls[-1]["url"])
        expect(results, "Binance 现货→期货：type=1", r2.ok and q2.get("type") == "1", f"{q2}")
        rw = c.withdraw_usdt(10.0, "TRC20", "TAddr", "memo1")
        wcall = c.session.calls[-1]
        qw = _q(wcall["url"])
        expect(results, "Binance 提现申请：网络 TRC20→TRX、带幂等 withdrawOrderId/addressTag，返回 PENDING",
               rw.ok and rw.status == TRANSFER_PENDING and rw.transfer_id
               and qw.get("network") == "TRX" and qw.get("addressTag") == "memo1"
               and qw.get("withdrawOrderId") == rw.transfer_id and qw.get("coin") == "USDT",
               f"{rw} {qw}")
        state["wd_code"] = 2
        sp = c.withdraw_status(rw.transfer_id)
        expect(results, "Binance 提现状态 2(Awaiting Approval) → PENDING",
               sp.ok and sp.status == TRANSFER_PENDING, f"{sp}")
        state["wd_code"] = 6
        sd = c.withdraw_status(rw.transfer_id)
        expect(results, "Binance 提现状态 6(Completed) → SUCCESS，回填手续费/净额",
               sd.ok and sd.status == TRANSFER_SUCCESS and abs(sd.fee_usd - 0.2) < 1e-9
               and abs(sd.net_amount - 9.8) < 1e-9 and sd.transfer_id == rw.transfer_id, f"{sd}")
        state["wd_code"] = 3
        sf = c.withdraw_status(rw.transfer_id)
        expect(results, "Binance 提现状态 3(Rejected) → 明确终态 final=True",
               (not sf.ok) and sf.final is True and sf.status == TRANSFER_FAILED, f"{sf}")
        since = _now() - 60.0
        d1 = c.credit_spot_deposit(9.5, since_ts=since, gross_amount=10.0)
        expect(results, "Binance 充值记录：只匹配时间窗内金额相符且 status=1 的记录",
               d1.ok and abs(d1.net_amount - 9.5) < 1e-9 and d1.transfer_id == "deptx1",
               f"{d1}")
        d2 = c.credit_spot_deposit(9.5, since_ts=since, gross_amount=10.0)
        expect(results, "Binance 充值记录去重：已认领记录不重复匹配",
               (not d2.ok) and d2.final is False and d2.status == TRANSFER_PENDING, f"{d2}")

        # 多笔候选（重启后已认领集合丢失场景）：优先金额最接近预期净额，而非最早时间
        now2 = _now()
        c_near = _NoNetBinance("k", "s", base_url="https://fapi.test", sapi_base="https://sapi.test")
        c_near.session = _FakeSession(lambda call: _FakeResp([
            {"id": "bybit-other", "coin": "USDT", "amount": "9.52", "status": 1,
             "completeTime": int((now2 - 8) * 1000), "txId": "tx-other"},
            {"id": "okx-exact", "coin": "USDT", "amount": "9.5", "status": 1,
             "completeTime": int((now2 - 5) * 1000), "txId": "tx-exact"},
        ]))
        dn = c_near.credit_spot_deposit(9.5, since_ts=now2 - 60.0, gross_amount=10.0)
        expect(results, "多笔候选优先金额最接近预期净额（不被更早的 9.52 误匹配）",
               dn.ok and dn.transfer_id == "tx-exact" and abs(dn.net_amount - 9.5) < 1e-9, f"{dn}")

        def reject(call):
            return _FakeResp({"code": -2010, "msg": "insufficient balance"}, 400)

        c.session.responder = reject
        rj = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        expect(results, "Binance 提现明确 4xx 拒绝 → ok=False/final=False（路由可回滚）",
               (not rj.ok) and rj.final is False and "拒绝" in rj.error, f"{rj}")

        attempts = {"n": 0}

        def retry_031031(call):
            attempts["n"] += 1
            if attempts["n"] == 1:
                return _FakeResp({"code": 31031, "msg": "[031031] User does not own this currency."}, 400)
            return _FakeResp({"id": "789"})

        from unittest.mock import patch
        c.session.responder = retry_031031
        with patch("executor.clients.binance.time.sleep") as sleep_mock:
            rr = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        expect(results, "Binance 提现 031031（未受理）→ 延迟 1s 安全重试成功，只重试一次",
               rr.ok and rr.status == TRANSFER_PENDING and attempts["n"] == 2
               and sleep_mock.call_count == 1 and sleep_mock.call_args[0][0] == 1.0,
               f"{rr} attempts={attempts['n']} sleep={sleep_mock.call_args_list}")

        def always_031031(call):
            return _FakeResp({"code": 31031, "msg": "[031031] User does not own this currency."}, 400)

        c.session.responder = always_031031
        with patch("executor.clients.binance.time.sleep") as sleep_mock2:
            r3 = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        expect(results, "Binance 提现 031031 连续失败 → 最多重试 2 次后明确失败（不无限重试）",
               (not r3.ok) and r3.final is False and "031031" in r3.error
               and sleep_mock2.call_count == 2, f"{r3} sleep={sleep_mock2.call_count}")

        def timeout(call):
            raise requests.exceptions.Timeout("read timed out")

        c.session.responder = timeout
        raised = False
        try:
            c.withdraw_usdt(10.0, "TRC20", "TAddr")
        except requests.exceptions.Timeout:
            raised = True
        expect(results, "Binance 提现超时（结果不明）→ 向上抛出，交由路由标记 ambiguous", raised)
    except Exception as exc:  # noqa: BLE001
        expect(results, "Binance 场景无异常", False, repr(exc))


# ====================================================================== Bybit
def scenario_bybit(results: list[bool]) -> None:
    print("\n交易所 2：Bybit（UTA 划转 no-op + 提现创建/记录 + 充值记录匹配）")
    state = {"wd_status": "SecurityCheck"}

    def responder(call: dict):
        url = call["url"]
        path = urlparse(url).path
        if path == "/v5/asset/withdraw/create":
            return _FakeResp({"retCode": 0, "retMsg": "OK", "result": {"id": "wid-1"}})
        if path == "/v5/asset/withdraw/query-record":
            return _FakeResp({"retCode": 0, "retMsg": "OK", "result": {"rows": [{
                "withdrawId": "wid-1", "amount": "10", "withdrawFee": "0.3",
                "status": state["wd_status"], "txID": "0xby",
            }]}})
        if path == "/v5/asset/deposit/query-record":
            now_ms = int(_now() * 1000)
            return _FakeResp({"retCode": 0, "retMsg": "OK", "result": {
                "rows": [
                    {"id": "old", "coin": "USDT", "amount": "9.5", "status": 3,
                     "successAt": str(now_ms - 7_200_000)},
                    {"id": "match-1", "coin": "USDT", "chain": "TRX", "amount": "9.5",
                     "depositFee": "", "status": 3, "successAt": str(now_ms - 5000),
                     "txID": "bytx1"},
                ], "nextPageCursor": ""}})
        raise AssertionError(f"unexpected bybit {call['method']} {url}")

    c = _NoNetBybit("k", "s", base_url="https://bybit.test")
    c.session = _FakeSession(responder)
    try:
        calls0 = len(c.session.calls)
        t1 = c.transfer_futures_to_spot(10.0)
        t2 = c.transfer_spot_to_futures(10.0)
        expect(results, "Bybit UTA 内部划转均为 no-op 成功且不发 HTTP 请求",
               t1.ok and t2.ok and t1.raw.get("uta_noop") and t2.raw.get("uta_noop")
               and len(c.session.calls) == calls0, f"{t1} {t2}")
        rw = c.withdraw_usdt(10.0, "TRC20", "TAddr", "tag1")
        wcall = c.session.calls[-1]
        body = _body(wcall)
        expect(results, "Bybit 提现创建：chain=TRX/accountType=UTA/forceChain=1/feeType=1/tag，返回 PENDING",
               rw.ok and rw.status == TRANSFER_PENDING and rw.transfer_id == "wid-1"
               and body.get("coin") == "USDT" and body.get("chain") == "TRX"
               and body.get("accountType") == "UTA" and body.get("forceChain") == 1
               and body.get("feeType") == 1 and body.get("tag") == "tag1"
               and body.get("requestId") and body.get("timestamp"), f"{body}")
        state["wd_status"] = "SecurityCheck"
        sp = c.withdraw_status("wid-1")
        expect(results, "Bybit 提现状态 SecurityCheck → PENDING", sp.ok and sp.status == TRANSFER_PENDING)
        state["wd_status"] = "Success"
        sd = c.withdraw_status("wid-1")
        expect(results, "Bybit 提现状态 Success → SUCCESS，手续费/净额回填",
               sd.ok and sd.status == TRANSFER_SUCCESS and abs(sd.fee_usd - 0.3) < 1e-9
               and abs(sd.net_amount - 9.7) < 1e-9, f"{sd}")
        state["wd_status"] = "CancelByUser"
        sf = c.withdraw_status("wid-1")
        expect(results, "Bybit 提现状态 CancelByUser → 明确终态 final=True",
               (not sf.ok) and sf.final is True, f"{sf}")
        since = _now() - 60.0
        d1 = c.credit_spot_deposit(9.5, since_ts=since, gross_amount=10.0)
        expect(results, "Bybit 充值记录：仅匹配 status=3 且时间窗内金额相符记录",
               d1.ok and abs(d1.net_amount - 9.5) < 1e-9 and d1.transfer_id == "bytx1", f"{d1}")
        d2 = c.credit_spot_deposit(9.5, since_ts=since, gross_amount=10.0)
        expect(results, "Bybit 充值记录去重：已认领记录不重复匹配",
               (not d2.ok) and d2.final is False, f"{d2}")

        c.session.responder = lambda call: _FakeResp({"retCode": 10001, "retMsg": "rejected"})
        rj = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        expect(results, "Bybit 提现业务拒绝 → ok=False/final=False",
               (not rj.ok) and rj.final is False and "拒绝" in rj.error, f"{rj}")

        def timeout(call):
            raise requests.exceptions.Timeout("timeout")

        c.session.responder = timeout
        raised = False
        try:
            c.withdraw_usdt(10.0, "TRC20", "TAddr")
        except requests.exceptions.Timeout:
            raised = True
        expect(results, "Bybit 提现超时 → 向上抛出（结果不明）", raised)
    except Exception as exc:  # noqa: BLE001
        expect(results, "Bybit 场景无异常", False, repr(exc))


# ====================================================================== Gate
def scenario_gate(results: list[bool]) -> None:
    print("\n交易所 3：Gate（/wallet/transfers + /withdrawals + /wallet/deposits）")
    state = {"wd_status": "REQUEST"}

    def responder(call: dict):
        url = call["url"]
        path = urlparse(url).path
        if path == "/api/v4/wallet/transfers":
            return _FakeResp({"tx_id": "gtx-1"})
        if path == "/api/v4/withdrawals":
            return _FakeResp({"id": "w100", "currency": "USDT", "amount": "10",
                              "fee": "0.5", "chain": "TRX", "status": "REQUEST"})
        if path == "/api/v4/wallet/withdrawals":
            return _FakeResp([{"id": "w100", "currency": "USDT", "amount": "10",
                               "fee": "0.5", "chain": "TRX", "status": state["wd_status"],
                               "txid": "0xgate"}])
        if path == "/api/v4/wallet/deposits":
            now = _now()
            return _FakeResp([
                {"id": "old", "currency": "USDT", "amount": "9.5", "status": "DONE",
                 "timestamp": int(now - 7200), "txid": "oldtx"},
                {"id": "match-1", "currency": "USDT", "amount": "9.5", "status": "DEP_CREDITED",
                 "timestamp": int(now - 5), "txid": "gatetx1"},
                {"id": "pending-1", "currency": "USDT", "amount": "9.5", "status": "PEND",
                 "timestamp": int(now - 2), "txid": "p"},
            ])
        raise AssertionError(f"unexpected gate {call['method']} {url}")

    c = GateClient("k", "s", base_url="https://gate.test")
    c.session = _FakeSession(responder)
    try:
        t1 = c.transfer_futures_to_spot(10.0)
        b1 = _body(c.session.calls[-1])
        expect(results, "Gate 期货→现货：POST /wallet/transfers from=futures to=spot settle=usdt",
               t1.ok and t1.status == TRANSFER_SUCCESS and b1.get("from") == "futures"
               and b1.get("to") == "spot" and b1.get("currency") == "USDT"
               and b1.get("settle") == "usdt" and t1.transfer_id == "gtx-1", f"{b1}")
        t2 = c.transfer_spot_to_futures(10.0)
        b2 = _body(c.session.calls[-1])
        expect(results, "Gate 现货→期货：from=spot to=futures",
               t2.ok and b2.get("from") == "spot" and b2.get("to") == "futures", f"{b2}")
        rw = c.withdraw_usdt(10.0, "TRC20", "TAddr", "memo1")
        bw = _body(c.session.calls[-1])
        expect(results, "Gate 提现创建：chain=TRX、带 memo，返回 PENDING",
               rw.ok and rw.status == TRANSFER_PENDING and rw.transfer_id == "w100"
               and bw.get("chain") == "TRX" and bw.get("memo") == "memo1"
               and bw.get("currency") == "USDT", f"{bw}")
        state["wd_status"] = "PEND"
        sp = c.withdraw_status("w100")
        expect(results, "Gate 提现状态 PEND → PENDING", sp.ok and sp.status == TRANSFER_PENDING)
        state["wd_status"] = "DONE"
        sd = c.withdraw_status("w100")
        expect(results, "Gate 提现状态 DONE → SUCCESS，手续费/净额回填",
               sd.ok and sd.status == TRANSFER_SUCCESS and abs(sd.fee_usd - 0.5) < 1e-9
               and abs(sd.net_amount - 9.5) < 1e-9, f"{sd}")
        state["wd_status"] = "CANCEL"
        sf = c.withdraw_status("w100")
        expect(results, "Gate 提现状态 CANCEL → 明确终态 final=True",
               (not sf.ok) and sf.final is True, f"{sf}")
        since = _now() - 60.0
        d1 = c.credit_spot_deposit(9.5, since_ts=since, gross_amount=10.0)
        expect(results, "Gate 充值记录：仅匹配 DONE/DEP_CREDITED 且时间窗内金额相符记录",
               d1.ok and abs(d1.net_amount - 9.5) < 1e-9 and d1.transfer_id == "gatetx1", f"{d1}")
        d2 = c.credit_spot_deposit(9.5, since_ts=since, gross_amount=10.0)
        expect(results, "Gate 充值记录去重：已认领记录不重复匹配",
               (not d2.ok) and d2.final is False, f"{d2}")

        c.session.responder = lambda call: _FakeResp({"label": "INVALID_PARAM_VALUE"}, 400)
        rj = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        expect(results, "Gate 提现 400 拒绝 → ok=False/final=False",
               (not rj.ok) and rj.final is False and "拒绝" in rj.error, f"{rj}")

        def timeout(call):
            raise requests.exceptions.Timeout("timeout")

        c.session.responder = timeout
        raised = False
        try:
            c.withdraw_usdt(10.0, "TRC20", "TAddr")
        except requests.exceptions.Timeout:
            raised = True
        expect(results, "Gate 提现超时 → 向上抛出（结果不明）", raised)
    except Exception as exc:  # noqa: BLE001
        expect(results, "Gate 场景无异常", False, repr(exc))


# ====================================================================== Bitget
def scenario_bitget(results: list[bool]) -> None:
    print("\n交易所 4：Bitget UTA（funding→UTA 按需划转 + withdrawal/records + deposit-records）")
    state = {"wd_status": "pending", "funding": 10.0, "uta": 0.0}

    def responder(call: dict):
        url = call["url"]
        path = urlparse(url).path
        if path == "/api/v3/account/funding-assets":
            return _FakeResp({"code": "00000", "msg": "success", "data": [
                {"coin": "USDT", "available": f"{state['funding']}", "balance": f"{state['funding']}"}]})
        if path == "/api/v3/account/assets":
            return _FakeResp({"code": "00000", "msg": "success", "data": {
                "assets": [{"coin": "USDT", "available": f"{state['uta']}", "equity": f"{state['uta']}"}]}})
        if path == "/api/v3/account/transfer":
            return _FakeResp({"code": "00000", "msg": "success",
                              "data": {"transferId": "bt-1", "clientOid": "cid"}})
        if path == "/api/v3/account/withdrawal":
            return _FakeResp({"code": "00000", "msg": "success",
                              "data": {"orderId": "ord-1", "clientOid": "cid"}})
        if path == "/api/v3/account/withdrawal-records":
            return _FakeResp({"code": "00000", "msg": "success", "data": [{
                "orderId": "ord-1", "coin": "USDT", "size": "10", "fee": "0.4",
                "status": state["wd_status"], "chain": "trc20",
            }]})
        if path == "/api/v3/account/deposit-records":
            now_ms = int(_now() * 1000)
            return _FakeResp({"code": "00000", "msg": "success", "data": [
                {"orderId": "old", "recordId": "old", "coin": "USDT", "size": "9.6",
                 "status": "success", "updatedTime": str(now_ms - 7_200_000)},
                {"orderId": "ord-d1", "recordId": "rec-1", "coin": "USDT", "size": "9.6",
                 "status": "success", "updatedTime": str(now_ms - 5000), "dest": "on_chain"},
            ]})
        raise AssertionError(f"unexpected bitget {call['method']} {url}")

    c = BitgetClient("k", "s", "p", base_url="https://bitget.test", demo=False)
    c.session = _FakeSession(responder)
    try:
        t0 = c.transfer_futures_to_spot(10.0)
        expect(results, "Bitget UTA 期货→现货 no-op 成功",
               t0.ok and t0.raw.get("uta_noop") and len(c.session.calls) == 0, f"{t0}")
        state["funding"], state["uta"] = 10.0, 0.0
        t1 = c.transfer_spot_to_futures(10.0)
        b1 = _body(c.session.calls[-1])
        expect(results, "Bitget 资金账户(spot)有余额 → POST /account/transfer spot→uta",
               t1.ok and t1.transfer_id == "bt-1" and b1.get("fromType") == "spot"
               and b1.get("toType") == "uta" and b1.get("coin") == "USDT"
               and b1.get("clientOid"), f"{b1}")
        state["funding"], state["uta"] = 0.0, 10.0
        n_before = len(c.session.calls)
        t2 = c.transfer_spot_to_futures(10.0)
        expect(results, "Bitget 资金已在 UTA → 直接 no-op（仅查询，不发起划转）",
               t2.ok and t2.raw.get("uta_noop")
               and not any(urlparse(x["url"]).path == "/api/v3/account/transfer"
                           for x in c.session.calls[n_before:]), f"{t2}")
        state["funding"], state["uta"] = 0.0, 0.0
        t3 = c.transfer_spot_to_futures(10.0)
        expect(results, "Bitget 两账户均不足 → 划转失败",
               (not t3.ok) and "不足" in t3.error, f"{t3}")
        rw = c.withdraw_usdt(10.0, "TRC20", "TAddr", "tag1")
        bw = _body(c.session.calls[-1])
        expect(results, "Bitget 提现创建：transferType=on_chain/accountType=uta/chain=trc20/tag",
               rw.ok and rw.status == TRANSFER_PENDING and rw.transfer_id == "ord-1"
               and bw.get("transferType") == "on_chain" and bw.get("accountType") == "uta"
               and bw.get("chain") == "trc20" and bw.get("tag") == "tag1"
               and bw.get("clientOid"), f"{bw}")
        state["wd_status"] = "pending"
        sp = c.withdraw_status("ord-1")
        expect(results, "Bitget 提现状态 pending → PENDING", sp.ok and sp.status == TRANSFER_PENDING)
        state["wd_status"] = "success"
        sd = c.withdraw_status("ord-1")
        expect(results, "Bitget 提现状态 success → SUCCESS，手续费/净额回填",
               sd.ok and sd.status == TRANSFER_SUCCESS and abs(sd.fee_usd - 0.4) < 1e-9
               and abs(sd.net_amount - 9.6) < 1e-9, f"{sd}")
        state["wd_status"] = "cancel"
        sf = c.withdraw_status("ord-1")
        expect(results, "Bitget 提现状态 cancel → 明确终态 final=True",
               (not sf.ok) and sf.final is True, f"{sf}")
        since = _now() - 60.0
        d1 = c.credit_spot_deposit(9.6, since_ts=since, gross_amount=10.0)
        expect(results, "Bitget 充值记录：仅匹配 success 且时间窗内金额相符记录",
               d1.ok and abs(d1.net_amount - 9.6) < 1e-9 and d1.transfer_id == "ord-d1", f"{d1}")
        d2 = c.credit_spot_deposit(9.6, since_ts=since, gross_amount=10.0)
        expect(results, "Bitget 充值记录去重：已认领记录不重复匹配",
               (not d2.ok) and d2.final is False, f"{d2}")

        c.session.responder = lambda call: _FakeResp(
            {"code": "40001", "msg": "IP not in whitelist", "data": None})
        rj = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        expect(results, "Bitget 提现业务拒绝（白名单/IP 等）→ ok=False/final=False",
               (not rj.ok) and rj.final is False and "拒绝" in rj.error, f"{rj}")

        def timeout(call):
            raise requests.exceptions.Timeout("timeout")

        c.session.responder = timeout
        raised = False
        try:
            c.withdraw_usdt(10.0, "TRC20", "TAddr")
        except requests.exceptions.Timeout:
            raised = True
        expect(results, "Bitget 提现超时 → 向上抛出（结果不明）", raised)
    except Exception as exc:  # noqa: BLE001
        expect(results, "Bitget 场景无异常", False, repr(exc))


# ====================================================================== OKX
def scenario_okx(results: list[bool]) -> None:
    print("\n交易所 5：OKX v5（18↔6 划转 + 含手续费提现 amt + deposit-history 到账/账户判断）")
    state = {"wd_state": "1", "dep_to": "18"}

    def responder(call: dict):
        url = call["url"]
        path = urlparse(url).path
        if path == "/api/v5/asset/currencies":
            return _FakeResp({"code": "0", "msg": "", "data": [
                {"chain": "USDT-TRC20", "ccy": "USDT", "canWd": True, "fee": "1", "minFee": "1"},
                {"chain": "USDT-ERC20", "ccy": "USDT", "canWd": True, "fee": "3"},
            ]})
        if path == "/api/v5/asset/transfer":
            return _FakeResp({"code": "0", "msg": "", "data": [{"transId": "tr-1", "ccy": "USDT"}]})
        if path == "/api/v5/asset/transfer-state":
            return _FakeResp({"code": "0", "msg": "", "data": [{"transId": "tr-1", "state": "success"}]})
        if path == "/api/v5/asset/withdrawal":
            return _FakeResp({"code": "0", "msg": "", "data": [{"wdId": "wd-1"}]})
        if path == "/api/v5/asset/withdrawal-history":
            return _FakeResp({"code": "0", "msg": "", "data": [{
                "wdId": "wd-1", "ccy": "USDT", "chain": "USDT-TRC20", "amt": "9",
                "fee": "1", "state": state["wd_state"], "txId": "0xok",
            }]})
        if path == "/api/v5/asset/deposit-address":
            return _FakeResp({"code": "0", "msg": "", "data": [
                {"chain": "USDT-TRC20", "ccy": "USDT", "to": state["dep_to"], "addr": "TAddr"}]})
        if path == "/api/v5/asset/deposit-history":
            now_ms = int(_now() * 1000)
            return _FakeResp({"code": "0", "msg": "", "data": [
                {"depId": "old", "ccy": "USDT", "amt": "9", "state": "2", "chain": "USDT-TRC20",
                 "ts": str(now_ms - 7_200_000)},
                {"depId": "dep-1", "ccy": "USDT", "amt": "9", "state": "2", "chain": "USDT-TRC20",
                 "ts": str(now_ms - 5000), "txId": "oktx1"},
            ]})
        raise AssertionError(f"unexpected okx {call['method']} {url}")

    c = OkxClient("k", "s", "p", base_url="https://okx.test", demo=False)
    c.session = _FakeSession(responder)
    try:
        t1 = c.transfer_futures_to_spot(10.0)
        b1 = _body(next(x for x in c.session.calls if urlparse(x["url"]).path == "/api/v5/asset/transfer"))
        expect(results, "OKX 期货→现货：18→6，amt=10，查 transfer-state",
               t1.ok and t1.status == TRANSFER_SUCCESS and b1.get("from") == "18"
               and b1.get("to") == "6" and b1.get("ccy") == "USDT" and b1.get("amt") == "10"
               and t1.transfer_id == "tr-1", f"{b1}")
        t2 = c.transfer_spot_to_futures(10.0)
        b2 = _body([x for x in c.session.calls if urlparse(x["url"]).path == "/api/v5/asset/transfer"][-1])
        expect(results, "OKX 未识别充值账户时默认 6→18",
               t2.ok and b2.get("from") == "6" and b2.get("to") == "18", f"{b2}")
        rw = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        bw = _body(c.session.calls[-1])
        expect(results, "OKX 提现：amt 扣除手续费（10-1=9）、chain=USDT-TRC20、dest=4、clientId≤32",
               rw.ok and rw.status == TRANSFER_PENDING and rw.transfer_id == "wd-1"
               and bw.get("amt") == "9" and bw.get("chain") == "USDT-TRC20"
               and bw.get("dest") == "4" and bw.get("toAddr") == "TAddr"
               and 0 < len(bw.get("clientId", "")) <= 32
               and abs(rw.fee_usd - 1.0) < 1e-9 and abs(rw.net_amount - 9.0) < 1e-9, f"{bw}")
        state["wd_state"] = "1"
        sp = c.withdraw_status("wd-1")
        expect(results, "OKX 提现状态 1(提币中) → PENDING", sp.ok and sp.status == TRANSFER_PENDING)
        state["wd_state"] = "2"
        sd = c.withdraw_status("wd-1")
        expect(results, "OKX 提现状态 2(成功) → SUCCESS，净额=amt",
               sd.ok and sd.status == TRANSFER_SUCCESS and abs(sd.fee_usd - 1.0) < 1e-9
               and abs(sd.net_amount - 9.0) < 1e-9, f"{sd}")
        state["wd_state"] = "-2"
        sf = c.withdraw_status("wd-1")
        expect(results, "OKX 提现状态 -2(已取消) → 明确终态 final=True",
               (not sf.ok) and sf.final is True, f"{sf}")
        since = _now() - 60.0
        d1 = c.credit_spot_deposit(9.0, since_ts=since, gross_amount=10.0)
        expect(results, "OKX 充值记录：仅匹配 state=2 且时间窗内金额相符记录",
               d1.ok and abs(d1.net_amount - 9.0) < 1e-9 and d1.transfer_id == "oktx1", f"{d1}")
        d2 = c.credit_spot_deposit(9.0, since_ts=since, gross_amount=10.0)
        expect(results, "OKX 充值记录去重：已认领记录不重复匹配",
               (not d2.ok) and d2.final is False, f"{d2}")
        c2 = OkxClient("k", "s", "p", base_url="https://okx.test")
        c2.session = _FakeSession(lambda call: _FakeResp({"code": "0", "data": [
            {"chain": "USDT-Polygon", "ccy": "USDT", "canWd": True, "fee": "0.0034",
             "minFee": "0.0034"}]}) if call["method"] == "GET"
            else _FakeResp({"code": "0", "data": [{"wdId": "wd-poly"}]}))
        rp = c2.withdraw_usdt(5.0, "POLYGON", "0xabc")
        bp = _body(c2.session.calls[-1])
        expect(results, "OKX Polygon 提现：currencies 混合大小写链名可匹配、chain=USDT-Polygon、amt=4.9966",
               rp.ok and bp.get("chain") == "USDT-Polygon" and bp.get("amt") == "4.9966", f"{rp} {bp}")
        n_before = len(c.session.calls)
        t3 = c.transfer_spot_to_futures(9.0)
        expect(results, "OKX 充值直达交易账户(18) → spot→futures no-op",
               t3.ok and t3.raw.get("account_to") == "18"
               and not any(urlparse(x["url"]).path == "/api/v5/asset/transfer"
                           for x in c.session.calls[n_before:]), f"{t3}")

        # 充值进入资金账户(6) → 需要 6→18 划转
        c2 = OkxClient("k", "s", "p", base_url="https://okx.test", demo=False)
        state["dep_to"] = "6"
        c2.session = _FakeSession(responder)
        r2 = c2.credit_spot_deposit(9.0, since_ts=since, gross_amount=10.0)
        n_before2 = len(c2.session.calls)
        t4 = c2.transfer_spot_to_futures(9.0)
        transfer_calls = [x for x in c2.session.calls[n_before2:]
                          if urlparse(x["url"]).path == "/api/v5/asset/transfer"]
        expect(results, "OKX 充值进入资金账户(6) → 自动 6→18 划转",
               r2.ok and t4.ok and len(transfer_calls) == 1
               and _body(transfer_calls[0]).get("from") == "6"
               and _body(transfer_calls[0]).get("to") == "18", f"{t4}")

        def reject(call):
            if urlparse(call["url"]).path == "/api/v5/asset/withdrawal":
                return _FakeResp({"code": "50113", "msg": "Invalid sign", "data": []})
            return responder(call)

        c.session.responder = reject
        rj = c.withdraw_usdt(10.0, "TRC20", "TAddr")
        expect(results, "OKX 提现业务拒绝（签名/权限等）→ ok=False/final=False",
               (not rj.ok) and rj.final is False and "拒绝" in rj.error, f"{rj}")

        def timeout(call):
            raise requests.exceptions.Timeout("timeout")

        def timeout_wd(call):
            if urlparse(call["url"]).path == "/api/v5/asset/withdrawal":
                raise requests.exceptions.Timeout("timeout")
            return responder(call)

        c.session.responder = timeout_wd
        raised = False
        try:
            c.withdraw_usdt(10.0, "TRC20", "TAddr")
        except requests.exceptions.Timeout:
            raised = True
        expect(results, "OKX 提现超时 → 向上抛出（结果不明）", raised)
    except Exception as exc:  # noqa: BLE001
        expect(results, "OKX 场景无异常", False, repr(exc))


# ====================================================================== Router
class _RouterSrc:
    name = "bybit"
    live = True

    def __init__(self, status_result: TransferResult | None = None, name: str = "bybit",
                 withdraw_reject: bool = False):
        self.name = name
        self.withdraw_calls = 0
        self.status_calls = 0
        self.futures_calls = 0
        self.spot_calls = 0
        self._status = status_result
        self._withdraw_reject = withdraw_reject

    def transfer_futures_to_spot(self, amount):
        self.futures_calls += 1
        return TransferResult(True, self.name, "futures_to_spot", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS)

    def transfer_spot_to_futures(self, amount):
        self.spot_calls += 1
        return TransferResult(True, self.name, "spot_to_futures", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS, raw={"uta_noop": True})

    def withdraw_usdt(self, amount, network, address, memo=""):
        self.withdraw_calls += 1
        if self._withdraw_reject:
            return TransferResult(False, self.name, "withdraw", amount, error="withdraw rejected")
        return TransferResult(True, self.name, "withdraw", amount, fee_usd=0.5,
                              net_amount=amount - 0.5, transfer_id="wd-1",
                              status=TRANSFER_PENDING)

    def withdraw_status(self, transfer_id):
        self.status_calls += 1
        return self._status


class _RouterDst:
    name = "binance"
    live = True

    def __init__(self, name: str = "binance"):
        self.name = name
        self.credit_calls: list[dict] = []
        self.credit_result = TransferResult(False, self.name, "deposit_credit", 9.5,
                                            error="尚未到账", status=TRANSFER_PENDING)
        self.transfer_calls = 0

    def credit_spot_deposit(self, amount, since_ts=None, gross_amount=None):
        self.credit_calls.append({"amount": amount, "since_ts": since_ts,
                                  "gross_amount": gross_amount})
        return self.credit_result

    def transfer_spot_to_futures(self, amount):
        self.transfer_calls += 1
        return TransferResult(True, self.name, "spot_to_futures", amount, net_amount=amount,
                              status=TRANSFER_SUCCESS)


def scenario_router(results: list[bool]) -> None:
    print("\n路由：明确终态终结 / 到账未确认保持重试 / withdraw_submitted_ts 与 gross 传递")
    # 1) 提现被交易所明确终止 → FAILED，不重复提现
    src = _RouterSrc(TransferResult(False, "bybit", "withdraw_status", 10.0, fee_usd=0.5,
                                    transfer_id="wd-1", status=TRANSFER_FAILED, final=True,
                                    error="CancelByUser"))
    dst = _RouterDst()
    router = FundingRouter({"bybit": src, "binance": dst})
    now = 1_800_000_000.0
    task = router.create_task(position_id="p1", coin="A", source_exchange="bybit",
                              dest_exchange="binance", amount_usd=10.0, now=now)
    task["withdraw_submitted_ts"] = now
    task["state"] = TRANSFER_WITHDRAW_PENDING
    task["withdraw_id"] = "wd-1"
    task["net_amount"] = 9.5
    router.process_task(task, now + 10.0, persist=lambda: None)
    expect(results, "提现状态明确 final=True 且目标尚未到账 → 任务 FAILED 且仅查询 1 次、不重发提现",
           task["state"] == TRANSFER_FAILED and "明确终止" in task.get("last_error", "")
           and src.withdraw_calls == 0 and src.status_calls == 1 and len(dst.credit_calls) == 1,
           f"{task['state']} {task.get('last_error')}")

    # 1b) 源所状态仍在处理中，但目标所已实际到账 → 直接确认到账并完成，不等源所状态
    src_b = _RouterSrc(TransferResult(True, "bybit", "withdraw_status", 10.0, fee_usd=0.5,
                                      net_amount=9.5, transfer_id="wd-1",
                                      status=TRANSFER_PENDING))
    dst_b = _RouterDst(name="binance")
    dst_b.credit_result = TransferResult(True, "binance", "deposit_credit", 9.5,
                                         net_amount=9.4, transfer_id="deptx-b",
                                         status=TRANSFER_SUCCESS)
    router_b = FundingRouter({"bybit": src_b, "binance": dst_b})
    t_b = router_b.create_task(position_id="p1b", coin="A", source_exchange="bybit",
                               dest_exchange="binance", amount_usd=10.0, now=now)
    t_b["withdraw_submitted_ts"] = now
    t_b["state"] = TRANSFER_WITHDRAW_PENDING
    t_b["withdraw_id"] = "wd-1"
    t_b["net_amount"] = 9.5
    router_b.process_task(t_b, now + 15.0, persist=lambda: None)
    expect(results, "源所仍 WITHDRAW_PENDING 但目标所已实际到账 → 直接 COMPLETED，不等待源所状态",
           t_b["state"] == TRANSFER_COMPLETED and t_b.get("deposited") is True
           and abs(t_b["net_amount"] - 9.4) < 1e-9
           and src_b.status_calls == 0 and len(dst_b.credit_calls) == 1
           and any("不等待源所提现状态" in e for e in t_b["events"]),
           f"{t_b['state']} status={src_b.status_calls} calls={len(dst_b.credit_calls)} ev={t_b['events'][-2:]}")

    # 2) 到账未确认（非终态失败）→ 保持 WITHDRAW_DONE，重试，不误划转
    src2 = _RouterSrc(TransferResult(True, "bybit", "withdraw_status", 10.0, fee_usd=0.5,
                                     net_amount=9.5, transfer_id="wd-1",
                                     status=TRANSFER_SUCCESS))
    dst2 = _RouterDst()
    router2 = FundingRouter({"bybit": src2, "binance": dst2})
    t2 = router2.create_task(position_id="p2", coin="A", source_exchange="bybit",
                             dest_exchange="binance", amount_usd=10.0, now=now)
    t2["withdraw_submitted_ts"] = now
    t2["state"] = TRANSFER_WITHDRAW_PENDING
    t2["withdraw_id"] = "wd-1"
    t2["net_amount"] = 9.5
    router2.process_task(t2, now + 20.0, persist=lambda: None)
    expect(results, "提现确认成功但充值尚未到账 → 停在 WITHDRAW_DONE 并记录待确认，不提前划转",
           t2["state"] == TRANSFER_WITHDRAW_DONE and t2.get("deposited") is False
           and "待确认" in t2.get("last_error", "") and dst2.transfer_calls == 0
           and dst2.credit_calls[-1]["since_ts"] == now
           and dst2.credit_calls[-1]["gross_amount"] == 10.0
           and abs(dst2.credit_calls[-1]["amount"] - 9.5) < 1e-9,
           f"{t2['state']} {t2.get('last_error')} {dst2.credit_calls[-1:]}")
    dst2.credit_result = TransferResult(True, "binance", "deposit_credit", 9.5,
                                        net_amount=9.4, transfer_id="deptx",
                                        status=TRANSFER_SUCCESS)
    router2.process_task(t2, now + 30.0, persist=lambda: None)
    expect(results, "充值到账确认到中心所现货 → 保留现货统一分配，不划期货，任务 COMPLETED",
           t2["state"] == TRANSFER_COMPLETED and t2["deposited"] is True
           and abs(t2["net_amount"] - 9.4) < 1e-9 and dst2.transfer_calls == 0
           and "目标所中心现货到账" in t2["events"][-1],
           f"{t2['state']} net={t2['net_amount']} calls={dst2.transfer_calls} ev={t2['events'][-1][-60:]}")

    # 2b) 非中心所目标到账 → 按实际到账净额划入期货
    dst_nh = _RouterDst(name="gate")
    dst_nh.credit_result = TransferResult(True, "gate", "deposit_credit", 9.5,
                                          net_amount=9.4, transfer_id="deptx",
                                          status=TRANSFER_SUCCESS)
    router_nh = FundingRouter({"bybit": src2, "gate": dst_nh})
    t_nh = router_nh.create_task(position_id="p2b", coin="A", source_exchange="bybit",
                                 dest_exchange="gate", amount_usd=10.0, now=now)
    t_nh["state"] = TRANSFER_WITHDRAW_DONE
    t_nh["net_amount"] = 9.5
    t_nh["withdraw_submitted_ts"] = now
    router_nh.process_task(t_nh, now + 30.0, persist=lambda: None)
    expect(results, "非中心所目标到账 → 按实际到账净额 9.4 划入期货，任务 COMPLETED",
           t_nh["state"] == TRANSFER_COMPLETED and dst_nh.transfer_calls == 1
           and abs(t_nh["net_amount"] - 9.4) < 1e-9
           and "目标所期货可用" in t_nh["events"][-1],
           f"{t_nh['state']} calls={dst_nh.transfer_calls} ev={t_nh['events'][-1][-60:]}")

    # 3) 到账明确终态失败 → FAILED
    dst3 = _RouterDst()
    dst3.credit_result = TransferResult(False, "binance", "deposit_credit", 9.5,
                                        status=TRANSFER_FAILED, final=True, error="充值被拦截")
    t3 = router2.create_task(position_id="p3", coin="A", source_exchange="bybit",
                             dest_exchange="binance", amount_usd=10.0, now=now)
    t3["state"] = TRANSFER_WITHDRAW_DONE
    t3["net_amount"] = 9.5
    t3["withdraw_submitted_ts"] = now
    router3 = FundingRouter({"bybit": src2, "binance": dst3})
    router3.process_task(t3, now + 40.0, persist=lambda: None)
    expect(results, "到账核对明确终态失败 → 任务 FAILED",
           t3["state"] == TRANSFER_FAILED and "充值被拦截" in t3.get("last_error", ""),
           f"{t3['state']} {t3.get('last_error')}")

    # 3b) 中心所来源：跳过期货→现货；提现失败不回滚期货（资金保留中心所现货）
    hub_src = _RouterSrc(name="binance")
    hub_dst = _RouterDst(name="bybit")
    router_h = FundingRouter({"binance": hub_src, "bybit": hub_dst})
    t_h = router_h.create_task(position_id="p3b", coin="A", source_exchange="binance",
                               dest_exchange="bybit", amount_usd=10.0, now=now)
    router_h.process_task(t_h, now + 5.0, persist=lambda: None)
    expect(results, "中心所来源 CREATED → 跳过期货→现货，直接提交提现",
           t_h.get("source_hub") is True and hub_src.futures_calls == 0
           and hub_src.withdraw_calls == 1 and t_h["state"] == TRANSFER_WITHDRAW_PENDING
           and any("跳过期货→现货" in e for e in t_h["events"]),
           f"futures={hub_src.futures_calls} wd={hub_src.withdraw_calls} state={t_h['state']}")

    hub_src2 = _RouterSrc(name="binance", withdraw_reject=True)
    router_h2 = FundingRouter({"binance": hub_src2, "bybit": hub_dst})
    t_h2 = router_h2.create_task(position_id="p3c", coin="A", source_exchange="binance",
                                dest_exchange="bybit", amount_usd=10.0, now=now)
    router_h2.process_task(t_h2, now + 6.0, persist=lambda: None)
    expect(results, "中心所来源提现失败 → 不回滚期货/不调现货→期货，任务 FAILED 保留中心所现货",
           t_h2["state"] == TRANSFER_FAILED and hub_src2.futures_calls == 0
           and hub_src2.spot_calls == 0 and hub_src2.withdraw_calls == 1
           and "资金保留中心所现货" in t_h2.get("last_error", "")
           and any("中心所来源失败不回滚" in e for e in t_h2["events"]),
           f"state={t_h2['state']} spot={hub_src2.spot_calls} err={t_h2.get('last_error')}")

    # 4) 新任务自带 withdraw_submitted_ts 字段；提交提现时写入当时的 now
    orig = (settings.TRANSFER_ENABLED, settings.TRANSFER_ADDRESSES,
            settings.TRANSFER_MIN_WITHDRAW_USDT)
    settings.TRANSFER_ENABLED = True
    settings.TRANSFER_ADDRESSES = {"binance": "TAddr"}
    settings.TRANSFER_MIN_WITHDRAW_USDT = 0.0
    try:
        t4 = router2.create_task(position_id="p4", coin="A", source_exchange="bybit",
                                 dest_exchange="binance", amount_usd=10.0, now=now)
        expect(results, "新任务初始化 withdraw_submitted_ts=0 且 CREATED",
               t4["state"] == TRANSFER_CREATED and "withdraw_submitted_ts" in t4
               and t4["withdraw_submitted_ts"] == 0.0, f"{t4['state']}")
        router2.process_task(t4, now + 50.0, persist=lambda: None)
        submit_ok = (t4["state"] == TRANSFER_WITHDRAW_PENDING
                     and t4.get("withdraw_submitted_ts") == now + 50.0
                     and t4.get("withdraw_id") == "wd-1")
        router2.process_task(t4, now + 60.0, persist=lambda: None)
        expect(results, "提现提交时记录 withdraw_submitted_ts=提交时刻，并在下一轮作为到账时间窗起点",
               submit_ok and t4["state"] == TRANSFER_COMPLETED
               and dst2.credit_calls[-1]["since_ts"] == now + 50.0
               and dst2.credit_calls[-1]["gross_amount"] == 10.0,
               f"ts={t4.get('withdraw_submitted_ts')} state={t4.get('state')} calls={dst2.credit_calls[-1:]}")
    finally:
        (settings.TRANSFER_ENABLED, settings.TRANSFER_ADDRESSES,
         settings.TRANSFER_MIN_WITHDRAW_USDT) = orig


def scenario_polygon(results: list[bool]) -> None:
    print("\n五所 Polygon（MATIC）网络名映射")
    expected = {
        BinanceClient: "MATIC",
        BybitClient: "MATIC",
        GateClient: "MATIC",
        BitgetClient: "polygon",
        OkxClient: "USDT-Polygon",
    }
    for cls, want in expected.items():
        c = cls.__new__(cls)
        got = {alias: c._chain(alias) for alias in ("POLYGON", "polygon", "MATIC", "matic", "POL")}
        expect(results, f"{cls.name} Polygon/MATIC/POL → {want}",
               all(v == want for v in got.values()), str(got))


def scenario_spot_and_snapshots(results: list[bool]) -> None:
    print("\n中心所现货余额读取 + 三所实时衍生品快照（mark/funding）")

    def bin_resp(call):
        path = urlparse(call["url"]).path
        if path == "/api/v3/account":
            return _FakeResp({"balances": [
                {"asset": "USDT", "free": "48.90", "locked": "0"},
                {"asset": "USDT", "free": "0", "locked": "0"}]})
        if path == "/fapi/v1/premiumIndex":
            return _FakeResp({"symbol": "AUSDT", "markPrice": "1.005", "indexPrice": "1.0",
                              "lastFundingRate": "-0.0012", "nextFundingTime": str(int(_now() * 1000) + 3600_000)})
        raise AssertionError(f"unexpected binance {call['url']}")

    cb = _NoNetBinance("k", "s", base_url="https://fapi.test", sapi_base="https://sapi.test")
    cb.session = _FakeSession(bin_resp)
    spot = cb.spot_available_usd()
    scr = next(x for x in cb.session.calls if urlparse(x["url"]).path == "/api/v3/account")
    sn_b = cb.live_derivatives_snapshot("AUSDT")
    expect(results, "Binance 现货可用 → SAPI /api/v3/account 读取 USDT free=48.90",
           abs(spot - 48.90) < 1e-9 and scr["url"].startswith("https://sapi.test/"),
           f"spot={spot} url={scr['url']}")
    expect(results, "Binance 实时快照 → mark=1.005 / funding=-0.0012 / live=True",
           isinstance(sn_b, dict) and abs(sn_b["mark_price"] - 1.005) < 1e-9
           and abs(sn_b["funding_rate"] + 0.0012) < 1e-9 and sn_b["live"] is True
           and sn_b["next_funding_ts"] and sn_b["next_funding_ts"] > _now(),
           str(sn_b))

    def by_resp(call):
        path = urlparse(call["url"]).path
        if path == "/v5/market/tickers":
            return _FakeResp({"retCode": 0, "retMsg": "OK", "result": {"list": [{
                "symbol": "AUSDT", "markPrice": "1.006", "indexPrice": "1.0",
                "fundingRate": "0.0002", "nextFundingTime": str(int(_now() * 1000) + 3600_000)}]}})
        raise AssertionError(f"unexpected bybit {call['url']}")

    cy = _NoNetBybit("k", "s", base_url="https://bybit.test")
    cy.session = _FakeSession(by_resp)
    sn_y = cy.live_derivatives_snapshot("AUSDT")
    q = _q(next(x for x in cy.session.calls if "tickers" in x["url"])["url"])
    expect(results, "Bybit 实时快照 → category=linear，mark=1.006 / funding=0.0002",
           isinstance(sn_y, dict) and abs(sn_y["mark_price"] - 1.006) < 1e-9
           and abs(sn_y["funding_rate"] - 0.0002) < 1e-9 and sn_y["live"] is True
           and q.get("category") == "linear" and q.get("symbol") == "AUSDT", f"{sn_y} {q}")

    def ok_resp(call):
        path = urlparse(call["url"]).path
        if path == "/api/v5/public/funding-rate":
            return _FakeResp({"code": "0", "msg": "", "data": [{
                "fundingRate": "0.0003", "fundingTime": str(int(_now() * 1000) - 3600_000),
                "nextFundingTime": str(int(_now() * 1000) + 3600_000)}]})
        if path == "/api/v5/public/mark-price":
            return _FakeResp({"code": "0", "msg": "", "data": [{
                "markPx": "1.007", "idxPx": "1.0", "ts": str(int(_now() * 1000))}]})
        raise AssertionError(f"unexpected okx {call['url']}")

    co = OkxClient("k", "s", "p", base_url="https://okx.test", demo=False)
    co.session = _FakeSession(ok_resp)
    sn_o = co.live_derivatives_snapshot("A-USDT-SWAP")
    expect(results, "OKX 实时快照 → mark=1.007 / funding=0.0003 / interval=2h",
           isinstance(sn_o, dict) and abs(sn_o["mark_price"] - 1.007) < 1e-9
           and abs(sn_o["funding_rate"] - 0.0003) < 1e-9 and sn_o["live"] is True
           and abs(float(sn_o["funding_interval_h"] or 0) - 2.0) < 1e-9, str(sn_o))


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    for fn in (scenario_binance, scenario_bybit, scenario_gate, scenario_bitget,
               scenario_okx, scenario_polygon, scenario_router,
               scenario_spot_and_snapshots):
        fn(results)
    print(f"\n{'=' * 88}\n自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
