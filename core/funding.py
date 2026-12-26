"""直连白名单划转状态机（期货→现货→提现→到账→现货→期货）。

五所真实客户端已实现内部划转/提现/状态查询/充值到账核对；纸面客户端完整模拟。
真实提现采用「提交前落盘 in-flight + 结果不明禁止重试 + 明确终态才失败」的安全语义。
"""
from __future__ import annotations

from config import settings
from executor.clients.base import (
    TRANSFER_PENDING, TRANSFER_SUCCESS, TransferResult, is_network_unavailable_error,
)

TRANSFER_CREATED = "CREATED"
TRANSFER_FUTURES_TO_SPOT = "FUTURES_TO_SPOT"
TRANSFER_WITHDRAW_PENDING = "WITHDRAW_PENDING"
TRANSFER_WITHDRAW_DONE = "WITHDRAW_DONE"
TRANSFER_DEPOSIT_CREDITED = "DEPOSIT_CREDITED"
TRANSFER_COMPLETED = "COMPLETED"
TRANSFER_FAILED = "FAILED"
TRANSFER_SKIPPED = "SKIPPED"

TRANSFER_ACTIVE_STATES = frozenset({
    TRANSFER_CREATED,
    TRANSFER_FUTURES_TO_SPOT,
    TRANSFER_WITHDRAW_PENDING,
    TRANSFER_WITHDRAW_DONE,
    TRANSFER_DEPOSIT_CREDITED,
})
TRANSFER_TERMINAL_STATES = frozenset({TRANSFER_COMPLETED, TRANSFER_FAILED, TRANSFER_SKIPPED})


class FundingRouter:
    def __init__(self, clients: dict, *, logger=None) -> None:
        self.clients = {str(k).lower(): v for k, v in clients.items()}
        self.log = logger or (lambda *_a, **_k: None)
        self._seq = 0

    def address_for(self, exchange: str) -> str:
        return settings.TRANSFER_ADDRESSES.get(exchange.lower(), "")

    def memo_for(self, exchange: str) -> str:
        return settings.TRANSFER_MEMOS.get(exchange.lower(), "")

    @staticmethod
    def _network_available(client, network: str) -> bool | None:
        """交易所链级提现状态：True/False；客户端未实现或查询异常返回 None（按原逻辑继续）。"""
        fn = getattr(client, "withdraw_network_available", None)
        if not callable(fn):
            return None
        try:
            res = fn(network)
        except Exception:  # noqa: BLE001
            return None
        return res if isinstance(res, bool) else None

    @staticmethod
    def _deposit_available(client, network: str) -> bool | None:
        """目标所链级充值支持：True/False；未实现或查询异常返回 None（不阻断）。"""
        fn = getattr(client, "deposit_network_available", None)
        if not callable(fn):
            return None
        try:
            res = fn(network)
        except Exception:  # noqa: BLE001
            return None
        return res if isinstance(res, bool) else None

    def _pick_network(self, client, excluded: list[str] | None = None, *,
                      dest_client=None, source_exchange: str | None = None) -> tuple[str, list[str]]:
        """按源所候选顺序选第一个源所可提且目标所可充的网络；返回 (network, 被跳过网络列表)。
        全部候选均不可用时 network 为空字符串。"""
        skip = {str(x or "").strip().upper() for x in (excluded or [])}
        blocked: list[str] = []
        ex = source_exchange or str(getattr(client, "name", "") or "")
        for cand in settings.transfer_networks(ex):
            if cand in skip:
                continue
            if self._network_available(client, cand) is False:
                blocked.append(cand)
                continue
            if dest_client is not None and self._deposit_available(dest_client, cand) is False:
                blocked.append(cand)
                continue
            return cand, blocked
        return "", blocked

    def create_task(
        self,
        *,
        position_id: str,
        coin: str,
        source_exchange: str,
        dest_exchange: str,
        amount_usd: float,
        now: float,
        reason: str = "",
    ) -> dict:
        self._seq += 1
        src = str(source_exchange).lower()
        dst = str(dest_exchange).lower()
        amount = round(max(0.0, float(amount_usd)), 6)
        src_client = self.clients.get(src)
        dst_peer = self.clients.get(dst)
        network, blocked_networks = ("", [])
        if src_client is not None:
            network, blocked_networks = self._pick_network(
                src_client, dest_client=dst_peer, source_exchange=src)
        fee_est = settings.transfer_fee_for(src, network or None)
        net_est = max(0.0, amount - fee_est) if amount > fee_est else 0.0
        address = self.address_for(dst)
        memo = self.memo_for(dst)
        hub = str(getattr(settings, "REBALANCE_HUB_EXCHANGE", "binance") or "").strip().lower()
        source_hub = bool(src == hub)
        dest_hub = bool(dst == hub)
        task = {
            "id": f"tr-{position_id}-{int(now * 1000)}-{self._seq}",
            "position_id": position_id,
            "coin": coin,
            "source_exchange": src,
            "dest_exchange": dst,
            "source_hub": source_hub,
            "dest_hub": dest_hub,
            "amount_usd": amount,
            "fee_est_usd": fee_est,
            "net_est_usd": net_est,
            "fee_usd": 0.0,
            "net_amount": 0.0,
            "network": network,
            "tried_networks": [],
            "address": address,
            "memo": memo,
            "state": TRANSFER_CREATED,
            "reason": reason,
            "created_ts": float(now),
            "updated_ts": float(now),
            "completed_ts": 0.0,
            "withdraw_id": "",
            "withdraw_submitted_ts": 0.0,
            "withdraw_inflight": False,
            "ambiguous": False,
            "deposited": False,
            "last_error": "",
            "events": [],
        }

        def skip(msg: str) -> dict:
            task["state"] = TRANSFER_SKIPPED
            task["last_error"] = msg
            task["events"].append(f"{now:.0f} SKIPPED: {msg}")
            return task

        def fail(msg: str) -> dict:
            task["state"] = TRANSFER_FAILED
            task["last_error"] = msg
            task["events"].append(f"{now:.0f} FAILED: {msg}")
            return task

        if not settings.TRANSFER_ENABLED:
            return skip("直连划转未启用（TRANSFER_ENABLED=false）")
        if not src or not dst or src == dst:
            return fail("划转源/目标交易所无效")
        if src not in self.clients or dst not in self.clients:
            return fail(f"缺少客户端：{src if src not in self.clients else dst}")
        if amount <= 1e-12:
            return skip("本次减仓没有可划转的盈利腿金额")
        min_withdraw = max(0.0, float(settings.TRANSFER_MIN_WITHDRAW_USDT))
        if amount + 1e-9 < min_withdraw:
            return skip(f"盈利 ${amount:.2f} 低于最低提现额 ${min_withdraw:.2f}，保留减仓状态")
        dst_client = self.clients[dst]
        if (getattr(src_client, "live", False) or getattr(dst_client, "live", False)) and not address:
            return fail(f"缺少目标交易所 {dst} 的充值地址 TRANSFER_ADDRESS_{dst.upper()}")
        if not network:
            blocked_txt = "/".join(blocked_networks) or "/".join(settings.transfer_networks(src))
            return skip(f"提现网络暂不可用（源所暂停或目标所不支持）：{blocked_txt}，保留减仓状态")
        if amount <= fee_est + 1e-9:
            return skip(f"盈利 ${amount:.2f} 不足以支付提现手续费 ${fee_est:.2f}，保留减仓状态")
        primary = settings.transfer_networks(src)[0]
        if network != primary:
            task["events"].append(
                f"{now:.0f} CREATED: {src}→{dst} ${amount:.2f} via {network}（{primary} 暂停提现，自动回退）"
            )
        else:
            task["events"].append(f"{now:.0f} CREATED: {src}→{dst} ${amount:.2f} via {network}")
        return task

    @staticmethod
    def _apply(task: dict, res: TransferResult, now: float) -> None:
        if res.fee_usd:
            task["fee_usd"] = float(res.fee_usd)
        if res.net_amount:
            task["net_amount"] = float(res.net_amount)
        if res.transfer_id:
            task["withdraw_id"] = res.transfer_id
        task["updated_ts"] = float(now)

    def _fail(self, task: dict, msg: str, now: float) -> bool:
        task["state"] = TRANSFER_FAILED
        task["last_error"] = msg
        task["updated_ts"] = float(now)
        task["events"].append(f"{now:.0f} FAILED: {msg}")
        return True

    def process_task(self, task: dict, now: float, *, persist=None) -> bool:
        """推进任务；返回任务是否有变化。失败不抛异常，由引擎保留减仓状态。

        persist 在「提现提交前」会被调用，先把 in-flight 标记落盘：
        进程若在提交后崩溃，下次只会标记为状态不明并禁止自动重复提现。
        """
        if task.get("state") in TRANSFER_TERMINAL_STATES:
            return False
        src = self.clients.get(str(task.get("source_exchange", "")).lower())
        dst = self.clients.get(str(task.get("dest_exchange", "")).lower())
        if src is None or dst is None:
            return self._fail(task, "缺少划转所需客户端", now)
        hub = str(getattr(settings, "REBALANCE_HUB_EXCHANGE", "binance") or "").strip().lower()
        source_is_hub = bool(task.get("source_hub")) or str(task.get("source_exchange") or "").lower() == hub
        dest_is_hub = bool(task.get("dest_hub")) or str(task.get("dest_exchange") or "").lower() == hub

        def save() -> None:
            if persist is not None:
                try:
                    persist()
                except Exception:  # noqa: BLE001
                    pass

        def rollback_and_fail(msg: str) -> bool:
            amt = float(task.get("amount_usd") or 0.0)
            if source_is_hub:
                task["events"].append(
                    f"{now:.0f} 中心所来源失败不回滚：资金保留 {task.get('source_exchange')} 现货，由中心所统一分配"
                )
                return self._fail(task, f"{msg}；资金保留中心所现货，不回滚期货", now)
            rollback = ""
            if amt > 0:
                try:
                    rb = src.transfer_spot_to_futures(amt)
                    rollback = f"；已尝试现货→期货回滚：{'成功' if rb.ok else rb.error}"
                except Exception as exc:  # noqa: BLE001
                    rollback = f"；回滚异常：{exc}"
            return self._fail(task, f"{msg}{rollback}", now)

        def switch_network(nxt: str, tried: list[str]) -> bool:
            ex = str(task.get("source_exchange") or "").lower()
            fee = settings.transfer_fee_for(ex, nxt)
            amt = float(task.get("amount_usd") or 0.0)
            if amt <= fee + 1e-9:
                return False
            prev = str(task.get("network") or "")
            task["network"] = nxt
            task["tried_networks"] = list(dict.fromkeys([*tried, nxt]))
            task["fee_est_usd"] = fee
            task["net_est_usd"] = max(0.0, amt - fee)
            task["withdraw_submitted_ts"] = 0.0
            task["updated_ts"] = float(now)
            task["events"].append(
                f"{now:.0f} 切换提现网络 {prev or '-'} → {nxt}（手续费估 ${fee:.4f}，自动回退）"
            )
            return True

        if task.get("state") == TRANSFER_FUTURES_TO_SPOT and task.get("withdraw_inflight"):
            task["withdraw_inflight"] = False
            task["ambiguous"] = True
            return self._fail(task, "上次提现提交过程中断，结果不明；为防止重复提现不自动重试，需人工核对", now)

        changed = False
        for _ in range(12):
            state = task.get("state")
            amount = float(task.get("amount_usd") or 0.0)
            if state == TRANSFER_CREATED:
                if task.get("source_hub") is True:
                    task["state"] = TRANSFER_FUTURES_TO_SPOT
                    task["updated_ts"] = float(now)
                    task["events"].append(
                        f"{now:.0f} 中心所现货直出 ${amount:.2f}（跳过期货→现货，资金已在现货账户）"
                    )
                    changed = True
                    continue
                try:
                    res = src.transfer_futures_to_spot(amount)
                except Exception as exc:  # noqa: BLE001
                    return self._fail(task, f"期货→现货异常：{exc}", now)
                if not res.ok:
                    return self._fail(task, f"期货→现货失败：{res.error}", now)
                task["state"] = TRANSFER_FUTURES_TO_SPOT
                task["updated_ts"] = float(now)
                task["events"].append(f"{now:.0f} 期货→现货 ${amount:.2f}")
                changed = True
                continue

            if state == TRANSFER_FUTURES_TO_SPOT:
                cur_net = str(task.get("network") or "").strip().upper()
                tried = [str(x or "").strip().upper() for x in (task.get("tried_networks") or []) if x]
                # 提交前提倡复查链状态：主网络在任务创建后被暂停时切换到下一个候选网络
                if self._network_available(src, cur_net) is False:
                    if cur_net and cur_net not in tried:
                        tried.append(cur_net)
                    nxt, blocked = self._pick_network(
                        src, tried, dest_client=dst, source_exchange=str(task.get("source_exchange") or ""))
                    if nxt and switch_network(nxt, tried):
                        save()
                        changed = True
                        continue
                    names = "/".join(dict.fromkeys([x for x in [cur_net, *blocked, *tried] if x]))
                    return rollback_and_fail(f"提现网络暂不可用（源所暂停或目标所不支持）：{names}")
                task["withdraw_submitted_ts"] = float(now)
                task["withdraw_inflight"] = True
                save()   # 先落盘 in-flight，再提交提现，防止崩溃后重复提现
                try:
                    res = src.withdraw_usdt(amount, cur_net,
                                            str(task.get("address") or ""),
                                            str(task.get("memo") or ""))
                except Exception as exc:  # noqa: BLE001
                    task["withdraw_inflight"] = False
                    task["ambiguous"] = True
                    return self._fail(task, f"提现提交异常（结果不明，禁止自动重试）：{exc}", now)
                task["withdraw_inflight"] = False
                if res.ok:
                    self._apply(task, res, now)
                    if res.status == TRANSFER_PENDING:
                        task["state"] = TRANSFER_WITHDRAW_PENDING
                        task["updated_ts"] = float(now)
                        task["events"].append(f"{now:.0f} 提现处理中 {task.get('withdraw_id', '')}")
                    else:
                        if not task.get("net_amount"):
                            task["net_amount"] = max(0.0, amount - float(task.get("fee_usd") or 0.0))
                        task["state"] = TRANSFER_WITHDRAW_DONE
                        task["updated_ts"] = float(now)
                        task["events"].append(
                            f"{now:.0f} 提现已提交 ${amount:.2f}，费 ${task['fee_usd']:.2f}，净 ${task['net_amount']:.2f}"
                        )
                    save()
                    changed = True
                    if task["state"] == TRANSFER_WITHDRAW_PENDING:
                        break
                    continue
                # 提现被明确拒绝、未发出：若错误指向「链暂停」且还有备用网络，自动切换后重试提交
                tried = list(dict.fromkeys([
                    *[str(x or "").strip().upper() for x in (task.get("tried_networks") or []) if x],
                    cur_net,
                ]))
                task["tried_networks"] = tried
                if is_network_unavailable_error(res.error):
                    nxt, _blocked = self._pick_network(
                        src, tried, dest_client=dst, source_exchange=str(task.get("source_exchange") or ""))
                    if nxt and switch_network(nxt, tried):
                        task["events"].append(
                            f"{now:.0f} 提现被拒（{cur_net}：{str(res.error)[:120]}），自动回退 {nxt}"
                        )
                        save()
                        changed = True
                        continue
                # 非链暂停或已无备用网络：若资金已到现货，尝试原路划回期货，不留半截状态
                return rollback_and_fail(f"提现失败：{res.error}")

            if state == TRANSFER_WITHDRAW_PENDING:
                # 到账以目标所实际入账为准；源所提现状态可能滞后，不能阻塞入账确认。
                net = float(task.get("net_amount") or task.get("net_est_usd")
                            or max(0.0, amount - float(task.get("fee_usd") or 0.0)))
                since = float(task.get("withdraw_submitted_ts") or 0.0) or None
                dst_err = ""
                try:
                    cres = dst.credit_spot_deposit(net, since_ts=since, gross_amount=amount)
                except Exception as exc:  # noqa: BLE001
                    cres = None
                    dst_err = f"目标所到账查询异常（保持待确认）：{exc}"
                if cres is not None and cres.ok:
                    if cres.net_amount and float(cres.net_amount) > 0:
                        task["net_amount"] = float(cres.net_amount)
                    task["deposited"] = True
                    task["last_error"] = ""
                    task["state"] = TRANSFER_DEPOSIT_CREDITED
                    task["updated_ts"] = float(now)
                    task["events"].append(
                        f"{now:.0f} 目标所现货已实际到账 ${task['net_amount']:.2f}（不等待源所提现状态）"
                    )
                    save()
                    changed = True
                    continue
                if cres is not None:
                    if getattr(cres, "final", False):
                        return self._fail(task, f"目标所到账失败：{cres.error}", now)
                    dst_err = f"目标所到账待确认：{cres.error}"
                try:
                    res = src.withdraw_status(str(task.get("withdraw_id") or ""))
                except Exception as exc:  # noqa: BLE001
                    # 查询异常不代表提现失败；保持 pending，等下一轮，绝不重复提交提现
                    task["last_error"] = f"提现状态查询异常（保持待确认）：{exc}"
                    task["updated_ts"] = float(now)
                    break
                if not res.ok:
                    if getattr(res, "final", False):
                        return self._fail(
                            task,
                            f"提现被交易所明确终止：{res.error}（资金按交易所规则退回，需人工核对）",
                            now,
                        )
                    task["last_error"] = f"提现状态查询失败（保持待确认，避免重复提现）：{res.error}"
                    task["updated_ts"] = float(now)
                    break
                self._apply(task, res, now)
                if res.status == TRANSFER_PENDING:
                    if dst_err:
                        task["last_error"] = dst_err
                    task["updated_ts"] = float(now)
                    break
                if not task.get("net_amount"):
                    task["net_amount"] = max(0.0, amount - float(task.get("fee_usd") or 0.0))
                task["state"] = TRANSFER_WITHDRAW_DONE
                task["updated_ts"] = float(now)
                task["last_error"] = dst_err
                task["events"].append(f"{now:.0f} 提现已确认，净 ${task['net_amount']:.2f}")
                save()
                changed = True
                break

            if state == TRANSFER_WITHDRAW_DONE:
                net = float(task.get("net_amount") or max(0.0, amount - float(task.get("fee_usd") or 0.0)))
                since = float(task.get("withdraw_submitted_ts") or 0.0) or None
                try:
                    res = dst.credit_spot_deposit(net, since_ts=since, gross_amount=amount)
                except Exception as exc:  # noqa: BLE001
                    # 到账查询异常不代表未到账；保持待确认，下轮重试，绝不跳过核对直接划转
                    task["last_error"] = f"目标所到账查询异常（保持待确认）：{exc}"
                    task["updated_ts"] = float(now)
                    break
                if not res.ok:
                    if getattr(res, "final", False):
                        return self._fail(task, f"目标所到账失败：{res.error}", now)
                    task["last_error"] = f"目标所到账待确认：{res.error}"
                    task["updated_ts"] = float(now)
                    break
                if res.net_amount and float(res.net_amount) > 0:
                    task["net_amount"] = float(res.net_amount)
                task["deposited"] = True
                task["last_error"] = ""
                task["state"] = TRANSFER_DEPOSIT_CREDITED
                task["updated_ts"] = float(now)
                task["events"].append(f"{now:.0f} 目标所现货到账 ${task['net_amount']:.2f}")
                save()
                changed = True
                continue

            if state == TRANSFER_DEPOSIT_CREDITED:
                net = float(task.get("net_amount") or max(0.0, amount - float(task.get("fee_usd") or 0.0)))
                if dest_is_hub:
                    task["state"] = TRANSFER_COMPLETED
                    task["completed_ts"] = float(now)
                    task["updated_ts"] = float(now)
                    task["events"].append(
                        f"{now:.0f} COMPLETED: 目标所中心现货到账 +${net:.2f}（保留中心所现货统一分配）"
                    )
                    save()
                    changed = True
                    break
                try:
                    res = dst.transfer_spot_to_futures(net)
                except Exception as exc:  # noqa: BLE001
                    return self._fail(task, f"目标所现货→期货异常：{exc}", now)
                if not res.ok:
                    return self._fail(task, f"目标所现货→期货失败：{res.error}（资金仍在目标所现货）", now)
                task["state"] = TRANSFER_COMPLETED
                task["completed_ts"] = float(now)
                task["updated_ts"] = float(now)
                task["events"].append(f"{now:.0f} COMPLETED: 目标所期货可用 +${net:.2f}")
                save()
                changed = True
                break

            return self._fail(task, f"未知划转状态：{state}", now)
        return changed
