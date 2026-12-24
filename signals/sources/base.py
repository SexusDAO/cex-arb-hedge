"""信号源抽象：任何聚合站只要实现 fetch() 就能接进来。"""
from __future__ import annotations

from abc import ABC, abstractmethod

from signals.models import Opportunity


class SourceUnavailable(RuntimeError):
    """源不可用（无公开接口 / 需要登录 / 结构变更）。"""


class SignalSource(ABC):
    name: str = "base"
    #: 该源的「机会列表」是否需要鉴权
    needs_auth: bool = False

    @abstractmethod
    def fetch(self, mode: str = "funding", min_apr: float = 0.0, pages: int = 1) -> list[Opportunity]:
        """返回该源当前的机会列表（未做交易所白名单过滤，交给 listener）。"""
        raise NotImplementedError

    def health(self) -> tuple[bool, str]:
        """连通性探针，返回 (是否可用, 说明)。"""
        try:
            rows = self.fetch(mode="funding", min_apr=0.0, pages=1)
            return True, f"{len(rows)} rows"
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)[:200]

    def __repr__(self) -> str:  # pragma: no cover
        return f"<{type(self).__name__} {self.name}>"
