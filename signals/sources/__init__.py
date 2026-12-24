"""信号源注册表。"""
from __future__ import annotations

from signals.sources.arbitron import ArbitronSource
from signals.sources.artemon import ArtemonSource
from signals.sources.base import SignalSource, SourceUnavailable

SOURCE_CLASSES = {
    "artemontools": ArtemonSource,
    "arbitron": ArbitronSource,
}


def build_source(name: str, **kwargs) -> SignalSource:
    key = name.strip().lower()
    if key not in SOURCE_CLASSES:
        raise KeyError(f"未知信号源 {name}，可选: {', '.join(SOURCE_CLASSES)}")
    return SOURCE_CLASSES[key](**kwargs)


__all__ = ["SOURCE_CLASSES", "SignalSource", "SourceUnavailable", "ArtemonSource", "ArbitronSource", "build_source"]
