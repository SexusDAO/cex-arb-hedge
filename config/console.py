"""Windows 控制台编码兜底：GBK 控制台下打印 ⚠ / ✓ 等字符会 UnicodeEncodeError。"""
from __future__ import annotations

import sys


def ensure_utf8_stdout() -> None:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            pass
