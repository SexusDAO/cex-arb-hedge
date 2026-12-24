"""全局配置：全部来自项目根目录 .env，缺省值保证开箱即用（默认 DRY_RUN）。"""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

DATA_DIR = ROOT / "data"
LOG_DIR = ROOT / "logs"
DATA_DIR.mkdir(exist_ok=True)
LOG_DIR.mkdir(exist_ok=True)


def _s(key: str, default: str = "") -> str:
    v = os.getenv(key)
    return default if v is None or not v.strip() else v.strip()


def _f(key: str, default: float) -> float:
    try:
        return float(_s(key, str(default)))
    except ValueError:
        return default


def _i(key: str, default: int) -> int:
    return int(_f(key, default))


def _b(key: str, default: bool) -> bool:
    return _s(key, "1" if default else "0").lower() in ("1", "true", "yes", "on")


def _list(key: str, default: str) -> list[str]:
    return [x.strip().lower() for x in _s(key, default).split(",") if x.strip()]


# ---------------- 网络 ----------------
PROXY_URL = _s("PROXY_URL", "")
PROXIES = {"http": PROXY_URL, "https": PROXY_URL} if PROXY_URL else None
HTTP_TIMEOUT = _f("HTTP_TIMEOUT", 20.0)

# ---------------- 信号源 ----------------
ARTEMON_BASE = _s("ARTEMON_BASE", "https://artemontools.com")
ARBITRON_BASE = _s("ARBITRON_BASE", "https://arbitron.io")

# 只认这几家的永续腿（gates=Gate 现货，不在其中）
TRADING_EXCHANGES = _list("TRADING_EXCHANGES", "binance,bitunix,bybit,gate")

MIN_APR = _f("MIN_APR", 200.0)                 # 年化净利差阈值 %
MIN_VOL_USD = _f("MIN_VOL_USD", 5_000_000.0)   # 单腿 24h 成交额下限（美元）
MIN_GAP_8H = _f("MIN_GAP_8H", 0.02)            # 归一化后 8h 费率差下限（%）
MAX_ENTRY_COST_PCT = _f("MAX_ENTRY_COST_PCT", 0.0)   # 入场价差最多可承受多少（0=不限制）
UNIQUE_COIN = _b("UNIQUE_COIN", True)          # 同一币种只留最优的一对交易所
SUSPECT_GAP_PCT = _f("SUSPECT_GAP_PCT", 2.0)   # 盘口价差超过此值 -> 疑似同名不同标的
DROP_SUSPECT = _b("DROP_SUSPECT", False)       # True=直接丢弃可疑配对，False=只打标记
SIGNAL_MAX_AGE_S = _f("SIGNAL_MAX_AGE_S", 180)
REQUIRE_TRANSFER_OK = _b("REQUIRE_TRANSFER_OK", False)   # True=无充提数据也拒绝
TOP_N = _i("TOP_N", 15)
POLL_INTERVAL = _f("POLL_INTERVAL", 60.0)

# ---------------- 执行 ----------------
DRY_RUN = _b("DRY_RUN", True)
ORDER_SIZE_USD = _f("ORDER_SIZE_USD", 200.0)
LEG_TIMEOUT_S = _f("LEG_TIMEOUT_S", 5.0)
UNWIND_DEADLINE_S = _f("UNWIND_DEADLINE_S", 1.0)     # 单腿保护网目标时限
UNWIND_HARD_LIMIT_S = _f("UNWIND_HARD_LIMIT_S", 3.0)  # 兜底上限，超时告警
MAX_SLIPPAGE_BPS = _f("MAX_SLIPPAGE_BPS", 30.0)

# ---------------- 引擎 / 轮换 ----------------
PAGES = _i("PAGES", 1)                              # 每轮信号拉取页数（50 条/页）
MAX_POSITIONS = _i("MAX_POSITIONS", 1)              # 同时持有的对冲仓位上限
EXIT_MIN_APR = _f("EXIT_MIN_APR", 60.0)             # 持仓实时 APR 低于此值 → 优势消失，准备平仓
EXIT_CONFIRM_CYCLES = _i("EXIT_CONFIRM_CYCLES", 2)  # 连续 N 轮低于阈值才确认，防单次抖动
ROTATE_HORIZON_H = _f("ROTATE_HORIZON_H", 24.0)     # 轮换按多少小时摊销「平旧+开新」成本
ROTATE_COST_MULT = _f("ROTATE_COST_MULT", 1.5)      # 切换成本安全倍数（多赚的钱要覆盖成本×此倍数）
MIN_HOLD_MIN = _f("MIN_HOLD_MIN", 15.0)             # 最短持有分钟数（期内只响应优势消失）
COOLDOWN_MIN = _f("COOLDOWN_MIN", 30.0)             # 平仓后同币冷却分钟数
OPEN_FAIL_COOLDOWN_MIN = _f("OPEN_FAIL_COOLDOWN_MIN", 5.0)  # 开仓失败后同币冷却分钟数
MAX_OPENS_PER_DAY = _i("MAX_OPENS_PER_DAY", 12)     # 单日开仓（含轮换开新仓）上限
SLIPPAGE_BPS = _f("SLIPPAGE_BPS", 2.0)              # 成本估算用单腿滑点（bps）

TAKER_FEE_BPS = {
    "binance": _f("FEE_BPS_BINANCE", 5.0),
    "bybit": _f("FEE_BPS_BYBIT", 5.5),
    "gate": _f("FEE_BPS_GATE", 7.5),
    "bitget": _f("FEE_BPS_BITGET", 6.0),
    "bitunix": _f("FEE_BPS_BITUNIX", 6.0),
}

API_KEYS = {
    "binance": (_s("BINANCE_API_KEY"), _s("BINANCE_API_SECRET")),
    "bybit": (_s("BYBIT_API_KEY"), _s("BYBIT_API_SECRET")),
    "gate": (_s("GATE_API_KEY"), _s("GATE_API_SECRET")),
    "bitunix": (_s("BITUNIX_API_KEY"), _s("BITUNIX_API_SECRET")),
}
