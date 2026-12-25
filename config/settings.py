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
TRADING_EXCHANGES = _list("TRADING_EXCHANGES", "binance,gate,bybit,bitget,okx")

MIN_APR = _f("MIN_APR", 200.0)                 # 年化净利差阈值 %
MIN_VOL_USD = _f("MIN_VOL_USD", 5_000_000.0)   # 单腿 24h 成交额下限（美元）
MIN_GAP_8H = _f("MIN_GAP_8H", 0.02)            # 归一化后 8h 费率差下限（%）
MIN_REALIZED_7D_APR_PCT = _f("MIN_REALIZED_7D_APR_PCT", 0.0)  # [默认关闭] 7日已实现资费折年化下限；我们主动监控，先保留新机会
AVOID_FAST_PAY_LEG = _b("AVOID_FAST_PAY_LEG", False)  # [默认关闭] 付费腿结算快于收款腿时丢弃；靠实时监控/离场规则兜底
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
CAPITAL_USD = _f("CAPITAL_USD", 100.0)          # 总本金（USDT），两边交易所均分
LEVERAGE = _f("LEVERAGE", 5.0)                  # 默认杠杆：本金/2 × 杠杆 = 每腿名义仓位
ORDER_SIZE_USD = _f("ORDER_SIZE_USD", 0.0)      # 手动覆盖每腿名义仓位（>0 时优先，不再按本金×杠杆算）
MARGIN_BUFFER_PCT = _f("MARGIN_BUFFER_PCT", 0.0)   # 开仓前余额需 ≥ 本批保证金 ×(1+缓冲)；0=刚好用满本金/杠杆
FEE_REFRESH_S = _f("FEE_REFRESH_S", 1800.0)     # 真实费率档刷新间隔（秒）
# 分批建仓：拆成 N 个小批次两腿同时挂 IOC 限价，避免一笔大单打穿盘口/单腿成交
ENTRY_BATCHES = _i("ENTRY_BATCHES", 5)
ENTRY_SLIP_TOL_PCT = _f("ENTRY_SLIP_TOL_PCT", 0.3)   # 合并均价价差最多比初始参考差多少（%）
ENTRY_BATCH_TOL_BPS = _f("ENTRY_BATCH_TOL_BPS", 10.0)  # 单批单腿限价最多让多少（bps）
ENTRY_BATCH_RETRIES = _i("ENTRY_BATCH_RETRIES", 2)   # 单批挂不进时的重试次数
ENTRY_BATCH_PAUSE_S = _f("ENTRY_BATCH_PAUSE_S", 0.2) # 批次/重试间隔（秒）
LEG_TIMEOUT_S = _f("LEG_TIMEOUT_S", 5.0)
UNWIND_DEADLINE_S = _f("UNWIND_DEADLINE_S", 1.0)     # 单腿保护网目标时限
UNWIND_HARD_LIMIT_S = _f("UNWIND_HARD_LIMIT_S", 3.0)  # 兜底上限，超时告警
MAX_SLIPPAGE_BPS = _f("MAX_SLIPPAGE_BPS", 30.0)
MAX_LEG_SPREAD_PCT = _f("MAX_LEG_SPREAD_PCT", 2.0)   # 单腿盘口买一卖一价差上限（%），超过视为薄盘口拒绝开仓；0=不限制
# 价差模式：只有资费为正才开仓；把价差按概率折算后再与套利比较
PRICE_REQUIRE_POSITIVE_FUNDING = _b("PRICE_REQUIRE_POSITIVE_FUNDING", True)
PRICE_SUSPECT_GAP_PCT = _f("PRICE_SUSPECT_GAP_PCT", 10.0)   # 价差模式疑似同名不同标的阈值（%，与资费模式 2% 分开）
PRICE_SPREAD_HAIRCUT = _f("PRICE_SPREAD_HAIRCUT", 0.5)     # 价差收敛收益折算系数（0~1，1=按面值）
PRICE_EXIT_MIN_APR = _f("PRICE_EXIT_MIN_APR", 0.0)          # 价差仓资费低于此 APR 视为资费消失（0=仅要求费率为正）
PRICE_EXIT_CONFIRM_CYCLES = _i("PRICE_EXIT_CONFIRM_CYCLES", 2)

# ---------------- 引擎 / 轮换 ----------------
PAGES = _i("PAGES", 1)                              # 每轮信号拉取页数（50 条/页）
MAX_POSITIONS = _i("MAX_POSITIONS", 1)              # 同时持有的对冲仓位上限
EXIT_MIN_APR = _f("EXIT_MIN_APR", 60.0)             # 持仓实时 APR 低于此值 → 优势消失，准备平仓
EXIT_CONFIRM_CYCLES = _i("EXIT_CONFIRM_CYCLES", 2)  # 连续 N 轮低于阈值才确认，防单次抖动
EXIT_ON_INTERVAL_CHANGE = _b("EXIT_ON_INTERVAL_CHANGE", False)  # [默认关闭] 结算周期中途变化立即 CLOSE；关闭时仅记录告警
ROTATE_HORIZON_H = _f("ROTATE_HORIZON_H", 24.0)     # 轮换按多少小时摊销「平旧+开新」成本
ROTATE_COST_MULT = _f("ROTATE_COST_MULT", 1.5)      # 旧轮换安全倍数（现改为净时薪/价差对比，保留兼容）
MIN_HOLD_MIN = _f("MIN_HOLD_MIN", 15.0)             # 最短持有分钟数（期内只响应优势消失）
COOLDOWN_MIN = _f("COOLDOWN_MIN", 30.0)             # 平仓后同币冷却分钟数
OPEN_FAIL_COOLDOWN_MIN = _f("OPEN_FAIL_COOLDOWN_MIN", 5.0)  # 开仓失败后同币冷却分钟数
MAX_OPENS_PER_DAY = _i("MAX_OPENS_PER_DAY", 12)     # 单日开仓（含轮换开新仓）上限
SLIPPAGE_BPS = _f("SLIPPAGE_BPS", 2.0)              # 成本估算用单腿滑点（bps）

# ---------------- 仓位维护 / 极端风控 / 结算窗口 ----------------
MONITOR_INTERVAL_S = _f("MONITOR_INTERVAL_S", 5.0)          # 持仓巡检间隔（秒）
MONITOR_LOG_EVERY_S = _f("MONITOR_LOG_EVERY_S", 60.0)       # 正常巡检日志心跳（秒）
MONITOR_STALE_WARN_CYCLES = _i("MONITOR_STALE_WARN_CYCLES", 3)   # 连续取不到完整数据告警
# 连续取不到数据进入自动暂停交易决策（不盲目平仓、不永久停机，数据恢复自动继续）
MONITOR_STALE_PAUSE_CYCLES = _i("MONITOR_STALE_PAUSE_CYCLES", _i("MONITOR_STALE_HALT_CYCLES", 12))
MONITOR_STALE_HALT_CYCLES = MONITOR_STALE_PAUSE_CYCLES             # 旧配置名兼容
HEDGE_DELTA_WARN_PCT = _f("HEDGE_DELTA_WARN_PCT", 0.3)      # 净敞口 / 平均腿币数，% → 告警
HEDGE_DELTA_CLOSE_PCT = _f("HEDGE_DELTA_CLOSE_PCT", 1.0)    # 净敞口失衡超过此值 → 紧急平仓
HEDGE_RECON_TOL_PCT = _f("HEDGE_RECON_TOL_PCT", 2.0)        # 实际持仓与账本偏差，% → 告警
HEDGE_BASIS_WARN_PCT = _f("HEDGE_BASIS_WARN_PCT", 2.5)      # 价差逆向浮亏占入场名义，% → 告警
HEDGE_BASIS_STOP_LOSS_PCT = _f("HEDGE_BASIS_STOP_LOSS_PCT", 5.0)  # 极端价差反向扩张浮亏 → 紧急平仓
HEDGE_GAP_EXTREME_PCT = _f("HEDGE_GAP_EXTREME_PCT", 8.0)    # 当前价差相对入场价差变动绝对值 → 紧急平仓
HEDGE_LIQ_DIST_WARN_PCT = _f("HEDGE_LIQ_DIST_WARN_PCT", 15.0)     # 强平价距标记价，% → 告警
HEDGE_LIQ_DIST_CLOSE_PCT = _f("HEDGE_LIQ_DIST_CLOSE_PCT", 8.0)    # 强平价距标记价，% → 紧急平仓
EMERGENCY_COOLDOWN_MIN = _f("EMERGENCY_COOLDOWN_MIN", 60.0) # 紧急平仓后同币冷却分钟数
EMERGENCY_PAUSE_MIN = _f("EMERGENCY_PAUSE_MIN", 30.0)       # 紧急平仓后全局暂停开新仓分钟数
EXIT_SETTLE_PRE_S = _f("EXIT_SETTLE_PRE_S", 60.0)           # 结算前最后 N 秒不做普通离场
EXIT_SETTLE_POST_S = _f("EXIT_SETTLE_POST_S", 180.0)        # 结算后稳定窗口（秒）
ENTRY_SETTLE_GUARD = _b("ENTRY_SETTLE_GUARD", True)          # [默认开启] 结算窗口保护也拦截新开仓/轮换开新仓

# ---------------- 强平预防：分级减仓 + 直连白名单划转补保证金 + 恢复 ----------------
# 按每腿「初始强平缓冲消耗比例 = 1 - 当前强平距离 / 初始强平距离」触发
DELEVER_ENABLED = _b("DELEVER_ENABLED", True)
DELEVER_TRIGGER_CONSUMED_PCT = _f("DELEVER_TRIGGER_CONSUMED_PCT", 30.0)
DELEVER_CLOSE_PCT = _f("DELEVER_CLOSE_PCT", 30.0)            # 每次双腿同时减当前仓位的百分比
DELEVER_MAX_STEPS = _i("DELEVER_MAX_STEPS", 3)               # 最多连续减仓次数；仍恶化则紧急全平
DELEVER_RETRY_S = _f("DELEVER_RETRY_S", 10.0)                 # 减仓未成交后的重试间隔
DELEVER_RESTORE_ENABLED = _b("DELEVER_RESTORE_ENABLED", True)
DELEVER_RESTORE_MAX_CONSUMED_PCT = _f("DELEVER_RESTORE_MAX_CONSUMED_PCT", 15.0)  # 补保证金到账后，风险仍在此消耗内才恢复
DELEVER_RESTORE_STABLE_S = _f("DELEVER_RESTORE_STABLE_S", 120.0)  # 到账后需连续稳定这么久才恢复仓位
DELEVER_RESTORE_RETRY_S = _f("DELEVER_RESTORE_RETRY_S", 30.0)
DELEVER_RESTORE_MIN_USD = _f("DELEVER_RESTORE_MIN_USD", 1.0)
DELEVER_RESTORE_BATCHES = _i("DELEVER_RESTORE_BATCHES", 1)   # 恢复加仓的分批数（默认 1 批 IOC 限价）
# 直连白名单：盈利交易所期货→现货→提现到亏损交易所充值地址→现货→期货；实盘提现 API 待正式 Key 开通后接入
TRANSFER_ENABLED = _b("TRANSFER_ENABLED", True)
TRANSFER_NETWORK = _s("TRANSFER_NETWORK", "TRC20")           # 提现网络（需源所与目标所都支持）
TRANSFER_MIN_WITHDRAW_USDT = _f("TRANSFER_MIN_WITHDRAW_USDT", 1.0)
TRANSFER_FEE_USDT = _f("TRANSFER_FEE_USDT", 0.5)             # 预估单次提现手续费
TRANSFER_ADDRESSES = {
    ex: _s(f"TRANSFER_ADDRESS_{ex.upper()}", "")
    for ex in ("binance", "gate", "bybit", "bitget", "okx")
}
TRANSFER_MEMOS = {
    ex: _s(f"TRANSFER_MEMO_{ex.upper()}", "")
    for ex in ("binance", "gate", "bybit", "bitget", "okx")
}

def per_leg_notional_usd() -> float:
    """每腿目标名义仓位：ORDER_SIZE_USD 显式设置时优先，否则 本金/2 × 杠杆。"""
    if ORDER_SIZE_USD > 0:
        return float(ORDER_SIZE_USD)
    return CAPITAL_USD / 2.0 * LEVERAGE


TAKER_FEE_BPS = {
    "binance": _f("FEE_BPS_BINANCE", 5.0),
    "bybit": _f("FEE_BPS_BYBIT", 5.5),
    "gate": _f("FEE_BPS_GATE", 7.5),
    "bitget": _f("FEE_BPS_BITGET", 6.0),
    "okx": _f("FEE_BPS_OKX", 5.0),
    "bitunix": _f("FEE_BPS_BITUNIX", 6.0),
}

API_KEYS = {
    "binance": (_s("BINANCE_API_KEY"), _s("BINANCE_API_SECRET")),
    "bybit": (_s("BYBIT_API_KEY"), _s("BYBIT_API_SECRET")),
    "gate": (_s("GATE_API_KEY"), _s("GATE_API_SECRET")),
    "bitget": (_s("BITGET_API_KEY"), _s("BITGET_API_SECRET")),
    "okx": (_s("OKX_API_KEY"), _s("OKX_API_SECRET")),
    "bitunix": (_s("BITUNIX_API_KEY"), _s("BITUNIX_API_SECRET")),
}

API_PASSPHRASES = {
    "okx": _s("OKX_API_PASSPHRASE"),
    "bitget": _s("BITGET_API_PASSPHRASE"),
}

# ---------------- 模拟盘 / 沙盒（SANDBOX=true 时实时客户端改连模拟盘） ----------------
SANDBOX = _b("SANDBOX", False)

# 默认模拟盘地址：binance/bybit/gate 走独立域名；bitget/okx 同主域名，靠请求头切换
SANDBOX_BASE_URLS = {
    "binance": _s("BINANCE_SANDBOX_BASE", "https://demo-fapi.binance.com"),
    "bybit": _s("BYBIT_SANDBOX_BASE", "https://api-demo.bybit.com"),
    "gate": _s("GATE_SANDBOX_BASE", "https://api-testnet.gateapi.io"),
    "bitget": _s("BITGET_SANDBOX_BASE", "https://api.bitget.com"),
    "okx": _s("OKX_SANDBOX_BASE", "https://www.okx.com"),
}
# 这些交易所在模拟盘下需要在请求头加标记（bitget: paptrading=1；okx: x-simulated-trading=1）
SANDBOX_HEADER_EXCHANGES = {"bitget", "okx"}

# 模拟盘专用密钥，与实盘密钥完全分开、不互相回退
SANDBOX_API_KEYS = {
    "binance": (_s("BINANCE_SANDBOX_API_KEY"), _s("BINANCE_SANDBOX_API_SECRET")),
    "bybit": (_s("BYBIT_SANDBOX_API_KEY"), _s("BYBIT_SANDBOX_API_SECRET")),
    "gate": (_s("GATE_SANDBOX_API_KEY"), _s("GATE_SANDBOX_API_SECRET")),
    "bitget": (_s("BITGET_SANDBOX_API_KEY"), _s("BITGET_SANDBOX_API_SECRET")),
    "okx": (_s("OKX_SANDBOX_API_KEY"), _s("OKX_SANDBOX_API_SECRET")),
}

SANDBOX_API_PASSPHRASES = {
    "okx": _s("OKX_SANDBOX_API_PASSPHRASE"),
    "bitget": _s("BITGET_SANDBOX_API_PASSPHRASE"),
}


def sandbox_base(ex: str) -> str | None:
    return SANDBOX_BASE_URLS.get(ex.lower())


def api_credentials(ex: str, sandbox: bool | None = None) -> tuple[str, str, str]:
    """返回 (key, secret, passphrase)；sandbox 为真时只读 SANDBOX_* 密钥。"""
    ex = ex.lower()
    if SANDBOX if sandbox is None else sandbox:
        key, secret = SANDBOX_API_KEYS.get(ex, ("", ""))
        return key, secret, SANDBOX_API_PASSPHRASES.get(ex, "")
    key, secret = API_KEYS.get(ex, ("", ""))
    return key, secret, API_PASSPHRASES.get(ex, "")
