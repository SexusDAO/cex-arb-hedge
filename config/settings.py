"""全局配置：全部来自项目根目录 .env，缺省值保证开箱即用（默认 DRY_RUN）。"""
from __future__ import annotations

import math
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
# 下单与查询分离超时：下单超时短（不确定结果时禁止盲目重试），查询/对账超时稍长
ORDER_TIMEOUT_S = _f("ORDER_TIMEOUT_S", 5.0)
QUERY_TIMEOUT_S = _f("QUERY_TIMEOUT_S", 10.0)
# 只读 GET 安全重试：网络异常 / HTTP 429 / 5xx / 交易所限流，指数退避；写请求（下单/撤单）绝不重试
HTTP_GET_ATTEMPTS = _i("HTTP_GET_ATTEMPTS", 3)
HTTP_GET_BACKOFF_S = _f("HTTP_GET_BACKOFF_S", 0.25)
HTTP_GET_MAX_BACKOFF_S = _f("HTTP_GET_MAX_BACKOFF_S", 2.0)

# ---------------- 时钟校准（进程内，不修改系统时钟） ----------------
CLOCK_SYNC_ENABLED = _b("CLOCK_SYNC_ENABLED", True)
CLOCK_SYNC_TIMEOUT_S = _f("CLOCK_SYNC_TIMEOUT_S", 4.0)     # 单个交易所时间接口超时（秒）
CLOCK_SYNC_MIN_SOURCES = _i("CLOCK_SYNC_MIN_SOURCES", 2)   # 至少几个时间源一致才应用偏移（fail-closed）
CLOCK_SYNC_MAX_SKEW_S = _f("CLOCK_SYNC_MAX_SKEW_S", 2.0)   # 多源偏移最大允许分歧（秒）
CLOCK_SYNC_MAX_OFFSET_S = _f("CLOCK_SYNC_MAX_OFFSET_S", 604800.0)  # 偏移合理上限（秒），防解析异常
# 本机时钟实测漂移约 2.4s/小时，币安对超前 1s 的签名时间戳直接拒单，故需高频重同步
CLOCK_SYNC_RESYNC_INTERVAL_S = _f("CLOCK_SYNC_RESYNC_INTERVAL_S", 120.0)  # 常驻运行重同步间隔（秒）
CLOCK_SYNC_DIRECT_FALLBACK = _b("CLOCK_SYNC_DIRECT_FALLBACK", True)  # 代理失败后允许直连公开时间接口

# ---------------- 信号源 ----------------
ARTEMON_BASE = _s("ARTEMON_BASE", "https://artemontools.com")
ARBITRON_BASE = _s("ARBITRON_BASE", "https://arbitron.io")

# 只认这几家的永续腿（gates=Gate 现货，不在其中）
# 当前只启用 Binance/Bybit/OKX；Gate/Bitget 提现链路稳定后再通过环境变量加回
TRADING_EXCHANGES = _list("TRADING_EXCHANGES", "binance,bybit,okx")

MIN_APR = _f("MIN_APR", 200.0)                 # 年化净利差阈值 %
MIN_VOL_USD = _f("MIN_VOL_USD", 5_000_000.0)   # 单腿 24h 成交额下限（美元）
MIN_GAP_8H = _f("MIN_GAP_8H", 0.02)            # 归一化后 8h 费率差下限（%）
MIN_REALIZED_7D_APR_PCT = _f("MIN_REALIZED_7D_APR_PCT", 0.0)  # [默认关闭] 7日已实现资费折年化下限；我们主动监控，先保留新机会
AVOID_FAST_PAY_LEG = _b("AVOID_FAST_PAY_LEG", False)  # [默认关闭] 付费腿结算快于收款腿时丢弃；靠实时监控/离场规则兜底
MAX_ENTRY_COST_PCT = _f("MAX_ENTRY_COST_PCT", 0.0)   # 负基差风险上限（仅过滤，不扣成本；0=不限制）
UNIQUE_COIN = _b("UNIQUE_COIN", False)         # 兼容保留；去重按组合身份（同币不同组合均保留）
SUSPECT_GAP_PCT = _f("SUSPECT_GAP_PCT", 2.0)   # 盘口价差超过此值 -> 疑似同名不同标的
DROP_SUSPECT = _b("DROP_SUSPECT", False)       # True=直接丢弃可疑配对，False=只打标记
SIGNAL_MAX_AGE_S = _f("SIGNAL_MAX_AGE_S", 180)
REQUIRE_TRANSFER_OK = _b("REQUIRE_TRANSFER_OK", False)   # True=无充提数据也拒绝
TOP_N = _i("TOP_N", 15)
POLL_INTERVAL = _f("POLL_INTERVAL", 60.0)

# ---------------- 执行 ----------------
DRY_RUN = _b("DRY_RUN", True)
CAPITAL_USD = _f("CAPITAL_USD", 100.0)          # 示例本金/无余额时 fallback；实盘按每轮归拢后的中心所现货动态计算
LEVERAGE = _f("LEVERAGE", 5.0)                  # 实际名义敞口倍数：每腿净本金 × 此倍数 = 每腿名义仓位
ORDER_SIZE_USD = _f("ORDER_SIZE_USD", 0.0)      # [仅兼容保留] 动态仓位下不再作为实际开仓依据
NOTIONAL_ROUND_USD = _f("NOTIONAL_ROUND_USD", 50.0)  # [仅兼容保留] 动态仓位不再做名义取整
MAX_LEVERAGE = _f("MAX_LEVERAGE", 10.0)         # [仅兼容保留] 不再自动升杠杆；交易所杠杆硬上限见 EXCHANGE_LEVERAGE
# 交易所杠杆固定 6x（硬上限，绝不自动上调）；保证金 ≈ 名义/6，每腿本金中留约 1/6 作缓冲
EXCHANGE_LEVERAGE = min(6.0, max(1.0, _f("EXCHANGE_LEVERAGE", 6.0)))
MARGIN_BUFFER_PCT = _f("MARGIN_BUFFER_PCT", 0.0)   # 开仓前余额需 ≥ 本批保证金 ×(1+缓冲)；0=刚好用满本金/杠杆
FEE_REFRESH_S = _f("FEE_REFRESH_S", 1800.0)     # 真实费率档刷新间隔（秒）
# 分批建仓：拆成 N 个小批次两腿同时挂 IOC 限价，避免一笔大单打穿盘口/单腿成交
ENTRY_BATCHES = _i("ENTRY_BATCHES", 5)
ENTRY_SLIP_TOL_PCT = _f("ENTRY_SLIP_TOL_PCT", 0.3)   # 合并均价价差最多比初始参考差多少（%）
ENTRY_BATCH_TOL_BPS = _f("ENTRY_BATCH_TOL_BPS", 10.0)  # 单批单腿限价最多让多少（bps）
ENTRY_BATCH_RETRIES = _i("ENTRY_BATCH_RETRIES", 2)   # 单批挂不进时的重试次数
ENTRY_BATCH_PAUSE_S = _f("ENTRY_BATCH_PAUSE_S", 0.2) # 已成交批次之间的间隔（秒）
ENTRY_NOFILL_RETRY_WAIT_S = _f("ENTRY_NOFILL_RETRY_WAIT_S", 2.0)  # 两腿均未成交(IOC 已自动撤销)后等待多久按最新盘口重挂（秒）
LEG_TIMEOUT_S = _f("LEG_TIMEOUT_S", 5.0)
UNWIND_DEADLINE_S = _f("UNWIND_DEADLINE_S", 1.0)     # 单腿保护网目标时限
UNWIND_HARD_LIMIT_S = _f("UNWIND_HARD_LIMIT_S", 3.0)  # 兜底上限，超时告警
MAX_SLIPPAGE_BPS = _f("MAX_SLIPPAGE_BPS", 30.0)
MAX_LEG_SPREAD_PCT = _f("MAX_LEG_SPREAD_PCT", 0.35)  # 单腿盘口买一卖一价差上限（%），超过视为薄盘口/断层拒绝开仓；0=不限制
MAX_TICK_RATIO_BPS = _f("MAX_TICK_RATIO_BPS", 10.0)  # 最小价格跳动/买一价上限（bps），拦截 GALA 这类粗 tick 结构性摩擦；0=不限制
ENTRY_MAX_NEG_SPREAD_PCT = _f("ENTRY_MAX_NEG_SPREAD_PCT", 0.15)  # 资费模式实时可执行交叉价差允许的最大负值（%），超过拒绝；0=不限制
MIN_FUNDING_FRICTION_RATIO = _f("MIN_FUNDING_FRICTION_RATIO", 1.3)  # 持有期预期资费 ≥ 往返硬摩擦×此倍数才允许开仓；0=不限制
MAX_BOOK_AGE_MS = _f("MAX_BOOK_AGE_MS", 2000.0)      # 盘口数据最大年龄（ms，接收时间/交易所时间戳），过期拒开；0=关闭
MAX_CROSS_EXCHANGE_SKEW_MS = _f("MAX_CROSS_EXCHANGE_SKEW_MS", 1000.0)  # 两腿盘口交易所时间戳最大偏差（ms），超限视为不同步拒开；0=关闭
# 开仓前实时复验（fail-closed）：盘口取不到/信号价差漂移/实时净期望<=0 一律拒绝开仓
ENTRY_REQUIRE_BOOK = _b("ENTRY_REQUIRE_BOOK", True)
ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT = _f("ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT", 1.0)  # 实时跨腿价差与信号价差最大漂移（%）
# 候选确认后、转账前的只读实时复验：实时资金费率/标记价/盘口必须仍符合方案，否则直接放弃找下一个机会
ENTRY_LIVE_GATE_ENABLED = _b("ENTRY_LIVE_GATE_ENABLED", True)
ENTRY_LIVE_MARK_DRIFT_PCT = _f("ENTRY_LIVE_MARK_DRIFT_PCT", 1.0)  # 实时标记价相对信号价最大偏离（%）
# 盘口深度/VWAP 冲击检查：按本腿目标名义额吃单，深度不足或冲击超限则拒绝开仓
ENTRY_DEPTH_CHECK = _b("ENTRY_DEPTH_CHECK", True)
ENTRY_DEPTH_LIMIT = _i("ENTRY_DEPTH_LIMIT", 20)
ENTRY_MAX_DEPTH_IMPACT_BPS = _f("ENTRY_MAX_DEPTH_IMPACT_BPS", 50.0)
# 手动黑名单：逗号分隔；币种如 BTC,ETH；合约如 BTCUSDT,BTC_USDT,BTC-USDT-SWAP
ENTRY_BLACKLIST_COINS = _list("ENTRY_BLACKLIST_COINS", "")
ENTRY_BLACKLIST_SYMBOLS = _list("ENTRY_BLACKLIST_SYMBOLS", "")
# 价差模式：负资费可作为成本参与净额/年化计算，不再直接拒绝；True=恢复旧的正资费硬门槛
PRICE_REQUIRE_POSITIVE_FUNDING = _b("PRICE_REQUIRE_POSITIVE_FUNDING", False)
PRICE_SUSPECT_GAP_PCT = _f("PRICE_SUSPECT_GAP_PCT", 10.0)   # 价差模式疑似同名不同标的阈值（%，与资费模式 2% 分开）
PRICE_SPREAD_HAIRCUT = _f("PRICE_SPREAD_HAIRCUT", 0.5)     # 价差收敛收益折算系数（0~1，1=按面值）
PRICE_EXIT_MIN_APR = _f("PRICE_EXIT_MIN_APR", 0.0)          # 价差仓资费低于此 APR 视为资费消失（0=仅要求费率为正）
PRICE_EXIT_CONFIRM_CYCLES = _i("PRICE_EXIT_CONFIRM_CYCLES", 2)
PRICE_NEG_CARRY_WORSEN_EXIT_PCT = _f("PRICE_NEG_CARRY_WORSEN_EXIT_PCT", 1.0)  # 负资费价差仓：资费比入场再恶化多少 %/8h 才确认退出
# 价差收敛历史估计：对当期价差排名前 PRICE_CONV_TOP_N 的候选拉取 5m K 线；默认 4h（捕捉刚扩大的价差是否开始收敛）
PRICE_CONV_ENABLED = _b("PRICE_CONV_ENABLED", True)
PRICE_CONV_TOP_N = _i("PRICE_CONV_TOP_N", 10)               # 每轮按跨腿价差降序最多校验前 N 个（按腿缓存复用）
PRICE_CONV_WINDOW_H = _f("PRICE_CONV_WINDOW_H", 4.0)
PRICE_CONV_STEP_MIN = _f("PRICE_CONV_STEP_MIN", 5.0)        # 收敛速度采样步长（分钟）
PRICE_CONV_MIN_BARS = _i("PRICE_CONV_MIN_BARS", 36)         # 窗口内至少对齐 K 线数（5m ×36 = 3h）
PRICE_CONV_MIN_SAMPLES = _i("PRICE_CONV_MIN_SAMPLES", 6)    # 同档价差样本不足则 fail-closed
PRICE_CONV_LEVEL_RATIO = _f("PRICE_CONV_LEVEL_RATIO", 0.5)  # 可比档位下限 = 当前价差 × ratio
PRICE_CONV_LEVEL_FLOOR_PCT = _f("PRICE_CONV_LEVEL_FLOOR_PCT", 0.2)
PRICE_CONV_MIN_FREQ_PCT = _f("PRICE_CONV_MIN_FREQ_PCT", 50.0)  # 缩小样本占比下限（%）
PRICE_CONV_MIN_SPEED_PCT_H = _f("PRICE_CONV_MIN_SPEED_PCT_H", 0.0)  # 平均收敛速度必须严格大于此值
PRICE_CONV_CACHE_S = _f("PRICE_CONV_CACHE_S", 300.0)        # 单腿 K 线缓存秒数
PRICE_CONV_STALE_FALLBACK_S = _f("PRICE_CONV_STALE_FALLBACK_S", 900.0)  # 缓存过期后拉取失败时允许复用旧 K 线的最大缓存年龄（秒）
PRICE_CONV_SANITY_TOL_PCT = _f("PRICE_CONV_SANITY_TOL_PCT", 2.0)  # 历史最新价差与信号价差绝对容差
PRICE_CONV_SANITY_RATIO = _f("PRICE_CONV_SANITY_RATIO", 0.5)       # 或按信号价差比例容差
PRICE_CONV_MIN_COVER_RATIO = _f("PRICE_CONV_MIN_COVER_RATIO", 1.2)  # 折后价差收益至少覆盖往返成本的倍数（安全垫）
PRICE_CONV_MIN_NET_PCT = _f("PRICE_CONV_MIN_NET_PCT", 0.2)          # 价差收敛净期望下限（%，覆盖成本后的最小净收益）
PRICE_CONV_SPIKE_CARRY_FACTOR = _f("PRICE_CONV_SPIKE_CARRY_FACTOR", 0.0)  # 资金费尖峰/watch 腿正 carry 折算系数（0=不计不稳定 carry，负 carry 成本不变）
# 轮换共同窗口估值：资费候选尖峰/watch 腿正向收入仅计最近一次结算，后续结算按此系数折算（0=不外推瞬时尖峰；负成本不折算）
ROTATE_SPIKE_CARRY_FACTOR = _f("ROTATE_SPIKE_CARRY_FACTOR", 0.0)

# ---------------- 引擎 / 轮换 ----------------
PAGES = _i("PAGES", 1)                              # 每轮信号拉取页数（50 条/页）
MAX_POSITIONS = _i("MAX_POSITIONS", 1)              # 同时持有的对冲仓位上限
EXIT_MIN_APR = _f("EXIT_MIN_APR", 60.0)             # 持仓实时 APR 低于此值 → 优势消失，准备平仓
EXIT_CONFIRM_CYCLES = _i("EXIT_CONFIRM_CYCLES", 2)  # 连续 N 轮低于阈值才确认，防单次抖动
# 资费直接翻转为亏损(gap≤0)：连续 N 轮确认后直接找机会平仓/轮换；1=当轮直接执行
FUNDING_FLIP_EXIT_CONFIRM_CYCLES = _i("FUNDING_FLIP_EXIT_CONFIRM_CYCLES", 1)
# 资费衰减但仍为正收益(gap>0 且 APR<EXIT_MIN_APR 或未来净收益≤0)：True=先吃完一次资费再比较；False=旧行为按 EXIT_CONFIRM_CYCLES 退出
FUNDING_DECAY_WAIT_SETTLEMENT = _b("FUNDING_DECAY_WAIT_SETTLEMENT", True)
# --iterations 有限轮次用完后仍有持仓：True=自动进入维护模式（只维护不新开空仓）直到清零/停机；False=直接退出
MAINTAIN_AFTER_ITERATIONS = _b("MAINTAIN_AFTER_ITERATIONS", True)
# 心跳文件 <state名>_heartbeat.json 过期阈值（秒）；启动/状态检查据此判断持仓是否失维护
HEARTBEAT_STALE_S = _f("HEARTBEAT_STALE_S", 60.0)
EXIT_ON_INTERVAL_CHANGE = _b("EXIT_ON_INTERVAL_CHANGE", False)  # [默认关闭] 结算周期中途变化立即 CLOSE；关闭时仅记录告警
ROTATE_HORIZON_H = _f("ROTATE_HORIZON_H", 24.0)     # 轮换按多少小时摊销「平旧+开新」成本
ROTATE_COST_MULT = _f("ROTATE_COST_MULT", 1.5)      # 旧轮换安全倍数（现改为净时薪/价差对比，保留兼容）
ROTATE_MIN_ADVANTAGE_USD = _f("ROTATE_MIN_ADVANTAGE_USD", 0.10)   # 轮换相对继续持有的最小未来窗口增量净收益（USD）
ROTATE_MIN_ADVANTAGE_PCT = _f("ROTATE_MIN_ADVANTAGE_PCT", 0.10)   # 同上，按名义仓位百分比（取两者较大值）
# 资费仓基差超额止盈：当前基差浮盈扣平仓成本后 ≥ max(最小金额, 预期 ROTATE_HORIZON_H 资费 × 倍数) → 直接 CLOSE 锁利
BASIS_TAKE_PROFIT_ENABLED = _b("BASIS_TAKE_PROFIT_ENABLED", True)
BASIS_TAKE_PROFIT_MULT = _f("BASIS_TAKE_PROFIT_MULT", 1.5)
BASIS_TAKE_PROFIT_MIN_USD = _f("BASIS_TAKE_PROFIT_MIN_USD", 0.30)
# 资费翻转为亏损(gap≤0)且两腿均已结算：忽略结算后 EXIT_SETTLE_POST_S 保护窗（结算前保护仍保留）；False=完全沿用旧窗口
FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD = _b("FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD", True)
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
HEDGE_BASIS_WARN_PCT = _f("HEDGE_BASIS_WARN_PCT", 2.5)      # 价差逆向浮亏占入场名义，% → 告警（期间禁止新开/轮换）
HEDGE_BASIS_STOP_LOSS_PCT = _f("HEDGE_BASIS_STOP_LOSS_PCT", 5.0)  # 极端价差反向扩张浮亏 → 紧急平仓
HEDGE_GAP_EXTREME_PCT = _f("HEDGE_GAP_EXTREME_PCT", 8.0)    # 当前价差相对入场价差变动绝对值 → 紧急平仓
# 基差风险分级（默认开启）：滑动窗口内不利扩大速度超过阈值 → WARN，并禁止新开/轮换（正常 CLOSE 不受限）
HEDGE_BASIS_RISK_ENABLED = _b("HEDGE_BASIS_RISK_ENABLED", True)
HEDGE_BASIS_EXPANSION_WINDOW_S = _f("HEDGE_BASIS_EXPANSION_WINDOW_S", 300.0)
HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN = _f("HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN", 0.5)
HEDGE_LIQ_DIST_WARN_PCT = _f("HEDGE_LIQ_DIST_WARN_PCT", 15.0)     # 强平价距标记价，% → 告警
HEDGE_LIQ_DIST_CLOSE_PCT = _f("HEDGE_LIQ_DIST_CLOSE_PCT", 8.0)    # 强平价距标记价，% → 紧急平仓
EMERGENCY_COOLDOWN_MIN = _f("EMERGENCY_COOLDOWN_MIN", 60.0) # 紧急平仓后同币冷却分钟数
EMERGENCY_PAUSE_MIN = _f("EMERGENCY_PAUSE_MIN", 30.0)       # 紧急平仓后全局暂停开新仓分钟数
EXIT_SETTLE_PRE_S = _f("EXIT_SETTLE_PRE_S", 60.0)           # 结算前最后 N 秒不做普通离场
EXIT_SETTLE_POST_S = _f("EXIT_SETTLE_POST_S", 180.0)        # 结算后稳定窗口（秒）
ENTRY_SETTLE_GUARD = _b("ENTRY_SETTLE_GUARD", True)          # [默认开启] 结算窗口保护也拦截新开仓/轮换开新仓
# [默认开启] 资费套利只在 >1h 结算腿（4h/8h 等）的最后 N 秒入场窗口内开仓/轮换；
# 1h 结算腿与价差(price)模式不受限；0=关闭
FUNDING_ENTRY_FINAL_WINDOW_S = _f("FUNDING_ENTRY_FINAL_WINDOW_S", 3600.0)
# [可选，默认关闭=0] 收益腿距下次资费结算不足 N 秒时，普通平仓/轮换延后，避免错过正向结算；
# 紧急风控/分级减仓/强制平仓不受此窗口限制。建议实盘按需设为 300
PROFIT_LEG_TTF_GUARD_S = _f("PROFIT_LEG_TTF_GUARD_S", 0.0)
# 启动对账：账本持仓与真实交易所持仓核对，偏差超过此相对比例(%)或存在孤立持仓 → 停机禁止交易
RECONCILE_TOL_PCT = _f("RECONCILE_TOL_PCT", 0.01)
# 运行期轻量对账：每 RUNTIME_RECONCILE_INTERVAL_S 秒（或每轮 run_once 前）只查账本持仓 symbol；
# 任一腿 |实际-账本| ≥ 最小下单量（或兜底容差）→ 立即 HALTED + EXTERNAL_POSITION_TAMPERED + 告警
RUNTIME_RECONCILE_ENABLED = _b("RUNTIME_RECONCILE_ENABLED", True)
RUNTIME_RECONCILE_INTERVAL_S = _f("RUNTIME_RECONCILE_INTERVAL_S", 60.0)
# 0=自动取交易所合约最小下单量(min_qty)；>0 强制统一阈值（原生张数）
RUNTIME_RECONCILE_MIN_LOT_QTY = _f("RUNTIME_RECONCILE_MIN_LOT_QTY", 0.0)

# ---------------- 普通平仓执行：执行侧盘口 IOC 限价优先 + 市价兜底 ----------------
# 主动跨价 IOC 限价仍按 taker 计费；作用是封顶滑点/防止薄盘口扫单，未成交则刷新盘口有限次重试，
# 仍残余由 reduce-only 市价补齐；紧急风控/强平预防/强制平仓始终直接走市价。
CLOSE_LIMIT_FIRST = _b("CLOSE_LIMIT_FIRST", True)
CLOSE_LIMIT_SLIPPAGE_BPS = _f("CLOSE_LIMIT_SLIPPAGE_BPS", 5.0)   # 相对执行侧盘口允许的让价（bps）
CLOSE_LIMIT_RETRIES = _i("CLOSE_LIMIT_RETRIES", 1)              # 每腿限价刷新重试次数
CLOSE_LIMIT_RETRY_PAUSE_S = _f("CLOSE_LIMIT_RETRY_PAUSE_S", 0.05)  # 补单循环间隔（秒）

# ---------------- 强平预防：分级减仓 + 直连白名单划转补保证金 + 恢复 ----------------
# 按每腿「初始强平缓冲消耗比例 = 1 - 当前强平距离 / 初始强平距离」触发
DELEVER_ENABLED = _b("DELEVER_ENABLED", True)
DELEVER_TRIGGER_CONSUMED_PCT = _f("DELEVER_TRIGGER_CONSUMED_PCT", 30.0)
DELEVER_CLOSE_PCT = _f("DELEVER_CLOSE_PCT", 30.0)            # 每次双腿同时减当前仓位的百分比
DELEVER_MAX_STEPS = _i("DELEVER_MAX_STEPS", 3)               # 最多连续减仓次数；仍恶化则紧急全平
DELEVER_RETRY_S = _f("DELEVER_RETRY_S", 10.0)                 # 减仓未成交后的重试间隔
# ---------------- 独立 Watchdog 风控线程（物理隔离主线程阻塞） ----------------
WATCHDOG_ENABLED = _b("WATCHDOG_ENABLED", True)
WATCHDOG_INTERVAL_S = _f("WATCHDOG_INTERVAL_S", 3.0)          # 独立线程巡检间隔（3~5s）
WATCHDOG_MAIN_STALE_S = _f("WATCHDOG_MAIN_STALE_S", 12.0)     # 主线程巡检停滞超过此值 → Watchdog 应急全平
WATCHDOG_EXIT_TIMEOUT_S = _f("WATCHDOG_EXIT_TIMEOUT_S", 2.0)  # 退出时 join 超时
DELEVER_RESTORE_ENABLED = _b("DELEVER_RESTORE_ENABLED", True)
DELEVER_RESTORE_MAX_CONSUMED_PCT = _f("DELEVER_RESTORE_MAX_CONSUMED_PCT", 15.0)  # 补保证金到账后，风险仍在此消耗内才恢复
DELEVER_RESTORE_STABLE_S = _f("DELEVER_RESTORE_STABLE_S", 120.0)  # 到账后需连续稳定这么久才恢复仓位
DELEVER_RESTORE_RETRY_S = _f("DELEVER_RESTORE_RETRY_S", 30.0)
DELEVER_RESTORE_MIN_USD = _f("DELEVER_RESTORE_MIN_USD", 1.0)
DELEVER_RESTORE_BATCHES = _i("DELEVER_RESTORE_BATCHES", 1)   # 恢复加仓的分批数（默认 1 批 IOC 限价）
# 直连白名单：盈利交易所期货→现货→提现到亏损交易所充值地址→现货→期货；实盘提现 API 待正式 Key 开通后接入
TRANSFER_ENABLED = _b("TRANSFER_ENABLED", True)
TRANSFER_NETWORK = _s("TRANSFER_NETWORK", "POLYGON")         # 提现主网络（当前统一 Polygon USDT）
# 主网络被交易所暂停提现时按顺序尝试的备用网络（逗号分隔）；空字符串表示不回退
TRANSFER_FALLBACK_NETWORKS = [
    n.strip().upper() for n in _s("TRANSFER_FALLBACK_NETWORKS", "OPTIMISM").split(",") if n.strip()
]
# 按源所覆盖备用网络（不配置则沿用上面的全局备用列表）；Bybit 的 OP.E 提现费 1U 太贵，改用 BSC/SOL
TRANSFER_FALLBACK_NETWORKS_BY_EXCHANGE = {
    "bybit": [
        n.strip().upper() for n in _s("TRANSFER_FALLBACK_NETWORKS_BYBIT", "BSC,SOL").split(",") if n.strip()
    ],
}
TRANSFER_MIN_WITHDRAW_USDT = _f("TRANSFER_MIN_WITHDRAW_USDT", 1.0)
TRANSFER_FEE_USDT = _f("TRANSFER_FEE_USDT", 0.07)            # 未单独配置源所费率时的兜底（覆盖当前三所最大值）
# 各源所单次提现实测手续费（Polygon USDT）：可按所覆盖，未配置时回落到 TRANSFER_FEE_USDT
TRANSFER_FEE_BY_EXCHANGE = {
    "binance": _f("TRANSFER_FEE_USDT_BINANCE", 0.03),
    "bybit": _f("TRANSFER_FEE_USDT_BYBIT", 0.07),
    "gate": _f("TRANSFER_FEE_USDT_GATE", 0.05),
    "bitget": _f("TRANSFER_FEE_USDT_BITGET", 0.07),
    "okx": _f("TRANSFER_FEE_USDT_OKX", 0.0031),
}
# 备用网络单次提现实测手续费（按 (源所, 网络) 精确匹配；未配置时回落到该源所的主网络费率）
# 仅列实测值：OKX USDT-Optimism 0.008；Binance OPTIMISM 0.04；Bitget Optimism 0.014；
# Bybit 原生 USDT 走 OP Mainnet(bridged)（OP.E）1.0（不映射 USDT0 的 OP/ARBI）；Bybit BSC 0.15、SOL 0.5
TRANSFER_FEE_BY_EXCHANGE_NETWORK = {
    ("okx", "OPTIMISM"): _f("TRANSFER_FEE_USDT_OKX_OPTIMISM", 0.008),
    ("binance", "OPTIMISM"): _f("TRANSFER_FEE_USDT_BINANCE_OPTIMISM", 0.04),
    ("bybit", "OPTIMISM"): _f("TRANSFER_FEE_USDT_BYBIT_OPTIMISM", 1.0),
    ("bybit", "BSC"): _f("TRANSFER_FEE_USDT_BYBIT_BSC", 0.15),
    ("bybit", "SOL"): _f("TRANSFER_FEE_USDT_BYBIT_SOL", 0.5),
    ("bitget", "OPTIMISM"): _f("TRANSFER_FEE_USDT_BITGET_OPTIMISM", 0.014),
}
TRANSFER_ADDRESSES = {
    ex: _s(f"TRANSFER_ADDRESS_{ex.upper()}", "")
    for ex in ("binance", "gate", "bybit", "bitget", "okx")
}
TRANSFER_MEMOS = {
    ex: _s(f"TRANSFER_MEMO_{ex.upper()}", "")
    for ex in ("binance", "gate", "bybit", "bitget", "okx")
}


def transfer_networks(exchange: str | None = None) -> list[str]:
    """提现网络候选顺序：主网络在前，备用网络依次在后（去重、大写）；可按源所覆盖备用列表。"""
    ex = str(exchange or "").strip().lower()
    fallback = TRANSFER_FALLBACK_NETWORKS_BY_EXCHANGE.get(ex, TRANSFER_FALLBACK_NETWORKS)
    out: list[str] = []
    for n in [TRANSFER_NETWORK, *fallback]:
        u = str(n or "").strip().upper()
        if u and u not in out:
            out.append(u)
    return out or ["POLYGON"]


def transfer_fee_for(exchange: str, network: str | None = None) -> float:
    """返回指定源所单次提现手续费估算（USDT）；优先按 (源所, 网络) 匹配，再回落到源所主网络费率与全局兜底。"""
    ex = str(exchange or "").strip().lower()
    net = str(network or TRANSFER_NETWORK or "").strip().upper()
    if ex and net and (ex, net) in TRANSFER_FEE_BY_EXCHANGE_NETWORK:
        return max(0.0, float(TRANSFER_FEE_BY_EXCHANGE_NETWORK[(ex, net)]))
    if ex and ex in TRANSFER_FEE_BY_EXCHANGE:
        return max(0.0, float(TRANSFER_FEE_BY_EXCHANGE[ex]))
    return max(0.0, float(TRANSFER_FEE_USDT))


# ---------------- 开仓前按需补足资金（两腿余额拉平后对冲；复用直连划转状态机） ----------------
REBALANCE_ENABLED = _b("REBALANCE_ENABLED", True)
REBALANCE_TOPUP_BUFFER_USDT = _f("REBALANCE_TOPUP_BUFFER_USDT", 3.0)   # 最低保证金+手续费预留之上的安全垫
REBALANCE_IDLE_RESERVE_USDT = _f("REBALANCE_IDLE_RESERVE_USDT", 2.0)   # 闲置/出资交易所保留的最低余额
REBALANCE_MIN_TRANSFER_USDT = _f("REBALANCE_MIN_TRANSFER_USDT", 1.0)   # 单笔净补足低于此值不发起（与最低提现额一致）
REBALANCE_MAX_PER_DAY = _i("REBALANCE_MAX_PER_DAY", 20)                # 每日自动资金调度笔数上限（回笼+分配，含失败/跳过）
REBALANCE_FAIL_COOLDOWN_S = _f("REBALANCE_FAIL_COOLDOWN_S", 1800.0)    # 同一目标所补足失败/跳过后的冷却（秒）
REBALANCE_TRANSIENT_COOLDOWN_S = _f("REBALANCE_TRANSIENT_COOLDOWN_S", 120.0)  # 链上确认中(RW00441)等瞬时错误的短冷却（秒）
# 资金中心协调：空仓时把非中心所资金自动回笼到中心所，开仓前由中心所按整数金额统一分配给两腿
REBALANCE_HUB_EXCHANGE = _s("REBALANCE_HUB_EXCHANGE", "binance").strip().lower()
REBALANCE_SWEEP_ENABLED = _b("REBALANCE_SWEEP_ENABLED", True)
# 开仓前提：两腿本金必须基本一致（较高一侧的百分比容忍度，且有绝对下限），否则先划转拉平/拒绝开仓
REBALANCE_PARITY_PCT = _f("REBALANCE_PARITY_PCT", 10.0)
REBALANCE_PARITY_MIN_USDT = _f("REBALANCE_PARITY_MIN_USDT", 2.0)

# ---------------- 独立审计账本（append-only JSONL + 校验和 + 定期备份；写失败不阻塞交易/紧急平仓） ----------------
LEDGER_ENABLED = _b("LEDGER_ENABLED", True)
LEDGER_BACKUP_INTERVAL_S = _f("LEDGER_BACKUP_INTERVAL_S", 3600.0)
LEDGER_BACKUP_KEEP = _i("LEDGER_BACKUP_KEEP", 24)
AUDIT_TOP_N = _i("AUDIT_TOP_N", 20)          # 候选快照每类排名最多记录条数
AUDIT_RAW_TOP_N = _i("AUDIT_RAW_TOP_N", 10)  # 额外附带原始字段的候选条数

# ---------------- 资金费率异常尖峰检测（第一阶段只记录/告警，不改变候选排序与开仓规则） ----------------
FUNDING_SPIKE_ENABLED = _b("FUNDING_SPIKE_ENABLED", True)
FUNDING_SPIKE_LOOKBACK_H = _f("FUNDING_SPIKE_LOOKBACK_H", 72.0)
FUNDING_SPIKE_MIN_SAMPLES = _i("FUNDING_SPIKE_MIN_SAMPLES", 6)
FUNDING_SPIKE_Z = _f("FUNDING_SPIKE_Z", 4.0)                  # 稳健 z 阈值（与绝对偏离下限同时满足才算极端）
FUNDING_SPIKE_DEV_PCT = _f("FUNDING_SPIKE_DEV_PCT", 0.05)     # 相对中位数的最小绝对偏离（每期 %）
FUNDING_SPIKE_MAD_FLOOR_PCT = _f("FUNDING_SPIKE_MAD_FLOOR_PCT", 0.005)  # MAD 地板值，避免低波动币噪声误报
FUNDING_SPIKE_RECENT_N = _i("FUNDING_SPIKE_RECENT_N", 3)
FUNDING_SPIKE_CACHE_S = _f("FUNDING_SPIKE_CACHE_S", 1800.0)
FUNDING_SPIKE_TOP_N = _i("FUNDING_SPIKE_TOP_N", 10)           # 每轮最多检查（按模式分别）前 N 个候选
FUNDING_SPIKE_ALERT = _b("FUNDING_SPIKE_ALERT", True)
# 同一候选持续异常时的最短重复提醒间隔（秒，默认 6h）；仅新出现/升级时提醒则设 0
FUNDING_SPIKE_ALERT_REPEAT_S = _f("FUNDING_SPIKE_ALERT_REPEAT_S", 21600.0)

# ---------------- 数据质量独立硬门槛（无综合评分；任一关键项失败即拒绝开仓） ----------------
MAX_FUNDING_AGE_S = _f("MAX_FUNDING_AGE_S", 180.0)            # 资金费率信号最大年龄（秒）；0=关闭
MAX_CONTRACT_MULT_DIFF_PCT = _f("MAX_CONTRACT_MULT_DIFF_PCT", 1.0)  # 信号乘数与交易所规格允许偏差（%）

# ---------------- 资金费逐笔现金流模拟（仅展示/审计，不参与决策） ----------------
def _horizons() -> tuple[float, ...]:
    raw = _s("CASHFLOW_HORIZONS_H", "6,12,24")
    vals = []
    for part in str(raw).split(","):
        try:
            v = float(part.strip())
        except ValueError:
            continue
        if 0 < v <= 168:
            vals.append(v)
    return tuple(vals) or (6.0, 12.0, 24.0)

CASHFLOW_HORIZONS_H = _horizons()
CASHFLOW_LOG = _b("CASHFLOW_LOG", True)                       # 持仓每轮是否在日志打印 6/12/24h 预测
# 结算点真实资金费流水校准：仅在检测到下一结算时间前进（跨过结算点）后延迟 1~2 分钟触发一次，
# 拉取各所只读资金费流水替换估算值并校准账本累计盈亏；失败保留估算并按间隔有限重试
FUNDING_INCOME_SYNC_ENABLED = _b("FUNDING_INCOME_SYNC_ENABLED", True)
FUNDING_INCOME_SYNC_DELAY_S = _f("FUNDING_INCOME_SYNC_DELAY_S", 90.0)       # 结算点后延迟（建议 60~120s）
FUNDING_INCOME_SYNC_RETRY_S = _f("FUNDING_INCOME_SYNC_RETRY_S", 60.0)       # 拉取失败/流水未出账的重试间隔
FUNDING_INCOME_SYNC_MAX_ATTEMPTS = _i("FUNDING_INCOME_SYNC_MAX_ATTEMPTS", 10)
FUNDING_INCOME_SYNC_MATCH_TOL_S = _f("FUNDING_INCOME_SYNC_MATCH_TOL_S", 900.0)  # 流水与结算点匹配容差（秒）
# 候选排序：最后 1 小时结算收益优先权（Score_1h / 有效现金流时薪 / <=45min Cashflow Boost）
FUNDING_CASHFLOW_RANK_ENABLED = _b("FUNDING_CASHFLOW_RANK_ENABLED", True)
FUNDING_CASHFLOW_SCORE_WINDOW_S = _f("FUNDING_CASHFLOW_SCORE_WINDOW_S", 3600.0)  # TTF<=1h 才计入 Next_Funding_USD
FUNDING_CASHFLOW_BOOST_WINDOW_S = _f("FUNDING_CASHFLOW_BOOST_WINDOW_S", 2700.0)  # 距下次结算 <=45min 权重加成
FUNDING_CASHFLOW_BOOST_MULT = _f("FUNDING_CASHFLOW_BOOST_MULT", 1.35)            # Cashflow Boost 权重乘数
FUNDING_CASHFLOW_MIN_HORIZON_S = _f("FUNDING_CASHFLOW_MIN_HORIZON_S", 60.0)      # 有效持有期下限（秒），防除零/极端放大

# ---------------- 基差收益模型（第一阶段仅数据/分析/展示/审计，不参与开仓/排序/轮换/风控决策） ----------------
BASIS_MODEL_ENABLED = _b("BASIS_MODEL_ENABLED", True)
BASIS_BACKFILL_ENABLED = _b("BASIS_BACKFILL_ENABLED", True)       # 仅在候选/持仓组合上按需拉取公开 1h K 线，不落全市场
BASIS_HISTORY_DAYS = _f("BASIS_HISTORY_DAYS", 30.0)
BASIS_BAR_MIN = _f("BASIS_BAR_MIN", 60.0)
BASIS_CACHE_S = _f("BASIS_CACHE_S", 900.0)                        # 同腿 K 线内存缓存秒数（按需刷新）
BASIS_LIVE_RECORD_INTERVAL_S = _f("BASIS_LIVE_RECORD_INTERVAL_S", 300.0)  # 仅持仓/开仓实时观察留痕间隔
BASIS_BACKFILL_RETRY_S = _f("BASIS_BACKFILL_RETRY_S", 900.0)
BASIS_MIN_STATS_SAMPLES_24H = _i("BASIS_MIN_STATS_SAMPLES_24H", 12)
BASIS_MIN_STATS_SAMPLES_7D = _i("BASIS_MIN_STATS_SAMPLES_7D", 48)
BASIS_MIN_STATS_SAMPLES_30D = _i("BASIS_MIN_STATS_SAMPLES_30D", 120)
BASIS_PRED_MIN_SAMPLES = _i("BASIS_PRED_MIN_SAMPLES", 24)
BASIS_PRED_MIN_COND_SAMPLES = _i("BASIS_PRED_MIN_COND_SAMPLES", 8)
BASIS_VELOCITY_WINDOW_H = _f("BASIS_VELOCITY_WINDOW_H", 1.0)
BASIS_EXPECTED_HORIZON_H = _f("BASIS_EXPECTED_HORIZON_H", 24.0)   # 综合预期收益展示所用期限（1/4/8/12/24h 均保留）
BASIS_HISTORY_DIR = DATA_DIR / "basis_history"

# ---------------- 基差预测收益接入决策（保守模型：可信度折扣 + 有利概率门槛 + 尾部/波动惩罚） ----------------
# 公式（详见 core/basis.py conservative_basis_expected_pnl）：
#   raw = 预测的「从当前/入场到未来窗口末」的基差变化收益 USD（正=有利，负=不利）
#   positive 部分：仅当样本 >= MIN_SAMPLES、可信度分 >= MIN_CRED、有利概率 >= MIN_FAV_PROB 时计入，
#     计入额 = raw * clip(cred_score^CRED_POWER, CRED_FLOOR, 1) * horizon_weight
#   negative 部分：全额计入（负向预期不打折，直接降低预期收益）
#   tail_penalty = TAIL_PENALTY_MULT * adverse_scenario_loss_usd（不利尾部风险惩罚）
#   vol_penalty  = VOL_PENALTY_COEF * qty_base * (std_pct/100) * reference_price_long（波动率惩罚）
#   adjusted = positive(或 negative) - tail_penalty - vol_penalty
# 预测不可用/样本不足/可执行基差不可得 → adjusted 不可用，策略安全退化为原资金费收益模型（基差记 0）。
BASIS_DECISION_ENABLED = _b("BASIS_DECISION_ENABLED", True)
BASIS_DECISION_TOP_N = _i("BASIS_DECISION_TOP_N", 10)            # 每轮按预排序最多为前 N 个资费候选按需计算基差预测
BASIS_DECISION_MIN_SAMPLES = _i("BASIS_DECISION_MIN_SAMPLES", 24)  # 正向加成所需最少历史前瞻样本
BASIS_DECISION_MIN_CREDIBILITY = _s("BASIS_DECISION_MIN_CREDIBILITY", "medium")  # 正向加成最低可信度档：very_low/low/medium/high
BASIS_DECISION_CRED_FLOOR = _f("BASIS_DECISION_CRED_FLOOR", 0.35)  # 正向收益可信度权重下限（0~1）
BASIS_DECISION_CRED_POWER = _f("BASIS_DECISION_CRED_POWER", 1.0)   # 可信度权重指数：weight = cred_score^power
BASIS_DECISION_MIN_FAV_PROB = _f("BASIS_DECISION_MIN_FAV_PROB", 0.55)  # 有利方向发生概率下限，不足则正向加成=0
BASIS_DECISION_TAIL_PENALTY_MULT = _f("BASIS_DECISION_TAIL_PENALTY_MULT", 0.5)  # 不利尾部（压力情景损失）惩罚系数
BASIS_DECISION_VOL_PENALTY_COEF = _f("BASIS_DECISION_VOL_PENALTY_COEF", 0.10)   # 基差波动率（1σ）惩罚系数
BASIS_DECISION_HORIZON_WEIGHTS = _s("BASIS_DECISION_HORIZON_WEIGHTS", "1h:0.4,4h:0.7,8h:0.85,12h:0.95,24h:1.0")  # 各预测周期可靠度权重（正向加成）
BASIS_DECISION_BOOK_LIMIT = _i("BASIS_DECISION_BOOK_LIMIT", 20)   # 按需取盘口深度档数（算可执行基差 VWAP）
BASIS_DECISION_PRICE_MODE = _b("BASIS_DECISION_PRICE_MODE", False)  # [默认关闭] 价差收敛仓是否也叠加基差预测（默认仅资费套利）
# 候选分层/探索预算（总额仍受 TOP_N 限制；探索名额只从资金费 Top N 之外的候选选）
BASIS_DECISION_STRATA_N = _i("BASIS_DECISION_STRATA_N", 2)       # 资金费收益分层覆盖名额
BASIS_DECISION_EXPLORE_N = _i("BASIS_DECISION_EXPLORE_N", 2)     # Top N 之外探索名额
BASIS_DECISION_EXPLORE_ROTATE_S = _f("BASIS_DECISION_EXPLORE_ROTATE_S", 3600.0)
BASIS_DECISION_HISTORY_MIN_SAMPLES = _i("BASIS_DECISION_HISTORY_MIN_SAMPLES", 24)
BASIS_DECISION_BUDGET_S = _f("BASIS_DECISION_BUDGET_S", 8.0)     # 单轮基差富化总时间预算（秒）；超时跳过剩余候选，不影响原资金费候选
BASIS_HTTP_TIMEOUT_S = _f("BASIS_HTTP_TIMEOUT_S", 5.0)           # 基差历史公开K线单次请求超时（秒）
BASIS_HISTORY_RETENTION_DAYS = _f("BASIS_HISTORY_RETENTION_DAYS", 60.0)  # 历史文件保留天数（0=不裁剪）
# 预测周期匹配（时间插值必须先通过历史线性验证）
BASIS_HORIZON_INTERP_ENABLED = _b("BASIS_HORIZON_INTERP_ENABLED", True)
BASIS_HORIZON_INTERP_MIN_SAMPLES = _i("BASIS_HORIZON_INTERP_MIN_SAMPLES", 24)
BASIS_HORIZON_INTERP_RATIO_TOL = _f("BASIS_HORIZON_INTERP_RATIO_TOL", 0.35)
BASIS_HORIZON_INTERP_MIN_CORR = _f("BASIS_HORIZON_INTERP_MIN_CORR", 0.2)
# 持仓基差预测有效期（结合周期/K线更新/轮询频率/历史衰减半衰期计算，不是固定值）
BASIS_PRED_VALID_MIN_S = _f("BASIS_PRED_VALID_MIN_S", 300.0)
BASIS_PRED_VALID_MAX_S = _f("BASIS_PRED_VALID_MAX_S", 7200.0)
BASIS_PRED_VALID_BAR_MULT = _f("BASIS_PRED_VALID_BAR_MULT", 2.0)
BASIS_PRED_VALID_POLL_CYCLES = _f("BASIS_PRED_VALID_POLL_CYCLES", 5.0)
BASIS_PRED_VALID_HORIZON_FRAC = _f("BASIS_PRED_VALID_HORIZON_FRAC", 0.5)
BASIS_PRED_DECAY_FACTOR_FLOOR = _f("BASIS_PRED_DECAY_FACTOR_FLOOR", 0.25)


def dynamic_per_leg_principal(principal_usd: float, fees_usd: float = 0.0) -> float:
    """按中心所可投资本金计算每腿净本金（整 USDT）：M = floor((B - F) / 2)。

    B=97.9、F=0.06 → M=48；B=101、F=0.06 → M=50。余额不足以覆盖分配费用时返回 0。
    """
    b = float(principal_usd or 0.0)
    f = max(0.0, float(fees_usd or 0.0))
    if b - f <= 0:
        return 0.0
    return float(math.floor((b - f) / 2.0 + 1e-9))


def dynamic_per_leg_notional(principal_usd: float, fees_usd: float = 0.0,
                             leverage: float | None = None) -> float:
    """动态每腿名义仓位 = 每腿净本金 M × 实际敞口倍数（默认 5x）。"""
    lev = float(LEVERAGE if leverage is None else leverage)
    return dynamic_per_leg_principal(principal_usd, fees_usd) * max(0.0, lev)


def open_exchange_leverage() -> float:
    """交易所杠杆固定值（6x 硬上限，不再根据余额自动上调）。"""
    return float(min(6.0, max(1.0, float(EXCHANGE_LEVERAGE or 6.0))))


def per_leg_notional_usd() -> float:
    """无实盘余额/旧调用点 fallback：按 CAPITAL_USD 动态口径（默认 100 → 250U）；不再做固定名义取整。"""
    return dynamic_per_leg_notional(CAPITAL_USD, 0.0)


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

# ---------------- 单向 Webhook 告警（全部留空=关闭，不建线程、不发请求） ----------------
# 支持通用 JSON Webhook / Telegram Bot / Discord Webhook / 企业微信机器人
ALERT_WEBHOOK_URL = _s("ALERT_WEBHOOK_URL", "")
ALERT_TELEGRAM_BOT_TOKEN = _s("ALERT_TELEGRAM_BOT_TOKEN", "")
ALERT_TELEGRAM_CHAT_ID = _s("ALERT_TELEGRAM_CHAT_ID", "")
ALERT_DISCORD_WEBHOOK_URL = _s("ALERT_DISCORD_WEBHOOK_URL", "")
ALERT_WECOM_WEBHOOK_URL = _s("ALERT_WECOM_WEBHOOK_URL", "")
ALERT_TIMEOUT_S = _f("ALERT_TIMEOUT_S", 5.0)
ALERT_DEDUP_S = _f("ALERT_DEDUP_S", 60.0)

# ---------------- QQ 群机器人通知（官方机器人，经 qq_bridge.py 常驻进程收发） ----------------
# 引擎只写本地 outbox（data/qq_bridge/outbox），qq_bridge.py 负责 token/WebSocket/发消息/命令转发；
# 两者都未配置 AppID/AppSecret 时全部关闭，不影响交易。
QQ_ENABLED = _b("QQ_ENABLED", True)                  # 总开关（还需 AppID+AppSecret 才真正启用）
QQ_APP_ID = _s("QQ_APP_ID", "")
QQ_APP_SECRET = _s("QQ_APP_SECRET", "")              # 凭据：只由 .env 提供，绝不打印/落盘到其他文件
QQ_GROUP_OPENID = _s("QQ_GROUP_OPENID", "")          # 目标群 openid（留空则首个 /bind 的群自动绑定）
QQ_ADMIN_MEMBER_OPENIDS = _list("QQ_ADMIN_MEMBER_OPENIDS", "")  # 允许操作命令的成员 openid（留空则 /bind 绑定首个管理员）
QQ_API_BASE = _s("QQ_API_BASE", "https://api.bot.qq.com")
QQ_WS_URL = _s("QQ_WS_URL", "wss://api.bot.qq.com/websocket/")
QQ_OUTBOX_DIR = Path(_s("QQ_OUTBOX_DIR", str(DATA_DIR / "qq_bridge")))
QQ_ENGINE_HEARTBEAT = Path(_s("QQ_ENGINE_HEARTBEAT", str(DATA_DIR / "state_heartbeat.json")))
QQ_SEND_DELAY_S = _f("QQ_SEND_DELAY_S", 60.0)        # 开/平仓成功提醒延迟（秒）
QQ_REPORT_TZ_OFFSET_H = _f("QQ_REPORT_TZ_OFFSET_H", 8.0)  # 战报时区（北京时间 UTC+8）
QQ_HEARTBEAT_STALE_S = _f("QQ_HEARTBEAT_STALE_S", 180.0)  # 引擎心跳超过该秒数视为离线并告警
QQ_PROACTIVE_QPM = _i("QQ_PROACTIVE_QPM", 25)        # 主动消息每分钟上限（官方未认证 30，留余量）
QQ_MAX_MESSAGE_CHARS = _i("QQ_MAX_MESSAGE_CHARS", 1800)  # 单条消息最大字符数
QQ_BRIDGE_SANDBOX_NOTIFY = _b("QQ_BRIDGE_SANDBOX_NOTIFY", False)  # 模拟盘是否也推 QQ（默认不推，防演示噪音）
QQ_USE_PROXY = _b("QQ_USE_PROXY", False)             # QQ API 默认直连（国内），true 时沿用 PROXY_URL


def qq_report_hours() -> list[int]:
    """战报小时（24 小时制，按 QQ_REPORT_TZ_OFFSET_H 时区；24 等价 0 点）。"""
    out: list[int] = []
    for item in _list("QQ_REPORT_HOURS", "8,16,24"):
        try:
            h = int(float(item)) % 24
        except ValueError:
            continue
        if h not in out:
            out.append(h)
    return sorted(out) or [0, 8, 16]


def qq_configured() -> bool:
    """QQ 机器人是否具备启用条件（不暴露 secret 本身）。"""
    return bool(QQ_ENABLED and QQ_APP_ID and QQ_APP_SECRET)


# ---------------- 模拟盘 / 沙盒（SANDBOX=true 时实时客户端改连模拟盘） ----------------
SANDBOX = _b("SANDBOX", False)
# 沙盒混合行情：交易/账户/持仓走模拟盘，盘口与深度走主网公开只读接口（无需 Key，不下单）
SANDBOX_MAINNET_MARKET_DATA = _b("SANDBOX_MAINNET_MARKET_DATA", True)
SANDBOX_TRADABLE_CACHE_S = _f("SANDBOX_TRADABLE_CACHE_S", 1800.0)      # 模拟盘合约规格校验成功缓存秒数
SANDBOX_UNTRADABLE_CACHE_S = _f("SANDBOX_UNTRADABLE_CACHE_S", 1800.0)  # 模拟盘确定性不支持标的负缓存秒数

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
