# cex-arb-hedge

**定位**：不做全网爬虫。信号来自现成的实时套利雷达（ArtemonTools），本项目负责
**监听信号 → 风控过滤 → 极速双边对冲执行 → 持仓盯市 → 轮换 / 退出（24 小时无人值守）**。

```
信号雷达 (49 家交易所聚合) ──► signals/listener.py ──► core/policy.py ──► executor/atomic_order.py
       公开 JSON 接口            白名单/APR 过滤链       开/持/平/轮换决策      并发 IOC + 1 秒回撤
                                      ▲                      │
                                      └── engine.py 每轮盯市 ─┘（q= 按币查实时双边报价，累计资费）
```

## 已实测结论（2026-12-25，本机 Windows + 代理 127.0.0.1:7890）

| 项 | 结果 |
|---|---|
| `artemontools.com/api/opportunities` | 可直接匿名访问，`mode=funding` / `mode=price` 均返回实时 JSON |
| 单次返回 | 50 条/页，`total` 约 7300 条，`ex=binance,bybit` 可服务端过滤交易所 |
| 服务端过滤 | `f={"apr_min":200}` 生效；`page=N` 可翻页 |
| 极端机会 | BTW 在 bybit(−9.6%/8h) 与 gate(−3.8%/8h) 之间 APR 6300%+ |
| `api/networks_multi`（充提状态） | 匿名调用恒返回 `{"nets":{}}`，**取不到** → 状态记 unknown |
| `arbitron.io` | 纯产品落地页，无公开 JSON 接口，适配器仅留骨架 |

## 目录

```
config/settings.py          所有配置来自 .env（代理、白名单、阈值、风控/轮换参数）
config/console.py           Windows GBK 控制台 UTF-8 兜底
signals/models.py           Leg / Opportunity / PairQuote，费率一律归一化到 8h 基准
signals/sources/artemon.py  ArtemonTools 适配器（信号 + 按币实时双边报价 fetch_pair_quotes）
signals/sources/arbitron.py Arbitron 骨架（需订阅凭证）
signals/listener.py         过滤链 + 表格输出 + 轮询 watch()
core/state.py               仓位/成交/冷却/停机标志落盘 data/state.json（原子写）
core/policy.py              轮换决策：开仓 / 持有 / 优势消失平仓 / 更优机会轮换（纯逻辑可测）
engine.py                   24 小时引擎：信号 → 盯市 → 决策 → 执行 → 落盘（默认 DRY_RUN）
executor/clients/base.py    TradingClient 抽象、InstrumentRules、OrderResult
executor/clients/paper.py   纸面客户端（延迟/滑点/可精确制造拒单、按 symbol 标记价）
executor/clients/binance.py Binance USDⓈ-M 真实下单（MARKET）
executor/clients/bybit.py   Bybit v5 线性永续真实下单（IOC）
executor/clients/pending.py Gate / Bitunix / Bitget 真实客户端（未联调，明确抛错）
executor/atomic_order.py    原子对冲执行器 + 单腿保护网 + 并发平仓 close_position
test_signal_fetch.py        信号抓取验证
test_atomic_hedge.py        执行器五场景自检（含合约乘数 1000 倍，全纸面）
test_engine.py              引擎+轮换七场景自检（合成源+假时钟，全纸面）
```

## 快速开始

```powershell
cd D:\cex-arb-hedge
.\.venv\Scripts\Activate.ps1

# 1) 信号：拉当前最优机会
python test_signal_fetch.py --mode funding --pages 4 --top 12
python test_signal_fetch.py --mode price   --pages 4 --top 10

# 2) 自检（纸面，不联网/不下真单）
python test_atomic_hedge.py     # 执行器：对冲 / 单腿回撤 / 拒单 / 削减 / 乘数
python test_engine.py           # 引擎：开仓→持有→轮换→优势消失平仓→冷却→再开仓

# 3) 24 小时引擎（默认纸面 DRY_RUN，每 60 秒一轮）
python engine.py                          # 常驻；Ctrl+C 保存状态退出
python engine.py --iterations 3 --interval 10   # 只跑 3 轮冒烟
python engine.py --reset-state            # 清空纸面状态重来
python engine.py --clear-halt             # 人工处理完裸仓后解除停机
python engine.py --state data/state_test.json   # 指定状态文件（多实例/测试）

# 4) 仅监听信号（不下单）
python -m signals.listener --mode funding --interval 60 --iterations 0
```

## 过滤链（`signals/listener.py`）

1. 交易所白名单（默认 binance / bitunix / bybit / gate），剔除 `gates`（Gate 现货）等现货腿
2. 单腿 24h 成交额 ≥ `MIN_VOL_USD`
3. 8h 归一化费率差 ≥ `MIN_GAP_8H`，APR ≥ `MIN_APR`
4. 信号时效 ≤ `SIGNAL_MAX_AGE_S`
5. 充提：`locked` 直接丢；`unknown` 默认保留并标 `?`（`REQUIRE_TRANSFER_OK=true` 则丢弃）
6. 盘口价差 |gap| > `SUSPECT_GAP_PCT` → 标记 ⚠「疑似同名不同标的」（INIT 这类假机会就是这么来的）
7. 同币种只留最优一对（`UNIQUE_COIN`）

**费率归一化**：源里 `fr` 是小数（−0.01106 = −1.106%），周期 `fr_h` 可能是 1/2/4/8 小时。
统一 `rate_8h = fr×100×8/fr_h`，年化 `= rate_8h×3×365`。

## 执行器（`executor/atomic_order.py`）

- 两腿用 `threading.Barrier` 对齐后同时发出 IOC 市价单，`ThreadPoolExecutor` 并发
- **放量口径**：默认 `base_qty`——两腿用同一个币本位数量，价格差不会造成净敞口；
  `size_mode="notional"` 才各按美元换算（此时会自动削减不齐部分）
- 状态机：`HEDGED` / `RECOVERED` / `RECOVERED_PARTIAL` / `NAKED` / `NO_FILL` / `REJECTED`
- **单腿保护网**：一腿成交一腿失败 → 立刻对已成交腿发 reduce-only 反向单，
  1 秒内循环直到净敞口为 0；超 `UNWIND_HARD_LIMIT_S` 仍有残余则标记 `NAKED` 告警

实测（纸面客户端，延迟 40/55ms）：空头腿被拒 → **41ms 回撤干净**，净敞口 0。

**合约乘数**：源数据每条腿带 `mult`（如 Bybit `1000TOSHIUSDT` = 1000 个 TOSHI）。
`base_qty` 模式下空头腿数量 = `多头张数 × mult_long / mult_short`，两腿按**币本位**对齐，
净敞口校验、削减、平仓也全部换算成币本位；不在乘数上吃亏。

**并发平仓 `close_position`**：先读两腿实际持仓（不信账本数量），Barrier 同时发
reduce-only 卖多腿 / 买空腿，任一条腿未清零在 `UNWIND_HARD_LIMIT_S` 内补单，
仍有残余 → `CLOSE_NAKED`（引擎随即停机）。

## 24 小时引擎与轮换（`engine.py`）

每轮（默认 60s）做四件事：**拉信号 → 持仓盯市 → 决策 → 执行并落盘**。

### 持仓盯市
对每个已持仓币种调 `GET /api/opportunities?mode=funding&q=COIN`（不带 APR 阈值，
负 APR / 费率翻转的行也能看到），按持仓的**同一对交易所**算实时费率差：
`live_gap_8h = rate(空头腿) − rate(多头腿)`，`live_APR = live_gap_8h × 3 × 365`。
同时用上一轮 gap × 间隔时长累计 `funding_est_usd`（预估实收）。

### 决策规则（`core/policy.py`）

| 情况 | 动作 | 条件 |
|---|---|---|
| 优势消失 | **CLOSE / ROTATE** | `live_APR < EXIT_MIN_APR`（默认 60%）**连续** `EXIT_CONFIRM_CYCLES`（默认 2）轮；有合格候选直接换（ROTATE），否则平仓 |
| 更优机会 | **ROTATE** | 持仓满 `MIN_HOLD_MIN`（默认 15 分钟）后，`gain > cost × ROTATE_COST_MULT` |
| 空仓位 | **OPEN** | 仍有仓位名额（`MAX_POSITIONS`）且当日开仓 < `MAX_OPENS_PER_DAY` |
| 其余 | **HOLD** | 继续持有吃资费 |

轮换经济性（两边都按 % of notional，持有期 `H = ROTATE_HORIZON_H` 默认 24h）：

```
gain = (cand.gap_8h − pos.live_gap_8h) × H / 8
cost = exit_cost(pos) + entry_cost(cand)
exit_cost  = (fee_long + fee_short)/100 + 2×slippage_bps/100
entry_cost = (fee_long + fee_short)/100 + 2×slippage_bps/100 + max(0, −price_gap_pct)
如果 gain > cost × 1.5 → 平旧开新；否则继续持有
```

**候选资格**（任一不满足就不开新仓/不换过去）：通过 listener 过滤链；非「疑似同名不同标的」；
非当前持仓币种；不在冷却期；`gap_8h × H / 8 > entry_cost`（持有期内赚不回开仓成本，比如
APR 很高但入场价差 −1.5% 的，直接排除）。

### 风控闸
- **最少持有期** `MIN_HOLD_MIN`：期内不因「更优机会」轮换，但仍响应「优势消失」
- **平仓冷却** `COOLDOWN_MIN`（默认 30min）：同币平仓后不会立刻被接回；开仓失败冷却 `OPEN_FAIL_COOLDOWN_MIN`（5min）
- **单日开仓上限** `MAX_OPENS_PER_DAY`（默认 12，轮换开新仓也计数）
- **裸仓即停机**：开仓出现 `NAKED` 或平仓出现 `CLOSE_NAKED` → `state.halted=true` 落盘，
  引擎拒绝任何后续交易，人工处理后 `python engine.py --clear-halt` 才恢复
- **先平后开**：ROTATE 只有旧仓 `CLOSED` 才开新仓；平仓失败（CLOSE_NAKED）不会开新仓

### 状态落盘 `data/state.json`
`positions`（含 `qty_long/qty_short` 两腿原生张数与币本位 `qty`）、`trades`（每笔平仓记录：
持有分钟、入场/实时 gap、价差盈亏、手续费、预估资费、平仓原因）、`cooldowns`、`daily`
（当日开仓/平仓/轮换计数）、`halted`。每执行一个动作立即原子写；重启后自动恢复持仓继续盯市。
运行日志追加写 `logs/engine_YYYYMMDD.log`（UTF-8）。

### 引擎相关配置（`.env`）
```
PAGES=1                    # 每轮信号拉取页数
MAX_POSITIONS=1            # 同时持有仓位上限
EXIT_MIN_APR=60            # 实时 APR 低于此值算优势消失
EXIT_CONFIRM_CYCLES=2      # 连续 N 轮才确认
ROTATE_HORIZON_H=24        # 轮换成本摊销持有期（小时）
ROTATE_COST_MULT=1.5       # 切换成本安全倍数
MIN_HOLD_MIN=15            # 最短持有分钟
COOLDOWN_MIN=30            # 平仓后同币冷却分钟
OPEN_FAIL_COOLDOWN_MIN=5   # 开仓失败冷却分钟
MAX_OPENS_PER_DAY=12       # 单日开仓上限
SLIPPAGE_BPS=2             # 成本估算单腿滑点
```

## 安全默认

- `DRY_RUN=true`：所有交易所都装配 `PaperClient`，不会发出任何真实委托
- 真实下单客户端只有 Binance / Bybit 写完（`live_tested=False`），首次务必 $20 级别试单
- Gate 张数换算、Bitunix 签名未联调 → 明确抛 `LiveClientUnavailable`，不装作能下线
- 密钥只从 `.env` 读，`.env` 已在 `.gitignore`

## 待办

- [x] 把 `listener` 的信号接到 `AtomicHedgeExecutor` 的自动触发（冷却、单日次数上限、24h 轮换引擎）
- [ ] 充提状态：`networks_multi` 匿名无数据，需要带账号 cookie，或改用各所 `deposit/withdraw` 公开配置接口
- [ ] Gate / Bitunix 下单客户端联调（协议要点见 `clients/pending.py` 注释）；Binance / Bybit 首次上真钱前用小额试单
- [ ] 仓位与保证金监控、资金费**实收**对账（当前 `funding_est_usd` 是按费率差×时间的预估，不是交易所账单）
- [ ] 实盘接入前的对账：启动时用交易所实际持仓与 `state.json` 比对（当前假设账本与交易所一致）
- [ ] 价格模式（`mode=price`）的轮换与执行（目前引擎只跑 funding 模式）
