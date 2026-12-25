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
core/funding.py             直连白名单划转状态机（期货→现货→提现→到账→现货→期货；防重复提现/持久化）
engine.py                   24 小时引擎：信号 → 盯市 → 决策 → 执行 → 落盘（默认 DRY_RUN）
executor/clients/base.py    TradingClient 抽象（下单/余额/费率/杠杆/盘口/风控快照/划转）、InstrumentRules、OrderResult
executor/clients/paper.py   纸面客户端（延迟/滑点/拒单/限价 IOC/余额/杠杆/盘口，可精确制造单腿失败；含划转模拟）
executor/clients/binance.py Binance USDⓈ-M 真实客户端（市价/限价 IOC、余额、费率档、杠杆、持仓风控）
executor/clients/bybit.py   Bybit v5 线性永续真实客户端（同上）
executor/clients/gate.py    Gate USDT 永续真实客户端（同上，HMAC_SHA512）
executor/clients/bitget.py  Bitget USDT-FUTURES 真实客户端（同上，需 passphrase）
executor/clients/okx.py     OKX SWAP 真实客户端（同上，需 passphrase）
executor/clients/pending.py Bitunix 占位（未联调，明确抛错）
executor/atomic_order.py    原子对冲执行器 + 单腿保护网 + 并发平仓 close_position + 分级减仓 close_partial
executor/scale_in.py        分批建仓执行器：拆 N 批两腿 IOC 限价，按累计开仓均价动态决定下一批挂单
test_signal_fetch.py        信号抓取验证
test_atomic_hedge.py        执行器五场景自检（含合约乘数 1000 倍，全纸面）
test_scale_in.py            分批建仓八场景自检（全成/乘数/收紧/破下限停手/单腿回撤/不齐削减/无成交/拒单）
test_engine.py              引擎+轮换九场景自检（含开仓前检查与实时费率档，合成源+假时钟，全纸面）
test_delever.py             强平预防自检（分级减仓/直连划转/防重复提现/恢复门控/失败与状态不明）
testnet_probe.py            模拟盘联调探针（只打各所 testnet/demo：只读检查 + 可选最小下单往返）
```

## 快速开始

```powershell
cd D:\cex-arb-hedge
.\.venv\Scripts\Activate.ps1

# 1) 信号：拉当前最优机会
python test_signal_fetch.py --mode funding --pages 4 --top 12
python test_signal_fetch.py --mode price   --pages 4 --top 10

# 2) 自检（纸面，不联网/不下真单）
python test_atomic_hedge.py     # 市价原子执行器：对冲 / 单腿回撤 / 拒单 / 削减 / 乘数
python test_scale_in.py         # 分批建仓执行器：限价分批 / 动态挂单 / 破下限停手 / 单腿回撤
python test_engine.py           # 引擎：开仓→持有→轮换→平仓→冷却→再开仓 + 开仓前检查 + 实时费率档
python test_delever.py          # 强平预防：分级减仓 / 直连划转状态机 / 防重复提现 / 恢复门控

# 2.5) 模拟盘联调（先在 .env 填 *_SANDBOX_API_* 模拟盘密钥；只打模拟盘，不碰实盘）
python testnet_probe.py                 # 只读：连通 / 合约规格 / 盘口 / 余额 / 费率档 / 设杠杆
python testnet_probe.py --order         # 追加：最小数量 IOC 限价开仓 → reduce-only 市价平仓
python testnet_probe.py --exchanges bybit,okx --order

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

1. 交易所白名单（默认 `binance,gate,bybit,bitget,okx`，`.env` 的 `TRADING_EXCHANGES` 可增删），剔除 `gates`（Gate 现货）等现货腿
2. 单腿 24h 成交额 ≥ `MIN_VOL_USD`
3. 资费模式：8h 归一化费率差 ≥ `MIN_GAP_8H`，APR ≥ `MIN_APR`；价差模式：价差 > 0 且 `PRICE_REQUIRE_POSITIVE_FUNDING=true` 时同时要求 8h 资费差 > 0（先于同币去重）
4. 信号时效 ≤ `SIGNAL_MAX_AGE_S`
5. 充提：`locked` 直接丢；`unknown` 默认保留并标 `?`（`REQUIRE_TRANSFER_OK=true` 则丢弃）
6. 盘口价差 |gap| > 疑似阈值 → 标记 ⚠「疑似同名不同标的」（资费模式 `SUSPECT_GAP_PCT=2%`；价差模式 `PRICE_SUSPECT_GAP_PCT=10%`）
7. 同模式同币种只留最优一对（`UNIQUE_COIN`）；价差模式按 `价差×PRICE_SPREAD_HAIRCUT + 资费收益` 综合排序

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

## 分批建仓（`executor/scale_in.py`，开仓默认走这里）

不做一笔大单：把每腿目标名义仓位拆成 `ENTRY_BATCHES`（默认 5）个小批，每批两腿用
`threading.Barrier` 对齐后同时发 **IOC 限价单**（买多腿不超过卖一价上浮、卖空腿不低于买一价下浮）：

- **可成交参考**：多头买在 `ask`、空头卖在 `bid`；初始价差 `init = (bid_short − ask_long)/ask_long`
- **让价下限**：`floor = init − ENTRY_SLIP_TOL_PCT`（默认 0.3%）。之后每一批都按「已成交两腿实际累计均价
  + 本批限价」重算合并价差，必须仍 ≥ `floor`；均价贴近下限或盘口收窄时，让价档自动收紧
  （单腿单批最多让 `ENTRY_BATCH_TOL_BPS`，默认 10bps），只挂参考价或更优，挂不进就停，不追价
- **两腿对齐**：每批按币本位数量对齐（自动处理 `mult` 合约乘数）；两腿成交不齐时**只回撤多出来的部分**
  （reduce-only 市价，循环到 `UNWIND_HARD_LIMIT_S`），不碰之前批次已建好的对冲仓
- **单腿成交**：一腿成交一腿失败/未成 → 立刻回撤已成交腿，回撤干净且无仓位 → `RECOVERED`，停止后续批次
- **状态**：全成或部分成 → `HEDGED`（按实际成交记录 `filled_batches`、均价、合并价差）；
  全部没成交 → `NO_FILL`；回撤失败仍有净敞口 → `NAKED`（引擎停机）
- 单批失败重试 `ENTRY_BATCH_RETRIES` 次（间隔 `ENTRY_BATCH_PAUSE_S`），仍不成交/参考价差破下限就停手，
  已成交部分保留为对冲仓位（`HEDGED` 部分成交）

## 24 小时引擎与轮换（`engine.py`）

每轮（默认 60s）做这些事：**拉信号（资费+价差双模式） → 刷新实时费率档 → 持仓盯市 → 决策 → 执行并落盘**。

### 开仓前检查 `_preflight`（开仓第一动作）
1. **接口连通**：两腿客户端 `ping()` 都通
2. **余额**：两边 `available_usd()` ≥ 本腿保证金 `每腿名义/LEVERAGE × (1+MARGIN_BUFFER_PCT/100)`；
   不足 → 直接拦截并提示「需划转」（不发出任何订单，该币冷却；自动余额调拨未接入，分级减仓后的盈利腿直连划转补保证金见下文）
3. **杠杆**：两腿 `set_leverage(symbol, LEVERAGE)`（默认 5x）

### 实时费率档 `_refresh_fees`
每 `FEE_REFRESH_S`（默认 1800s）从各所接口查真实 taker 费率（`fee_bps`，缓存）并同步给
listener/policy：Binance `/fapi/v1/commissionRate`、Bybit `/v5/account/fee-rate`、
Gate `/futures/usdt/fee`、Bitget `/mix/account/trade-fee`、OKX `/account/trade-fee`；
查询失败则保留 `.env` 里的 `FEE_BPS_*` 配置值。

### 仓位规模与杠杆
`每腿名义 = CAPITAL_USD / 2 × LEVERAGE`（默认 100U / 2 × 5x = **$250/腿**，两边各 ≈50U 保证金）；
`ORDER_SIZE_USD > 0` 时改为显式指定每腿名义。

### 持仓盯市
对每个已持仓币种拉实时报价，按持仓的**同一对交易所**算实时费率差：
`live_gap_8h = rate(空头腿) − rate(多头腿)`，`live_APR = live_gap_8h × 3 × 365`。
同时刷新：两腿 8h 归一化费率、**平均每小时资费净收益** `funding_hourly_usd`、
最近一次资费触发的净现金流 `next_funding_income_usd`、价差仓的剩余价差面值 `last_spread_profit_usd`；
下一笔结算时间前进时记录该腿已完成结算（`last_settlement_*_ts`）。
并用上一轮 gap × 间隔时长累计 `funding_est_usd`（预估实收）。

### 决策规则（`core/policy.py`）

| 情况 | 动作 | 条件 |
|---|---|---|
| 资费仓优势消失 | **CLOSE / ROTATE** | `live_APR < EXIT_MIN_APR`（默认 60%）**连续** `EXIT_CONFIRM_CYCLES` 轮；有合格资费候选直接换，否则平仓 |
| 资费仓更优机会 | **ROTATE** | 两腿都完成结算 + 满 `MIN_HOLD_MIN` 后，市场最优候选的**净时薪** `> 当前时薪`（`（空费率8h−多费率8h）/100×名义/8`，自动兼容 1h/4h/8h 混合周期） |
| 价差仓资费消失 | **HOLD / CLOSE / ROTATE** | `gap_8h ≤ 0`（或低于 `PRICE_EXIT_MIN_APR`）连续 `PRICE_EXIT_CONFIRM_CYCLES` 轮确认后退出；有合格资费候选则换 |
| 价差仓价差收窄 | **HOLD / ROTATE** | `剩余价差收敛面值 × PRICE_SPREAD_HAIRCUT + 下一笔资费触发` **严格小于**市场最优资费套利净期望 USD 时，平价差仓转做套利；否则继续持有 |
| 空仓位 | **OPEN** | 仍有仓位名额（`MAX_POSITIONS`）且当日开仓 < `MAX_OPENS_PER_DAY`，在资费/价差候选中开净期望最优者 |
| 其余 | **HOLD** | 继续持有 |

- **价差仓入场门槛**：价差 > 0；必须正资费（`gap_8h > 0` 且下一笔资费触发不是净扣钱）；`价差×折算 + 持有期资费 − 往返成本 > 0`。
- **价差估值**：不是彩票也不是保底面值；正向资费是底仓收入，价差收敛按 `PRICE_SPREAD_HAIRCUT`（默认 0.5，0~1 可调，1=按面值）保守折算，入场排序和持有/切换比较使用同一口径。
- **资费候选净时薪** = 候选 `H=ROTATE_HORIZON_H` 净期望（已扣完整开+平 4 笔 taker/滑点/价差）÷ `H`；仅当大于当前时薪才换仓。
- **候选资格**：通过 listener 过滤链；非「疑似同名不同标的」；非当前持仓币种；不在冷却期；`expected_net_pct > 0`。

### 强平预防：分级减仓 + 直连白名单划转 + 恢复

5 秒持仓巡检除原有告警/紧急全平外，默认启用分级强平预防（只作用于真实持仓；纸面客户端同样可模拟完整流程）：

1. **触发**：每腿强平缓冲消耗 `= (1 − 当前强平距离 / 初始强平距离) × 100%`；首次巡检拿到有效强平价时记录基线，任一腿消耗 ≥ `DELEVER_TRIGGER_CONSUMED_PCT`（默认 30%）触发。
2. **双腿同步减仓**：`close_partial` 对两腿同时发 reduce-only 单，按**当前剩余仓位的币数**减 `DELEVER_CLOSE_PCT`（默认 30%），跨合约乘数仍按币数对齐；优先贴盘口 IOC 限价，未成交/限价失败转市价兜底。两腿成交不齐 → 记 `PARTIAL_NAKED` 并立即全平残余；限价+市价都失败 → 保留原仓，按 `DELEVER_RETRY_S` 重试。每成功减仓一次重置强平基线并记录 `partial_delever` 成交；累计到 `DELEVER_MAX_STEPS`（默认 3）后风险仍恶化 → 紧急全平剩余仓位。
3. **盈利腿直连划转补保证金**：按双腿净利 `价差盈亏 − 平仓费 − 分摊入场费` 判断，仅当一腿净盈利、另一腿净亏损时从盈利腿交易所提现到亏损腿交易所（不走币安中转）；低于最低提现额/不够手续费 → 创建 `SKIPPED` 任务，不强行划转。路径：盈利腿 `期货→现货→提现(TRANSFER_NETWORK)→目标所现货→期货`。各所充值地址填 `TRANSFER_ADDRESS_*`（白名单地址）；`TRANSFER_MEMO_*` 仅 memo/tag 网络需要。
4. **异步状态机**：`core/funding.py` 的 `FundingRouter` 状态为 `CREATED → FUTURES_TO_SPOT → WITHDRAW_PENDING / WITHDRAW_DONE → DEPOSIT_CREDITED → COMPLETED`（终止态 `FAILED / SKIPPED`），任务与事件持久化在 `data/state.json` 的 `transfers`，由每次 5 秒巡检异步推进，不阻塞风控。提现提交前先落盘 `withdraw_inflight`；进程中断或提现抛异常 → 标记 `FAILED + ambiguous`（结果不明，禁止自动重试/重复提现）；明确失败尝试把资金原路划回期货；pending 状态查询失败保持 pending。存在 `ambiguous` 或已提交后失败的任务时，禁止再创建新提现、禁止自动恢复，并暂停常规调仓策略，需人工核对；风控减仓/紧急全平仍照常执行。
5. **风险稳定后恢复**：减仓后标记 `delever_active`；仅当该仓位所有划转任务 `COMPLETED`、当前强平缓冲消耗 ≤ `DELEVER_RESTORE_MAX_CONSUMED_PCT`（默认 15%）、且自最后一次减仓/到账起连续稳定 `DELEVER_RESTORE_STABLE_S`（默认 120s）后，按原目标美元名义（默认每腿约 250U、5x 下保证金约 50U）和可用保证金恢复；恢复单子贴盘口 IOC 限价（`DELEVER_RESTORE_BATCHES` 批），保持两腿币数一致，按加权方式更新入场价/入场费/数量并重置强平基线。恢复未成交或不足最小金额 `DELEVER_RESTORE_MIN_USD` 时保留减仓状态，按 `DELEVER_RESTORE_RETRY_S` 节流重试；若剩余名义已回到原目标则不再加仓，直接完成恢复状态。`FAILED / SKIPPED` 任务会阻止自动恢复，不强行补仓；恢复过程出现裸仓同样停机。
6. **实盘说明**：当前纸面客户端完整模拟划转/提现/到账；真实客户端的划转/提现方法默认返回安全失败，待正式 API Key 开通「内部划转 + 提现」权限并绑定 IP 白名单、配置 `TRANSFER_ADDRESS_*` 后再接入。

### 风控闸
- **最少持有期** `MIN_HOLD_MIN`：期内不因「更优机会」轮换，但仍响应「优势消失」
- **数据异常不永久停机**：仓位巡检连续取不到完整数据达 `MONITOR_STALE_PAUSE_CYCLES` 轮 → 自动暂停交易决策（不盲目平仓、不置 `halted`）；数据恢复后自动继续。真正 `HALT` 只留给裸仓/两腿归零等账本异常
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
TRADING_EXCHANGES=binance,gate,bybit,bitget,okx   # 白名单（支持 binance/bybit/gate/bitget/okx）
CAPITAL_USD=100            # 总本金（USDT），两边交易所均分
LEVERAGE=5                 # 杠杆：每腿名义 = 本金/2 × 杠杆
ORDER_SIZE_USD=0           # >0 时覆盖每腿名义仓位
MARGIN_BUFFER_PCT=0        # 开仓前余额缓冲要求（%）
FEE_REFRESH_S=1800         # 实时费率档刷新间隔（秒）
ENTRY_BATCHES=5            # 分几批建仓
ENTRY_SLIP_TOL_PCT=0.3     # 合并均价价差最多比初始参考差多少（%）
ENTRY_BATCH_TOL_BPS=10     # 单批单腿限价最多让多少（bps）
ENTRY_BATCH_RETRIES=2      # 单批挂不进重试次数
ENTRY_BATCH_PAUSE_S=0.2    # 批次/重试间隔（秒）
PAGES=1                    # 每轮信号拉取页数
MAX_POSITIONS=1            # 同时持有仓位上限
EXIT_MIN_APR=60            # 实时 APR 低于此值算优势消失
EXIT_CONFIRM_CYCLES=2      # 连续 N 轮才确认
ROTATE_HORIZON_H=24        # 成本摊销/时薪比较持有期（小时）
MIN_HOLD_MIN=15            # 最短持有分钟
COOLDOWN_MIN=30            # 平仓后同币冷却分钟
OPEN_FAIL_COOLDOWN_MIN=5   # 开仓失败冷却分钟
MAX_OPENS_PER_DAY=12       # 单日开仓上限
SLIPPAGE_BPS=2             # 成本估算单腿滑点
MAX_LEG_SPREAD_PCT=2.0     # 单腿盘口价差上限（%），超过拒开；0=不限
PRICE_REQUIRE_POSITIVE_FUNDING=true   # 价差仓必须同时吃正资费
PRICE_SUSPECT_GAP_PCT=10.0 # 价差模式疑似同名阈值（%）
PRICE_SPREAD_HAIRCUT=0.5   # 价差收敛折算系数（0~1，1=面值）
PRICE_EXIT_MIN_APR=0       # 价差仓资费低于此 APR 视为消失（0=仅要求正）
PRICE_EXIT_CONFIRM_CYCLES=2
MONITOR_STALE_WARN_CYCLES=3
MONITOR_STALE_PAUSE_CYCLES=12  # 连续取不到完整持仓/标记价 → 自动暂停决策，恢复自动继续
DELEVER_ENABLED=true
DELEVER_TRIGGER_CONSUMED_PCT=30   # 单腿强平缓冲消耗≥此值 → 双腿减仓
DELEVER_CLOSE_PCT=30              # 每次减当前剩余仓位的百分比
DELEVER_MAX_STEPS=3               # 最多连续减仓次数，仍恶化则紧急全平
DELEVER_RETRY_S=10                # 减仓未成交重试间隔（秒）
DELEVER_RESTORE_ENABLED=true
DELEVER_RESTORE_MAX_CONSUMED_PCT=15  # 风险消耗回落到此值内才考虑恢复
DELEVER_RESTORE_STABLE_S=120      # 到账后需连续稳定观察（秒）
DELEVER_RESTORE_RETRY_S=30
DELEVER_RESTORE_MIN_USD=1
DELEVER_RESTORE_BATCHES=1
TRANSFER_ENABLED=true
TRANSFER_NETWORK=TRC20
TRANSFER_MIN_WITHDRAW_USDT=1
TRANSFER_FEE_USDT=0.5
# 直连提现充值地址（白名单）按目标交易所填：
# TRANSFER_ADDRESS_BINANCE / _BYBIT / _GATE / _BITGET / _OKX；部分网络另填 TRANSFER_MEMO_*
```

## 模拟盘联调（先模拟、后实盘）

五家客户端都支持模拟盘：`SANDBOX=true` 时引擎实时客户端改连各所模拟盘；
`testnet_probe.py` 则强制走模拟盘（用 `*_SANDBOX_API_*` 密钥，与实盘密钥完全分开、不互相回退）。

| 交易所 | 默认模拟盘地址 | 模拟盘密钥怎么来 |
|---|---|---|
| Binance | `https://demo-fapi.binance.com`（旧测试网可设 `BINANCE_SANDBOX_BASE=https://testnet.binancefuture.com`） | 主站切「模拟交易 / Demo Trading」→ API 管理 → 创建模拟盘 API Key |
| Bybit | `https://api-demo.bybit.com`（测试网可设 `BYBIT_SANDBOX_BASE=https://api-testnet.bybit.com`） | 主账号切「Demo Trading」→ 头像 → API → 创建（独立 demo UID） |
| Gate | `https://api-testnet.gateapi.io` | 在 Gate 测试网 / 模拟盘环境创建 testnet API Key |
| Bitget | 同主域名，客户端自动加请求头 `paptrading: 1` | 切模拟盘 → 个人中心 → API Key 管理 → 创建模拟盘 API Key（含 passphrase） |
| OKX | 同主域名，客户端自动加请求头 `x-simulated-trading: 1` | 切模拟交易 → 个人中心 → 创建模拟 API Key（含 passphrase） |

`testnet_probe.py` 每个交易所依次检查：`ping` → `instrument`（步长/最小量/最小名义/乘数）→ 盘口 →
可用余额 → 实时 taker 费率档 → `set_leverage`；加 `--order` 后额外做模拟下单往返：
非交叉 IOC 限价（应不成交即撤）→ 交叉 IOC 限价买入（最小合法数量，≥25U 名义）→ 查持仓 →
`reduce-only` 市价平仓 → 再查持仓必须为 0。任何一步失败都会打印交易接口原始返回。

只读检查 -> 下单往返都通过后，才把实盘密钥填到 `BINANCE_API_KEY` 等普通变量，并把 `SANDBOX=false`、`DRY_RUN=false`。

## 安全默认

- `DRY_RUN=true`：所有交易所都装配 `PaperClient`，不会发出任何真实委托
- 真实下单客户端已实现 Binance / Bybit / Gate / Bitget / OKX 五家（均 `live_tested=False`，
  尚未用真实密钥联调）；先跑 `testnet_probe.py` 模拟盘联调，再考虑实盘小额；Bitunix 仍为占位
- `SANDBOX=true` 时走模拟盘（`SANDBOX_*` 密钥 + 模拟盘地址/请求头），不碰真钱
- 划转/提现在纸面客户端完整模拟；真实客户端的划转/提现方法默认安全失败，正式接入前不会发出真实提现
- 密钥只从 `.env` 读，`.env` 已在 `.gitignore`

## 待办

- [x] 把 `listener` 的信号接到 `AtomicHedgeExecutor` 的自动触发（冷却、单日次数上限、24h 轮换引擎）
- [x] 五家 CEX（binance/gate/bybit/bitget/okx）客户端、实时费率档、开仓前检查（连通/余额/杠杆）
- [x] 分批建仓（IOC 限价、按累计均价动态挂单、单腿/不齐即时回撤）
- [ ] 第一次实盘前：填 `*_SANDBOX_API_*` → `python testnet_probe.py --order` 五家逐家通过 →（可选）`SANDBOX=true` 跑引擎模拟盘联动 → 再切实盘密钥 + 小额试单
- [x] 强平预防：分级减仓 + 盈利腿直连白名单划转补保证金 + 风险稳定后恢复（纸面闭环，含防重复提现/状态不明保护）
- [ ] 实盘直连划转 API：正式 Key 开通内部划转 + 提现权限并绑 IP 白名单后接入，配置 `TRANSFER_ADDRESS_*` 白名单地址并做小额实测
- [ ] 仓位与保证金监控 `position_risk`、资金费**实收**对账（当前 `funding_est_usd` 是按费率差×时间的预估）
- [ ] 充提状态 / Tier A/B 方案：`listener` 目前仍把 `transfer=="locked"` 直接丢弃，待按确认后的规则改为分级/标注
- [x] 价格模式（`mode=price`）的轮换与执行（与资费模式统一轮询；仅正资费入场，持有/切换按折算价差+下一笔资费比较）
- [x] 退出规则增强：优势消失、价差仓资费消失、剩余价差折算+下一笔资费 vs 市场最优套利、资费仓结算后净时薪对比
- [ ] 进一步退出规则：移动止盈、独立时间止损（当前已有极端价差/浮亏/强平距离紧急风控）
- [ ] 实盘接入前的对账：启动时用交易所实际持仓与 `state.json` 比对（当前假设账本与交易所一致）
