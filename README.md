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
core/maintenance.py         启动强制对账、收益腿 TTF 保护、结算窗口、5 秒持仓巡检与分级风控
core/alerts.py              单向 Webhook 告警（通用/Telegram/Discord/企业微信；未配置关闭、异步去重、脱敏日志）
engine.py                   24 小时引擎：信号 → 盯市 → 决策 → 执行 → 落盘（默认 DRY_RUN）
executor/clients/base.py    TradingClient 抽象（幂等单号/结果不明判定/下单与查询超时/持仓/盘口/划转）、InstrumentRules、OrderResult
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
test_maintenance.py         维护自检（结算窗口、启动对账、收益腿 TTF、持仓巡检等）
test_optimizations.py       本轮优化自检（实时复验/深度、强对账、幂等单号/结果不明、单向告警、TTF，全离线）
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
python test_maintenance.py      # 维护：结算窗口 / 启动对账 / 收益腿 TTF / 巡检
python test_optimizations.py    # 本轮优化：实时复验与深度 / 启动强对账 / 幂等与结果不明 / 告警 / TTF

# 2.5) 模拟盘联调（先在 .env 填 *_SANDBOX_API_* 模拟盘密钥；只打模拟盘，不碰实盘）
python testnet_probe.py                 # 只读：连通 / 合约规格 / 盘口 / 余额 / 费率档 / 设杠杆
python testnet_probe.py --order         # 追加：最小数量 IOC 限价开仓 → reduce-only 市价平仓
python testnet_probe.py --exchanges bybit,okx --order

# 3) 24 小时引擎（默认纸面 DRY_RUN，每 60 秒一轮）
python engine.py                          # 常驻；Ctrl+C 保存状态退出
python engine.py --iterations 3 --interval 10   # 只跑 3 轮冒烟
python engine.py --reset-state            # 清空纸面状态重来
python engine.py --clear-halt             # 人工处理完裸仓/对账问题后解除停机
python engine.py --reconcile              # 仅核对账本与交易所实际持仓并退出（0=一致，2=不一致/查询失败；不改账本/仓位）
python engine.py --state data/state_test.json   # 指定状态文件（多实例/测试）

# 4) 仅监听信号（不下单）
python -m signals.listener --mode funding --interval 60 --iterations 0
```

## 过滤链（`signals/listener.py`）

1. 交易所白名单（默认 `binance,gate,bybit,bitget,okx`，`.env` 的 `TRADING_EXCHANGES` 可增删），剔除 `gates`（Gate 现货）等现货腿
2. 单腿 24h 成交额 ≥ `MIN_VOL_USD`
3. 资费模式：8h 归一化费率差 ≥ `MIN_GAP_8H`，APR ≥ `MIN_APR`；价差模式：只要求价差 > 0，负资费不直接拒绝（两腿合计资费作为正/负项计入年化净收益，由策略与资费仓比较；仅 `PRICE_REQUIRE_POSITIVE_FUNDING=true` 时恢复旧的正资费硬门槛，且先于同币去重）
4. 信号时效 ≤ `SIGNAL_MAX_AGE_S`
5. 充提：`locked` 直接丢；`unknown` 默认保留并标 `?`（`REQUIRE_TRANSFER_OK=true` 则丢弃）
6. 盘口价差 |gap| > 疑似阈值 → 标记 ⚠「疑似同名不同标的」（资费模式 `SUSPECT_GAP_PCT=2%`；价差模式 `PRICE_SUSPECT_GAP_PCT=10%`）
7. 同模式同币种只留最优一对（`UNIQUE_COIN`）；价差模式严格按接口原始价差降序去重/排序（价差最大优先，保留接口排名第一的配对），年化比较交给策略统一处理
8. 可选负基差初筛：`MAX_ENTRY_COST_PCT > 0` 时仅丢弃负价差幅度超过该值的候选（默认 `0` 不启用）；它只是风险初筛，不会把价差扣进成本或净期望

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
- **绝对保本下限（仅价差仓）**：价差仓开仓前策略按候选算出 `min_entry_spread_pct`（按实时成本/资金费收益反推），
  执行器在发任何单之前检查 `init_spread > 保本下限 + 1e-9`，否则直接 `REJECTED`；实际让价底线取
  `max(init − 容忍, 绝对保本下限)`，不会为了成交把价差让到亏钱。资费仓基差不计入交易成本、不设绝对价差保本下限
  （执行器传 `None`），只保留相对让价底线 `init − ENTRY_SLIP_TOL_PCT` 防止成交价明显偏离初始盘口
- **两腿对齐**：每批按币本位数量对齐（自动处理 `mult` 合约乘数）；两腿成交不齐时**只回撤多出来的部分**
  （reduce-only 市价，循环到 `UNWIND_HARD_LIMIT_S`），不碰之前批次已建好的对冲仓
- **单腿成交**：一腿成交一腿失败/未成 → 立刻回撤已成交腿，回撤干净且无仓位 → `RECOVERED`，停止后续批次
- **幂等单号与结果不明**：每批每腿生成唯一 `client_order_id` 传给交易所（防超时重发造成双倍成交）；
  下单超时/断连/5xx/非 JSON 等无法确认是否成交的情况标记 `uncertain=True`，**停止后续批次、不重试、
  不回撤**，报告 `UNCERTAIN` 并交给引擎停机、人工核对；只有明确拒单或未成交才按原逻辑重试/回撤
- **状态**：全成或部分成 → `HEDGED`（按实际成交记录 `filled_batches`、均价、合并价差）；
  全部没成交 → `NO_FILL`；回撤失败仍有净敞口 → `NAKED`（引擎停机）；下单结果不明 → `UNCERTAIN`
  （`protected=True`，禁止自动重试/回撤，引擎停机）
- 单批失败重试 `ENTRY_BATCH_RETRIES` 次（间隔 `ENTRY_BATCH_PAUSE_S`），仍不成交/参考价差破下限就停手，
  已成交部分保留为对冲仓位（`HEDGED` 部分成交）；`UNCERTAIN` 不进入重试

## 下单幂等、超时与结果不明（五所客户端）

- **幂等单号**：每批每腿在下单前生成唯一 `client_order_id`（`make_client_order_id`：标签 + 毫秒十六进制 + 随机串，
  字母数字且 ≤24 字符），并随下单请求发给交易所；同一批同一腿重试也不会重复生成（实际 `UNCERTAIN` 禁止重试）

| 交易所 | 字段 | 备注 |
|---|---|---|
| Binance | `newClientOrderId` | 市价/限价 IOC 均带 |
| Bybit | `orderLinkId` | 市价/限价 IOC 均带 |
| Gate | `text` | 以 `t-` 开头并截断到 28 字符 |
| Bitget | `clientOid` | 市价/限价 IOC 均带 |
| OKX | `clOrdId` | 市价/限价 IOC 均带 |
| 纸面 | `client_order_id` | `OrderResult` 同样回填，测试不联网 |

- **超时分离**：`QUERY_TIMEOUT_S`（默认 10s）用于客户端通用/查询请求（余额、盘口、持仓、下单后回查详情）；
  `ORDER_TIMEOUT_S`（默认 5s）只用于下单 POST，避免下单请求卡在慢查询上。可用 `.env` 调整。
- **结果不明 `uncertain=True`**：下单请求超时/断连、HTTP 5xx、返回非 JSON（如网关错误页），或订单已提交后
  回查详情失败（Bybit/Gate/Bitget/OKX 已知 `order_id` + `client_order_id`）→ 无法确认是否成交，**不自动重试、
  不盲目回撤**。明确 4xx 拒单 / 交易所明确错误码（如 OKX `sCode != 0`）→ `uncertain=False` 的确定失败。
- **上层处理**：分批建仓一旦任一腿结果不明 → 立即停止后续批次（不重试、不回撤），报告 `UNCERTAIN`，
  引擎 `halted=true` 并写明 `下单结果不明（禁止自动重试，需人工对账）`，同时发 CRITICAL 告警。
  人工需到交易所核对实际委托/成交/持仓，修正账本后先跑 `--reconcile` 复核，再 `--clear-halt` 启动。
- **全量持仓/盘口接口**：五所真实客户端均实现 `open_positions()`（汇总带符号净张数，失败返回 `None`）与
  `order_book(symbol, limit)`（返回 `(bids, asks)`，失败/空返回 `None`），供启动对账和开仓前深度检查使用。

## 24 小时引擎与轮换（`engine.py`）

每轮（默认 60s）做这些事：**拉信号（资费+价差双模式） → 刷新实时费率档 → 价差收敛估计（按接口价差降序校验前 `PRICE_CONV_TOP_N` 个候选） → 持仓盯市 → 决策 → 执行并落盘**。

### 启动强制对账（fail-closed，不自动改账本）
每次启动（正常跑引擎或 `--reconcile`）会在建客户端后、打印横幅/做任何交易前，用交易所**实际全量持仓**
核对本地 `state.json`；对账只读，不会自动修改账本或交易所仓位：

- **纸面模式**（全部是 `PaperClient`，`live=False`）：无真实持仓可查，直接跳过并记录「跳过启动对账」
- **实盘/模拟盘**（`SANDBOX=true` 同样走此流程）：逐所调用 `open_positions()` 取带符号原生张数，与账本
  `qty_long/qty_short`（缺失时按 `qty_long_base/qty_mult_long` 换算）逐腿比对；容差
  `max(1e-9, |账本张数| × RECONCILE_TOL_PCT / 100)`（默认 `RECONCILE_TOL_PCT=0.01%`）
- **触发失败的任一情况**：数量不一致、账本有仓但交易所实际为 0、交易所存在账本没有的孤立持仓、
  账本持仓所在交易所缺少真实客户端、持仓查询抛异常、客户端不支持全量查询（返回 `None`）
- **正常启动失败**：`state.halted=true` 落盘并写明问题（`启动对账失败（fail-closed，未自动改账本/仓位）：...`），
  发送 CRITICAL 告警；引擎打印 `[已停机]` 并退出循环，不会进入交易（不会盲目平仓/改账本）
- **`--reconcile` 仅复检**：打印问题清单并退出，一致返回 `0`，不一致/查询失败返回 `2`；不修改
  `state.json` 或交易所仓位，也不清除停机标志
- **人工处理流程**：核对并手动修正 `state.json` 或手动处理孤立持仓（强平/人工平仓/转仓等）→ 再跑
  `python engine.py --reconcile` 必须返回 `0` → 若之前已停机，再 `python engine.py --clear-halt` 启动
  （启动时仍会再对账一次，未解决会再次停机）

### 开仓前检查 `_preflight`（开仓第一动作）
1. **黑名单**：币种命中 `ENTRY_BLACKLIST_COINS` 或任一腿合约命中 `ENTRY_BLACKLIST_SYMBOLS`（大小写不敏感）
   → 直接拒绝；候选列表阶段也会先过滤掉
2. **接口连通**：两腿客户端 `ping()` 都通
3. **实时盘口复验（fail-closed）**：取两腿实时 `best_bid_ask`，按实时盘口算跨腿价差
   `live_spread = (空腿买一 − 多腿卖一) / 多腿卖一 × 100`：
   - 盘口缺失/非法：`ENTRY_REQUIRE_BOOK=true`（默认）直接拒绝；显式设 `false` 才跳过实时复验
   - 原有单腿盘口价差 `MAX_LEG_SPREAD_PCT` 检查照旧
   - **漂移**：信号带 `price_gap_pct` 且 `ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT > 0`（默认 1%）时，
     `|实时价差 − 信号价差|` 超上限 → 拒绝（信号过期/盘口变化）；设为 0 可关闭
   - **实时净期望/保本下限**：策略用实时价差重算 `live_expected`：
     - **资费仓**：基差按「不变」情景记 0、不计入成本，`live_expected` 只由资费收益 − 往返交易成本决定，与价差无关，
       不设价差保本下限，仅要求 `live_expected > 0`；预检日志列出基差三情景（不变 $0 / 收敛至0盈亏 / 顺向盈亏）
     - **价差仓**：按 haircut 折算并用实时价差重算收敛期与净期望，要求 `live_spread > 0` 且
       `live_spread > min_spread + 1e-9`、`live_expected > 0`，否则拒绝
4. **盘口深度 / VWAP 冲击**（`ENTRY_DEPTH_CHECK=true` 默认开启）：分别查两腿前 `ENTRY_DEPTH_LIMIT`（默认 20）档，
   按本腿目标名义换算目标张数，多腿吃卖档、空腿吃买档，逐档累计算成交 VWAP 与相对首档冲击 bps：
   - 查询异常 / 返回空盘口 → fail-closed 拒绝（`ENTRY_DEPTH_CHECK=false` 可关闭整项）
   - 前 N 档深度不足以吃完目标张数 → 拒绝
   - VWAP 冲击 > `ENTRY_MAX_DEPTH_IMPACT_BPS`（默认 50bps）→ 拒绝
5. **余额**：两边 `available_usd()` ≥ 本腿保证金 `每腿名义/LEVERAGE × (1+MARGIN_BUFFER_PCT/100)`；
   不足 → 直接拦截并提示「需划转」（不发出任何订单，该币冷却；自动余额调拨未接入，分级减仓后的盈利腿直连划转补保证金见下文）
6. **杠杆**：两腿 `set_leverage(symbol, LEVERAGE)`（默认 5x）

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
| 资费仓优势消失 | **CLOSE / ROTATE** | 硬退出条件任一成立并连续 `EXIT_CONFIRM_CYCLES` 轮确认：基差资费 `gap_8h ≤ 0`（反转/消失）或 `live_APR < EXIT_MIN_APR`（默认 60%）或未来 `ROTATE_HORIZON_H` 扣平仓成本净收益 `≤ 0`；有合格资费候选直接换，否则平仓 |
| 资费仓更优机会 | **ROTATE** | 两腿都完成结算 + 满 `MIN_HOLD_MIN` 后，市场最优候选（资费/收敛价差统一按年化净收益排序）相对当前仓在同一未来窗口 `ROTATE_HORIZON_H` 的增量净收益（USD）需 `≥ max(ROTATE_MIN_ADVANTAGE_USD, ROTATE_MIN_ADVANTAGE_PCT%×名义)` 才换；旧仓平仓成本在两分支抵消，沉没开仓成本不重复扣 |
| 价差仓资费消失 | **HOLD / CLOSE / ROTATE** | 正资费入场仓：`funding_carry_gone`（`gap_8h ≤ 0`、或低于 `PRICE_EXIT_MIN_APR`、或未来窗口扣平仓成本净收益 `≤ 0`）连续 `PRICE_EXIT_CONFIRM_CYCLES` 轮确认后退出；入场即负资费仓：两腿资费比入场再恶化超过 `PRICE_NEG_CARRY_WORSEN_EXIT_PCT`（默认 1%/8h）并连续确认才退出；有合格资费候选则换 |
| 价差仓价差收窄 | **HOLD / ROTATE** | `剩余价差收敛面值 × PRICE_SPREAD_HAIRCUT + 下一笔资费触发` **严格小于**市场最优资费套利净期望 USD（且增量需超过上述最小优势）时，平价差仓转做套利；否则继续持有 |
| 基差风险告警期间 | **HOLD / 仅允许平仓** | 浮亏 `≤ -HEDGE_BASIS_WARN_PCT` 或滑动窗口内不利扩大速度 `> HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN` → WARN 并禁新开/轮换；正常 CLOSE 与紧急强平不受限，窗口回落后自动恢复（`basis_warn_until` 归零） |
| 空仓位 | **OPEN** | 仍有仓位名额（`MAX_POSITIONS`）且当日开仓 < `MAX_OPENS_PER_DAY` 且无基差风险告警，在资费/收敛价差候选中开年化净收益最优者（且净收益 > 0） |
| 其余 | **HOLD** | 继续持有 |

- **价差候选排名**：价差模式把当期接口价差降序排列的可交易候选（排除疑似同名不同标的、当前持仓/黑名单/冷却；若开启旧硬门槛则再排除负资费）中前 `PRICE_CONV_TOP_N`（默认 10）个送入 4h 收敛校验，按腿 K 线缓存复用；其余候选不做历史计算，收敛模式下未校验候选 fail-closed 不可开仓。
- **4h 收敛模型**：默认取两腿公开 5m K 线最近 `PRICE_CONV_WINDOW_H=4.0` 小时，按 `PRICE_CONV_STEP_MIN=5` 分钟非重叠采样，只统计历史价差 ≥ `max(LEVEL_FLOOR_PCT=0.2%, LEVEL_RATIO=0.5×当前价差)` 的同档样本；预计收敛 `T = 当前价差 / 均速`，`净收益% = 当前价差×PRICE_SPREAD_HAIRCUT + gap_8h×T/8 − 完整往返成本`（两腿合计资费正负均计入：正为加项、负为减项；往返成本 = 开+平 4 笔 taker/滑点，不含基差），`年化% = 净收益% / T × 24 × 365`。
- **fail-closed 门槛**：对齐 K 线 < `PRICE_CONV_MIN_BARS=36`、同档样本 < `PRICE_CONV_MIN_SAMPLES=6`、缩小频率 < `PRICE_CONV_MIN_FREQ_PCT=50%`、均速 ≤ `PRICE_CONV_MIN_SPEED_PCT_H=0`、历史最新价差与信号偏差 > `max(PRICE_CONV_SANITY_TOL_PCT, PRICE_CONV_SANITY_RATIO×信号价差)` 任一不满足即放弃该价差候选，不用未校验假设开仓。4h 比 48h 更贴近“刚扩大的价差是否开始收敛”，样本噪声由上述门槛兜底，窗口可配置。
- **价差与资费统一年化比较**：收敛价差按预计收敛期 `T` 年化；资费套利按 `ROTATE_HORIZON_H` 净期望（资费收益 − 完整开+平 4 笔 taker/滑点；基差按不变记 0，不预扣负价差）年化；空仓开年化净收益最高者。资费仓轮换在共同未来窗口 `ROTATE_HORIZON_H` 内比较 `继续持有净收益` 与 `切换候选净收益` 的增量 USD，并要求超过最小优势。`PRICE_REQUIRE_POSITIVE_FUNDING=false`（默认）下负资费不直接拒绝，仅在净收益/年化不占优时自然落选；设为 `true` 才恢复旧正资费硬门槛。
- **价差估值**：价差收敛按 `PRICE_SPREAD_HAIRCUT`（默认 0.5，0~1 可调，1=按面值）保守折算，入场排序、持有和切换比较使用同一口径；收敛后仍按「剩余价差×折算 + 下一笔资费」对比市场最优资费套利净期望 USD。
- **轮换备选**：首选候选在执行前预检（接口/盘口/深度/余额/杠杆/入场结算窗口）不可执行时，按净时薪从高到低自动尝试后续候选；备选也必须超过同一最小优势（资费仓：共同窗口增量 USD 达标；价差仓：净期望 USD 超过继续持有价值且达最小优势）。全部不可行则保留原仓、绝不先平旧仓；预检失败的候选进入 5 分钟冷却。
- **成本与基差分开核算**：
  - **交易成本** `entry_cost_pct` = 两腿 taker + 滑点（`roundtrip_cost_pct` = 开+平 4 笔 taker/滑点）；基差（入场跨腿价差）**不计入交易成本**，不作为开仓即亏损或已实现成本扣减。
  - **资费仓净期望** `net_horizon_pct` = 资费收益 − 往返交易成本，基差按「不变」情景记 0。负价差资费机会（如 BTW/DIA）不再因负基差被扣成本或被保本价差下限拦住，只按资费净期望/年化参与比较；信号价差漂移、盘口深度、余额、执行器相对让价容忍等风控仍保留。
  - **基差三情景**（预检与建仓日志，未实现）：`不变 $0` / `收敛至0 = 入场价差%×名义`（负价差向 0 收敛产生亏损，如 GALA）/ `顺向 = |入场价差|%×名义`（价差朝有利方向变化带来额外收益）。情景只用于风险展示，不把顺向收益预支进基准期望。
  - **基差浮盈亏** `basis_pnl_pct = 入场价差 − 当前价差`、`basis_pnl_usd = basis_pnl_pct / 100 × 名义`：持仓盯市单列 `基差浮盈亏(相对入场)`（未实现，不计入成本），平仓 `price_pnl_usd` 计入已实现基差/价差；极端基差风控继续独立生效：
    - `HEDGE_BASIS_WARN_PCT`（默认 2.5%）：逆向浮亏告警（期间禁新开/轮换，正常平仓不受限）；
    - `HEDGE_BASIS_STOP_LOSS_PCT`（默认 5%）：极端逆向浮亏 → EMERGENCY 强平；
    - `HEDGE_GAP_EXTREME_PCT`（默认 8%）：价差相对入场极端变动 → EMERGENCY 强平；
    - `HEDGE_BASIS_RISK_ENABLED`（默认开启）+ `HEDGE_BASIS_EXPANSION_WINDOW_S=300` + `HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN=0.5`：窗口内不利扩大速度超阈值 → WARN 并禁新开/轮换，窗口回落/浮亏恢复后自动解除，紧急强平保留。
  - **旧状态迁移**：`cost_model < 2` 或 `entry_cost_pct ≤ 0` 的旧仓位（如旧 GALA）首次刷新时自动把 `entry_cost_pct` 重算为仅两腿 taker+滑点并置 `cost_model=2`，基差改为单列浮盈亏，日志记录迁移前后数值。
- **候选资格**：通过 listener 过滤链；非「疑似同名不同标的」；非当前持仓币种；不在冷却期；`expected_net_pct > 0`。

### 强平预防：分级减仓 + 直连白名单划转 + 恢复

5 秒持仓巡检除原有告警/紧急全平外，默认启用分级强平预防（只作用于真实持仓；纸面客户端同样可模拟完整流程）：

1. **触发**：每腿强平缓冲消耗 `= (1 − 当前强平距离 / 初始强平距离) × 100%`；首次巡检拿到有效强平价时记录基线，任一腿消耗 ≥ `DELEVER_TRIGGER_CONSUMED_PCT`（默认 30%）触发。
2. **双腿同步减仓**：`close_partial` 对两腿同时发 reduce-only 单，按**当前剩余仓位的币数**减 `DELEVER_CLOSE_PCT`（默认 30%），跨合约乘数仍按币数对齐；优先贴盘口 IOC 限价，未成交/限价失败转市价兜底。两腿成交不齐 → 记 `PARTIAL_NAKED` 并立即全平残余；限价+市价都失败 → 保留原仓，按 `DELEVER_RETRY_S` 重试。每成功减仓一次重置强平基线并记录 `partial_delever` 成交；累计到 `DELEVER_MAX_STEPS`（默认 3）后风险仍恶化 → 紧急全平剩余仓位。
3. **盈利腿直连划转补保证金**：按双腿净利 `价差盈亏 − 平仓费 − 分摊入场费` 判断，仅当一腿净盈利、另一腿净亏损时从盈利腿交易所提现到亏损腿交易所（不走币安中转）；低于最低提现额/不够手续费 → 创建 `SKIPPED` 任务，不强行划转。路径：盈利腿 `期货→现货→提现(TRANSFER_NETWORK)→目标所现货→期货`。各所充值地址填 `TRANSFER_ADDRESS_*`（白名单地址）；`TRANSFER_MEMO_*` 仅 memo/tag 网络需要。
4. **异步状态机**：`core/funding.py` 的 `FundingRouter` 状态为 `CREATED → FUTURES_TO_SPOT → WITHDRAW_PENDING / WITHDRAW_DONE → DEPOSIT_CREDITED → COMPLETED`（终止态 `FAILED / SKIPPED`），任务与事件持久化在 `data/state.json` 的 `transfers`，由每次 5 秒巡检异步推进，不阻塞风控。提现提交前先落盘 `withdraw_inflight`；进程中断或提现抛异常 → 标记 `FAILED + ambiguous`（结果不明，禁止自动重试/重复提现）；明确失败尝试把资金原路划回期货；pending 状态查询失败保持 pending。存在 `ambiguous` 或已提交后失败的任务时，禁止再创建新提现、禁止自动恢复，并暂停常规调仓策略，需人工核对；风控减仓/紧急全平仍照常执行。
5. **风险稳定后恢复**：减仓后标记 `delever_active`；仅当该仓位所有划转任务 `COMPLETED`、当前强平缓冲消耗 ≤ `DELEVER_RESTORE_MAX_CONSUMED_PCT`（默认 15%）、且自最后一次减仓/到账起连续稳定 `DELEVER_RESTORE_STABLE_S`（默认 120s）后，按原目标美元名义（默认每腿约 250U、5x 下保证金约 50U）和可用保证金恢复；恢复单子贴盘口 IOC 限价（`DELEVER_RESTORE_BATCHES` 批），保持两腿币数一致，按加权方式更新入场价/入场费/数量并重置强平基线。恢复未成交或不足最小金额 `DELEVER_RESTORE_MIN_USD` 时保留减仓状态，按 `DELEVER_RESTORE_RETRY_S` 节流重试；若剩余名义已回到原目标则不再加仓，直接完成恢复状态。`FAILED / SKIPPED` 任务会阻止自动恢复，不强行补仓；恢复过程出现裸仓同样停机。
6. **实盘说明**：当前纸面客户端完整模拟划转/提现/到账；真实客户端的划转/提现方法默认返回安全失败，待正式 API Key 开通「内部划转 + 提现」权限并绑定 IP 白名单、配置 `TRANSFER_ADDRESS_*` 后再接入。

### 收益腿 TTF 保护（可选，默认关闭）
- 配置 `PROFIT_LEG_TTF_GUARD_S=N`（秒，默认 `0` 关闭；实盘可按需设为 300 左右）：收益腿距下次资费结算不足 N 秒时，
  **普通平仓 / 轮换离场**延后评估，避免刚平掉就错过正向结算
- 收益腿识别：`last_long_rate_8h_pct < 0` → 多腿收资费；`last_short_rate_8h_pct > 0` → 空腿收资费；并要求
  下一笔资费净收入预估 `next_funding_income_usd > 0`（两腿同时结算但净收入 ≤ 0 时不保护）
- 只检查**实际收款腿**的即将结算时间；两腿都是收益腿时取较晚的结算时间，延后到 `结算时间 + EXIT_SETTLE_POST_S`
  再评估；过期时间戳按该腿结算周期（1/4/8h）滚动到下一次结算再判断
- 延后时日志记录 `离场保护：...普通/轮换离场延后至 HH:MM:SS 再评估（紧急风控/分级减仓不受限）`
- **紧急风控、分级减仓、强平/ADL 处理不受 TTF 窗口限制**，始终优先执行；TTF 只影响普通 `CLOSE` / `ROTATE`

### 风控闸
- **最少持有期** `MIN_HOLD_MIN`：期内不因「更优机会」轮换，但仍响应「优势消失」
- **数据异常不永久停机**：仓位巡检连续取不到完整数据达 `MONITOR_STALE_PAUSE_CYCLES` 轮 → 自动暂停交易决策（不盲目平仓、不置 `halted`）；数据恢复后自动继续。真正 `HALT` 只留给裸仓/两腿归零等账本异常
- **平仓冷却** `COOLDOWN_MIN`（默认 30min）：同币平仓后不会立刻被接回；开仓失败冷却 `OPEN_FAIL_COOLDOWN_MIN`（5min）
- **单日开仓上限** `MAX_OPENS_PER_DAY`（默认 12，轮换开新仓也计数）
- **裸仓/结果不明即停机**：开仓出现 `NAKED` 或 `UNCERTAIN`、平仓出现 `CLOSE_NAKED` → `state.halted=true` 落盘，
  引擎拒绝任何后续交易并发送 CRITICAL 告警，人工处理后先核对/修正账本（实盘再跑 `--reconcile` 复核），
  再用 `python engine.py --clear-halt` 恢复
- **先平后开**：ROTATE 只有旧仓 `CLOSED` 才开新仓；平仓失败（CLOSE_NAKED）不会开新仓

### 状态落盘 `data/state.json`
`positions`（含 `qty_long/qty_short` 两腿原生张数与币本位 `qty`）、`trades`（每笔平仓记录：
持有分钟、入场/实时 gap、价差盈亏、手续费、预估资费、平仓原因）、`cooldowns`、`daily`
（当日开仓/平仓/轮换计数）、`halted`。每执行一个动作立即原子写；重启后先做启动强制对账，一致才恢复持仓继续盯市。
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
ROTATE_HORIZON_H=24        # 共同未来窗口（小时）：成本摊销/时薪/轮换增量收益比较
ROTATE_MIN_ADVANTAGE_USD=0.10   # 轮换最小增量净收益（USD）
ROTATE_MIN_ADVANTAGE_PCT=0.10   # 轮换最小增量净收益（%×名义，取较大值）
MIN_HOLD_MIN=15            # 最短持有分钟
COOLDOWN_MIN=30            # 平仓后同币冷却分钟
OPEN_FAIL_COOLDOWN_MIN=5   # 开仓失败冷却分钟
MAX_OPENS_PER_DAY=12       # 单日开仓上限
SLIPPAGE_BPS=2             # 成本估算单腿滑点
MAX_LEG_SPREAD_PCT=2.0     # 单腿盘口价差上限（%），超过拒开；0=不限
ORDER_TIMEOUT_S=5          # 下单 POST 短超时（秒）
QUERY_TIMEOUT_S=10         # 查询/回查/盘口/持仓超时（秒）
ENTRY_REQUIRE_BOOK=true    # 实时盘口不可用 fail-closed 拒绝开仓
ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT=1.0  # 实时价差相对信号价差最大漂移（%）；0=关闭
ENTRY_DEPTH_CHECK=true     # 盘口深度/VWAP 冲击检查
ENTRY_DEPTH_LIMIT=20       # 深度检查取前 N 档
ENTRY_MAX_DEPTH_IMPACT_BPS=50  # 单腿 VWAP 冲击上限（bps）
ENTRY_BLACKLIST_COINS=     # 手动币种黑名单，逗号分隔
ENTRY_BLACKLIST_SYMBOLS=   # 手动合约黑名单，逗号分隔
PROFIT_LEG_TTF_GUARD_S=0   # 收益腿结算前保护窗口（秒）；0=关闭，可选 300
RECONCILE_TOL_PCT=0.01     # 启动对账数量容差（%）
MAX_ENTRY_COST_PCT=0       # 可选负基差初筛上限（%）；0=不限制，仅初筛不扣成本
PRICE_REQUIRE_POSITIVE_FUNDING=false  # 默认：负资费计入成本按年化比较；true=旧正资费硬门槛
PRICE_SUSPECT_GAP_PCT=10.0 # 价差模式疑似同名阈值（%）
PRICE_SPREAD_HAIRCUT=0.5   # 价差收敛折算系数（0~1，1=面值）
PRICE_EXIT_MIN_APR=0       # 价差仓资费低于此 APR 视为消失（0=仅要求正）
PRICE_EXIT_CONFIRM_CYCLES=2
PRICE_NEG_CARRY_WORSEN_EXIT_PCT=1.0  # 负资费价差仓比入场再恶化多少 %/8h 才确认退出
PRICE_CONV_ENABLED=true    # 按接口价差降序校验前 PRICE_CONV_TOP_N 个候选的 4h 历史收敛
PRICE_CONV_TOP_N=10        # 每轮最多校验的价差候选数（按腿缓存复用）
PRICE_CONV_WINDOW_H=4.0    # 历史窗口（小时）
PRICE_CONV_STEP_MIN=5.0    # 收敛采样步长（分钟）
PRICE_CONV_MIN_BARS=36     # 窗口内最少对齐 5m K 线
PRICE_CONV_MIN_SAMPLES=6   # 同档样本最少数量
PRICE_CONV_LEVEL_RATIO=0.5 # 同档下限 = 当前价差 × ratio
PRICE_CONV_LEVEL_FLOOR_PCT=0.2
PRICE_CONV_MIN_FREQ_PCT=50.0  # 缩小样本占比下限（%）
PRICE_CONV_MIN_SPEED_PCT_H=0.0  # 均速必须严格大于此值
PRICE_CONV_CACHE_S=300.0   # 单腿 K 线缓存秒数
PRICE_CONV_SANITY_TOL_PCT=2.0  # 历史最新价差与信号偏差绝对容差（%）
PRICE_CONV_SANITY_RATIO=0.5    # 或按信号价差比例容差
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
# 单向告警（全部留空=关闭）：
# ALERT_WEBHOOK_URL= / ALERT_TELEGRAM_BOT_TOKEN= + ALERT_TELEGRAM_CHAT_ID=
# ALERT_DISCORD_WEBHOOK_URL= / ALERT_WECOM_WEBHOOK_URL=
# ALERT_TIMEOUT_S=5 / ALERT_DEDUP_S=60
```

## 单向 Webhook 告警（只出不进）

- 实现在 `core/alerts.py`（`AlertManager`），支持通用 JSON Webhook / Telegram Bot / Discord Webhook / 企业微信机器人，
  可同时配置多个渠道；**所有渠道留空 = 完全关闭**（不建线程、不发任何网络请求，横幅显示「告警：未配置（关闭）」）
- Telegram 必须同时配置 `ALERT_TELEGRAM_BOT_TOKEN` 与 `ALERT_TELEGRAM_CHAT_ID`，缺一即视为该渠道未配置；
  横幅 `describe()` 只列渠道名，不输出 URL/token
- **异步非阻塞**：后台 daemon 线程 + 有界队列，交易/风控线程只入队；发送失败只记录 `HTTP 状态码` 或异常类名，
  不打印 URL、查询串或 token；退出时 `close()` 尽量刷完队列
- **去重限流**：相同 `key`（或相同文本）在 `ALERT_DEDUP_S`（默认 60s）内只发一次；关键停机类告警支持 `force=True` 绕过去重
- **只出不进**：仅单向推送告警，不监听 Telegram/Discord 指令，不提供远程 `/halt` 等交互或远程平仓能力
- **主要告警事件**：启动对账失败、单腿/裸仓停机、下单结果不明停机、紧急风控平仓、分级减仓/部分裸仓、
  划转状态不明/终态失败、恢复完成/失败/裸仓、持仓巡检 `HALT` 与数据过期自动暂停等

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
- [x] 价格模式（`mode=price`）的轮换与执行（与资费模式统一轮询；负资费计入成本、与资费统一按年化净收益比较；按接口价差降序对前 `PRICE_CONV_TOP_N` 个候选做 4h 历史收敛校验，失败 fail-closed；收敛后按折算价差+下一笔资费比较）
- [x] 退出规则增强：优势消失、价差仓资费消失、剩余价差折算+下一笔资费 vs 市场最优套利、资费仓结算后净时薪对比
- [ ] 进一步退出规则：移动止盈、独立时间止损（当前已有极端价差/浮亏/强平距离紧急风控）
- [x] 实盘接入前的对账：启动时用交易所实际持仓与 `state.json` 强制比对（fail-closed，不自动改账本；`--reconcile` 仅复检）
- [ ] 实盘前仍需完成：`testnet_probe.py --order` 五家模拟盘联调通过；真实客户端 `contract_mult`（如 1000 倍币种）与持仓/盘口接口在模拟盘实测核对
