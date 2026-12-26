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
signals/funding_history.py  72h 资金费历史拉取/缓存 + 异常尖峰检测（中位数/MAD/稳健z/近期方向；只记录告警）
core/state.py               仓位/成交/冷却/停机标志/运行状态机落盘 data/state.json（v2，原子写）
core/runtime_state.py       五态运行状态机定义 NORMAL/DEGRADED/RECOVERING/EMERGENCY/HALTED（阶段一：定义/转换/持久化）
core/policy.py              轮换决策：开仓 / 持有 / 优势消失平仓 / 更优机会轮换（纯逻辑可测）
core/funding.py             直连白名单划转状态机（期货→现货→提现→到账→现货→期货；防重复提现/持久化）
core/maintenance.py         启动强制对账、收益腿 TTF 保护、结算窗口、5 秒持仓巡检与分级风控
core/basis.py               基差收益模型：归一化/三口径基差/1-24h 预测/三情景综合预期/平仓归因/持仓监控/基差状态
core/basis_history.py       按需向五所公开 K 线拉取两腿历史并缓存；仅候选/开仓/持仓组合实时留痕与账本关联
core/alerts.py              单向 Webhook 告警（通用/Telegram/Discord/企业微信；未配置关闭、异步去重、脱敏日志）
core/data_quality.py        开仓前数据质量独立硬门槛（无综合评分；任一关键项失败即拒开）
core/cashflow.py            资金费逐笔现金流模拟 6/12/24h + 已观测结算对账（只展示/审计，不改决策）
core/ledger.py              独立 append-only 审计账本（trade_ledger.jsonl + trade_events.jsonl，哈希链/备份/失败不阻塞）
core/clock_sync.py          进程内交易所时钟校准（多源中位数、离群剔除、fail-safe；只 patch time.time，不改系统时钟）
run_sandbox.py              模拟盘常驻启动器（强制 SANDBOX=true/DRY_RUN=false，默认 state_sandbox.json + 常驻）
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
research/backtest.py        独立离线回测与收益归因（四策略对比；不接入实盘引擎，仅标准库）
test_signal_fetch.py        信号抓取验证
test_atomic_hedge.py        执行器五场景自检（含合约乘数 1000 倍，全纸面）
test_scale_in.py            分批建仓九场景自检（全成/乘数/收紧/破下限停手/单腿回撤/不齐削减/无成交/等待后按最新盘口重挂/拒单）
test_engine.py              引擎+轮换九场景自检（含开仓前检查与实时费率档，合成源+假时钟，全纸面）
test_delever.py             强平预防自检（分级减仓/直连划转/防重复提现/恢复门控/失败与状态不明）
test_transfers.py           五所划转/提现/到账核对与路由终态自检（全离线，不联网/不发真实请求）
test_maintenance.py         维护自检（结算窗口、启动对账、收益腿 TTF、持仓巡检等）
test_optimizations.py       本轮优化自检（实时复验/深度、强对账、幂等单号/结果不明/查单恢复、五所查单撤单、盘口时间戳质量、单向告警、TTF，全离线）
test_new_features.py        审查项 1/2/4/5/6/7/8 独立场景自检（多窗口统计/现金流/尖峰/数据质量/账本/状态机/离线回测，全离线）
test_basis_model.py         基差收益模型 12 场景自检（对齐/三口径/预测/综合预期/归因/监控/不变项，全离线）
test_basis_decision.py      基差预测收益接入决策 13 场景自检（保守折扣/风控保留/实际收益不重复）
test_next_round_optimizations.py 下一轮优化 7 场景自检（Top N+探索/有效期/周期插值/口径/质量评估/策略对照/性能）
research/basis_quality.py   独立基差预测质量评估（point-in-time 滚动预测、MAE/RMSE/Bias/Brier/Calibration/Coverage）
research/bench_basis_selection.py 候选筛选优化前后覆盖率/请求量/耗时基准
research/build_multi_real_dataset.py 真实公开行情多币种回测快照构建
test_funding_rules.py       资费翻转/衰减规则自检（翻转当轮平仓或轮换、衰减先吃完一次资费再比较、旧开关回退、价差仓不变）
test_workflow_maintenance.py 工作流维护自检（异常隔离/心跳/有限轮次自动维护/退出告警/--maintain-only/启动 stale 检查/空仓常驻扫描与 NO_FILL 冷却重试）
test_clock_sync.py          进程内时钟校准自检（五所解析/多源共识/离群与 fail-safe/代理回退/重同步/OKX 与账本时钟）
test_run_sandbox.py         模拟盘启动器自检（子进程验证 SANDBOX/DRY_RUN 强制覆盖与默认常驻参数）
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
python test_transfers.py        # 五所划转/提现/到账核对：端点/参数/状态映射/去重/终态/结果不明（全离线）
python test_maintenance.py      # 维护：结算窗口 / 启动对账 / 收益腿 TTF / 巡检
python test_optimizations.py    # 优化自检：实时复验/深度 / 启动与运行期对账 / Watchdog / 流水校准 / 现金流排序 / 幂等与结果不明
python test_new_features.py     # 审查项 1/2/4/5/6/7/8 全部场景（全离线）
python test_new_features.py 8   # 单独跑第 8 项（可传任意子集：1 2 4 5 6 7 8）
python test_basis_model.py      # 基差收益模型 12 场景（全离线）
python test_basis_decision.py   # 基差预测收益接入决策 13 场景（全离线）
python test_next_round_optimizations.py  # 下一轮优化 7 场景（全离线）
python test_funding_rules.py    # 资费翻转/衰减退出规则（全离线）
python test_workflow_maintenance.py  # 巡检维护/心跳/异常隔离/有限轮次自动维护/空仓常驻扫描与冷却重试（全离线）
python test_clock_sync.py       # 进程内时钟校准（全离线 fake transport）
python test_run_sandbox.py      # 模拟盘启动器参数/环境强制（不联网）

# 2.5) 模拟盘联调（先在 .env 填 *_SANDBOX_API_* 模拟盘密钥；只打模拟盘，不碰实盘）
python testnet_probe.py                 # 只读：连通 / 合约规格 / 盘口 / 余额 / 费率档 / 设杠杆
python testnet_probe.py --order         # 追加：最小数量 IOC 限价开仓 → reduce-only 市价平仓
python testnet_probe.py --exchanges bybit,okx --order

# 3) 24 小时引擎（默认纸面 DRY_RUN，每 60 秒一轮）
python engine.py                          # 常驻；Ctrl+C 保存状态退出
python engine.py --iterations 3 --interval 10   # 只跑 3 轮冒烟；用完仍有持仓默认自动转维护模式直至持仓清零
python engine.py --iterations 1 --exit-after-iterations   # 跑完指定轮次强制退出（仍有持仓会 CRITICAL 告警；也可设 MAINTAIN_AFTER_ITERATIONS=false）
python engine.py --maintain-only          # 只维护现有持仓：跳过所有新开仓动作，运行 5s 巡检+周期盯市/离场，持仓清零后退出
python engine.py --reset-state            # 清空纸面状态重来
python engine.py --clear-halt             # 人工处理完裸仓/对账问题后解除停机
python engine.py --reconcile              # 仅核对账本与交易所实际持仓并退出（0=一致，2=不一致/查询失败；不改账本/仓位）
python engine.py --state data/state_test.json   # 指定状态文件（多实例/测试）
python engine.py --status                 # 只读状态快照：运行状态/仓位/停机原因/账本校验摘要并退出
python engine.py --ledger-verify          # 校验审计账本哈希链（0=一致，2=损坏/不一致）
python engine.py --backup-ledger          # 立即创建一份账本备份（默认另定时备份）
python engine.py --no-log-file            # 不写 logs/engine_YYYYMMDD.log（调试/测试用）

# 3.5) 离线回测（独立研究模块，不接实盘引擎；输入为点对点快照 JSON/JSONL）
python -m research.backtest --input snaps.json --out out/result.json --min-hold-min 1000000000
python -m research.backtest --input snaps.jsonl --strategies funding_only price_only --pretty
# A/B/C/D 基差策略对照（funding_only / raw / conservative / conservative+expiry）
python -m research.backtest --input reports/real_multi_snapshots.json --basis-compare --out reports/basis_strategy_backtest_real.json
# 独立基差预测质量评估（真实历史）
python -m research.basis_quality --history data/basis_history/xxx.jsonl --out reports/basis_quality.json --md reports/basis_quality.md

# 4) 仅监听信号（不下单）
python -m signals.listener --mode funding --interval 60 --iterations 0
```

## 过滤链（`signals/listener.py`）

1. 交易所白名单（默认 `binance,bybit,okx`，`.env` 的 `TRADING_EXCHANGES` 可增删，Gate/Bitget 提现链路稳定后再加回），剔除 `gates`（Gate 现货）等现货腿
2. 单腿 24h 成交额 ≥ `MIN_VOL_USD`
3. 资费模式：8h 归一化费率差 ≥ `MIN_GAP_8H`，APR ≥ `MIN_APR`；价差模式：只要求价差 > 0，负资费不直接拒绝（两腿合计资费作为正/负项计入年化净收益，由策略与资费仓比较；仅 `PRICE_REQUIRE_POSITIVE_FUNDING=true` 时恢复旧的正资费硬门槛，且先于同币去重）
4. 信号时效 ≤ `SIGNAL_MAX_AGE_S`
5. 充提：`locked` 直接丢；`unknown` 默认保留并标 `?`（`REQUIRE_TRANSFER_OK=true` 则丢弃）
6. 盘口价差 |gap| > 疑似阈值 → 标记 ⚠「疑似同名不同标的」（资费模式 `SUSPECT_GAP_PCT=2%`；价差模式 `PRICE_SUSPECT_GAP_PCT=10%`）
7. 组合身份去重：同模式内按「币种+多腿交易所/合约+空腿交易所/合约」保留最优，完全相同组合只留一条；**同币不同组合均保留**（`UNIQUE_COIN` 仅兼容保留）；价差模式严格按接口原始价差降序去重/排序（价差最大优先，保留接口排名第一的配对），年化比较交给策略统一处理。同币冲突由策略层单仓约束：同轮/空仓同币最多开 1 个仓位，已有其他未平仓位持有同币时跳过，但允许同币不同组合替换当前仓位（先比较、平旧后才开新）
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
reduce-only 指令。普通平仓/轮换/优势消失平仓默认**执行侧盘口 IOC 限价优先**：多腿卖价 ≤
`bid × (1 − CLOSE_LIMIT_SLIPPAGE_BPS)`、空腿买价 ≥ `ask × (1 + CLOSE_LIMIT_SLIPPAGE_BPS)`
（默认 5bps，按最小价位取整），两腿首轮并发发 reduce-only IOC 限价；未清零腿在
`UNWIND_HARD_LIMIT_S` 内按最新执行侧盘口刷新重试 `CLOSE_LIMIT_RETRIES` 次，仍残余则
reduce-only **市价兜底**补齐，仍有残余 → `CLOSE_NAKED`（引擎随即停机）。主动跨价 IOC 限价
通常仍按 taker 费率计费，主要作用是**封顶单笔滑点、避免薄盘口一次性扫单、控制价差扩大时的
成交价**；真正的 maker 费率需要被动挂单并承担不成交/裸仓风险，不在自动平仓路径中。
**紧急风控/强平预防/分级减仓失败补单始终直接走纯市价**，不受限价优先影响。

**订单超时/结果不明恢复**：开仓、平仓、分级减仓的每个发单点都带唯一幂等 `client_order_id`；
超时/断连/5xx/非 JSON 等结果不明的订单会先按 `client_order_id` 查单确认（`resolve_uncertain_order_result`）：
查到挂单先撤单再查，拿到明确终态（全部/部分成交、已撤/拒单）才恢复为确定结果（已成交继续流程或按实际成交量处理）；
查无此单、仍挂单、接口异常或缺少单号则保留 `uncertain=True`：
- 开仓 `execute` → `UNCERTAIN`（禁止自动重试/回撤，引擎停机）
- 平仓 `close_position` → 仍有残余时 `CLOSE_NAKED` 且**禁止自动补单**（详情注明「平仓下单结果不明（long/short 腿）…需人工核对」）；若按最新持仓两腿已为 0 则 `CLOSED` 并备注
- 分级减仓 `close_partial` → `PARTIAL_UNCERTAIN`（禁止自动补单/回撤，引擎停机，不进入市价补单）
- 纸面客户端 `PaperClient.timeout(side, filled=True/False)` 可离线模拟回包超时（已成交可查单 / 未成交查无此单）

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
  下单超时/断连/5xx/非 JSON 等无法确认是否成交的情况标记 `uncertain=True`，先按 `client_order_id` 查单确认
  （挂单先撤再查；确认成交则按真实成交量继续本批/后续批次，确认未成交则按未成交处理）；
  查单仍无法确认时**停止后续批次、不重试、不回撤**，报告 `UNCERTAIN` 并交给引擎停机、人工核对；
  只有明确拒单/未成交或查单确认终态才按原逻辑重试/回撤
- **状态**：全成或部分成 → `HEDGED`（按实际成交记录 `filled_batches`、均价、合并价差）；
  全部没成交 → `NO_FILL`；回撤失败仍有净敞口 → `NAKED`（引擎停机）；下单结果不明 → `UNCERTAIN`
  （`protected=True`，禁止自动重试/回撤，引擎停机）
- 单批失败重试 `ENTRY_BATCH_RETRIES` 次：两腿均未成交时 IOC 未成交部分已由交易所自动撤销（无遗留挂单），
  等待 `ENTRY_NOFILL_RETRY_WAIT_S`（默认 2s）后**重新拉取最新盘口**、重算参考价差与限价再挂；
  每次重挂仍受 `floor`/`ENTRY_SLIP_TOL_PCT`/`ENTRY_BATCH_TOL_BPS` 约束，不追价，最多 `ENTRY_BATCH_RETRIES+1` 次；
  仍不成交或参考价差破下限就停手并记录 `NO_FILL`（首批失败则后续批次不执行，避免无效重复下单），
  已成交部分保留为对冲仓位（`HEDGED` 部分成交）；`UNCERTAIN` 不进入重试；
  引擎对 `NO_FILL` 设置 `OPEN_FAIL_COOLDOWN_MIN`（默认 5min）同币冷却并继续常驻扫描，冷却到期后在最新盘口上重新评估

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
- **查单/撤单状态机**：五所真实客户端均实现 `query_order(client_order_id, symbol)` 与
  `cancel_order(client_order_id, symbol)`，返回统一 `OrderState`（`found/status/qty/filled_qty/avg_price/reduce_only`，
  `kind` 归一化为 `filled/canceled/open/unknown`，`terminal` 表示明确终态）。`resolve_uncertain_order_result`
  对结果不明的订单按 `client_order_id` 查单：查到挂单先撤单再查；拿到终态才转确定结果，查无此单/仍挂单/异常/缺少单号
  则保留 `uncertain=True` 并在错误末尾注明「查单未确认（原因）」。该恢复逻辑已接入分批开仓、原子开仓/平仓/分级减仓。
- **上层处理**：分批建仓一旦任一腿结果不明且查单仍无法确认 → 立即停止后续批次（不重试、不回撤），报告 `UNCERTAIN`，
  引擎 `halted=true` 并写明 `下单结果不明（禁止自动重试，需人工对账）`，同时发 CRITICAL 告警；原子平仓/分级减仓
  仍无法确认时分别返回 `CLOSE_NAKED`（禁止自动补单）/`PARTIAL_UNCERTAIN`（禁止补单/回撤），同样引擎停机。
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

### 运行期轻量对账（防外部孤立持仓 / 幽灵仓位）
只在启动对账不够：运行中手机 App 手动平一腿、ADX/强平减仓后账本可能仍以为对冲完好。每轮 `run_once` 前
（且独立风控线程按 `RUNTIME_RECONCILE_INTERVAL_S`，默认 60s）只查账本两腿 `symbol` 的
`get_positions(symbols=[long_symbol, short_symbol])`，计算 `Δlong=|实际-账本|`、`Δshort=|实际-账本|`：
- 任一腿 `|Δ| ≥ 最小下单量`（`RUNTIME_RECONCILE_MIN_LOT_QTY`，默认 0=自动取交易所合约 `min_qty`/兜底容差）
  视为非预期变动：立即 `HALTED`、记录审计 `EXTERNAL_POSITION_TAMPERED`、发送 CRITICAL 告警并报告残余孤立持仓，
  随后对残余孤立持仓执行紧急平仓保护；本轮不再执行开仓/轮换等常规策略决策。
- 查询失败按 fail-closed 处理（不盲目交易）；纸面模式无真实持仓可查，自动跳过。
- 配置：`RUNTIME_RECONCILE_ENABLED=true` / `RUNTIME_RECONCILE_INTERVAL_S=60` / `RUNTIME_RECONCILE_MIN_LOT_QTY=0`。

### 开仓前检查 `_preflight`（开仓第一动作）
1. **黑名单**：币种命中 `ENTRY_BLACKLIST_COINS` 或任一腿合约命中 `ENTRY_BLACKLIST_SYMBOLS`（大小写不敏感）
   → 直接拒绝；候选列表阶段也会先过滤掉
2. **接口连通**：两腿客户端 `ping()` 都通
3. **实时盘口复验（fail-closed）**：取两腿实时 `best_bid_ask`，按实时盘口算跨腿价差
   `live_spread = (空腿买一 − 多腿卖一) / 多腿卖一 × 100`：
   - 盘口缺失/非法：`ENTRY_REQUIRE_BOOK=true`（默认）直接拒绝；显式设 `false` 才跳过实时复验
   - **数据质量（fail-closed）**：每次取盘口时客户端记录 `quote_meta`（`exchange_ts` 交易所时间戳归一化为秒 + `received_ts` 本地接收时间 + `source`；五所 `best_bid_ask`/`order_book` 与纸面客户端均记录）。预检检查：
     - 本地接收年龄 `now − received_ts > MAX_BOOK_AGE_MS`（默认 2000ms）→ 拒绝（「盘口数据过期」）
     - 交易所时间戳年龄 `now − exchange_ts > MAX_BOOK_AGE_MS + MAX_CROSS_EXCHANGE_SKEW_MS`（默认 3000ms）→ 拒绝（「交易所盘口时间戳过期」）
     - 两腿 `exchange_ts` 时间偏差 `> MAX_CROSS_EXCHANGE_SKEW_MS`（默认 1000ms）→ 拒绝（「两腿盘口时间偏差…数据不同步」）
     - 两项配置任一设 `0` 即关闭对应检查；缺少元数据时跳过（兼容测试桩/不支持时间戳的客户端）
   - **合约类型（仅加密永续）**：实盘客户端读取交易所合约元数据（Binance `contractType/underlyingType/underlyingSubType`，Bybit `symbolType/marketRegion`）；股票/商品/外汇/ETF/TradFi 等非加密合约直接拒绝开仓（如 SAMSUNG TradFi 永续），查询异常 fail-closed。候选阶段即先过滤（`_filter_contract_type`，剔除结果变化才写日志与 `CONTRACT_TYPE_FILTER` 审计，不写缓存/不冷却；查询异常仅本轮跳过、下轮重试；已持仓币种保留），不再进入价差收敛/决策/预检；开仓预检保留同类检查作兜底
  - 单腿盘口价差 `MAX_LEG_SPREAD_PCT`（默认 0.35%）：超过视为盘口偏薄/断层拒绝开仓
   - 粗 tick 检查 `MAX_TICK_RATIO_BPS`（默认 10bps）：`price_tick / 买一价 × 10000` 超过上限即拒绝（GALA 形态拦截，正常山寨约 0.5–2bps）；两腿取查到的最小跳动，查询异常跳过该腿
   - **漂移**：信号带 `price_gap_pct` 且 `ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT > 0`（默认 1%）时，
     `|实时价差 − 信号价差|` 超上限 → 拒绝（信号过期/盘口变化）；设为 0 可关闭
   - **实时净期望/保本下限**：策略用实时价差重算 `live_expected`：
     - **资费仓**：基差按「不变」情景记 0、不计入成本，`live_expected` 只由资费收益 − 往返交易成本决定，与价差无关，
       不设价差保本下限，仅要求 `live_expected > 0`；预检日志列出基差三情景（不变 $0 / 收敛至0盈亏 / 顺向盈亏）。
       另加两道资费模式专属门（均可用 `0` 关闭）：
       - **负价差下限** `ENTRY_MAX_NEG_SPREAD_PCT`（默认 0.15%）：实时可执行交叉价差 `< -0.15%` 拒绝开仓
       - **摩擦覆盖** `MIN_FUNDING_FRICTION_RATIO`（默认 1.3）：`horizon_yield_pct(gap_8h, ROTATE_HORIZON_H)` ≥
         `roundtrip_friction_pct`（4 笔 taker + 两腿盘口宽度）× 1.3 才允许开仓；否则拒绝并打印预期/硬摩擦/门槛
     - **价差仓**：按 haircut 折算并用实时价差重算收敛期与净期望，要求 `live_spread > 0` 且
       `live_spread > min_spread + 1e-9`、`live_expected > 0`，否则拒绝
4. **盘口深度 / VWAP 冲击**（`ENTRY_DEPTH_CHECK=true` 默认开启）：分别查两腿前 `ENTRY_DEPTH_LIMIT`（默认 20）档，
   按本腿目标名义换算目标张数，多腿吃卖档、空腿吃买档，逐档累计算成交 VWAP 与相对首档冲击 bps：
   - 查询异常 / 返回空盘口 → fail-closed 拒绝（`ENTRY_DEPTH_CHECK=false` 可关闭整项）
   - 前 N 档深度不足以吃完目标张数 → 拒绝
   - VWAP 冲击 > `ENTRY_MAX_DEPTH_IMPACT_BPS`（默认 50bps）→ 拒绝
5. **余额**：两边 `available_usd()` 需覆盖「保证金 × (1+MARGIN_BUFFER_PCT/100) + 开仓 taker 手续费预留」；
   余额略不足时**保持每腿名义不变**，自动提高两腿交易所杠杆到满足要求的最小整数倍（上限 `MAX_LEVERAGE`，默认 10x，
   例如 50U 可用开 250U/腿：5x 需 50U 保证金 + 约 0.14U 手续费 → 自动用 6x，保证金约 41.67U）。
   超过上限仍不足 → 拦截并提示「需划转」（不发出任何订单，仅冷却该候选组合 5 分钟，不冻结同币其他交易所组合；自动余额调拨未接入，分级减仓后的盈利腿直连划转补保证金见下文）
6. **杠杆**：两腿统一 `set_leverage(symbol, 实际执行杠杆)`（默认 `LEVERAGE`=5x；余额略不足时自动上调），
   仓位 `Position.leverage`、开仓日志与 `open_data.leverage` 均记录实际执行杠杆；分级减仓恢复按仓位记录的实际杠杆执行

### 实时费率档 `_refresh_fees`
每 `FEE_REFRESH_S`（默认 1800s）从各所接口查真实 taker 费率（`fee_bps`，缓存）并同步给
listener/policy：Binance `/fapi/v1/commissionRate`、Bybit `/v5/account/fee-rate`、
Gate `/futures/usdt/fee`、Bitget `/mix/account/trade-fee`、OKX `/account/trade-fee`；
查询失败则保留 `.env` 里的 `FEE_BPS_*` 配置值。

### 仓位规模与杠杆
`原始每腿名义 = CAPITAL_USD / 2 × LEVERAGE`（默认 100U / 2 × 5x = **$250/腿**）；`ORDER_SIZE_USD > 0` 时改为显式指定。
原始值会按 `NOTIONAL_ROUND_USD`（默认 50U）四舍五入为整数名义（250/300/500U 等；原始值小于一步长或设为 0 时不取整）。
交易所杠杆默认 `LEVERAGE`（5x）；若某腿可用余额不足以覆盖 5x 保证金 + 手续费预留，则两腿统一自动提高到所需最小整数倍，
最高 `MAX_LEVERAGE`（默认 10x），**开仓名义不变**（如 50U 本金仍开 250U/腿，杠杆 5x→6x）。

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
| 资费仓翻转为亏损 | **CLOSE / ROTATE** | 实时 `gap_8h ≤ 0`（多腿付费/空腿收款倒挂，直接资费亏损）连续 `FUNDING_FLIP_EXIT_CONFIRM_CYCLES`（默认 1=当轮直接执行）后立刻处理：有合格资费候选且允许开新仓 → ROTATE 换盈利机会；无合格替代/基差告警/风险暂停/单日上限 → 直接 CLOSE 寻找下一个盈利机会；两腿均已完成结算后可忽略结算后 `EXIT_SETTLE_POST_S` 稳定窗（`FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD=true`，结算前 `EXIT_SETTLE_PRE_S` 仍保护）；若资费翻转触发 ROTATE 但所有新候选均不可执行，直接平掉旧仓而不是继续持有负 carry；`gap` 回升为正收益时翻转计数清零 |
| 基差超额止盈 | **CLOSE** | 仅资费仓，且 `BASIS_TAKE_PROFIT_ENABLED=true`、持有满 `MIN_HOLD_MIN`：当前基差浮盈净额（已扣旧仓平仓成本）`≥ max(BASIS_TAKE_PROFIT_MIN_USD, 预期 ROTATE_HORIZON_H 资费 × BASIS_TAKE_PROFIT_MULT)` 时直接 CLOSE 锁利，可绕过结算窗口与 TTF 保护 |
| 资费衰减但仍盈利 | **HOLD / CLOSE / ROTATE** | `gap_8h > 0` 但 `live_APR < EXIT_MIN_APR` 或未来 `ROTATE_HORIZON_H` 扣平仓成本净收益 `≤ 0`：默认（`FUNDING_DECAY_WAIT_SETTLEMENT=true`）先持有，**吃完一次资费**（两腿均完成开仓后各自首次结算）再与市场候选按共同窗口增量比较，更优才换、否则继续持有；设为 `false` 回退旧行为（连续 `EXIT_CONFIRM_CYCLES` 轮确认退出） |
| 资费仓原优势消失确认 | **CLOSE / ROTATE** | 未启用衰减等待结算时（`FUNDING_DECAY_WAIT_SETTLEMENT=false`）：`gap_8h ≤ 0`、`live_APR < EXIT_MIN_APR` 或未来窗口净收益 `≤ 0` 连续 `EXIT_CONFIRM_CYCLES` 轮确认后退出；有合格候选直接换，否则平仓 |
| 资费仓更优机会 | **ROTATE** | 两腿都完成结算 + 满 `MIN_HOLD_MIN` 后，候选池与当前仓在同一未来窗口 `ROTATE_HORIZON_H` 比较「共同窗口增量 USD」（`rotate_advantage_usd`）并降序选最优；未来资费按真实 `next_ts`/周期结算时间表统计（缺时间戳时退化线性）；hold/switch 两分支均扣旧仓退出成本（比较差额中抵消，避免切换显得更便宜）；增量需 `≥ max(ROTATE_MIN_ADVANTAGE_USD, ROTATE_MIN_ADVANTAGE_PCT%×名义)` 才换；单仓模式下达标候选优先当前仓的交易所配对（可复用平旧保证金），跨所候选仍保留为备选；年化只用于展示，不用于已有持仓的换仓排序 |
| 价差仓资费消失 | **HOLD / CLOSE / ROTATE** | 正资费入场仓：`funding_carry_gone`（`gap_8h ≤ 0`、或低于 `PRICE_EXIT_MIN_APR`、或未来窗口扣平仓成本净收益 `≤ 0`）连续 `PRICE_EXIT_CONFIRM_CYCLES` 轮确认后退出；入场即负资费仓：两腿资费比入场再恶化超过 `PRICE_NEG_CARRY_WORSEN_EXIT_PCT`（默认 1%/8h）并连续确认才退出；有合格资费候选则换 |
| 价差仓价差收窄 | **HOLD / ROTATE** | `剩余价差收敛面值 × PRICE_SPREAD_HAIRCUT + 下一笔资费触发` **严格小于**市场最优资费套利的共同窗口净收益 USD（候选与备选同样按 `rotate_advantage_usd` 降序、且增量需超过上述最小优势）时，平价差仓转做套利；否则继续持有 |
| 基差风险告警期间 | **HOLD / 仅允许平仓** | 浮亏 `≤ -HEDGE_BASIS_WARN_PCT` 或滑动窗口内不利扩大速度 `> HEDGE_BASIS_EXPANSION_VELOCITY_PCT_MIN` → WARN 并禁新开/轮换；正常 CLOSE 与紧急强平不受限，窗口回落后自动恢复（`basis_warn_until` 归零） |
| 空仓位 | **OPEN** | 仍有仓位名额（`MAX_POSITIONS`）且当日开仓 < `MAX_OPENS_PER_DAY` 且无基差风险告警，在资费/收敛价差候选中开**排序分**最优者（且 `expected_net_pct > 0`）：满足最后 1h 窗口+覆盖往返摩擦的资费候选按 `Score_1h/有效持有期` 年化并按 ≤45min Cashflow Boost 加权，其余退化旧年化净收益 |
| 其余 | **HOLD** | 继续持有 |

- **价差候选排名**：价差模式把当期接口价差降序排列的可交易候选（排除疑似同名不同标的、当前持仓/黑名单/冷却；若开启旧硬门槛则再排除负资费）中前 `PRICE_CONV_TOP_N`（默认 10）个送入 4h 收敛校验，按腿 K 线缓存复用；其余候选不做历史计算，收敛模式下未校验候选 fail-closed 不可开仓。
- **4h 收敛模型**：默认取两腿公开 5m K 线最近 `PRICE_CONV_WINDOW_H=4.0` 小时，按 `PRICE_CONV_STEP_MIN=5` 分钟非重叠采样，只统计历史价差 ≥ `max(LEVEL_FLOOR_PCT=0.2%, LEVEL_RATIO=0.5×当前价差)` 的同档样本；预计收敛 `T = 当前价差 / 均速`，`净收益% = 当前价差×PRICE_SPREAD_HAIRCUT + gap_8h×T/8 − 完整往返成本`（两腿合计资费正负均计入：正为加项、负为减项；往返成本 = 开+平 4 笔 taker/滑点，不含基差），`年化% = 净收益% / T × 24 × 365`。
- **fail-closed 门槛**：对齐 K 线 < `PRICE_CONV_MIN_BARS=36`、同档样本 < `PRICE_CONV_MIN_SAMPLES=6`、缩小频率 < `PRICE_CONV_MIN_FREQ_PCT=50%`、均速 ≤ `PRICE_CONV_MIN_SPEED_PCT_H=0`、历史最新价差与信号偏差 > `max(PRICE_CONV_SANITY_TOL_PCT, PRICE_CONV_SANITY_RATIO×信号价差)` 任一不满足即放弃该价差候选，不用未校验假设开仓。4h 比 48h 更贴近“刚扩大的价差是否开始收敛”，样本噪声由上述门槛兜底，窗口可配置。
- **排序口径一致**：**空仓开新仓**默认按年化/净期望排序（收敛价差按预计收敛期 `T` 年化；资费套利按 `ROTATE_HORIZON_H` 净期望（资费收益 − 完整开+平 4 笔 taker/滑点；基差按不变记 0，不预扣负价差）年化，选年化净收益最高者）。
  **最后 1 小时现金流优先权（需求 5）**：对 `funding` 候选，仅当两腿都有明确 `next_funding_ts`、`TTF ≤ FUNDING_CASHFLOW_SCORE_WINDOW_S`（默认 3600s）且
  `Score_1h = Next_Funding_USD × I(TTF≤1h) − Roundtrip_Friction_USD > 0`（覆盖往返摩擦）时进入 `cashflow_1h` 排序：
  持有期重构为有效持有期 `eff_s=max(TTF, FUNDING_CASHFLOW_MIN_HORIZON_S)`（下限默认 60s），
  `Effective Hourly Cashflow = Score_1h / 有效持有期`，`effective_annualized_pct = 时薪/名义×100×24×365`；
  `TTF ≤ FUNDING_CASHFLOW_BOOST_WINDOW_S`（默认 2700s=45min）再乘 `FUNDING_CASHFLOW_BOOST_MULT`（默认 1.35）作为
  **Cashflow Boost 排序权重**（只影响排序优先级，Action/账本展示仍为未加成的真实时薪与真实增量 USD）。
  4h/8h 最后 1 小时入场时不再按平均时薪线性外推，轮换估值 `switch_window_usd` 按两腿真实结算时间表
  `scheduled_funding_income_usd` 统计共同窗口内实际落袋的完整结算。未满足条件（缺 `next_ts`/窗口外/未覆盖摩擦）严格退化旧
  `annualized_net_pct` 排序，旧字段 `expected_net_pct`/`net_horizon_pct`/`annualized_net_pct` 数值保持不变；`FUNDING_CASHFLOW_RANK_ENABLED=false` 可整体关闭。**已有持仓的轮换**（资费仓正常轮换/硬退出、价差仓收敛后换套利）统一按同一未来窗口 `ROTATE_HORIZON_H` 的**共同窗口增量 USD** `rotate_advantage_usd = 切换候选窗口净收益 − 继续持有窗口净收益` 降序选首选与备选，年化仅展示；增量须超过最小优势才换。`PRICE_REQUIRE_POSITIVE_FUNDING=false`（默认）下负资费不直接拒绝，仅在净收益/年化不占优时自然落选；设为 `true` 才恢复旧正资费硬门槛。
- **价差估值**：价差收敛按 `PRICE_SPREAD_HAIRCUT`（默认 0.5，0~1 可调，1=按面值）保守折算，入场排序、持有和切换比较使用同一口径；收敛后仍按「剩余价差×折算 + 下一笔资费」对比市场最优资费套利净期望 USD。
- **轮换备选**：首选候选在执行前预检（接口/盘口/深度/余额/杠杆/入场结算窗口）不可执行时，按与首选同一口径（共同窗口增量 USD 降序）自动尝试后续候选；备选也必须超过同一最小优势（资费仓：共同窗口增量 USD 达标；价差仓：净期望 USD 超过继续持有价值且达最小优势）。全部不可行则保留原仓、绝不先平旧仓（唯一例外：资费翻转触发的 ROTATE 若所有新候选不可执行，直接平掉旧仓避免继续负 carry）；**预检失败仅冷却该候选组合 5 分钟（不冻结同币）**，同币其他交易所组合仍可作备选；真实执行失败（NO_FILL/NAKED/UNCERTAIN 等）仍按币种冷却。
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
- **候选资格与同币约束**：通过 listener 过滤链；非「疑似同名不同标的」；不在币种冷却期且该候选组合（币种+多/空交易所）不在候选级冷却期；`expected_net_pct > 0`。空仓 OPEN 备选池包含同币其他交易所组合（首选组合预检失败时同轮可改选同币另一组合）。候选按**组合身份**（币种+多腿交易所/合约+空腿交易所/合约）排除当前持仓同组合，**同币不同组合可作替换候选**（先比较、预检可执行且达最小优势才先平旧后开新）；`coin_blocked` 禁止本轮已占用币种、禁止其他未平仓位持有同币，空仓循环同样用 `open_coins` 防同币并开；任何时刻同币最多 1 个仓位。

### 强平预防：分级减仓 + 直连白名单划转 + 恢复

5 秒持仓巡检除原有告警/紧急全平外，默认启用分级强平预防（只作用于真实持仓；纸面客户端同样可模拟完整流程）：

1. **触发**：每腿强平缓冲消耗 `= (1 − 当前强平距离 / 初始强平距离) × 100%`；首次巡检拿到有效强平价时记录基线，任一腿消耗 ≥ `DELEVER_TRIGGER_CONSUMED_PCT`（默认 30%）触发。
2. **双腿同步减仓**：`close_partial` 对两腿同时发 reduce-only 单，按**当前剩余仓位的币数**减 `DELEVER_CLOSE_PCT`（默认 30%），跨合约乘数仍按币数对齐；优先贴盘口 IOC 限价，未成交/限价失败转市价兜底。两腿成交不齐 → 记 `PARTIAL_NAKED` 并立即全平残余；限价+市价都失败 → 保留原仓，按 `DELEVER_RETRY_S` 重试。每成功减仓一次重置强平基线并记录 `partial_delever` 成交；累计到 `DELEVER_MAX_STEPS`（默认 3）后风险仍恶化 → 紧急全平剩余仓位。
3. **盈利腿直连划转补保证金**：按双腿净利 `价差盈亏 − 平仓费 − 分摊入场费` 判断，仅当一腿净盈利、另一腿净亏损时从盈利腿交易所提现到亏损腿交易所（不走币安中转）；低于最低提现额/不够手续费 → 创建 `SKIPPED` 任务，不强行划转。路径：盈利腿 `期货→现货→提现(TRANSFER_NETWORK)→目标所现货→期货`。各所充值地址填 `TRANSFER_ADDRESS_*`（白名单地址）；`TRANSFER_MEMO_*` 仅 memo/tag 网络需要。**链暂停自动回退**：候选顺序为首网络 + `TRANSFER_FALLBACK_NETWORKS`（默认 `POLYGON,OPTIMISM`）；创建任务与提交提现前都会调用各所客户端的 `withdraw_network_available` 查询链级开关（OKX `/asset/currencies` 的 `canWd`、Gate `/wallet/currency_chains` 的 `is_withdraw_disabled/is_disabled`、Binance `/capital/config/getall` 的 `withdrawEnable`），主网络被暂停时自动切到下一个候选并记录事件；提现被交易所明确拒绝且错误文本指向暂停/维护时也自动换链重试一次；全部候选暂停则 `SKIPPED`/回滚到期货并 `FAILED`，结果不明（超时/断连）绝不换链重试。备用网络手续费按 `(源所, 网络)` 读取 `TRANSFER_FEE_BY_EXCHANGE_NETWORK`（实测 OKX Arbitrum One 0.0023、Binance ARBITRUM 0.2；Gate Arbitrum 链 `ARBEVM` 同合约原生 USDT）。已排除 Arbitrum（侧链确认慢），全局备用网络改为 Optimism：OKX `USDT-Optimism`、Binance `OPTIMISM`、Bybit 原生 `OP.E`、Gate `OPETH`、Bitget `optimism`；Bybit 的 USDT0 链（`OP/ARBI`）不映射、不参与回退。**Bybit 专用回退**：Bybit 的 `OP.E` 提现费 1U 太贵，通过 `TRANSFER_FALLBACK_NETWORKS_BY_EXCHANGE`（`TRANSFER_FALLBACK_NETWORKS_BYBIT=BSC,SOL`）单独设置 `POLYGON → BSC(0.15U) → SOL(0.5U)`，不影响其他交易所；选链时同时校验目标所充值支持（OKX `/asset/currencies` 的 `canDep`、Binance `depositEnable`，OKX 无 USDT-BSC 会自动跳过 BSC 选 SOL）；默认仍走 Polygon。
4. **异步状态机**：`core/funding.py` 的 `FundingRouter` 状态为 `CREATED → FUTURES_TO_SPOT → WITHDRAW_PENDING / WITHDRAW_DONE → DEPOSIT_CREDITED → COMPLETED`（终止态 `FAILED / SKIPPED`），任务与事件持久化在 `data/state.json` 的 `transfers`，由每次 5 秒巡检异步推进，不阻塞风控。提现提交前先落盘 `withdraw_inflight`，并记录 `withdraw_submitted_ts` 供到账时间窗匹配；进程中断、提现抛异常/超时等**结果不明** → 标记 `FAILED + ambiguous`（禁止自动重试/重复提现）；交易所**明确拒绝**（4xx/业务拒绝）→ 尝试把资金原路划回期货后 `FAILED`；查询显示交易所**明确终态失败/取消**（`TransferResult.final=True`）→ `FAILED` 并提示人工核对；状态查询异常或非终态失败保持 pending 下轮重试。`WITHDRAW_DONE` 阶段按各所充值记录核对（时间窗从 `withdraw_submitted_ts − 600s` 起、金额容差 `deposit_amount_matches`、记录 ID 去重），未匹配或接口异常保持 `WITHDRAW_DONE` 下轮重试，绝不假装到账；核对成功后以实际到账净额更新 `net_amount` 再划入期货。存在 `ambiguous` 或已提交后失败的任务时，禁止再创建新提现、禁止自动恢复，并暂停常规调仓策略，需人工核对；风控减仓/紧急全平仍照常执行。
5. **风险稳定后恢复**：减仓后标记 `delever_active`；仅当该仓位所有划转任务 `COMPLETED`、当前强平缓冲消耗 ≤ `DELEVER_RESTORE_MAX_CONSUMED_PCT`（默认 15%）、且自最后一次减仓/到账起连续稳定 `DELEVER_RESTORE_STABLE_S`（默认 120s）后，按原目标美元名义（默认每腿约 250U、5x 下保证金约 50U）和可用保证金恢复；恢复单子贴盘口 IOC 限价（`DELEVER_RESTORE_BATCHES` 批），保持两腿币数一致，按加权方式更新入场价/入场费/数量并重置强平基线。恢复未成交或不足最小金额 `DELEVER_RESTORE_MIN_USD` 时保留减仓状态，按 `DELEVER_RESTORE_RETRY_S` 节流重试；若剩余名义已回到原目标则不再加仓，直接完成恢复状态。`FAILED / SKIPPED` 任务会阻止自动恢复，不强行补仓；恢复过程出现裸仓同样停机。
6. **实盘说明**：纸面客户端完整模拟划转/提现/到账；五所真实客户端均已实现 `transfer_futures_to_spot` / `transfer_spot_to_futures` / `withdraw_usdt` / `withdraw_status` / `credit_spot_deposit`，并通过离线自检（`test_transfers.py`，不联网）。要点：Binance 划转/提现/充值记录走 SAPI 主站域名（`api.binance.com`），需 API Key 开通现货与合约账户间划转及提现权限；Bybit UTA 现货与衍生品共享余额，内部划转按 no-op 处理；Bitget UTA 共享余额，提现从 UTA 扣款，充值若进入资金账户会自动 `spot→uta` 划转（查询 `funding-assets` 与 UTA 余额，均不足则失败）；OKX 提现从资金账户(6)发起、交易账户为 18，提交前查询链上手续费并扣减（`amt = amount − fee`），充值到账账户按 `deposit-address` 返回值决定是否需 `6→18` 划转。实盘前仍需：正式 API Key 开通「内部划转 + 提现」权限并绑定正确出口 IP 白名单、配置 `TRANSFER_ADDRESS_*`/`TRANSFER_MEMO_*`/`TRANSFER_NETWORK`，再逐所小额实测。
7. **五所 Polygon(USDT) 实盘小额联调记录（2026-12-25/26）**：五所内部划转、GALA 开多→立即平仓均成功，持仓/挂单归零；所有真实单笔名义约 5.35U、5x。要点如下：
   - 去程（Binance→四所，Polygon）：OKX 15.3s、Gate 154.1s、Bybit 176.1s、Bitget 486.5s（观测范围约 15s～8min）；Binance 提现手续费 0.03 USDT/笔。
   - 回程（四所→Binance，Polygon）：Bybit 4.95U（fee 0.07，到账 4.88U）提交→Binance `completeTime` 281.1s；OKX 4.94U（fee 0.0031，到账 4.9369U）276.0s。Gate 4.94U API 提现被拒 `ADDRESS_NOT_USED` 后改为人工提现 4.9586U（fee 0.05，到账 4.9086U，提现单 `w106660628`）；Bitget 5.12U API 提现被拒 `code=40022` 后改为人工提现 5.151634U（fee 0.07，到账 5.081634U）。最终四笔回程均已入账币安现货。
   - Gate API 提现失败原因：Gate 的 API 提现只允许「已使用过（used）」或「已验证（verified）」地址；新加地址在 48 小时免验证生效前，网页/App 可通过安全验证提现，但 API 无法完成交互验证 → 返回 `ADDRESS_NOT_USED`。我方请求参数本身正确（`currency=USDT, chain=MATIC, address=0x3b...`，错误信息已解析出 `USDT-MATIC-...`）。用户手动提现一次后该地址变为已使用，`GET /api/v4/wallet/saved_address` 现在显示 `verified=1`；后续 API 提现同一地址可用，或等 48h 免验证生效。
   - Bitget `40022` 原因：新添加地址有 48 小时冷静限制；待冷静期结束或人工提现后即可。
   - 提现手续费（Polygon USDT，实测）：Binance 0.03、Bybit 0.07、Gate 0.05、Bitget 0.07、OKX 0.0031。`FundingRouter` 与纸面提现已按源所读取 `TRANSFER_FEE_BY_EXCHANGE` / `TRANSFER_FEE_USDT_<EX>`（默认值即上表），未配置时回落到 `TRANSFER_FEE_USDT`。Bybit 提现记录的 `amount` 已是扣费后净额，解析时勿再重复减 `withdrawFee`。
   - 对冲/双向模式与规格注意：Binance 双向模式不能带 `reduceOnly`；Gate 用带符号 `size`+`reduce_only`；Bitget/OKX hedge/long_short 用 `posSide`；Bybit hedge 必须 `positionIdx=1/2` 且平仓带 `reduceOnly`（客户端已自适应）。下单前必须先 `instrument()` 加载合约乘数（Gate/OKX GALA 为 10 币/张，其余为 1 币/张，否则会下出 10 倍名义额）。

### 第二轮三所小额提现实测（2026-12-25，Polygon USDT）
- 当前启用 `TRADING_EXCHANGES=binance,bybit,okx`，`TRANSFER_NETWORK=POLYGON`，Gate/Bitget 待冷静期/白名单问题解决后再加回。
- 从 Binance 现货（100.36119415 USDT）向 Bybit、OKX 各提交 50.03 USDT：Binance 记录 `amount=50`、`transactionFee=0.03`，实际扣款 50.03，目标所到账 50.0。Binance 剩余现货 0.30119415 USDT。
- Bybit：提交→链上/入账约 143.3s；到账 50.0，`available_usd()` 改用 USDT 币种余额后为 50.008168（原 `totalAvailableBalance` 因 USDT/USD 折价仅显示 49.979）。
- OKX：提交→链上/入账约 13.4s；到账 50.0（资金账户 50.02，含原 0.02），已手动划转 50.0 到交易账户（transfer id `3526084223`），交易可用 50.0005198569；稍后充值历史 `state` 变为 `2`，`credit_spot_deposit` 已匹配 `SUCCESS`（net 50.0）。
- 资金分配提示：`CAPITAL_USD=100`、`LEVERAGE=5` 时每腿名义 250U、保证金 50U；100U 仅够两个交易所各 50U 保证金，第三所暂无本金。exact 50U 保证金未预留开仓 taker 手续费（约 0.14U/腿）；现已由自动杠杆机制覆盖：名义仍 250U/腿，交易所杠杆自动从 5x 提到 6x（保证金约 41.67U）。
- 代理出口 IP 目前在 `104.28.230.4`；备用可加白名单地址 `104.28.230.6`。

### 第三轮三所实盘执行链路实测（2026-12-26 02:53 UTC+8，Bybit/OKX，250U/腿、6x）
- 背景：白名单已加 `104.28.230.6`；`NOTIONAL_ROUND_USD=50` 使每腿名义取整为 250U，50U 本金在 5x 下保证金+手续费不足，`_resolve_open_leverage` 自动把两腿交易所杠杆提到 6x（保证金约 41.67U）。进程内对齐时钟 skew −20.411s，未改系统时钟。
- 交易前只读校验：Bybit 可用 50.008168、OKX 可用 50.000520；两所 GALA 持仓 0、无活动挂单；GALA 乘数 Bybit 1 币/张、OKX 10 币/张；taker 费率 5.5/5.0 bps。
- 开仓（引擎同款 `ScaledHedgeExecutor.execute`，5 批 IOC 限价）：方向 long Bybit / short OKX（盘口价差 +0.3712%，下限 +0.0712%）；5/5 批 `FILLED`，状态 `HEDGED`，耗时 7.37s（首单 273ms，5 批完成于 1.38/2.51/3.32/5.56/7.37s）；币本位多空各 280720 GALA；Bybit 买 280720@0.000889 = 249.56U，OKX 卖 28072 张(×10)@0.00089182 = 250.35U；合并价差 +0.3177%。
- 开仓后实盘持仓：Bybit +280720 GALA、OKX −28072 张（−280720 GALA），无活动挂单。
- 平仓（引擎同款 `AtomicHedgeExecutor.close_position(prefer_limit=True)`，并发 reduce-only IOC 限价）：一次成功 `CLOSED`，`close_mode=limit_first`、无重试、无市价兜底；Bybit 卖 280720@0.000889，OKX 买 28072@0.00089305；发单 0.93s、总 4.51s。
- 平仓后核验：两所持仓 0/0、无活动挂单；最终 `pos_final={bybit:0, okx:0}`、`pending_final={bybit:[], okx:[]}`。
- 余额变化：Bybit 50.008168→49.733652（−0.2745U，纯双边手续费）；OKX 50.000520→49.404819（−0.5957U，其中平空买回价差约 −0.345U + 手续费约 −0.250U）；合计 −0.8702U（约单腿名义 0.35%）。
- 结论与边界：整数名义 + 自动 6x + 分批开仓 + reduce-only 平仓 + 持仓/挂单归零核验已在真实 Bybit/OKX 跑通；本次 3 秒内往返遇到 OKX 相对 Bybit 上行，平仓价差由 +0.318% 变为 −0.455%，产生约 0.35U 价差成本，叠加双边 taker 费约 0.52U，合计约 0.87U。该测试只验证执行机制，不代表策略收益；真实套利需持有至价差收敛/资费结算。Gate 未在本轮测试；`.env` 仍 `DRY_RUN=True`，未以实盘模式启动 `engine.main`。

### 第四轮实盘联调：Polygon 暂停自动走 Arbitrum + OKX→Gate 提现 + Bybit/Gate 开平仓 + Gate→Binance 提现测试（2026-12-26 03:08～03:15 UTC+8）
- 背景：OKX 的 `USDT-Polygon` 提现被暂停（`canWd=false`），新增「主网络暂停时自动回退备用网络」优化：`TRANSFER_FALLBACK_NETWORKS=ARBITRUM`，候选链顺序 `POLYGON → ARBITRUM`；`FundingRouter.create_task` 与 `process_task` 提交提现前都会调用各所 `withdraw_network_available` 检查链级开关（OKX `/asset/currencies` 的 `canWd`；Gate `/wallet/currency_chains` 的 `is_withdraw_disabled/is_disabled`；Binance `/capital/config/getall` 的 `withdrawEnable`），主链暂停自动切下一候选并记录事件；提现被明确拒绝且错误指向暂停/维护时自动换链重试一次；全部候选暂停则 `SKIPPED`/回滚回期货并 `FAILED`；超时/断连等「结果不明」绝不换链重试。Bybit 的 Arbitrum 链是 USDT0（`ARBI`），不映射、不参与回退。手续费按 `(源所, 网络)` 读取 `TRANSFER_FEE_BY_EXCHANGE_NETWORK`（实测 OKX Arbitrum One 0.0023、Binance ARBITRUM 0.2）；新增离线自检 `test_transfer_fallback.py` 36/36 通过。
- OKX→Gate 提现（自动回退 Arbitrum）：OKX 交易账户可用 49.404819、资金账户 0.02；候选链状态 `POLYGON=False, ARBITRUM=True`；交易账户→资金账户 49.40U（`transId 3526112005`，资金账户 49.42）；提现 49.41U 走 `USDT-Arbitrum One`（`wdId 453922494`，手续费 0.0023，净额 49.4077U）。
- 到账核验：OKX 提现状态 `PENDING → SUCCESS`；Gate 充值到账 49.4077U（与净额一致）；提交→交易所充值记录时间 130.33s，提交→本机检测到账 264.83s；随后 Gate 现货→合约划转 49.4077U（`transferId 2002292178830`），Gate 合约可用 49.40777687。
- Bybit/Gate 受控开平仓（250U/腿、6x、GALA）：Bybit 可用 49.73365182、Gate 可用 49.40777687；两所持仓 0、无活动挂单；GALA 乘数 Bybit 1 币/张、Gate 10 币/张；taker 费率 5.5/5.0 bps。方向 long Bybit / short Gate（盘口价差 −0.1125%，下限 −0.4125%）；引擎同款 `ScaledHedgeExecutor.execute` 5/5 批 `FILLED`（`HEDGED`，总耗时 5.95s，首单 273ms，第 5 批完成 5.95s）；币本位多空各 281350 GALA（Bybit 买 281350@0.000889 = 250.12U；Gate 卖 28135 张(×10)@0.000888 = 249.84U）。开仓后持仓 Bybit +281350 GALA、Gate −28135 张（−281350 GALA），无活动挂单。平仓用 `AtomicHedgeExecutor.close_position(prefer_limit=True)` 一次成功 `CLOSED`（`close_mode=limit_first`、无重试、无市价兜底）：Bybit 卖 281350@0.000888、Gate 买 28135@0.00089，并发发单 341ms、总 1.85s；平仓后两所持仓 0/0、无活动挂单。余额变化：Bybit 49.73365182→49.17732436（−0.5563U），Gate 49.40777687→48.59495672（−0.8128U），合计 −1.3691U（其中价差往返约 −0.84U + 双边 taker 费约 −0.53U；仅验证执行机制，不代表策略收益）。首次执行时 Bybit `set_leverage` 因客户端把瞬时异常吞成 False 而安全中止（未下单），重试后两所均为 6x。
- Gate→Binance 提现测试：Gate 候选链 `POLYGON=True, ARBITRUM=True`（均 enabled）→ 选择 Polygon；Gate 合约→现货 48.59U（`transferId 2002292179119`）；提交 API 提现 48.59U（地址 0x3b71…，手续费估算 0.05）被 Gate 明确拒绝：`HTTP 400 INVALID_PARAM_VALUE: Error: please try again after 24 hours.`（Gate 账户级 24 小时提现限制，与链无关；已保存地址 `verified=1`，最近提现记录仅 02:08 人工提现 w106660628）。脚本按预设回滚 Gate 现货→合约 48.59U（`transferId 2002286103455` 成功），Gate 合约可用恢复 48.59495672，无在途提现；未换链重试。当前资金留在 Gate 合约，等待 24h 限制解除后可用 API 提现，或人工提现 48.59U 到币安（Polygon fee 约 0.05）。
- 全量回归：18 个离线自检脚本全部通过（含新增 `test_transfer_fallback.py` 36/36、`test_transfers.py` 65/65）。

### 微观结构与摩擦覆盖入场门（GALA 磨损复盘后的落地，2026-12-26）
- **实盘磨损复盘**：Round3（Bybit/OKX）+ Round4（Bybit/Gate）两轮 250U/腿 6x GALA 合计磨损 2.2393U = 手续费 1.0502U（47%）+ 价差/tick 1.1892U（53%）。Round4 的 1.3691U 与公式 `250U × [2×(5.5+5.0)bps + 0.1125% + 0.225%] = 1.369U` 完全吻合；Round3 的 0.345U 为开平间隔内不利漂移。现有开仓（`ScaledHedgeExecutor` 分批 IOC 限价）与平仓（`close_position(prefer_limit=True)`）都是限价立即吃单（本质 taker），成交价=或优于限价，**不是挂单方式导致滑点**；磨损来自 4 笔 taker 费 + 粗 tick/盘口宽度。
- **落地位置**：`signals/listener.py` 只有聚合信号、没有盘口与 tick，因此四道门都放在 `engine._preflight`（开仓前最后一道、有实时 `books` 与 `instrument()`）：
  1. `MAX_LEG_SPREAD_PCT` 默认 2.0 → **0.35%**（单腿买一卖一价差上限；样本 BTW/INIT/PLAY <0.1%，不误杀正常山寨）
  2. `MAX_TICK_RATIO_BPS` 默认 **10bps**：`price_tick / 买一价 × 10000` 超限拒绝。标定：Binance 永续 24h 成交额 >$5M 的 207 个标的中仅 4 个 >10bps（TOSHIUSDT 14.5、GPROUSDT 14.0、GALAUSDT 11.2、ATOMUSDT 10.5），只拦约 2%；GALA 实测 1e-6/0.000889=11.25bps 被拦，BTW 1.1bps / INIT 0.56bps / PLAY 1.16bps 放行
  3. `ENTRY_MAX_NEG_SPREAD_PCT` 默认 **0.15%**：资费模式实时可执行交叉价差低于 −0.15% 拒绝（比提案 0.08% 宽松，避免拦掉正常小幅负价差机会）
  4. `MIN_FUNDING_FRICTION_RATIO` 默认 **1.3**：`horizon_yield_pct(gap_8h, ROTATE_HORIZON_H=24h)` ≥ `roundtrip_friction_pct`（4 笔 taker + 两腿盘口宽度）× 1.3 才开仓；采用与决策一致的 24h 持有期口径（不照搬提案固定 8h），高资费山寨（如 24h 预期 1.2%）不会被误杀；`policy.py` 新增 `leg_spread_pct` / `roundtrip_friction_pct`
  - 四道门均以 `0` 关闭；第 3/4 道只作用于 funding 模式，price 模式保留现有「实时价差 > 0 且 > 保本下限」逻辑；第 1/2 道对所有模式生效
- **方案对照**：优化四（运行期孤立持仓对账 `runtime_reconcile`→`EXTERNAL_POSITION_TAMPERED`/HALTED + `MIN_HOLD_MIN` 最短持有、资费衰减等待结算）仓库中已实现，未重复加；优化三（Maker-Taker 混合对冲，P2）**暂缓**：需 post-only 挂单/成交事件轮询/单腿裸露回补，改动面与实盘风险大，先保持现有两腿 IOC 限价双 taker 的确定性执行。
- 新增离线自检 `test_microstructure_filters.py` 19/19 通过（含 Round4 数字对账、GALA 拦截、正常山寨放行与开仓、三道开关置 0 放行、门槛比例边界）。

### 资费套利入场时点（混合结算周期放宽 + 4h/8h 最后 1 小时）
- **混合周期提前入场**：A 腿 1h 周期、B 腿 4h/8h 周期时，不再强制两腿都等到最后 1 小时；只要
  **1h 短周期腿是收款腿**（多腿 `rate_8h < 0` 或空腿 `rate_8h > 0`）即可放行，即使 B 腿尚未到结算窗口、
  费率随后翻转，A 腿也已在 1h 内收到资费可离场。`1h` 腿是付费腿仍拦截；两腿均 >1h 仍要求
  两腿都在距下次结算 ≤ `FUNDING_ENTRY_FINAL_WINDOW_S`（默认 `3600` 秒）的最后窗口内。
- **两腿均 >1h**：仍在最后窗口开放后允许**新开仓/轮换开新仓**；窗口之前本轮不下单、不冷却，等窗口开启后再评估。
  `price`（价差）模式、缺少 `next_funding_ts` 的旧数据以及 `FUNDING_ENTRY_FINAL_WINDOW_S=0` 时直接放行。
- 独立于 `ENTRY_SETTLE_GUARD` 的结算前 60s / 结算后 180s 波动保护：先通过上述窗口/混合周期条件，
  再避开结算瞬间；窗口结束后仍受结算波动保护约束。全部现有持仓与轮换候选同样执行该时点检查。
- 设计取舍：4h/8h 资费套利的收益只在结算点兑现，提前 3h/7h 建仓只会占用保证金并承担基差波动；
  如果市场上暂时没有 1h 候选、也没有进入最后 1 小时的 4h/8h 候选，引擎会保持空仓等待下一次机会。

### 收益腿 TTF 保护（可选，默认关闭）
- 配置 `PROFIT_LEG_TTF_GUARD_S=N`（秒，默认 `0` 关闭；实盘可按需设为 300 左右）：收益腿距下次资费结算不足 N 秒时，
  **普通平仓 / 轮换离场**延后评估，避免刚平掉就错过正向结算
- 收益腿识别：`last_long_rate_8h_pct < 0` → 多腿收资费；`last_short_rate_8h_pct > 0` → 空腿收资费；并要求
  下一笔资费净收入预估 `next_funding_income_usd > 0`（两腿同时结算但净收入 ≤ 0 时不保护）
- 只检查**实际收款腿**的即将结算时间；两腿都是收益腿时取较晚的结算时间，延后到 `结算时间 + EXIT_SETTLE_POST_S`
  再评估；过期时间戳按该腿结算周期（1/4/8h）滚动到下一次结算再判断
- 延后时日志记录 `离场保护：...普通/轮换离场延后至 HH:MM:SS 再评估（紧急风控/分级减仓不受限）`
- **紧急风控、分级减仓、强平/ADL 处理不受 TTF 窗口限制**，始终优先执行；TTF 只影响普通 `CLOSE` / `ROTATE`；基差超额止盈触发时明确绕过 TTF/结算窗口直接锁利

### 真实资金费流水校准（Income History，结算点事件驱动）
- 估算 `funding_est_usd` 只是费率差×时间预估；当监测到**下一笔结算时间前进**（刚跨过 00:00/04:00/08:00 等结算点）
  后延迟 `FUNDING_INCOME_SYNC_DELAY_S`（默认 90s，建议 60~120s）触发一次，通过五所只读资金费收支接口
  （Binance `/fapi/v1/income?incomeType=FUNDING_FEE`、Bybit `get_transaction_log`、Gate/Bitget/OKX 对应流水）
  拉取刚结算的 `actual_funding_income`。
- 按交易所/合约/时间窗口（`FUNDING_INCOME_SYNC_MATCH_TOL_S=900s`）匹配本地结算记录，用真实流水校准/修正账本累计盈亏，
  并把真实收入作为基准事件写入审计链（`FUNDING_INCOME_SYNC`），不再只依赖纸面预估；流水未出账/拉取失败保留
  `pending_income_sync` 按 `FUNDING_INCOME_SYNC_RETRY_S=60s` 重试（最多 `FUNDING_INCOME_SYNC_MAX_ATTEMPTS=10`），
  平仓后仍未同步的结算在账本校准中补记。
- 配置：`FUNDING_INCOME_SYNC_ENABLED=true` / `FUNDING_INCOME_SYNC_DELAY_S=90` / `FUNDING_INCOME_SYNC_RETRY_S=60` /
  `FUNDING_INCOME_SYNC_MAX_ATTEMPTS=10` / `FUNDING_INCOME_SYNC_MATCH_TOL_S=900`。

### 巡检维护、心跳与异常隔离（工作流不中断）
- **双线程物理隔离（Watchdog / 5s Monitor）**：主线程负责信号拉取、策略决策、分批 IOC 建仓与轮换；独立 Watchdog
  线程每隔 `WATCHDOG_INTERVAL_S`（默认 3s，3~5s）只调用两腿 `position_risk` 查强平价/未结数量，与主线程共享
  `state.positions`（执行器 `_exec_lock` 串行化下单）。最高执行特权：一旦强平缓冲消耗超过
  `DELEVER_TRIGGER_CONSUMED_PCT` 或单腿出现暴风骤雨式净敞口，立即置 `state.emergency_flag=True` 打断主线程
  （主线程在轮次/拉信号后/动作执行前检查并停止常规策略），并由 Watchdog 绕过常规流程直接发送紧急市价平仓单
  （`_emergency_close`）；退出时 `run_forever` 负责 stop 事件与 `join(timeout=WATCHDOG_EXIT_TIMEOUT_S)`。
  原有 30% 分级减仓（delever）语义保留：先按分级减仓/划转恢复流程处理，升级到紧急阈值时 Watchdog 才全平。
- **异常隔离不退出**：每轮 `run_once` 与每拍 5 秒持仓巡检 `run_guard_once` 均单独 try/except；异常只记录日志、写账本 `ENGINE_ERROR`（`phase="run_once"` / `"guard_once"`）、发 `engine-error-*` CRITICAL 告警并继续下一轮/下一拍，绝不因单次网络/接口异常停止维护；`halted`、裸仓等账本级异常仍按原规则停机。
- **心跳文件**：引擎运行时原子写 `<state 文件名>_heartbeat.json`（默认 `data/state_heartbeat.json`；随 `--state` 变化），包含 `pid/running/mode/cycle/open_positions/positions/halted/maintain_only/last_cycle_ts/last_guard_ts/consecutive_errors/last_error/exit_reason` 等；正常退出在 `finally` 中写 `running=false`。`--status` 输出 `heartbeat` / `maintenance` 字段与诊断告警。
- **启动 stale 检查**：有持仓启动时若未发现心跳文件、上次进程已退出（`running=false`）或心跳停止超过 `HEARTBEAT_STALE_S`（默认 60s）→ 日志 ⚠、账本 `STALE_MAINTENANCE_ON_START`、`stale-maintenance` WARN 告警，提示持仓可能未被巡检维护并立即恢复巡检；心跳的 `open_positions`/`positions` 与当前账本不一致时同样告警。
- **有限轮次自动维护**：`--iterations N` 用完仍有持仓时，默认（`MAINTAIN_AFTER_ITERATIONS=true` 且未加 `--exit-after-iterations`）自动进入维护模式：继续每 `MONITOR_INTERVAL_S` 巡检 + 每轮盯市/离场策略（可 ROTATE/CLOSE），**禁止新开空仓**（跳过 OPEN 动作），直到持仓清零（`exit_reason="maintain_flat"`）或引擎停机（`halted`）；进入时写 `MAINTAIN_MODE` 审计与 `maintain-mode` WARN 告警。
- **强制退出持仓告警**：加 `--exit-after-iterations` 或设 `MAINTAIN_AFTER_ITERATIONS=false` 时，轮次用完立即退出；若仍有持仓 → 日志 `! 引擎退出时仍有 n 个持仓未被维护…`、账本 `ENGINE_STOP_WITH_POSITIONS`、`stop-with-positions` CRITICAL 告警（同一进程内幂等）；`halted` 退出同样写心跳 `exit_reason="halted"`。
- **`--maintain-only`**：独立维护模式，不要求先开仓/轮次；跳过空仓新开仓动作（`act.type=="OPEN"`），仅维持现有持仓的 5 秒巡检、盯市与离场/轮换（`CLOSE` 直接平仓；`ROTATE` 为先平旧后开新的换仓，不增加仓位名额，仍按策略与最小优势门槛执行）；无持仓时立即退出（`maintain_flat`）。

### 基差收益模型（`core/basis.py` / `core/basis_history.py`，只记录/展示/审计）
- **数据来源**：不本地保存全市场历史；仅在候选开仓前、实际开仓、持仓时按需向两腿交易所公开 1h K 线接口拉取最近 `BASIS_HISTORY_DAYS=30` 天历史，按时间戳对齐并归一化为可执行基差；同组合缓存复用（`BASIS_CACHE_S`），失败按 `BASIS_BACKFILL_RETRY_S` 重试；**ArtemonTools 不参与可执行/成交基差**。
- **三口径**：观察基差 `observation_basis`、可执行基差 `executable_basis`（按盘口/滑点/费用可成交口径）、成交基差 `fill_basis`；基差身份 `basis_identity` 含两腿交易所/合约/乘数/数量对齐。
- **预测与状态**：固定 1/4/8/12/24h 期限 `HORIZONS_H` 输出预测；统计样本不足标 `insufficient` 不输出预测值；基差状态 `FAVORABLE / NEUTRAL / ADVERSE / EXTREME_ADVERSE`，三情景（不变/收敛至0/顺向）与综合预期 `expected_net_pnl`；持仓监控 `position_basis_snapshot`、实际收益归因 `basis_pnl_attribution` / `directional_basis_pnl`。
- **候选筛选（Top N + 有限探索）**：保留资金费 Top N 全部候选，额外 `BASIS_DECISION_EXPLORE_N`（默认 2）只从 Top N 之外选择，按资金费收益分层 + 饱和历史质量（覆盖/近因，不按样本量线性加权）+ 周期轮换；完整组合身份去重；总富化请求受预算与时间上限约束，基差不可用/超时/异常仅把该候选基差退化为 0，不影响原资金费候选可执行性。
- **预测有效期**：`last_basis_decision` 保存 `prediction_as_of / prediction_expires_at / prediction_age_s / source_quote_ts / prediction_stale_reason`；有效期由预测周期、K 线/轮询更新频率与历史衰减半衰期动态计算；过期或刷新失败立即按 0 处理，不自动平仓、不影响独立实际风险巡检；重启加载旧状态不会复活过期预测。
- **预测周期匹配**：`decision_horizon_plan` 精确命中 → exact；相邻周期仅通过严格因果历史线性验证才做时间插值（记录目标窗口/采用窗口/权重/方式），未通过回退较短周期，超出 1-24h 范围不提供正向加成。
- **收益口径**：`raw_expected_basis_pnl_usd` 与 `adjusted_expected_basis_pnl_usd` 严格分离；`expected_trading_cost_usd = expected_fees_usd + expected_slippage_usd`；平仓账本记录 `realized_basis_pnl_usd`（归因，不重复加入总收益）/`realized_funding_pnl_usd`/`realized_fee_usd`/`unrealized_pnl_usd`。
- **实时留痕**：仅实际开仓/持仓组合按 `BASIS_LIVE_RECORD_INTERVAL_S` 记录观察点并写账本关联 `trade_id`（`BASIS_*` 事件），历史落盘 `data/basis_history/`；所有新字段仅用于记录/展示/审计，**不改变候选排序与自动交易决策**。

### 风控闸
- **最少持有期** `MIN_HOLD_MIN`：期内不因「更优机会」轮换，但仍响应「优势消失」
- **数据异常不永久停机**：仓位巡检连续取不到完整数据达 `MONITOR_STALE_PAUSE_CYCLES` 轮 → 自动暂停交易决策（不盲目平仓、不置 `halted`）；数据恢复后自动继续。真正 `HALT` 只留给裸仓/两腿归零等账本异常
- **冷却**：平仓冷却 `COOLDOWN_MIN`（默认 30min）按币种；`OPEN_FAIL_COOLDOWN_MIN`（默认 5min）分两级——**预检失败仅冷却候选组合**（`CAND|币种|多腿所|空腿所`，同币其他组合不受影响），**真实执行失败**（NO_FILL/RECOVERED/NAKED/UNCERTAIN 等）仍冷却币种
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
TRADING_EXCHANGES=binance,bybit,okx   # 白名单（支持 binance/bybit/gate/bitget/okx；当前先启用三所）
CAPITAL_USD=100            # 总本金（USDT），两边交易所均分
LEVERAGE=5                 # 基础杠杆：每腿名义 = 本金/2 × 杠杆
ORDER_SIZE_USD=0           # >0 时覆盖每腿名义仓位
NOTIONAL_ROUND_USD=50      # 每腿名义取整步长（250/300/500U 等）；0=不取整
MAX_LEVERAGE=10            # 余额略不足时自动提高杠杆的上限（名义不变）
MARGIN_BUFFER_PCT=0        # 开仓前余额缓冲要求（%）
FEE_REFRESH_S=1800         # 实时费率档刷新间隔（秒）
ENTRY_BATCHES=5            # 分几批建仓
ENTRY_SLIP_TOL_PCT=0.3     # 合并均价价差最多比初始参考差多少（%）
ENTRY_BATCH_TOL_BPS=10     # 单批单腿限价最多让多少（bps）
ENTRY_BATCH_RETRIES=2      # 单批挂不进重试次数
ENTRY_BATCH_PAUSE_S=0.2    # 已成交批次之间的间隔（秒）
ENTRY_NOFILL_RETRY_WAIT_S=2.0  # 两腿均未成交后等待多久按最新盘口重挂（秒；IOC 未成交单已自动撤销）
PAGES=1                    # 每轮信号拉取页数
MAX_POSITIONS=1            # 同时持有仓位上限
EXIT_MIN_APR=60            # 实时 APR 低于此值算优势消失
EXIT_CONFIRM_CYCLES=2      # 连续 N 轮才确认
ROTATE_HORIZON_H=24        # 共同未来窗口（小时）：成本摊销/时薪/轮换增量收益比较
ROTATE_MIN_ADVANTAGE_USD=0.10   # 轮换最小增量净收益（USD）
ROTATE_MIN_ADVANTAGE_PCT=0.10   # 轮换最小增量净收益（%×名义，取较大值）
BASIS_TAKE_PROFIT_ENABLED=true  # 基差超额止盈（仅资费仓，扣平仓成本后达门槛直接平仓锁利）
BASIS_TAKE_PROFIT_MULT=1.5      # 止盈门槛倍数：预期 ROTATE_HORIZON_H 资费 × 倍数
BASIS_TAKE_PROFIT_MIN_USD=0.30  # 止盈门槛下限（USD，净额）
MIN_HOLD_MIN=15            # 最短持有分钟
COOLDOWN_MIN=30            # 平仓后同币冷却分钟
OPEN_FAIL_COOLDOWN_MIN=5   # 开仓失败冷却分钟
MAX_OPENS_PER_DAY=12       # 单日开仓上限
SLIPPAGE_BPS=2             # 成本估算单腿滑点
MAX_LEG_SPREAD_PCT=0.35    # 单腿盘口价差上限（%），超过拒开；0=不限
MAX_TICK_RATIO_BPS=10.0    # 最小价格跳动/买一价上限（bps），粗 tick 拒开；0=不限
ENTRY_MAX_NEG_SPREAD_PCT=0.15  # 资费模式实时可执行交叉价差最大负值（%），超过拒开；0=不限
MIN_FUNDING_FRICTION_RATIO=1.3  # 持有期预期资费 ≥ 往返硬摩擦×倍数才开仓；0=不限
MAX_BOOK_AGE_MS=2000       # 盘口数据最大年龄（ms，本地接收/交易所时间戳），过期拒开；0=关闭
MAX_CROSS_EXCHANGE_SKEW_MS=1000  # 两腿盘口交易所时间戳最大偏差（ms），超限视为不同步拒开；0=关闭
ORDER_TIMEOUT_S=5          # 下单 POST 短超时（秒）
QUERY_TIMEOUT_S=10         # 查询/回查/盘口/持仓超时（秒）
ENTRY_REQUIRE_BOOK=true    # 实时盘口不可用 fail-closed 拒绝开仓
ENTRY_MAX_LIVE_SPREAD_DRIFT_PCT=1.0  # 实时价差相对信号价差最大漂移（%）；0=关闭
ENTRY_DEPTH_CHECK=true     # 盘口深度/VWAP 冲击检查
ENTRY_DEPTH_LIMIT=20       # 深度检查取前 N 档
ENTRY_MAX_DEPTH_IMPACT_BPS=50  # 单腿 VWAP 冲击上限（bps）
ENTRY_BLACKLIST_COINS=     # 手动币种黑名单，逗号分隔
ENTRY_BLACKLIST_SYMBOLS=   # 手动合约黑名单，逗号分隔
ENTRY_SETTLE_GUARD=true     # 结算前 EXIT_SETTLE_PRE_S / 结算后 EXIT_SETTLE_POST_S 波动窗口内拦截新开/轮换
FUNDING_ENTRY_FINAL_WINDOW_S=3600  # 资费模式下 >1h 结算腿只在结算前最后 N 秒允许新开/轮换；1h 短周期收款腿可混合周期提前入场；0=关闭
RUNTIME_RECONCILE_ENABLED=true     # 运行期轻量对账（每轮/每 60s 只查两腿 symbol，外部孤立/幽灵仓→HALTED）
RUNTIME_RECONCILE_INTERVAL_S=60
RUNTIME_RECONCILE_MIN_LOT_QTY=0    # 0=自动取交易所合约最小下单量；>0 强制阈值（原生张数）
WATCHDOG_ENABLED=true              # 独立 Watchdog 线程（5s 风控与新主线程物理隔离）
WATCHDOG_INTERVAL_S=3.0
WATCHDOG_MAIN_STALE_S=12.0
WATCHDOG_EXIT_TIMEOUT_S=2.0
FUNDING_CASHFLOW_RANK_ENABLED=true # 最后 1h 现金流排序总开关；false=完全退化旧年化排序
FUNDING_CASHFLOW_SCORE_WINDOW_S=3600   # TTF<=1h 才把 Next_Funding_USD 计入 Score_1h
FUNDING_CASHFLOW_BOOST_WINDOW_S=2700   # 距下次结算<=45min 命中 Cashflow Boost
FUNDING_CASHFLOW_BOOST_MULT=1.35       # Cashflow Boost 排序权重乘数
FUNDING_CASHFLOW_MIN_HORIZON_S=60      # 有效持有期下限（秒），防除零/极端放大
FUNDING_INCOME_SYNC_ENABLED=true   # 结算点前进后延迟拉真实资金费流水校准估算
FUNDING_INCOME_SYNC_DELAY_S=90
FUNDING_INCOME_SYNC_RETRY_S=60
FUNDING_INCOME_SYNC_MAX_ATTEMPTS=10
FUNDING_INCOME_SYNC_MATCH_TOL_S=900
CLOSE_LIMIT_FIRST=true      # 普通平仓/轮换优先执行侧盘口 reduce-only IOC 限价，未成交再市价兜底；紧急风控始终纯市价
CLOSE_LIMIT_SLIPPAGE_BPS=5.0  # 平仓 IOC 限价相对执行侧盘口的最大让价（bps）
CLOSE_LIMIT_RETRIES=1       # 每腿平仓限价刷新重试次数（耗尽后市价兜底）
CLOSE_LIMIT_RETRY_PAUSE_S=0.05  # 平仓补单循环间隔（秒）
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
FUNDING_FLIP_EXIT_CONFIRM_CYCLES=1  # 资费翻转为亏损(gap≤0)连续 N 轮确认后直接平仓/轮换（默认 1=当轮）
FUNDING_FLIP_IGNORE_POST_SETTLE_GUARD=true  # 资费翻转且两腿已结算后忽略结算后稳定窗（结算前仍保护）
FUNDING_DECAY_WAIT_SETTLEMENT=true  # 资费衰减但仍为正：true=先吃完一次资费再比较；false=旧行为
MAINTAIN_AFTER_ITERATIONS=true      # --iterations 用完后仍有持仓自动进入维护模式（禁止新开空仓，直到清零/停机）
HEARTBEAT_STALE_S=60                # 心跳过期阈值（秒）；启动/--status 据此告警有持仓但未维护
MAX_FUNDING_AGE_S=180          # 资金费率信号最大年龄（秒），超过拒绝开仓；0=关闭
MAX_CONTRACT_MULT_DIFF_PCT=1.0 # 信号乘数 vs 交易所实时规格允许偏差（%）
FUNDING_SPIKE_ENABLED=true     # 72h 资金费尖峰检测（只记录/告警，不改排序与开仓）
FUNDING_SPIKE_LOOKBACK_H=72
FUNDING_SPIKE_MIN_SAMPLES=6
FUNDING_SPIKE_Z=4.0            # 稳健 z 阈值（需同时满足绝对偏离下限）
FUNDING_SPIKE_DEV_PCT=0.05
FUNDING_SPIKE_MAD_FLOOR_PCT=0.005
FUNDING_SPIKE_RECENT_N=3
FUNDING_SPIKE_CACHE_S=1800
FUNDING_SPIKE_TOP_N=10
FUNDING_SPIKE_ALERT=true
FUNDING_SPIKE_ALERT_REPEAT_S=21600  # 同一候选持续异常的最短重复提醒间隔（秒，默认 6h；0=仅新出现/升级时提醒）
CASHFLOW_HORIZONS_H=6,12,24    # 资金费逐笔现金流模拟展望（小时，仅展示/审计）
CASHFLOW_LOG=true
LEDGER_ENABLED=true            # 独立审计账本 data/trade_ledger.jsonl + data/trade_events.jsonl
LEDGER_BACKUP_INTERVAL_S=3600  # 定时备份间隔（秒）；备份到 data/ledger_backups/
LEDGER_BACKUP_KEEP=24
AUDIT_TOP_N=20                 # 候选/决策审计快照保留条数
AUDIT_RAW_TOP_N=10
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
# 2026-12 五所 Polygon(USDT) 实测：去程 15s～486s，回程约 4.6～4.7min；手续费见上文实测表
TRANSFER_NETWORK=POLYGON
# 主网络被交易所暂停提现时按顺序自动尝试的备用网络（留空=不回退）；已映射 OPTIMISM，已排除 Arbitrum
TRANSFER_FALLBACK_NETWORKS=OPTIMISM
# Bybit 专用备用网络：OP.E 手续费 1U 太贵，改走 BSC(0.15U)→SOL(0.5U)
TRANSFER_FALLBACK_NETWORKS_BYBIT=BSC,SOL
TRANSFER_MIN_WITHDRAW_USDT=1
TRANSFER_FEE_USDT=0.07           # 兜底估算；单所优先读 TRANSFER_FEE_USDT_<EX>（实测 Binance 0.03 / Bybit 0.07 / OKX 0.0031）
TRANSFER_FEE_USDT_BINANCE=0.03
TRANSFER_FEE_USDT_BYBIT=0.07
TRANSFER_FEE_USDT_OKX=0.0031
# 备用网络实测手续费（按 (源所, 网络)）；未配置时回落该所主网络费率
TRANSFER_FEE_USDT_OKX_OPTIMISM=0.008
TRANSFER_FEE_USDT_BINANCE_OPTIMISM=0.04
TRANSFER_FEE_USDT_BYBIT_OPTIMISM=1.0
TRANSFER_FEE_USDT_BITGET_OPTIMISM=0.014
# 直连提现充值地址（白名单）按目标交易所填：
# TRANSFER_ADDRESS_BINANCE / _BYBIT / _GATE / _BITGET / _OKX；部分网络另填 TRANSFER_MEMO_*
# 单向告警（全部留空=关闭）：
# ALERT_WEBHOOK_URL= / ALERT_TELEGRAM_BOT_TOKEN= + ALERT_TELEGRAM_CHAT_ID=
# ALERT_DISCORD_WEBHOOK_URL= / ALERT_WECOM_WEBHOOK_URL=
# ALERT_TIMEOUT_S=5 / ALERT_DEDUP_S=60
```

## 审查项新增功能（1 / 2 / 4 / 5 / 6 / 7 / 8；第 3 项动态仓位缩放未实现）

| 项 | 状态 | 行为 | 是否改变交易决策 |
|---|---|---|---|
| 1 价差 4h 窗口增强统计 | 已实现 | 保留 4h 主模型，窗口内追加中位收敛速度/波动/收敛区间/缩小频率/最大不利扩张/可靠性评级 | 否（仅展示与说明） |
| 2 资金费现金流模拟 | 已实现 | 6/12/24h 逐笔结算模拟（收入/支出分列）+ 实收/预测对比 | 否（仅展示与审计） |
| 3 动态仓位缩放 | **未实现** | 维持固定 100U/2×5x（每腿约 250U）规则 | — |
| 4 资金费异常尖峰检测 | 已实现 | 72h 历史中位数/MAD/稳健 z/近期方向与反转，给候选加风险标记 | 否（只记录/告警） |
| 5 数据质量独立硬门槛 | 已实现 | 每项独立 fail-closed，任一关键项失败即拒绝开仓，无综合评分 | 是（直接拒开） |
| 6 独立交易审计账本 | 已实现 | `data/trade_ledger.jsonl` + `data/trade_events.jsonl` 追加式哈希链 + 备份 | 否（写失败不阻塞交易/紧急平仓） |
| 7 五态运行状态机 | 已实现（阶段一） | NORMAL/DEGRADED/RECOVERING/EMERGENCY/HALTED 定义、转换与持久化 | 是（决定交易/巡检资格） |
| 8 离线回测与收益归因 | 已实现 | 独立 `research/backtest.py`，四策略对比 + 归因恒等式 + 防未来数据 | 否（不接入实盘引擎） |

### 1) 价差 4h 窗口增强统计（`signals/spread_history.py`）
- **不改变**原 4h 主模型：`ok / speed_pct_h / hours / narrow_freq_pct` 判定与开仓/排序逻辑完全不变，也不新增其他时间窗口作为入场条件。
- 在 4h 窗口内追加统计并写入日志/候选 `conv` 字段：`median_speed_pct_h`（单步速度中位数）、`speed_std_pct_h`（样本波动）、`t_low_h / t_high_h`（按均值±标准差估算的收敛时间区间，波动大于均值时上界为 None）、`max_adverse_expansion_pct`（单步最大不利扩张幅度）、`reliability`（高/中/低，由样本量、缩小频率、变异系数、最大不利扩张/当前价差四项 8 分制打分）及 `reliability_note`。
- 可靠性只用于展示和解释「预计收敛时间」的可信度，不改变候选年化/净收益排序与门槛；样本不足、均速 ≤ 0 等仍按原 fail-closed 门槛处理。

### 2) 资金费逐笔现金流模拟（`core/cashflow.py`）
- 对候选两腿与已持仓，按**两所各自真实结算时间**与结算周期生成未来 `CASHFLOW_HORIZONS_H`（默认 6/12/24h）内每一次结算事件：多腿 `sign=-rate`、空腿 `sign=+rate`，金额 `sign × (rate_8h_pct/100) × (interval_h/8) × 名义`；每次结算**收入与支出分列**，并处理结算周期变化与费率更新。
- 持仓每轮盯市刷新 `cashflow_forecast`；实际发生结算时按当时观测费率记录到 `cashflow_settlements`（`record_settlement`，`source="settlement_observed_rate"`），并汇总「预测 vs 实际已收」。
- **第一阶段仅展示/审计**（`CASHFLOW_LOG=true`，账本 `CASHFLOW_FORECAST` / `FUNDING_SETTLEMENT` 事件），不参与开仓/轮换决策；已观测结算按公开费率信号估算，不是交易所资金费账单，真实实收对账仍需接入交易所收入流水（见待办）。

### 4) 资金费异常尖峰检测（`signals/funding_history.py`）
- 基于过去 `FUNDING_SPIKE_LOOKBACK_H=72` 小时已结算费率（五所公开 funding history，缓存 `FUNDING_SPIKE_CACHE_S=1800`）：计算中位数、MAD、当前偏离、稳健 z `(当前-中位)/max(1.4826×MAD, 地板值)`；检查最近 `FUNDING_SPIKE_RECENT_N=3` 次变化方向、方向翻转与符号翻转。
- 级别 `insufficient / normal / watch / spike`：极端费率须**同时**满足绝对偏离 `≥ FUNDING_SPIKE_DEV_PCT` 与稳健 z `≥ FUNDING_SPIKE_Z`（不把固定 5 倍阈值当唯一标准，避免低波动币误判）；最近一跳突变或反转且偏离明显记 `watch`。
- 候选聚合两腿结果（取更严重级别、合并标记），日志/候选字段与账本 `FUNDING_SPIKE` 事件记录，`FUNDING_SPIKE_ALERT=true` 时发告警；**第一阶段不改变候选排序与开仓规则**。
- **告警防刷屏**：按候选（模式/币种/多空交易所）记录异常状态，仅在**新出现、等级升级（watch→spike）或距上次提醒超过 `FUNDING_SPIKE_ALERT_REPEAT_S`（默认 6h，0=仅状态变化）**时提醒；恢复正常后再次异常会重新提醒；同一轮多条异常合并为一条 QQ 摘要（最多列 10 条，其余写日志/审计）；日志每轮仍完整记录检测结果。

### 5) 数据质量独立硬门槛（`core/data_quality.py` + `_preflight`）
- **不做综合评分**，每一项独立校验、fail-closed，任一关键项失败直接拒绝开仓：
  1. 盘口更新时间：本地接收年龄 `> MAX_BOOK_AGE_MS`、交易所时间戳年龄 `> MAX_BOOK_AGE_MS + MAX_CROSS_EXCHANGE_SKEW_MS` → 拒绝；
  2. 跨所行情时间偏差 `> MAX_CROSS_EXCHANGE_SKEW_MS` → 拒绝；
  3. 盘口时间戳元数据缺失 → 拒绝（无法核验新鲜度）；
  4. WebSocket/实时流连接状态：断开或无最新消息时间/流过期 → 拒绝（REST 模式由盘口时间戳门槛覆盖）；
  5. 买一卖一完整性：缺失/非有限/非正/倒挂 → 拒绝；
  6. 盘口深度/VWAP 冲击：深度不足或冲击超 `ENTRY_MAX_DEPTH_IMPACT_BPS` → 拒绝；
  7. 资金费率更新时间：信号/两腿费率时间超过 `MAX_FUNDING_AGE_S` 或缺失 → 拒绝；
  8. 合约规格/乘数一致性：乘数非正或实盘实时乘数与信号偏差 `> MAX_CONTRACT_MULT_DIFF_PCT%` 或规格查询失败 → 拒绝；
  9. 合约类型：仅允许加密永续；股票/商品/外汇/ETF/TradFi 等非加密合约（Binance `TRADIFI_*`/`underlyingType≠COIN`、Bybit `symbolType` 非加密或 `marketRegion` 非空）或类型查询失败 → 拒绝。
- 未接入真实 WebSocket 客户端的 REST/纸面路径 `feed_status` 检查跳过，由盘口时间戳兜底。

### 6) 独立交易审计账本（`core/ledger.py`）
- 两个追加式 JSONL，与 `state.json` 完全分离：`data/trade_ledger.jsonl`（交易级：`OPEN` / `CLOSE` / `PARTIAL_CLOSE`）与 `data/trade_events.jsonl`（事件级：候选快照与排名、`DECISION`、`ROTATION`、预检拒绝、开/平仓异常、资金费尖峰、现金流预测/结算、分级减仓/划转/恢复、`STATE_TRANSITION`、`RECONCILE` 等）。
- 每条记录含唯一 `event_id`、交易关联 `trade_id`、递增 `seq`、规范 JSON 的 `prev_hash` + `checksum`（SHA-256 哈希链）；重复 `event_id` 跳过；历史只追加不覆盖。
- `LEDGER_BACKUP_INTERVAL_S` 定时备份至 `data/ledger_backups/` 并只保留最近 `LEDGER_BACKUP_KEEP` 份；`python engine.py --backup-ledger` 可立即备份，`--ledger-verify` 校验哈希链（0=一致，2=损坏/不一致），`--status` 输出账本摘要与校验结果。
- **写失败只记录错误、不抛异常**，绝不阻塞交易、风控与紧急平仓；账本仅作审计副本，不替代 `state.json` 作为恢复事实来源。

### 7) 五态运行状态机（`core/runtime_state.py` + `core/state.py`，阶段一）
- 状态与含义：
  - `NORMAL`：正常交易（唯一允许常规开仓/轮换的状态）；
  - `DEGRADED`：行情/持仓数据异常或不完整 → 禁止新开仓/轮换，5 秒巡检与风险处置继续，**不必然意味着已有裸仓**；数据恢复完整后回 `NORMAL`；
  - `RECOVERING`：启动对账/恢复订单状态后等待首轮巡检确认 → 禁止盲目重新下单与常规开仓；首轮巡检确认完整后回 `NORMAL`，若发现减仓/划转/未完成风险处置则转 `EMERGENCY`；
  - `EMERGENCY`：裸仓/紧急风险处置（紧急全平、分级减仓、补保证金恢复）→ 允许必要风险处置，暂停常规交易决策；风险解除后回 `NORMAL`；
  - `HALTED`：裸仓/对账失败/账本异常等终止自动交易，等待人工；**不阻止** `--status` 查询、`--reconcile` 对账、`--ledger-verify`/`--backup-ledger` 与 `--clear-halt` 恢复操作。
- 转换条件与合法转移表在 `core/runtime_state.py`（`HALTED` 仅允许人工恢复路径离开）；状态、原因、变更时间与最近 100 条转换历史持久化到 `state.json`（version 2：`runtime_state / state_reason / state_changed_ts / state_history`），并写入账本 `STATE_TRANSITION` 事件。
- `--clear-halt`：有持仓 → 进入 `RECOVERING`（先经首轮巡检确认），无持仓 → `NORMAL`；启动仍会先做强制对账，不一致会再次停机。
- 阶段一只完成定义、转换条件与持久化，未对 `engine.py` 做整体架构重构。

### 8) 离线回测与收益归因（`research/backtest.py`）
- **独立研究模块**：只依赖标准库，不导入引擎/执行器/信号/配置模块，不接入实盘引擎；CLI：`python -m research.backtest --input snaps.json --out result.json [--strategies ...] [--pretty]`。
- **基差策略对照**：`--basis-compare` 在同一数据/资金/成本/执行假设下对比 A 仅资金费、B 原始基差预测（仅研究）、C 保守调整基差、D 保守基差+有效期；指标含净收益/回撤/胜率/盈亏比/平均持仓/交易/轮换/手续费/滑点/资金费/基差实际收益/预测误差/市场环境分组。快照可选 `basis` 字段（point-in-time 预测，必须 `as_of <= t`；D 要求 `expires_at > t`，过期按 0）。
- **独立质量评估**：`research/basis_quality.py` 对历史预测保留预测时点/周期/当前基差/预期变化/有利概率/不利情景/可信度/样本数，到期后计算 MAE/RMSE/Bias/Brier/Calibration/Coverage、分周期与分组合；严格 point-in-time、未到期不参与统计、重复预测去重、历史不完整标 `incomplete`。
- **输入**：标准化点对点快照 JSON（`{"snapshots":[...]}` 或数组）或 JSONL；每个快照含 `ts`、两腿盘口（`bid/ask`，可选 `bid_qty/ask_qty/depth_usd`）与各所各币资金费（`rate_pct/interval_h/next_ts`）、可选划转规则/余额；加载时校验排序、重复时间戳、非法 ts 并给出明确报错。
- **四策略对比**：`funding_only`（只做资费套利）、`price_only`（只做价差收敛）、`funding_first_price_aux`（资费优先、价差辅助）、`unified_dynamic`（资费/价差统一竞争 + 动态轮换）；`compare_strategies` 输出排序、逐策略收益、交易数、归因与最优策略，`format_comparison` 打印对比表。
- **防未来数据（point-in-time）**：`t` 时刻决策只使用 `≤ t` 的快照；实测验证篡改 `t` 之后的所有行情/费率不影响 `t` 的候选、决策与入场价；4h 收敛样本只使用过去数据；资金费结算只用结算时点前已知的费率/周期。
- **真实可实现净收益**：下单延迟（`latency_s`，到延迟后首个快照才可执行）、IOC 部分成交（受盘口深度×参与率、最小成交比例约束，深度不足 `no_depth` 拒绝）、平仓分切片跨快照成交、未成交尾量期末强平、每笔 taker 手续费 + 滑点、按两腿真实结算时间与周期/费率变化逐笔结算资金费（含负费率方向）、跨所划转限制/手续费/延迟、轮换共同窗口增量 USD 成本比较；期末强制平仓并计入成本。
- **收益归因**：实际价格盈亏 = 基差盈亏 + 滑点/执行差；`net = actual + funding − fees − transfer_fees`，`attribution_check.ok` 与 `accounting_diff_usd` 校验归因恒等式（测试要求误差 < 1e-4 USD）。
- **已知边界**：回测只回放输入快照，不含盘口逐档队列、资金费真实账单、部分成交排队与提现链上确认时间；快照本身需由实盘/历史行情导出，默认参数与实盘一致（100U/5x、每腿约 248.75U、taker 费率与 2bps 滑点、haircut 0.5、4h 窗口）。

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

## QQ 群通知与 /pause 命令（QQ 官方机器人 + `qq_bridge.py`）

引擎只把通知写成本地 JSON 到 `data/qq_bridge/outbox/`，由独立常驻进程 `qq_bridge.py` 负责 QQ Access Token、WebSocket 网关、
发送/重试/死信与命令转发；两者通过 `data/qq_bridge/engine_state.json`（引擎写 pause/gather/战报 key）与
`bridge_state.json`（桥接写群/管理员绑定、msg_seq、已发记录）协作。引擎侧通知为可选注入，未配置 `QQ_APP_ID/QQ_APP_SECRET`
时完全关闭，不影响离线自检。

**接入步骤**
1. 在 `.env` 填 `QQ_APP_ID` / `QQ_APP_SECRET`（只填本地 `.env`，不要发聊天或提交）；
2. 群主把机器人拉进目标群；手机 QQ 里打开该群 → 群机器人/套利哨兵资料页 → 开启「允许机器人主动在群聊内发言/主动推送」
   （QQ 平台默认关闭群主动消息，不开会返回 `40034105 主动消息无权限`，此时只有 @ 命令的被动回复可用）；
3. 启动桥接常驻进程：`python qq_bridge.py`（`--check` 只看非敏感配置/状态；`--once` 泵送一轮后退出）；
4. 群内 @套利哨兵 发 `/bind` 绑定目标群与首个管理员（或提前在 `.env` 填 `QQ_GROUP_OPENID` / `QQ_ADMIN_MEMBER_OPENIDS`）；
5. 重启引擎（`python engine.py`）即接入通知；`SANDBOX=true` 模拟盘默认不推 QQ（`QQ_BRIDGE_SANDBOX_NOTIFY=true` 可开）。

**触发场景**
- 双腿开仓成功 **延迟 60 秒**（`QQ_SEND_DELAY_S`）：交易所、币种、模式、名义/成交价与价差、资金费率与下次结算、每小时资费预估、
  预期净收益与年化、已实现磨损（开仓手续费+滑点）、剩余本金（两所各自权益=可用+保证金+浮动 与合计）；
- 双腿平仓成功 **延迟 60 秒**：平仓价与价差变化、已实现净盈亏（含持有分钟与名义占比）、构成（价差+资费−手续费）、
  已实现磨损（开仓费+平仓费+实际滑点）、剩余本金、平仓原因；
- 开仓失败 **即时**：单腿成交/两腿均未成交/UNCERTAIN/NAKED、两腿成交金额、原因、处置建议、冷却时间；预检拒绝只记审计不推；
  - 审计与日志：`OPEN_REJECTED` 标注 `cooldown_scope=candidate`、组合与 `retry_not_before_ts`；`OPEN_FAILED`/`OPEN_UNCERTAIN`/`OPEN_NAKED` 含 `batches` 逐批两腿明细（`order_id`/`client_order_id`/`error`/`uncertain`/成交量价/`unwind`）并在日志逐批输出两腿结果；`OPEN_FAILED` 标注 `cooldown_scope=coin`；
- 平仓失败/残余仓位 **即时**（CRITICAL）；
- 既有 `_notify` 告警同步转发到 QQ（独立于 webhook 通道，未配置 webhook 也照发）；
- **8h 战报**（按 `QQ_REPORT_HOURS=8,16,24`、北京时间 `QQ_REPORT_TZ_OFFSET_H=8`，到点后首拍发出）：
  已实现（本地审计账本按资费/价差分开：笔数与净额）与浮动（交易所标记价/已计提资金费）**分开展示**；
  剩余本金（各所权益+合计）与上次战报权益对账；资金费流水优先交易所真实流水、不可用回退本地结算并标注；
  开仓/平仓失败复盘计数与 Top3 原因；当前引擎状态。重启/离线后只补最近一个窗口并提示跳过数量，同窗口不重复。

**群命令（@机器人 后发送；仅绑定管理员可执行操作类）**
- `/help` 帮助；`/bind` 首次绑定管理员与目标群；`/status` 引擎/持仓/本金/划转状态；
  `/report` 立即生成最近一个完整 8h 战报；
  `/gather` 空仓时把各非币安所可用 USDT 归拢到币安（复用 FundingRouter：Polygon 优先、暂停回退 Optimism、in-flight 落盘、
  ambiguous 不重试只告警）；`/resume` 恢复交易（要求空仓且无进行中划转）；
- `/pause`：停止新开仓/轮换 → 逐仓平掉全部持仓 → 核验账本与各所 `open_positions()` 均为空 → 归拢各所可用 USDT 到币安 →
  播报每笔结果与到账净额 → **保持暂停**直到管理员 `/resume`。状态持久化在 `engine_state.json`，引擎重启续跑；平仓未完成下拍重试；
  核验发现残余仓位/查询失败时不发起归拢并只告警一次；归拢失败/结果不明不会自动重试。

**配置（`.env.example` 有完整说明）**：`QQ_ENABLED` `QQ_APP_ID` `QQ_APP_SECRET` `QQ_GROUP_OPENID` `QQ_ADMIN_MEMBER_OPENIDS`
`QQ_SEND_DELAY_S=60` `QQ_REPORT_HOURS=8,16,24` `QQ_REPORT_TZ_OFFSET_H=8` `QQ_HEARTBEAT_STALE_S=180` `QQ_PROACTIVE_QPM=25`
`QQ_BRIDGE_SANDBOX_NOTIFY=false` `QQ_USE_PROXY=false`。

**桥接发送策略**：到点才发；有 `reply_to` 时优先被动回复（同 msg_id 最多 5 次，超限/失效自动改主动）；
主动消息按 `QQ_PROACTIVE_QPM` 限速；永久错误（40034105/40034101/40054007/40054010 等）进 `dead/` 不重试；
瞬时错误指数退避最多 6 次后进 `dead/`；频控（40034100）延后 20s；同 `msg_id` 事件去重；
系统消息（引擎离线/恢复、战报缺失）只在状态变化时各发一次，发送失败退避 5 分钟；桥接不包含任何下单/提现代码路径。

**测试**：`PYTHONUTF8=1 python test_qq_bridge.py`（91 项：消息格式、引擎钩子、8h 战报、命令与 /pause 全流程、桥接发送/死信/频控/心跳/QQApi）。

## 模拟盘联调（先模拟、后实盘）

五家客户端都支持模拟盘：`SANDBOX=true` 时引擎实时客户端改连各所模拟盘；
`testnet_probe.py` 则强制走模拟盘（用 `*_SANDBOX_API_*` 密钥，与实盘密钥完全分开、不互相回退）。

**模拟盘常驻启动（推荐）**：`python run_sandbox.py` 强制 `SANDBOX=true` / `DRY_RUN=false`，
默认状态文件 `data/state_sandbox.json`、`--iterations 0` 常驻；空仓也每 `POLL_INTERVAL` 秒扫描一次市场，
开仓失败（如 `NO_FILL`）只冷却该币并继续扫描，不会因为一次未成交就退出。

**进程内时钟校准（`core/clock_sync.py`）**：本机时钟与交易所偏差较大（如快 20 秒）时，
实时/模拟盘启动会并发查询 Binance/Bybit/OKX/Bitget/Gate 公开时间接口，以多源中位数共识计算偏移，
只对当前进程的 `time.time()` 加偏移（并据此生成 OKX 等签名时间），**不修改操作系统时钟、
不放宽 `MAX_BOOK_AGE_MS`/`MAX_CROSS_EXCHANGE_SKEW_MS`**。可用源不足或源间分歧过大时 fail-safe 保留当前时钟；
常驻运行按 `CLOCK_SYNC_RESYNC_INTERVAL_S` 周期重同步。只读诊断：`python -m core.clock_sync`。

**沙盒混合行情（默认开启，`SANDBOX_MAINNET_MARKET_DATA=true`）**：`SANDBOX=true` 时，下单/账户/持仓/划转
仍走各所模拟盘（`SANDBOX_*` 密钥 + 模拟盘地址/请求头），但公开行情 `best_bid_ask` / `order_book` 的只读调用
改走主网公开接口（不签名、不带 API Key，也不带 `paptrading` / `x-simulated-trading` 模拟盘头），
让开仓预检与轮换比较看到真实盘口，后续切实盘切换更快。
- `quote_meta` 新增 `market_source` 字段：`mainnet_public`（主网公开行情）或 `direct`（与交易同端点）
- 启动横幅与 `describe()` 标为 `DEMO+主网行情`；主网行情失败/过期时不回退模拟盘报价，仍按原 fail-closed 硬门槛拒开
- 合约规格（`instrument`）、费率、余额、成交/强平/保证金等仍来自模拟盘，与实盘仍有差异
- 需要完全走模拟盘行情时设 `SANDBOX_MAINNET_MARKET_DATA=false`（`testnet_probe.py` 不受此开关影响）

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
- 真实下单客户端已实现 Binance / Bybit / Gate / Bitget / OKX 五家（均 `live_tested=False`；已用真实密钥完成五所 Polygon 小额联调：内部划转/GALA 开平仓/去程到账及四所回程全部到账；Gate/Bitget 回程因新地址 48 小时免验证/冷静期限制改为人工提现一次后通过）；先跑 `testnet_probe.py` 模拟盘联调，再考虑实盘小额；Bitunix 仍为占位
- `SANDBOX=true` 时走模拟盘（`SANDBOX_*` 密钥 + 模拟盘地址/请求头），不碰真钱；默认叠加主网公开只读行情（`SANDBOX_MAINNET_MARKET_DATA=true`），下单/账户/持仓仍在模拟盘
- 纸面客户端完整模拟划转/提现；五所真实客户端已实现划转/提现/状态查询/到账核对（离线自检通过），但需 API Key 显式开通划转+提现权限、IP 白名单与 `TRANSFER_ADDRESS_*` 配置，且只在 `DRY_RUN=false` 实盘运行时才会调用；`DRY_RUN=true` 下始终使用纸面客户端，不发出真实划转/提现
- 密钥只从 `.env` 读，`.env` 已在 `.gitignore`

## 待办

- [x] 把 `listener` 的信号接到 `AtomicHedgeExecutor` 的自动触发（冷却、单日次数上限、24h 轮换引擎）
- [x] 五家 CEX（binance/gate/bybit/bitget/okx）客户端、实时费率档、开仓前检查（连通/余额/杠杆）
- [x] 分批建仓（IOC 限价、按累计均价动态挂单、单腿/不齐即时回撤）
- [ ] 第一次实盘前：填 `*_SANDBOX_API_*` → `python testnet_probe.py --order` 五家逐家通过 →（可选）`SANDBOX=true` 跑引擎模拟盘联动 → 再切实盘密钥 + 小额试单
- [x] 强平预防：分级减仓 + 盈利腿直连白名单划转补保证金 + 风险稳定后恢复（纸面闭环，含防重复提现/状态不明保护）
- [x] 实盘直连划转/提现 API 实现：五所真实客户端划转、提现、状态查询、充值到账核对 + 路由终态/待确认语义（`test_transfers.py` 全离线自检通过）
- [x] 实盘直连划转/提现实测：五所内部划转 + GALA 开平仓 + Binance→四所 Polygon 提现到账通过；四所→Binance 回程全部到账，实测手续费 Binance 0.03 / Bybit 0.07 / Gate 0.05 / Bitget 0.07 / OKX 0.0031 USDT；Gate/Bitget API 新地址受 48h 免验证/冷静期限制，人工提现一次后通过
- [ ] 仓位与保证金监控 `position_risk`、资金费**实收**对账（当前 `funding_est_usd` 与 `cashflow_settlements` 按费率信号/已观测费率估算，尚未接交易所真实资金费账单/收入流水；现金流模拟第一阶段只展示/审计）
- [x] 审查项 1：价差 4h 窗口增强统计（中位收敛速度/波动/收敛区间/缩小频率/最大不利扩张/可靠性；保留 4h 主模型）
- [x] 审查项 2：资金费 6/12/24h 逐笔现金流模拟与预测/已观测对比（仅展示/审计，不改决策）
- [ ] 审查项 3：动态仓位缩放（按最终决策暂不实现，维持固定 100U/2×5x 资金分配与仓位规则）
- [x] 审查项 4：72h 资金费异常尖峰检测（中位数/MAD/稳健 z/近期方向；第一阶段只记录/告警，不改排序/开仓）
- [x] 审查项 5：数据质量独立硬门槛（盘口年龄/跨所偏差/元数据/WS 状态/买一卖一/深度/资金费新鲜度/合约乘数，任一关键失败拒开，无综合评分）
- [x] 审查项 6：独立交易审计账本（append-only 哈希链、事件/交易关联 ID、校验与定时备份、写失败不阻塞紧急平仓；`--status`/`--ledger-verify`/`--backup-ledger`）
- [x] 审查项 7：五态运行状态机（NORMAL/DEGRADED/RECOVERING/EMERGENCY/HALTED 定义、转换条件与持久化；阶段一，未整体重构 `engine.py`）
- [x] 审查项 8：离线回测与收益归因（独立 `research/backtest.py`，四策略对比、真实成本/滑点/部分成交/划转/轮换/资金费结算、防未来数据、归因恒等式）
- [ ] 实盘前仍需完成：`testnet_probe.py --order` 五家模拟盘联调通过；真实客户端 `contract_mult`（如 1000 倍币种）与持仓/盘口接口在模拟盘实测核对；`feed_status`/真实 WebSocket 客户端、资金费历史接口与划转/提现 API 实盘小额实测
- [ ] 充提状态 / Tier A/B 方案：`listener` 目前仍把 `transfer=="locked"` 直接丢弃，待按确认后的规则改为分级/标注
- [x] 价格模式（`mode=price`）的轮换与执行（与资费模式统一轮询；负资费计入成本、与资费统一按年化净收益比较；按接口价差降序对前 `PRICE_CONV_TOP_N` 个候选做 4h 历史收敛校验，失败 fail-closed；收敛后按折算价差+下一笔资费比较）
- [x] 退出规则增强：优势消失、价差仓资费消失、剩余价差折算+下一笔资费 vs 市场最优套利、资费仓结算后净时薪对比
- [ ] 进一步退出规则：移动止盈、独立时间止损（当前已有极端价差/浮亏/强平距离紧急风控）
- [x] 实盘接入前的对账：启动时用交易所实际持仓与 `state.json` 强制比对（fail-closed，不自动改账本；`--reconcile` 仅复检）
- [ ] 实盘前仍需完成：`testnet_probe.py --order` 五家模拟盘联调通过；真实客户端 `contract_mult`（如 1000 倍币种）与持仓/盘口接口在模拟盘实测核对
