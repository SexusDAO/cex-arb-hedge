# cex-arb-hedge

**定位**：不做全网爬虫。信号来自现成的实时套利雷达（ArtemonTools），本项目负责
**监听信号 → 风控过滤 → 极速双边对冲执行**。

```
信号雷达 (49 家交易所聚合)  ──►  signals/listener.py  ──►  executor/atomic_order.py
       公开 JSON 接口              白名单/APR/充提过滤        并发 IOC + 1 秒回撤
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
config/settings.py          所有配置来自 .env（代理、白名单、阈值、风控参数）
signals/models.py           Leg / Opportunity，费率一律归一化到 8h 基准
signals/sources/artemon.py  ArtemonTools 适配器（含充提状态、交易所费率）
signals/sources/arbitron.py Arbitron 骨架（需订阅凭证）
signals/listener.py         过滤链 + 表格输出 + 轮询 watch()
executor/clients/base.py    TradingClient 抽象、InstrumentRules、OrderResult
executor/clients/paper.py   纸面客户端（延迟/滑点/可精确制造拒单）
executor/clients/binance.py Binance USDⓈ-M 真实下单（MARKET）
executor/clients/bybit.py   Bybit v5 线性永续真实下单（IOC）
executor/clients/pending.py Gate / Bitunix / Bitget 真实客户端（未联调，明确抛错）
executor/atomic_order.py    原子对冲执行器 + 单腿保护网
test_signal_fetch.py        信号抓取验证
test_atomic_hedge.py        执行器四场景自检（全纸面，不下真单）
```

## 快速开始

```powershell
cd D:\cex-arb-hedge
.\.venv\Scripts\Activate.ps1

# 1) 信号：拉当前最优机会
python test_signal_fetch.py --mode funding --pages 4 --top 12
python test_signal_fetch.py --mode price   --pages 4 --top 10

# 2) 执行器自检（纸面，验证单腿保护网）
python test_atomic_hedge.py

# 3) 常驻监听（每 60 秒一轮）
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

## 安全默认

- `DRY_RUN=true`：所有交易所都装配 `PaperClient`，不会发出任何真实委托
- 真实下单客户端只有 Binance / Bybit 写完（`live_tested=False`），首次务必 $20 级别试单
- Gate 张数换算、Bitunix 签名未联调 → 明确抛 `LiveClientUnavailable`，不装作能下线
- 密钥只从 `.env` 读，`.env` 已在 `.gitignore`

## 待办

- [ ] 充提状态：`networks_multi` 匿名无数据，需要带账号 cookie，或改用各所 `deposit/withdraw` 公开配置接口
- [ ] Gate / Bitunix 下单客户端联调（协议要点见 `clients/pending.py` 注释）
- [ ] 把 `listener` 的信号接到 `AtomicHedgeExecutor` 的自动触发（加冷却、单日次数上限）
- [ ] 仓位与保证金监控、资金费实收对账
