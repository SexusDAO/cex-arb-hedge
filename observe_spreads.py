#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""只读「大价差 / 极端资金费」观察器。

用途：轮询五所（Binance / Bybit / Gate / Bitget / OKX）公开永续行情，
发现跨所价格价差异常（如 INIT 那种 20%~40% 的价差）或极端资金费，
把命中的配对持续记录到 data/spread_watch/ 下，方便判断是机会还是陷阱。

严格只读：只调用公开 HTTP GET 接口，不加载 API Key，不下单，不碰账户。
默认单次快照退出；加 --interval 60 可循环运行（Ctrl+C 退出）。

用法：
  PYTHONUTF8=1 .venv/Scripts/python.exe observe_spreads.py
  PYTHONUTF8=1 .venv/Scripts/python.exe observe_spreads.py --coins INIT,BTC,ETH --top 10
  PYTHONUTF8=1 .venv/Scripts/python.exe observe_spreads.py --interval 60 --min-gap 3
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone, timedelta

import requests

try:
    from config.settings import PROXIES as _CFG_PROXIES
except Exception:
    _CFG_PROXIES = None

TZ8 = timezone(timedelta(hours=8))
EX_ORDER = ("binance", "bybit", "gate", "bitget", "okx")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
DEFAULT_MIN_GAP = 3.0        # 中间价跨所价差 >= 3% 命中
DEFAULT_MIN_EXEC_GAP = 1.5   # 可执行价差（空高价所 bid - 多低价所 ask）/ask >= 1.5% 命中
DEFAULT_MIN_FUNDING = 1.0    # 8h 等效资金费（单所绝对或两所净）>= 1% 命中
DEFAULT_MIN_VOLUME = 100000  # 24h 成交额 < 10万 USDT 的币忽略（防止垃圾合约刷屏）
MAX_ITEMS = 300

BINANCE_FAPI = "https://fapi.binance.com"
BYBIT_API = "https://api.bybit.com"
GATE_API = "https://api.gateio.ws"
BITGET_API = "https://api.bitget.com"
OKX_API = "https://www.okx.com"


def _proxies(cli_proxy: str | None):
    if cli_proxy:
        return {"http": cli_proxy, "https": cli_proxy}
    if _CFG_PROXIES:
        return _CFG_PROXIES
    p = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or ""
    return {"http": p, "https": p} if p else None


def _f(v):
    try:
        x = float(v)
        return x if x == x and x not in (float("inf"), float("-inf")) else None
    except Exception:
        return None


def _get_json(sess: requests.Session, url: str, timeout: float, params=None):
    last_err = None
    for attempt in range(2):
        try:
            r = sess.get(url, params=params, timeout=timeout,
                         headers={"User-Agent": UA, "Accept": "application/json"})
            r.raise_for_status()
            return r.json()
        except Exception as e:  # noqa: BLE001
            last_err = e
            if attempt == 0:
                time.sleep(0.4)
    raise RuntimeError(f"GET {url} failed: {last_err}")


def _coin_from_suffix(sym: str, suffix: str) -> str | None:
    if not sym or not sym.endswith(suffix):
        return None
    coin = sym[: -len(suffix)]
    if not coin or "_" in coin or "-" in coin or not coin.isalnum():
        return None
    return coin.upper()


def _rec(sym, coin, bid, ask, last, funding_rate, interval_h, vol):
    bid = _f(bid)
    ask = _f(ask)
    last = _f(last)
    if bid is not None and ask is not None and bid > 0 and ask > 0:
        mid = (bid + ask) / 2.0
    elif last is not None and last > 0:
        mid = last
    else:
        return None
    if mid <= 0:
        return None
    return {
        "symbol": sym, "coin": coin, "bid": bid, "ask": ask, "last": last, "mid": mid,
        "funding_rate": _f(funding_rate),
        "interval_h": float(interval_h) if interval_h and interval_h > 0 else 8.0,
        "funding_known": funding_rate is not None and _f(funding_rate) is not None,
        "volume_usdt": _f(vol) or 0.0,
    }


# ---------------- 各所公开行情抓取 ----------------

def fetch_binance(sess, timeout):
    out = {}
    pi = _get_json(sess, f"{BINANCE_FAPI}/fapi/v1/premiumIndex", timeout)
    bb = _get_json(sess, f"{BINANCE_FAPI}/fapi/v1/ticker/bookTicker", timeout)
    try:
        vol = {x.get("symbol"): x.get("quoteVolume") for x in
               _get_json(sess, f"{BINANCE_FAPI}/fapi/v1/ticker/24hr", timeout)}
    except Exception:
        vol = {}
    try:
        iv = {x.get("symbol"): x.get("fundingIntervalHours") for x in
              _get_json(sess, f"{BINANCE_FAPI}/fapi/v1/fundingInfo", timeout)}
    except Exception:
        iv = {}
    bids = {x.get("symbol"): (x.get("bidPrice"), x.get("askPrice")) for x in bb if isinstance(x, dict)}
    for x in pi if isinstance(pi, list) else []:
        sym = x.get("symbol") or ""
        coin = _coin_from_suffix(sym, "USDT")
        if not coin:
            continue
        b, a = bids.get(sym, (None, None))
        rec = _rec(sym, coin, b, a, x.get("markPrice"), x.get("lastFundingRate"),
                   iv.get(sym) or 8, vol.get(sym))
        if rec:
            out[coin] = rec
    return out


def fetch_bybit(sess, timeout):
    out = {}
    iv = {}
    try:
        cursor = ""
        for _ in range(6):
            params = {"category": "linear", "limit": 1000}
            if cursor:
                params["cursor"] = cursor
            res = _get_json(sess, f"{BYBIT_API}/v5/market/instruments-info", timeout, params)
            lst = ((res.get("result") or {}).get("list")) or []
            for x in lst:
                sym = x.get("symbol")
                if sym and x.get("status") in (None, "Trading"):
                    iv[sym] = (x.get("fundingInterval") or 480)
            cursor = (res.get("result") or {}).get("nextPageCursor") or ""
            if not cursor:
                break
    except Exception:
        iv = {}
    data = _get_json(sess, f"{BYBIT_API}/v5/market/tickers", timeout, {"category": "linear"})
    for x in ((data.get("result") or {}).get("list")) or []:
        sym = x.get("symbol") or ""
        coin = _coin_from_suffix(sym, "USDT")
        if not coin:
            continue
        rec = _rec(sym, coin, x.get("bid1Price"), x.get("ask1Price"), x.get("lastPrice"),
                   x.get("fundingRate"), (iv.get(sym, 480) or 480) / 60.0, x.get("turnover24h"))
        if rec:
            out[coin] = rec
    return out


def fetch_gate(sess, timeout):
    out = {}
    iv = {}
    try:
        cs = _get_json(sess, f"{GATE_API}/api/v4/futures/usdt/contracts", timeout)
        for x in cs if isinstance(cs, list) else []:
            if x.get("name"):
                iv[x["name"]] = (_f(x.get("funding_interval")) or 28800) / 3600.0
    except Exception:
        iv = {}
    arr = _get_json(sess, f"{GATE_API}/api/v4/futures/usdt/tickers", timeout)
    for x in arr if isinstance(arr, list) else []:
        sym = x.get("contract") or ""
        coin = _coin_from_suffix(sym, "_USDT")
        if not coin:
            continue
        rec = _rec(sym, coin, x.get("highest_bid"), x.get("lowest_ask"), x.get("last"),
                   x.get("funding_rate"), iv.get(sym) or 8.0, x.get("volume_24h_settle"))
        if rec:
            out[coin] = rec
    return out


def fetch_bitget(sess, timeout):
    out = {}
    iv = {}
    try:
        cs = _get_json(sess, f"{BITGET_API}/api/v2/mix/market/contracts", timeout,
                       {"productType": "usdt-futures"})
        for x in (cs.get("data") or []) if isinstance(cs, dict) else []:
            if x.get("symbol"):
                iv[x["symbol"]] = _f(x.get("fundInterval")) or 8.0
    except Exception:
        iv = {}
    data = _get_json(sess, f"{BITGET_API}/api/v2/mix/market/tickers", timeout,
                     {"productType": "usdt-futures"})
    for x in (data.get("data") or []) if isinstance(data, dict) else []:
        sym = x.get("symbol") or ""
        coin = _coin_from_suffix(sym, "USDT")
        if not coin:
            continue
        rec = _rec(sym, coin, x.get("bidPr"), x.get("askPr"), x.get("lastPr"),
                   x.get("fundingRate"), iv.get(sym) or 8.0, x.get("usdtVolume"))
        if rec:
            out[coin] = rec
    return out


def fetch_okx(sess, timeout):
    out = {}
    data = _get_json(sess, f"{OKX_API}/api/v5/market/tickers", timeout, {"instType": "SWAP"})
    for x in (data.get("data") or []) if isinstance(data, dict) else []:
        inst = x.get("instId") or ""
        if not inst.endswith("-USDT-SWAP"):
            continue
        coin = inst[: -len("-USDT-SWAP")]
        if not coin or "-" in coin or not coin.isalnum():
            continue
        last = _f(x.get("last"))
        vol = (_f(x.get("volCcy24h")) or 0.0) * (last or 0.0)
        rec = _rec(inst, coin.upper(), x.get("bidPx"), x.get("askPx"), x.get("last"),
                   None, 8.0, vol)
        if rec:
            out[coin] = rec
    return out


def okx_funding(sess, timeout, cache: dict, inst_id: str, now: float):
    """OKX tickers 不含资金费，只对命中的币按需查询（缓存 10 分钟）。"""
    hit = cache.get(inst_id)
    if hit and now - hit[0] < 600:
        return hit[1], hit[2]
    try:
        data = _get_json(sess, f"{OKX_API}/api/v5/public/funding-rate", timeout, {"instId": inst_id})
        d = (data.get("data") or [None])[0]
        if not d:
            cache[inst_id] = (now, None, 8.0)
            return None, 8.0
        rate = _f(d.get("fundingRate"))
        ft = _f(d.get("fundingTime")) or 0.0
        nft = _f(d.get("nextFundingTime")) or 0.0
        hours = (nft - ft) / 3600000.0 if nft > ft else 8.0
        if not (0.25 <= hours <= 24):
            hours = 8.0
        cache[inst_id] = (now, rate, hours)
        return rate, hours
    except Exception:
        return None, 8.0


# ---------------- 计算与筛选 ----------------

def _f8(rec) -> float | None:
    if not rec or not rec.get("funding_known"):
        return None
    return rec["funding_rate"] * 100.0 * 8.0 / (rec.get("interval_h") or 8.0)


def scan(sess, timeout, args, okx_cache):
    fetchers = [
        ("binance", fetch_binance), ("bybit", fetch_bybit), ("gate", fetch_gate),
        ("bitget", fetch_bitget), ("okx", fetch_okx),
    ]
    markets = {}
    errors = []
    for name, fn in fetchers:
        t0 = time.time()
        try:
            markets[name] = fn(sess, timeout)
        except Exception as e:  # noqa: BLE001
            markets[name] = {}
            errors.append(f"{name}: {e}")
    allow_coins = None
    if args.coins:
        allow_coins = {c.strip().upper() for c in args.coins.split(",") if c.strip()}
    coin_ex = {}
    for ex in EX_ORDER:
        for coin, rec in markets.get(ex, {}).items():
            if allow_coins and coin not in allow_coins:
                continue
            coin_ex.setdefault(coin, {})[ex] = rec

    now = time.time()
    items = []
    for coin, exmap in coin_ex.items():
        exs = [e for e in EX_ORDER if e in exmap]
        if len(exs) < 2:
            continue
        vol = max((exmap[e].get("volume_usdt") or 0.0) for e in exs)
        if vol < args.min_volume:
            continue
        cand = []
        for i in range(len(exs)):
            for j in range(i + 1, len(exs)):
                ea, eb = exs[i], exs[j]
                ra, rb = exmap[ea], exmap[eb]
                if ra["mid"] >= rb["mid"]:
                    high_ex, low_ex, rh, rl = ea, eb, ra, rb
                else:
                    high_ex, low_ex, rh, rl = eb, ea, rb, ra
                gap_mid = (rh["mid"] - rl["mid"]) / rl["mid"] * 100.0 if rl["mid"] > 0 else None
                if gap_mid is None:
                    continue
                exec_gap = None
                if rh.get("bid") and rl.get("ask") and rl["ask"] > 0:
                    exec_gap = (rh["bid"] - rl["ask"]) / rl["ask"] * 100.0
                price_hit = (abs(gap_mid) >= args.min_gap) or (
                    exec_gap is not None and exec_gap >= args.min_exec_gap)
                # OKX 资金费仅对价格命中的配对按需补齐；纯资金费异常也能被其它四所覆盖
                if price_hit and "okx" in (ea, eb):
                    okx_sym = exmap["okx"]["symbol"]
                    rate, hrs = okx_funding(sess, timeout, okx_cache, okx_sym, now)
                    if rate is not None:
                        exmap["okx"]["funding_rate"] = rate
                        exmap["okx"]["interval_h"] = hrs
                        exmap["okx"]["funding_known"] = True
                ra, rb = exmap[ea], exmap[eb]
                f8a, f8b = _f8(ra), _f8(rb)
                f8h, f8l = _f8(rh), _f8(rl)
                funding_net = (f8h - f8l) if (f8h is not None and f8l is not None) else None
                fund_hit = False
                for v in (f8a, f8b, funding_net):
                    if v is not None and abs(v) >= args.min_funding:
                        fund_hit = True
                if not (price_hit or fund_hit):
                    continue
                suspect = abs(gap_mid) > 100.0  # 超过 100% 基本是不同标的/单位不一致
                score = (min(abs(gap_mid), 100.0)
                         + 5.0 * min(abs(funding_net or 0.0), 50.0)
                         + 0.3 * min(abs(exec_gap or 0.0), 100.0))
                if suspect:
                    score *= 0.001
                cand.append({
                    "coin": coin, "low": low_ex, "high": high_ex,
                    "mid_low": round(rl["mid"], 8), "mid_high": round(rh["mid"], 8),
                    "gap_mid_pct": round(gap_mid, 3),
                    "exec_gap_pct": (round(exec_gap, 3) if exec_gap is not None else None),
                    "f8_low_pct": (round(f8l, 4) if f8l is not None else None),
                    "f8_high_pct": (round(f8h, 4) if f8h is not None else None),
                    "funding_net_8h_pct": (round(funding_net, 4) if funding_net is not None else None),
                    "volume_usdt": round(vol, 0),
                    "price_hit": bool(price_hit), "fund_hit": bool(fund_hit),
                    "suspect": suspect, "score": round(score, 3),
                })
        # 每个币只保留最优的若干配对，避免同一异常币刷出 4~6 行
        cand.sort(key=lambda x: (-x["score"], -abs(x["gap_mid_pct"])))
        items.extend(cand[: max(1, int(getattr(args, "max_pairs", 1) or 1))])
    items.sort(key=lambda x: (bool(x.get("suspect")), -float(x.get("score", 0.0))))
    items = items[:MAX_ITEMS]
    counts = {ex: len(markets.get(ex, {})) for ex in EX_ORDER}
    return items, counts, errors


def _fmt_pct(v, nd=2):
    return "—" if v is None else f"{v:+.{nd}f}%"


def update_state(state, items, now, miss_sec):
    active_keys = set()
    for it in items:
        key = it["coin"]
        it["key"] = key
        active_keys.add(key)
        prev = state.get(key)
        continuous = bool(prev and (now - float(prev.get("last_seen_ts") or 0)) <= miss_sec)
        it["streak"] = int(prev.get("streak") or 0) + 1 if continuous else 1
        it["first_seen_ts"] = float(prev.get("first_seen_ts") or now) if continuous else now
        it["is_new"] = not continuous
        it["first_seen_iso"] = datetime.fromtimestamp(it["first_seen_ts"], TZ8).isoformat(timespec="seconds")
        it["last_seen_ts"] = now
        it["max_gap_mid_pct"] = max(abs(it["gap_mid_pct"]),
                                    abs(float(prev.get("max_gap_mid_pct") or 0.0)) if continuous else 0.0)
        state[key] = {
            "coin": it["coin"], "low": it["low"], "high": it["high"],
            "first_seen_ts": it["first_seen_ts"], "first_seen_iso": it["first_seen_iso"],
            "last_seen_ts": now, "streak": it["streak"],
            "max_gap_mid_pct": it["max_gap_mid_pct"],
            "last_gap_mid_pct": it["gap_mid_pct"],
            "last_exec_gap_pct": it["exec_gap_pct"],
            "last_funding_net_8h_pct": it["funding_net_8h_pct"],
        }
    # 清理 6 小时未再命中的过期项
    for k in [k for k, v in state.items() if now - float(v.get("last_seen_ts") or 0) > 21600]:
        state.pop(k, None)
    return state


def _load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def print_report(items, counts, errors, top, elapsed):
    ts = datetime.now(TZ8).strftime("%Y-%m-%d %H:%M:%S")
    print(f"===== 观察快照 {ts}（+08） | 扫码 " +
          " ".join(f"{ex}:{counts.get(ex, 0)}" for ex in EX_ORDER) +
          f" | 命中 {len(items)} 项 | {elapsed:.1f}s =====")
    if errors:
        for e in errors:
            print(f"  [WARN] 抓取失败 {e}")
    for it in items[:top]:
        tag = "疑" if it.get("suspect") else ("NEW" if it.get("is_new") else f"x{it.get('streak', 1)}")
        print(f"[{tag}] {it['coin']}: 多 {it['low']} {it['mid_low']:.6g} ↔ 空 {it['high']} "
              f"{it['mid_high']:.6g} | 价差 {_fmt_pct(it['gap_mid_pct'])} | 可执行 "
              f"{_fmt_pct(it.get('exec_gap_pct'))} | 资金费8h {it['low']}={_fmt_pct(it.get('f8_low_pct'))} "
              f"{it['high']}={_fmt_pct(it.get('f8_high_pct'))} 净(多低空高)={_fmt_pct(it.get('funding_net_8h_pct'))} "
              f"| 24h额 {it['volume_usdt'] / 1e4:.0f}万U")
    if len(items) > top:
        print(f"  ... 其余 {len(items) - top} 项见 data/spread_watch/latest.json 与 watch_*.jsonl")
    print("  （只读观察：公开行情，不下单；[疑]=价差>100%多为同名不同标的；'可执行'=空高价所买一-多低价所卖一，>0 才是扣费前实得价差）")


def run_once(sess, args, okx_cache, out_dir):
    t0 = time.time()
    items, counts, errors = scan(sess, args.timeout, args, okx_cache)
    now = time.time()
    miss_sec = max(args.interval * 2.5, 300) if args.interval else 300
    state_path = os.path.join(out_dir, "state.json")
    state = _load_json(state_path, {})
    update_state(state, items, now, miss_sec)
    _write_json(state_path, state)
    day = datetime.fromtimestamp(now, TZ8).strftime("%Y%m%d")
    jsonl_path = os.path.join(out_dir, f"watch_{day}.jsonl")
    rec = {
        "ts": now,
        "iso": datetime.fromtimestamp(now, TZ8).isoformat(timespec="seconds"),
        "counts": counts, "errors": errors, "items": items,
    }
    with open(jsonl_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    _write_json(os.path.join(out_dir, "latest.json"), rec)
    print_report(items, counts, errors, args.top, time.time() - t0)
    return items


def main(argv=None):
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    ap = argparse.ArgumentParser(description="只读大价差/极端资金费观察器（公开行情，不下单）")
    ap.add_argument("--interval", type=int, default=0, help="循环轮询间隔秒数；0=只跑一次快照")
    ap.add_argument("--once", action="store_true", help="只跑一次快照（默认行为）")
    ap.add_argument("--min-gap", type=float, default=DEFAULT_MIN_GAP, help="中间价跨所价差阈值%%，默认3")
    ap.add_argument("--min-exec-gap", type=float, default=DEFAULT_MIN_EXEC_GAP,
                    help="可执行价差阈值%%，默认1.5")
    ap.add_argument("--min-funding", type=float, default=DEFAULT_MIN_FUNDING,
                    help="8h等效资金费绝对值阈值%%，默认1")
    ap.add_argument("--min-volume", type=float, default=DEFAULT_MIN_VOLUME,
                    help="24h成交额下限USDT，默认100000")
    ap.add_argument("--coins", default="", help="只观察指定币，逗号分隔（如 INIT,BTC）")
    ap.add_argument("--top", type=int, default=20, help="控制台最多显示条数，默认20")
    ap.add_argument("--max-pairs", type=int, default=1, help="每个币最多保留几个配对，默认1")
    ap.add_argument("--out", default=os.path.join("data", "spread_watch"), help="输出目录")
    ap.add_argument("--timeout", type=float, default=15.0, help="单个请求超时秒数，默认15")
    ap.add_argument("--proxy", default="", help="覆盖代理，如 http://127.0.0.1:7890")
    args = ap.parse_args(argv)

    out_dir = args.out if os.path.isabs(args.out) else os.path.join(os.getcwd(), args.out)
    os.makedirs(out_dir, exist_ok=True)
    sess = requests.Session()
    proxies = _proxies(args.proxy or None)
    if proxies:
        sess.proxies.update(proxies)
    okx_cache = {}
    if args.interval and args.interval > 0:
        while True:
            try:
                run_once(sess, args, okx_cache, out_dir)
            except KeyboardInterrupt:
                raise
            except Exception as e:  # noqa: BLE001
                print(f"[ERROR] 本轮观察失败: {e}")
            try:
                time.sleep(args.interval)
            except KeyboardInterrupt:
                print("已停止观察")
                break
    else:
        try:
            run_once(sess, args, okx_cache, out_dir)
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
