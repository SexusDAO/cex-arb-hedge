"""独立基差预测质量评估（研究用途，不接入实盘交易决策）。

设计目标：
  - 对每次历史预测保留预测时点/周期/当前基差/预期变化/有利概率/不利情景/可信度/样本数，
    到期后补充实际基差变化与误差；按唯一 key 去重；
  - 严格 point-in-time：预测只使用 prediction_ts 之前（含）的数据；未到期预测不参与已完成统计；
  - 输出 MAE / RMSE / Bias / Brier / Calibration / Coverage / 分周期 / 分交易所组合；
  - 指标完全由到期实际结果计算，不引用模型自身 credibility 作为评价结论；
  - 历史数据不完整时明确标记覆盖率与缺失原因。

用法：
  python -m research.basis_quality --history data/basis_history/xxx.jsonl \
      --out reports/basis_quality_dia.json --md reports/basis_quality_dia.md
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import time
from pathlib import Path
from typing import Any, Iterable

DEFAULT_HORIZONS_H = (1.0, 4.0, 8.0, 12.0, 24.0)
DEFAULT_BAR_S = 3600.0
DEFAULT_LOOKBACK_DAYS = 30.0
DEFAULT_MIN_SAMPLES = 24
DEFAULT_MIN_COND_SAMPLES = 8


def _finite(v: Any) -> float | None:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _round(v: Any, nd: int = 8) -> float | None:
    x = _finite(v)
    return None if x is None else round(x, nd)


def _combo_fields(rec: dict[str, Any]) -> tuple:
    return (
        str(rec.get("coin") or "").upper(),
        str(rec.get("long_exchange") or "").lower(),
        str(rec.get("long_symbol") or "").lower(),
        str(rec.get("short_exchange") or "").lower(),
        str(rec.get("short_symbol") or "").lower(),
        _finite(rec.get("long_mult")) or 1.0,
        _finite(rec.get("short_mult")) or 1.0,
        _finite(rec.get("long_contract_mult")) or 1.0,
        _finite(rec.get("short_contract_mult")) or 1.0,
    )


def combo_label(rec: dict[str, Any]) -> str:
    return (f"{str(rec.get('coin') or '').upper()}|"
            f"{str(rec.get('long_exchange') or '').lower()}:{str(rec.get('long_symbol') or '').lower()}|"
            f"{str(rec.get('short_exchange') or '').lower()}:{str(rec.get('short_symbol') or '').lower()}")


def record_key(rec: dict[str, Any]) -> str:
    ts = _finite(rec.get("prediction_ts"))
    h = _finite(rec.get("horizon_h"))
    return f"{_combo_fields(rec)}|{round(ts or 0.0, 3):.3f}|{round(h or 0.0, 6):g}"


def prediction_record(
    *,
    identity: dict[str, Any],
    prediction_ts: float,
    horizon_h: float,
    current_basis_pct: float | None,
    expected_change_pct: float | None,
    favorable_probability: float | None,
    adverse_probability: float | None,
    adverse_scenario_loss_usd: float | None,
    model_credibility: str | None,
    model_credibility_score: float | None,
    sample_count: int,
    conditional_sample_count: int | None = None,
    interval_low_change_pct: float | None = None,
    interval_high_change_pct: float | None = None,
    interval_level: float | None = None,
    available: bool = True,
    status: str = "ok",
    reason: str = "",
    source_quote_ts: float | None = None,
    point_in_time: bool = True,
    last_outcome_ts: float | None = None,
    realized_change_pct: float | None = None,
    matured: bool = False,
    outcome_ts: float | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """构造一条预测记录（含到期结果字段；未到期时 realized_change_pct=None）。"""
    rec: dict[str, Any] = {
        "prediction_id": "",
        "combo": combo_label(identity),
        "combo_key": str(identity.get("history_key") or ""),
        "coin": str(identity.get("coin") or "").upper(),
        "long_exchange": str(identity.get("long_exchange") or "").lower(),
        "long_symbol": str(identity.get("long_symbol") or ""),
        "short_exchange": str(identity.get("short_exchange") or "").lower(),
        "short_symbol": str(identity.get("short_symbol") or ""),
        "long_mult": _finite(identity.get("long_mult")) or 1.0,
        "short_mult": _finite(identity.get("short_mult")) or 1.0,
        "long_contract_mult": _finite(identity.get("long_contract_mult")) or 1.0,
        "short_contract_mult": _finite(identity.get("short_contract_mult")) or 1.0,
        "prediction_ts": round(float(prediction_ts), 3),
        "source_quote_ts": round(float(source_quote_ts if source_quote_ts is not None else prediction_ts), 3),
        "horizon_h": float(horizon_h),
        "horizon_key": f"{float(horizon_h):g}h",
        "current_basis_pct": _round(current_basis_pct, 8),
        "expected_change_pct": _round(expected_change_pct, 8),
        "favorable_probability": _round(favorable_probability, 6),
        "adverse_probability": _round(adverse_probability, 6),
        "adverse_scenario_loss_usd": _round(adverse_scenario_loss_usd, 6),
        "interval_low_change_pct": _round(interval_low_change_pct, 8),
        "interval_high_change_pct": _round(interval_high_change_pct, 8),
        "interval_level": _round(interval_level, 6),
        "model_credibility": str(model_credibility or ""),
        "model_credibility_score": _round(model_credibility_score, 6),
        "sample_count": int(sample_count or 0),
        "conditional_sample_count": (None if conditional_sample_count is None
                                     else int(conditional_sample_count)),
        "available": bool(available),
        "status": str(status or ("ok" if available else "unavailable")),
        "reason": str(reason or ""),
        "point_in_time": bool(point_in_time),
        "last_outcome_ts": _round(last_outcome_ts, 3),
        "matured": bool(matured and realized_change_pct is not None),
        "outcome_ts": _round(outcome_ts, 3),
        "realized_change_pct": _round(realized_change_pct, 8),
        "prediction_error": None,
    }
    if rec["available"] and rec["matured"]:
        exp = _finite(rec.get("expected_change_pct"))
        real = _finite(rec.get("realized_change_pct"))
        if exp is not None and real is not None:
            rec["prediction_error"] = _round(exp - real, 8)
    rec["prediction_id"] = record_key(rec)
    if isinstance(extra, dict):
        for k, v in extra.items():
            if k not in rec:
                rec[k] = v
    return rec


class BasisPredictionLedger:
    """追加式预测记录 JSONL（按 combo|prediction_ts|horizon 去重，便于离线审计/评估）。"""

    def __init__(self, path: str | Path | None = None) -> None:
        self.path = Path(path) if path else None
        self.records: dict[str, dict[str, Any]] = {}
        if self.path is not None and self.path.exists():
            self.load()

    def load(self) -> int:
        if self.path is None or not self.path.exists():
            return 0
        n = 0
        for line in self.path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except Exception:  # noqa: BLE001
                continue
            if not isinstance(rec, dict):
                continue
            key = record_key(rec)
            if key not in self.records:
                self.records[key] = rec
                n += 1
        return n

    def add(self, rec: dict[str, Any]) -> bool:
        key = record_key(rec)
        if key in self.records:
            return False
        rec = dict(rec)
        rec["prediction_id"] = key
        self.records[key] = rec
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8", newline="\n") as fh:
                fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
        return True

    def evaluate(self, **kwargs: Any) -> dict[str, Any]:
        return evaluate_prediction_records(list(self.records.values()), **kwargs)


def _metrics_for(rows: list[dict[str, Any]]) -> dict[str, Any]:
    avail = [r for r in rows if r.get("available")]
    matured = [r for r in avail if r.get("matured")
               and _finite(r.get("expected_change_pct")) is not None
               and _finite(r.get("realized_change_pct")) is not None]
    errors: list[float] = []
    briers: list[float] = []
    interval_hits: list[int] = []
    bins: list[list[float]] = [[] for _ in range(10)]
    pred_bins: list[list[float]] = [[] for _ in range(10)]
    obs_bins: list[list[int]] = [[] for _ in range(10)]
    for r in matured:
        exp = float(r["expected_change_pct"])
        real = float(r["realized_change_pct"])
        err = exp - real
        errors.append(err)
        fp = _finite(r.get("favorable_probability"))
        if fp is not None:
            y = 1.0 if real > 0 else 0.0
            briers.append((fp - y) ** 2)
            idx = min(9, max(0, int(fp * 10)))
            pred_bins[idx].append(fp)
            obs_bins[idx].append(int(y))
            bins[idx].append(fp)
        lo = _finite(r.get("interval_low_change_pct"))
        hi = _finite(r.get("interval_high_change_pct"))
        if lo is not None and hi is not None:
            interval_hits.append(1 if (lo - 1e-12) <= real <= (hi + 1e-12) else 0)
    n = len(errors)
    mae = (sum(abs(e) for e in errors) / n) if n else None
    rmse = math.sqrt(sum(e * e for e in errors) / n) if n else None
    bias = (sum(errors) / n) if n else None
    brier = (sum(briers) / len(briers)) if briers else None
    coverage = (sum(interval_hits) / len(interval_hits)) if interval_hits else None
    calibration_bins: list[dict[str, Any]] = []
    ece_parts: list[tuple[int, float]] = []
    for i in range(10):
        if not pred_bins[i]:
            continue
        mp = sum(pred_bins[i]) / len(pred_bins[i])
        of = sum(obs_bins[i]) / len(obs_bins[i])
        cnt = len(pred_bins[i])
        ece_parts.append((cnt, abs(mp - of)))
        calibration_bins.append({
            "bin": f"{i * 10}-{(i + 1) * 10}%", "count": cnt,
            "mean_predicted_probability": _round(mp, 6),
            "observed_frequency": _round(of, 6),
            "abs_gap": _round(abs(mp - of), 6),
        })
    ece = (sum(c * g for c, g in ece_parts) / sum(c for c, _ in ece_parts)) if ece_parts else None
    return {
        "records": len(rows), "available": len(avail), "matured": len(matured),
        "unavailable": len(rows) - len(avail),
        "immature_or_missing_outcome": len(avail) - len(matured),
        "mae_pct": _round(mae, 8), "rmse_pct": _round(rmse, 8),
        "bias_pct": _round(bias, 8), "bias_definition": "mean(predicted_change - realized_change); >0=高估有利变化",
        "brier_score": _round(brier, 8),
        "brier_count": len(briers),
        "calibration_error_ece": _round(ece, 8),
        "calibration_bins": calibration_bins,
        "coverage": _round(coverage, 6), "coverage_count": len(interval_hits),
        "coverage_nominal_interval_level": _round(
            statistics.fmean([float(r["interval_level"]) for r in matured
                              if _finite(r.get("interval_level")) is not None])
            if any(_finite(r.get("interval_level")) is not None for r in matured) else None, 6),
        "accuracy": _round(1.0 - (mae / statistics.fmean([abs(float(r["realized_change_pct"])) for r in matured])
                                  if matured and statistics.fmean([abs(float(r["realized_change_pct"])) for r in matured]) > 1e-12
                                  else 1.0), 6) if mae is not None else None,
        "accuracy_note": "1 - MAE/mean|actual change|（仅辅助展示，不替代 MAE/RMSE）",
    }


def evaluate_prediction_records(records: Iterable[dict[str, Any]], *,
                                expected_min_matured: int | None = None) -> dict[str, Any]:
    """对预测记录做去重/到期过滤并计算独立质量指标；未到期/重复/不完整均明确计数。"""
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    duplicate_count = 0
    for rec in records or []:
        if not isinstance(rec, dict):
            continue
        key = record_key(rec)
        if key in seen:
            duplicate_count += 1
            continue
        seen.add(key)
        unique.append(rec)
    overall = _metrics_for(unique)
    # 按周期
    by_horizon: dict[str, dict[str, Any]] = {}
    hs = sorted({float(r.get("horizon_h") or 0.0) for r in unique if _finite(r.get("horizon_h")) is not None})
    for h in hs:
        by_horizon[f"{h:g}h"] = _metrics_for(
            [r for r in unique if _finite(r.get("horizon_h")) == h])
    # 按交易所组合
    by_combo: dict[str, dict[str, Any]] = {}
    for combo in sorted({combo_label(r) for r in unique}):
        by_combo[combo] = _metrics_for([r for r in unique if combo_label(r) == combo])
    matured_total = overall["matured"]
    incomplete = bool(
        (expected_min_matured is not None and matured_total < int(expected_min_matured))
        or overall["immature_or_missing_outcome"] > 0
        or overall["coverage"] is None
    )
    notes: list[str] = []
    if duplicate_count:
        notes.append(f"重复预测已去重 {duplicate_count} 条（同一 combo|prediction_ts|horizon 只计一次）")
    if overall["immature_or_missing_outcome"]:
        notes.append(f"未到期/缺少到期结果的可用预测 {overall['immature_or_missing_outcome']} 条，未参与准确率统计")
    if overall["coverage"] is None:
        notes.append("预测区间缺失，Coverage 无法计算")
    if incomplete:
        notes.append("历史数据或到期样本不完整，结果标记为 incomplete，覆盖率见字段")
    return {
        "module": "research.basis_quality",
        "independent_of_model_self_credibility": True,
        "generated_ts": time.time(),
        "point_in_time_policy": {
            "prediction": "只使用 prediction_ts 及之前的数据",
            "evaluation": "仅 matured=True 且存在真实到期基差的预测进入 MAE/RMSE/Bias/Brier/Coverage",
            "dedup_key": "combo + prediction_ts + horizon_h",
        },
        "total_records": len(list(records or [])),
        "unique_records": len(unique),
        "duplicate_records": duplicate_count,
        "incomplete": incomplete,
        "notes": notes,
        "overall": overall,
        "by_horizon": by_horizon,
        "by_combo": by_combo,
    }


def walk_forward_records(
    points: Iterable[dict[str, Any]],
    *,
    identity: dict[str, Any],
    horizons: Iterable[float] = DEFAULT_HORIZONS_H,
    bar_s: float = DEFAULT_BAR_S,
    lookback_days: float = DEFAULT_LOOKBACK_DAYS,
    min_samples: int = DEFAULT_MIN_SAMPLES,
    min_cond_samples: int = DEFAULT_MIN_COND_SAMPLES,
    qty_base: float | None = 1.0,
    step_s: float = 3600.0,
    start_ts: float | None = None,
    end_ts: float | None = None,
) -> list[dict[str, Any]]:
    """用严格因果的滚动窗口生成历史预测记录并匹配到期实际基差（未到期保留但不计入统计）。"""
    from core import basis as B  # 延迟导入：仅生成预测时使用，评估指标本身不依赖模型自证

    pts = sorted([dict(p) for p in (points or []) if _finite(p.get("ts")) is not None],
                 key=lambda p: float(p["ts"]))
    if not pts:
        return []
    hs = sorted(float(h) for h in horizons if float(h) > 0)
    max_h = max(hs)
    t_min = float(pts[0]["ts"])
    t_max = float(pts[-1]["ts"])
    # 对齐后的历史桶（仅用于查找到期实际基差；预测本身仍以 pts[:i+1] 截断调用）
    rows = B.resample_basis_points(pts, bar_s, t_max)
    by_bucket = {int(round(float(r["bucket_ts"]))): float(r["basis_pct"]) for r in rows}
    price_by_bucket = {int(round(float(r["bucket_ts"]))): _finite(r.get("price_long")) for r in rows}
    anchors = sorted({int(round(float(r["bucket_ts"]))) for r in rows})
    if not anchors:
        return []
    step_s = max(float(bar_s), float(step_s or bar_s))
    records: list[dict[str, Any]] = []
    seen: set[str] = set()
    ident = dict(identity)
    for anchor_bucket in anchors:
        anchor_ts = float(anchor_bucket)
        if start_ts is not None and anchor_ts < float(start_ts) - 1e-6:
            continue
        if end_ts is not None and anchor_ts > float(end_ts) + 1e-6:
            continue
        # 按步长抽样（默认每小时一个预测点；bar_s=3600 即每个桶）
        if abs(((anchor_ts - float(anchors[0])) / step_s) -
               round((anchor_ts - float(anchors[0])) / step_s)) > 1e-6:
            continue
        hist = [p for p in pts if float(p["ts"]) <= anchor_ts + 1e-6]
        cur_basis = by_bucket.get(anchor_bucket)
        if cur_basis is None or not hist:
            continue
        ref_px = price_by_bucket.get(anchor_bucket)
        try:
            preds = B.predict_basis_all_horizons(
                hist, current_basis_pct=cur_basis, now=anchor_ts,
                qty_base=qty_base, reference_price_long=ref_px,
                horizons=hs, bar_s=bar_s, lookback_days=lookback_days,
                min_samples=min_samples, min_cond_samples=min_cond_samples,
            )
        except Exception as exc:  # noqa: BLE001
            preds = {f"{h:g}h": {"available": False, "status": "error",
                                  "reason": str(exc)[:160], "sample_count": 0} for h in hs}
        for h in hs:
            hk = f"{h:g}h"
            p = preds.get(hk) or {}
            target_ts = anchor_ts + h * 3600.0
            target_bucket = int(round(target_ts / bar_s) * bar_s)
            realized = None
            outcome_ts = None
            if target_bucket in by_bucket:
                realized = by_bucket[target_bucket] - cur_basis
                outcome_ts = float(target_bucket)
            model = p.get("model") or {}
            rec = prediction_record(
                identity=ident, prediction_ts=anchor_ts, horizon_h=h,
                current_basis_pct=cur_basis,
                expected_change_pct=p.get("expected_change_pct"),
                favorable_probability=p.get("favorable_probability"),
                adverse_probability=p.get("adverse_probability"),
                adverse_scenario_loss_usd=p.get("adverse_scenario_loss_usd"),
                model_credibility=p.get("model_credibility"),
                model_credibility_score=p.get("model_credibility_score"),
                sample_count=int(p.get("sample_count") or 0),
                conditional_sample_count=int(p.get("conditional_sample_count") or 0),
                interval_low_change_pct=p.get("interval_low_change_pct"),
                interval_high_change_pct=p.get("interval_high_change_pct"),
                interval_level=p.get("interval_level"),
                available=bool(p.get("available")),
                status=str(p.get("status") or ""),
                reason=str(p.get("reason") or ""),
                source_quote_ts=anchor_ts, point_in_time=bool(model.get("lookahead_free", True)),
                last_outcome_ts=model.get("last_outcome_ts"),
                realized_change_pct=realized, matured=realized is not None,
                outcome_ts=outcome_ts,
            )
            key = record_key(rec)
            if key in seen:
                continue
            seen.add(key)
            records.append(rec)
    return records


def load_history_groups(paths: Iterable[str | Path]) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = {}
    for p in paths:
        path = Path(p)
        if not path.exists():
            continue
        files = [path] if path.is_file() else sorted(path.glob("*.jsonl"))
        for f in files:
            for line in f.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                if not isinstance(rec, dict):
                    continue
                ts = _finite(rec.get("ts"))
                pct = _finite(rec.get("basis_pct"))
                if ts is None or pct is None:
                    continue
                key = "|".join(str(x) for x in _combo_fields(rec))
                groups.setdefault(key, []).append(rec)
    return groups


def evaluate_history_paths(
    paths: Iterable[str | Path], *, lookback_days: float = DEFAULT_LOOKBACK_DAYS,
    bar_s: float = DEFAULT_BAR_S, min_samples: int = DEFAULT_MIN_SAMPLES,
    min_cond_samples: int = DEFAULT_MIN_COND_SAMPLES,
    horizons: Iterable[float] = DEFAULT_HORIZONS_H, step_s: float = 3600.0,
    expected_min_matured: int | None = None,
) -> dict[str, Any]:
    groups = load_history_groups(paths)
    all_records: list[dict[str, Any]] = []
    group_summaries: list[dict[str, Any]] = []
    for key, rows in sorted(groups.items()):
        ident = {
            "coin": rows[0].get("coin"), "long_exchange": rows[0].get("long_exchange"),
            "long_symbol": rows[0].get("long_symbol"),
            "short_exchange": rows[0].get("short_exchange"),
            "short_symbol": rows[0].get("short_symbol"),
            "long_mult": rows[0].get("long_mult", 1.0),
            "short_mult": rows[0].get("short_mult", 1.0),
            "long_contract_mult": rows[0].get("long_contract_mult", 1.0),
            "short_contract_mult": rows[0].get("short_contract_mult", 1.0),
        }
        recs = walk_forward_records(
            rows, identity=ident, horizons=horizons, bar_s=bar_s,
            lookback_days=lookback_days, min_samples=min_samples,
            min_cond_samples=min_cond_samples, step_s=step_s,
        )
        all_records.extend(recs)
        ts_vals = [float(r["ts"]) for r in rows]
        expected_bars = max(1, int(math.ceil((max(ts_vals) - min(ts_vals)) / bar_s)) + 1)
        group_summaries.append({
            "combo": combo_label(ident), "points": len(rows),
            "start_ts": min(ts_vals), "end_ts": max(ts_vals),
            "expected_hourly_bars": expected_bars,
            "data_coverage": _round(min(1.0, len(rows) / expected_bars), 6),
            "predictions_generated": len(recs),
        })
    report = evaluate_prediction_records(all_records, expected_min_matured=expected_min_matured)
    report["history_groups"] = group_summaries
    report["history_files"] = [str(p) for p in paths]
    report["evaluation_config"] = {
        "lookback_days": lookback_days, "bar_seconds": bar_s,
        "min_samples": min_samples, "min_cond_samples": min_cond_samples,
        "horizons_h": list(horizons), "step_s": step_s,
    }
    return report


def format_quality_report(report: dict[str, Any]) -> str:
    o = report.get("overall") or {}
    lines = [
        "# 基差预测质量评估报告（独立评估，不依赖模型自评）",
        "",
        f"- 生成时间：{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(float(report.get('generated_ts') or time.time())))}",
        f"- 记录总数：{report.get('total_records')}；去重后：{report.get('unique_records')}；重复：{report.get('duplicate_records')}",
        f"- 可用预测：{o.get('available')}；到期并进入准确率统计：{o.get('matured')}；"
        f"未到期/缺到期结果：{o.get('immature_or_missing_outcome')}；不可用：{o.get('unavailable')}",
        f"- 数据完整性标记：{'incomplete（样本/区间/历史不完整）' if report.get('incomplete') else 'complete'}",
        "",
        "## 总体指标",
        f"- MAE：{o.get('mae_pct')}%",
        f"- RMSE：{o.get('rmse_pct')}%",
        f"- Bias：{o.get('bias_pct')}%（{o.get('bias_definition')}）",
        f"- Brier Score：{o.get('brier_score')}（n={o.get('brier_count')}）",
        f"- Calibration ECE：{o.get('calibration_error_ece')}",
        f"- Coverage：{o.get('coverage')}（n={o.get('coverage_count')}，名义区间 {o.get('coverage_nominal_interval_level')}）",
        "",
        "## 分预测周期",
        "| 周期 | 可用 | 到期 | MAE% | RMSE% | Bias% | Brier | ECE | Coverage |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for hk, m in (report.get("by_horizon") or {}).items():
        lines.append(
            f"| {hk} | {m.get('available')} | {m.get('matured')} | {m.get('mae_pct')} | "
            f"{m.get('rmse_pct')} | {m.get('bias_pct')} | {m.get('brier_score')} | "
            f"{m.get('calibration_error_ece')} | {m.get('coverage')} |")
    lines += ["", "## 分交易所组合", "| 组合 | 可用 | 到期 | MAE% | RMSE% | Bias% | Brier | ECE | Coverage |",
              "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    for combo, m in (report.get("by_combo") or {}).items():
        lines.append(
            f"| {combo} | {m.get('available')} | {m.get('matured')} | {m.get('mae_pct')} | "
            f"{m.get('rmse_pct')} | {m.get('bias_pct')} | {m.get('brier_score')} | "
            f"{m.get('calibration_error_ece')} | {m.get('coverage')} |")
    if report.get("history_groups"):
        lines += ["", "## 历史数据覆盖", "| 组合 | 原始点 | 预期小时桶 | 数据覆盖率 | 生成预测 |",
                  "| --- | --- | --- | --- | --- |"]
        for g in report["history_groups"]:
            lines.append(f"| {g.get('combo')} | {g.get('points')} | {g.get('expected_hourly_bars')} | "
                         f"{g.get('data_coverage')} | {g.get('predictions_generated')} |")
    cal_bins = o.get("calibration_bins") or []
    if cal_bins:
        lines += ["", "## 校准分箱（有利概率）", "| 分箱 | 数量 | 预测均值 | 实际频率 | 绝对偏差 |",
                  "| --- | --- | --- | --- | --- |"]
        for b in cal_bins:
            lines.append(f"| {b.get('bin')} | {b.get('count')} | {b.get('mean_predicted_probability')} | "
                         f"{b.get('observed_frequency')} | {b.get('abs_gap')} |")
    if report.get("notes"):
        lines += ["", "## 说明"] + [f"- {x}" for x in report["notes"]]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="独立基差预测质量评估（point-in-time 滚动预测 + 到期实际对照）")
    parser.add_argument("--history", nargs="+", required=True, help="基差历史 JSONL 文件或目录")
    parser.add_argument("--out", default="", help="报告 JSON 输出路径")
    parser.add_argument("--md", default="", help="报告 Markdown 输出路径")
    parser.add_argument("--lookback-days", type=float, default=DEFAULT_LOOKBACK_DAYS)
    parser.add_argument("--bar-min", type=float, default=60.0)
    parser.add_argument("--min-samples", type=int, default=DEFAULT_MIN_SAMPLES)
    parser.add_argument("--min-cond-samples", type=int, default=DEFAULT_MIN_COND_SAMPLES)
    parser.add_argument("--step-hours", type=float, default=1.0)
    parser.add_argument("--horizons", default=",".join(f"{h:g}" for h in DEFAULT_HORIZONS_H))
    args = parser.parse_args(argv)
    horizons = [float(x.strip().rstrip("h")) for x in str(args.horizons).split(",") if x.strip()]
    try:
        report = evaluate_history_paths(
            args.history, lookback_days=float(args.lookback_days),
            bar_s=float(args.bar_min) * 60.0, min_samples=int(args.min_samples),
            min_cond_samples=int(args.min_cond_samples), horizons=horizons,
            step_s=max(60.0, float(args.step_hours) * 3600.0),
        )
        if args.out:
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False),
                                encoding="utf-8")
        text = format_quality_report(report)
        if args.md:
            md_path = Path(args.md)
            md_path.parent.mkdir(parents=True, exist_ok=True)
            md_path.write_text(text, encoding="utf-8")
        print(text)
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"质量评估失败：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
