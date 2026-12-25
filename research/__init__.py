"""独立离线研究模块：回测与收益归因（不接入实盘引擎）。"""
from .backtest import (
    BacktestConfig,
    BacktestEngine,
    STRATEGIES,
    STRATEGY_DESCRIPTIONS,
    compare_strategies,
    format_comparison,
    load_snapshots,
    run_backtest,
)

__all__ = [
    "BacktestConfig",
    "BacktestEngine",
    "STRATEGIES",
    "STRATEGY_DESCRIPTIONS",
    "compare_strategies",
    "format_comparison",
    "load_snapshots",
    "run_backtest",
]
