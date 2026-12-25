"""独立离线研究模块：回测与收益归因（不接入实盘引擎）。"""
from .backtest import (
    BacktestConfig,
    BacktestEngine,
    BASIS_STRATEGIES,
    STRATEGIES,
    STRATEGY_DESCRIPTIONS,
    compare_basis_strategies,
    compare_strategies,
    format_basis_comparison,
    format_comparison,
    load_snapshots,
    run_backtest,
)

__all__ = [
    "BacktestConfig",
    "BacktestEngine",
    "BASIS_STRATEGIES",
    "STRATEGIES",
    "STRATEGY_DESCRIPTIONS",
    "compare_basis_strategies",
    "compare_strategies",
    "format_basis_comparison",
    "format_comparison",
    "load_snapshots",
    "run_backtest",
]
