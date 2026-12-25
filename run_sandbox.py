"""模拟盘常驻启动器：强制 SANDBOX=true / DRY_RUN=false，只打模拟盘，绝不真实下单。

默认：
  - 状态文件 data/state_sandbox.json（与纸面 state.json 分开）
  - --iterations 0（常驻）：空仓也按 POLL_INTERVAL 持续扫描市场，开仓失败冷却到期后自动重试
  - 进程内时钟校准由引擎启动流程自动完成（不修改系统时钟）

用法：
  python run_sandbox.py [--interval 60] [其它 engine.py 参数]
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    # 必须在导入 config.settings 之前设置：load_dotenv(override=False) 不会覆盖已有环境变量
    os.environ["SANDBOX"] = "true"
    os.environ["DRY_RUN"] = "false"

    if not any(a == "--state" or a.startswith("--state=") for a in args):
        args.extend(["--state", str(ROOT / "data" / "state_sandbox.json")])
    if not any(a == "--iterations" or a.startswith("--iterations=") for a in args):
        args.extend(["--iterations", "0"])

    from config import settings
    if not settings.SANDBOX or settings.DRY_RUN:
        print("拒绝启动：模拟盘启动器必须 SANDBOX=true 且 DRY_RUN=false", file=sys.stderr)
        return 2

    from engine import main as engine_main
    return engine_main(args)


if __name__ == "__main__":
    sys.exit(main())
