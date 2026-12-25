"""模拟盘常驻启动器（run_sandbox.py）自检：独立子进程验证环境覆盖与默认参数，不联网不下单。"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from config.console import ensure_utf8_stdout

ROOT = Path(__file__).resolve().parent
CHILD = r'''
import sys, types, json
captured = []
fake = types.ModuleType("engine")
def main(args):
    captured.append(list(args))
    return 0
fake.main = main
sys.modules["engine"] = fake
import run_sandbox
rc1 = run_sandbox.main([])
rc2 = run_sandbox.main(["--iterations", "5", "--state", "custom.json"])
from config import settings
print("RESULT=" + json.dumps({
    "rc1": rc1, "rc2": rc2, "args1": captured[0], "args2": captured[1],
    "SANDBOX": bool(settings.SANDBOX), "DRY_RUN": bool(settings.DRY_RUN),
    "entry_nofill_wait": float(getattr(settings, "ENTRY_NOFILL_RETRY_WAIT_S", -1)),
    "clock_sync_enabled": bool(getattr(settings, "CLOCK_SYNC_ENABLED", False)),
}, ensure_ascii=False))
'''


def expect(results: list[bool], title: str, cond: bool, detail: str = "") -> None:
    results.append(bool(cond))
    mark = "✓" if cond else "✗"
    print(f"  {mark} {title}" + (f"  ({detail})" if detail else ""))


def main() -> int:
    ensure_utf8_stdout()
    results: list[bool] = []
    env = os.environ.copy()
    # 故意与 .env 默认一致：SANDBOX=false / DRY_RUN=true，验证启动器在导入 settings 前强制覆盖
    env["SANDBOX"] = "false"
    env["DRY_RUN"] = "true"
    proc = subprocess.run([sys.executable, "-c", CHILD], cwd=str(ROOT), env=env,
                          capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=60)
    line = next((x for x in (proc.stdout or "").splitlines() if x.startswith("RESULT=")), "")
    data = json.loads(line[len("RESULT="):]) if line else {}
    expect(results, "子进程成功运行启动器（导入真实 config.settings，engine 用假模块拦截）",
           proc.returncode == 0 and bool(data) and data.get("rc1") == 0 and data.get("rc2") == 0,
           f"rc={proc.returncode} stderr={proc.stderr[-300:]}")
    expect(results, "强制 SANDBOX=true / DRY_RUN=false（覆盖外部 false/true，绝不真实下单）",
           data.get("SANDBOX") is True and data.get("DRY_RUN") is False,
           f"SANDBOX={data.get('SANDBOX')} DRY_RUN={data.get('DRY_RUN')}")
    a1 = data.get("args1") or []
    expected_state = str(ROOT / "data" / "state_sandbox.json")
    expect(results, "默认参数：状态 data/state_sandbox.json + --iterations 0 常驻",
           a1 == ["--state", expected_state, "--iterations", "0"]
           or (a1[:1] == ["--state"] and a1[1] == expected_state and "--iterations" in a1
               and a1[a1.index("--iterations") + 1] == "0"),
           str(a1))
    expect(results, "显式传入 --iterations/--state 时不被默认值覆盖",
           data.get("args2") == ["--iterations", "5", "--state", "custom.json"],
           str(data.get("args2")))
    expect(results, "新增配置项在启动器环境中生效（ENTRY_NOFILL_RETRY_WAIT_S > 0、CLOCK_SYNC_ENABLED=true）",
           data.get("entry_nofill_wait", 0) > 0 and data.get("clock_sync_enabled") is True,
           f"wait={data.get('entry_nofill_wait')} clock_sync={data.get('clock_sync_enabled')}")
    print(f"\n{'=' * 88}\n启动器自检结果：{sum(results)}/{len(results)} 通过")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
