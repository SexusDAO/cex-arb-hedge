"""常驻托管 supervisor 离线自检（锁、Job Object、退避、子进程拉起）。"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import supervisor as sv
from config.console import ensure_utf8_stdout


_checks: list[bool] = []


def expect(cond: bool, desc: str, detail: str = "") -> None:
    _checks.append(bool(cond))
    print(("  PASS " if cond else "  FAIL ") + desc + (f" | {detail}" if detail and not cond else ""))


def test_specs() -> None:
    print("\n场景 1：默认托管命令")
    specs = {s.name: s for s in sv.default_specs()}
    expect(set(specs) == {"engine", "qq_bridge", "observe_spreads"}, "包含 engine/qq_bridge/observe_spreads")
    eng = specs["engine"]
    cmd = sv.child_command(eng, sv.choose_python())
    expect("--clear-halt" not in cmd, "engine 启动命令不含 --clear-halt")
    expect(eng.env.get("DRY_RUN") == "false", "engine 显式 DRY_RUN=false")
    obs = specs["observe_spreads"]
    expect("--interval" in obs.args and obs.args[obs.args.index("--interval") + 1] == "60",
           "observe_spreads 每 60s 轮询")
    expect("--clear-halt" not in sv.child_command(specs["qq_bridge"], sv.choose_python()),
           "qq_bridge 启动命令正常")


def test_backoff() -> None:
    print("\n场景 2：指数退避")
    expect(sv.next_backoff(0.0, 1.0) == sv.INITIAL_BACKOFF_S, "首次失败 5s 后重启")
    expect(sv.next_backoff(5.0, 1.0) == 10.0, "连续失败 5→10")
    expect(sv.next_backoff(300.0, 1.0) == sv.MAX_BACKOFF_S, "退避封顶 300s")
    expect(sv.next_backoff(240.0, 130.0) == sv.INITIAL_BACKOFF_S, "稳定运行 ≥120s 后退避清零")


def test_lock() -> None:
    print("\n场景 3：单实例文件锁")
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "supervisor.lock"
        a = sv.SingleInstanceLock(p)
        b = sv.SingleInstanceLock(p)
        expect(a.acquire() is True, "首个实例获取锁")
        expect(b.acquire() is False, "第二个实例被拒绝")
        a.release()
        expect(b.acquire() is True, "释放后可重新获取")
        b.release()


def test_job_object() -> None:
    print("\n场景 4：Windows Job Object 随托管进程关闭终止子进程")
    if os.name != "nt":
        expect(True, "非 Windows 跳过")
        return
    job = sv._JobObject()
    expect(bool(job.handle), "JobObject 创建成功", job.error)
    if not job.handle:
        return
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    job.assign(proc)
    expect(not job.error, "子进程加入 JobObject", job.error)
    t0 = time.time()
    job.close()
    try:
        proc.wait(timeout=8)
        elapsed = time.time() - t0
        expect(elapsed < 8.0, "关闭 JobObject 句柄后子进程立即终止", f"elapsed={elapsed:.2f}")
    except subprocess.TimeoutExpired:
        proc.kill()
        expect(False, "关闭 JobObject 句柄后子进程立即终止", "timeout")


def test_child_launch_and_reap() -> None:
    print("\n场景 5：子进程启动、日志/环境与退出统计")
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        old = {k: getattr(sv, k) for k in ("ROOT", "DATA_DIR", "LOG_DIR", "LOCK_PATH", "STATUS_PATH", "LOG_PATH")}
        try:
            sv.ROOT = root
            sv.DATA_DIR = root / "data"
            sv.LOG_DIR = root / "logs"
            sv.LOCK_PATH = sv.DATA_DIR / "supervisor.lock"
            sv.STATUS_PATH = sv.DATA_DIR / "supervisor_status.json"
            sv.LOG_PATH = sv.LOG_DIR / "supervisor.log"
            script = root / "fake_child.py"
            script.write_text(
                "import os, sys, time\n"
                "open('seen.txt','w',encoding='utf-8').write("
                "os.environ.get('DRY_RUN','')+'|'+' '.join(sys.argv[1:]))\n"
                "print('fake child ran', flush=True)\n"
                "sys.exit(3)\n",
                encoding="utf-8",
            )
            spec = sv.ChildSpec(name="demo", script="fake_child.py", args=["--flag"],
                                log_file="demo.log", env={"DRY_RUN": "false"})
            sup = sv.Supervisor(specs=[spec], python_exe=sys.executable)
            ch = sup.children[0]
            sup._start_child(ch, 100.0)
            expect(ch.proc is not None and ch.starts == 1, "子进程拉起并记录 starts=1")
            proc = ch.proc
            assert proc is not None
            rc = proc.wait(timeout=10)
            seen = (root / "seen.txt").read_text(encoding="utf-8")
            expect(seen == "false|--flag", "子进程工作目录/环境变量/参数正确", seen)
            expect((sv.LOG_DIR / "demo.log").exists(), "子进程 stdout/stderr 写入独立日志")
            sup._reap_child(ch, 100.2)
            expect(ch.last_exit_code == rc == 3 and ch.backoff_s == sv.INITIAL_BACKOFF_S
                   and ch.next_start_ts == 100.2 + sv.INITIAL_BACKOFF_S,
                   "退出码记录且首次退出 5s 后重启",
                   f"rc={ch.last_exit_code} backoff={ch.backoff_s} next={ch.next_start_ts}")
            sup.job.close()
        finally:
            for k, v in old.items():
                setattr(sv, k, v)


def main() -> int:
    ensure_utf8_stdout()
    for fn in (test_specs, test_backoff, test_lock, test_job_object, test_child_launch_and_reap):
        fn()
    print(f"\n{'=' * 88}\n自检结果：{sum(_checks)}/{len(_checks)} 通过")
    return 0 if all(_checks) else 1


if __name__ == "__main__":
    sys.exit(main())
