"""常驻进程托管：单实例守护 engine / qq_bridge / observe_spreads，异常退出自动退避重启。

- 不随 Qoder 会话结束而退出；由 Windows 计划任务在用户登录时启动。
- engine 以 DRY_RUN=false 启动且重启时绝不携带 --clear-halt，避免自动清除安全停机。
- Windows 下使用 Job Object（KILL_ON_JOB_CLOSE），托管进程异常终止时子进程一并退出，避免残留重复实例。
- 状态落盘 data/supervisor_status.json，主日志 logs/supervisor.log。
"""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
LOG_DIR = ROOT / "logs"
LOCK_PATH = DATA_DIR / "supervisor.lock"
STATUS_PATH = DATA_DIR / "supervisor_status.json"
LOG_PATH = LOG_DIR / "supervisor.log"

INITIAL_BACKOFF_S = 5.0
MAX_BACKOFF_S = 300.0
STABLE_RUN_S = 120.0
LOOP_SLEEP_S = 2.0
STATUS_INTERVAL_S = 5.0
STOP_WAIT_S = 8.0

CREATE_NO_WINDOW = 0x08000000
CREATE_NEW_PROCESS_GROUP = 0x00000200
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
JobObjectExtendedLimitInformation = 9


@dataclass
class ChildSpec:
    name: str
    script: str
    args: list[str] = field(default_factory=list)
    log_file: str = ""
    env: dict[str, str] = field(default_factory=dict)


@dataclass
class ChildState:
    spec: ChildSpec
    proc: subprocess.Popen | None = None
    starts: int = 0
    restarts: int = 0
    last_start_ts: float = 0.0
    last_exit_ts: float = 0.0
    last_exit_code: int | None = None
    next_start_ts: float = 0.0
    backoff_s: float = 0.0
    stable_logged: bool = False


def default_specs() -> list[ChildSpec]:
    return [
        ChildSpec(
            name="engine",
            script="engine.py",
            args=[],
            log_file="live_engine_console.log",
            env={"DRY_RUN": "false"},
        ),
        ChildSpec(
            name="qq_bridge",
            script="qq_bridge.py",
            args=[],
            log_file="qq_bridge_console.log",
        ),
        ChildSpec(
            name="observe_spreads",
            script="observe_spreads.py",
            args=["--interval", "60", "--out", str(DATA_DIR / "spread_watch")],
            log_file="spread_watch.log",
        ),
    ]


def child_command(spec: ChildSpec, python_exe: str | Path) -> list[str]:
    return [str(python_exe), "-u", str(ROOT / spec.script), *spec.args]


def child_env(spec: ChildSpec, base: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ if base is None else base)
    env["PYTHONUTF8"] = "1"
    env["PYTHONUNBUFFERED"] = "1"
    env.setdefault("PYTHONIOENCODING", "utf-8")
    env.update(spec.env)
    return env


def next_backoff(current: float, runtime_s: float) -> float:
    if runtime_s >= STABLE_RUN_S:
        return INITIAL_BACKOFF_S
    if current <= 0:
        return INITIAL_BACKOFF_S
    return min(MAX_BACKOFF_S, current * 2.0)


def choose_python(explicit: str = "") -> Path:
    if explicit:
        return Path(explicit).resolve()
    exe = Path(sys.executable).resolve()
    if exe.name.lower() == "pythonw.exe":
        sibling = exe.with_name("python.exe")
        if sibling.exists():
            return sibling
    return exe


class _JobObject:
    """Windows Job Object 封装；非 Windows 为无操作。"""

    def __init__(self) -> None:
        self.handle: int | None = None
        self.error: str = ""
        if os.name != "nt":
            return
        try:
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            create = kernel32.CreateJobObjectW
            create.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p]
            create.restype = ctypes.c_void_p
            set_info = kernel32.SetInformationJobObject
            set_info.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
            set_info.restype = ctypes.c_int
            assign = kernel32.AssignProcessToJobObject
            assign.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
            assign.restype = ctypes.c_int
            close = kernel32.CloseHandle
            close.argtypes = [ctypes.c_void_p]
            close.restype = ctypes.c_int

            class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
                _fields_ = [
                    ("PerProcessUserTimeLimit", ctypes.c_int64),
                    ("PerJobUserTimeLimit", ctypes.c_int64),
                    ("LimitFlags", ctypes.c_uint32),
                    ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t),
                    ("ActiveProcessLimit", ctypes.c_uint32),
                    ("Affinity", ctypes.c_size_t),
                    ("PriorityClass", ctypes.c_uint32),
                    ("SchedulingClass", ctypes.c_uint32),
                ]

            class IO_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("ReadOperationCount", ctypes.c_uint64),
                    ("WriteOperationCount", ctypes.c_uint64),
                    ("OtherOperationCount", ctypes.c_uint64),
                    ("ReadTransferCount", ctypes.c_uint64),
                    ("WriteTransferCount", ctypes.c_uint64),
                    ("OtherTransferCount", ctypes.c_uint64),
                ]

            class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
                _fields_ = [
                    ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
                    ("IoInfo", IO_COUNTERS),
                    ("ProcessMemoryLimit", ctypes.c_size_t),
                    ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t),
                    ("PeakJobMemoryUsed", ctypes.c_size_t),
                ]

            handle = create(None, None)
            if not handle:
                raise OSError(ctypes.get_last_error(), "CreateJobObjectW failed")
            info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            if not set_info(handle, JobObjectExtendedLimitInformation, ctypes.byref(info),
                            ctypes.sizeof(info)):
                raise OSError(ctypes.get_last_error(), "SetInformationJobObject failed")
            self.handle = int(handle)
            self._kernel32 = kernel32
        except Exception as exc:  # noqa: BLE001
            self.error = f"JobObject 初始化失败（继续运行，仅无强杀保证）：{exc}"
            self.handle = None

    def assign(self, proc: subprocess.Popen) -> None:
        if not self.handle or os.name != "nt":
            return
        try:
            ok = self._kernel32.AssignProcessToJobObject(
                ctypes.c_void_p(self.handle), ctypes.c_void_p(int(proc._handle)))
            if not ok:
                raise OSError(ctypes.get_last_error(), "AssignProcessToJobObject failed")
        except Exception as exc:  # noqa: BLE001
            self.error = f"子进程加入 JobObject 失败：{exc}"

    def close(self) -> None:
        if self.handle and os.name == "nt":
            try:
                self._kernel32.CloseHandle(ctypes.c_void_p(self.handle))
            except Exception:  # noqa: BLE001
                pass
            self.handle = None


class SingleInstanceLock:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.fd: int | None = None

    def acquire(self) -> bool:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o644)
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            try:
                os.fsync(fd)
            except OSError:
                pass
            self.fd = fd
            return True
        except OSError:
            os.close(fd)
            return False

    def release(self) -> None:
        if self.fd is None:
            return
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(self.fd, 0, os.SEEK_SET)
                msvcrt.locking(self.fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(self.fd)
        except OSError:
            pass
        self.fd = None


def atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    raw = json.dumps(payload, ensure_ascii=False, indent=2)
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(raw)
        fh.flush()
        try:
            os.fsync(fh.fileno())
        except OSError:
            pass
    os.replace(tmp, path)


def read_engine_state() -> dict[str, Any]:
    out: dict[str, Any] = {"halted": None, "runtime_state": "", "heartbeat_age_s": None}
    try:
        data = json.loads((DATA_DIR / "state.json").read_text(encoding="utf-8"))
        out["halted"] = bool(data.get("halted", False))
        out["runtime_state"] = str(data.get("runtime_state") or "")
    except Exception:  # noqa: BLE001
        pass
    try:
        hb = json.loads((DATA_DIR / "state_heartbeat.json").read_text(encoding="utf-8"))
        ts = float(hb.get("wall_ts") or hb.get("ts") or hb.get("updated_at") or 0.0)
        if ts > 0:
            out["heartbeat_age_s"] = round(max(0.0, time.time() - ts), 1)
        out["heartbeat_mode"] = str(hb.get("mode") or "")
        out["heartbeat_running"] = hb.get("running")
    except Exception:  # noqa: BLE001
        pass
    return out


class Supervisor:
    def __init__(self, specs: list[ChildSpec] | None = None, *, python_exe: str | Path | None = None) -> None:
        self.specs = specs or default_specs()
        self.python_exe = choose_python(str(python_exe or ""))
        self.children = [ChildState(spec=s) for s in self.specs]
        self.job = _JobObject()
        self.stopping = False
        self.started_at = time.time()
        self._last_status_ts = 0.0
        self._last_halt_log_ts = 0.0
        self.lock = SingleInstanceLock(LOCK_PATH)

    def log(self, msg: str) -> None:
        line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
        try:
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            with open(LOG_PATH, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")
        except Exception:  # noqa: BLE001
            pass
        try:
            if sys.stdout is not None:
                print(line, flush=True)
        except Exception:  # noqa: BLE001
            pass

    def _start_child(self, ch: ChildState, now: float) -> None:
        spec = ch.spec
        log_path = LOG_DIR / spec.log_file
        log_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = child_command(spec, self.python_exe)
        env = child_env(spec)
        flags = 0
        if os.name == "nt":
            flags = CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP
        try:
            with open(log_path, "ab") as log_fh:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(ROOT),
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=log_fh,
                    stderr=subprocess.STDOUT,
                    creationflags=flags,
                    close_fds=True,
                )
        except Exception as exc:  # noqa: BLE001
            ch.last_exit_ts = now
            ch.last_exit_code = -1
            ch.backoff_s = next_backoff(ch.backoff_s, 0.0)
            ch.next_start_ts = now + ch.backoff_s
            self.log(f"child {spec.name} 启动失败：{exc}；{ch.backoff_s:.0f}s 后重试")
            return
        self.job.assign(proc)
        ch.proc = proc
        ch.starts += 1
        if ch.starts > 1:
            ch.restarts += 1
        ch.last_start_ts = now
        ch.next_start_ts = 0.0
        ch.stable_logged = False
        self.log(f"child {spec.name} 已启动 pid={proc.pid} cmd={' '.join(cmd)} "
                 f"log={log_path.name} starts={ch.starts}")

    def _reap_child(self, ch: ChildState, now: float) -> None:
        if ch.proc is None:
            return
        rc = ch.proc.poll()
        if rc is None:
            if not ch.stable_logged and now - ch.last_start_ts >= STABLE_RUN_S:
                ch.backoff_s = 0.0
                ch.stable_logged = True
                self.log(f"child {ch.spec.name} 已稳定运行 {STABLE_RUN_S:.0f}s，退避计数清零")
            return
        runtime = max(0.0, now - ch.last_start_ts)
        ch.last_exit_ts = now
        ch.last_exit_code = int(rc)
        retry = next_backoff(ch.backoff_s, runtime)
        if ch.spec.name == "engine" and read_engine_state().get("halted") is True:
            retry = MAX_BACKOFF_S
            if now - self._last_halt_log_ts >= MAX_BACKOFF_S:
                self.log("engine 处于 HALTED 状态：不会自动 --clear-halt；"
                         f"保持 {MAX_BACKOFF_S:.0f}s 后仅探测重启，需人工排查并清除停机")
                self._last_halt_log_ts = now
        ch.backoff_s = retry
        ch.next_start_ts = now + retry
        ch.proc = None
        self.log(f"child {ch.spec.name} 已退出 code={rc} 运行 {runtime:.1f}s；"
                 f"{retry:.0f}s 后自动重启（累计重启 {ch.restarts}）")

    def _terminate_all(self) -> None:
        for ch in self.children:
            if ch.proc is not None and ch.proc.poll() is None:
                try:
                    ch.proc.terminate()
                except Exception:  # noqa: BLE001
                    pass
        deadline = time.time() + STOP_WAIT_S
        for ch in self.children:
            proc = ch.proc
            if proc is None:
                continue
            rem = max(0.0, deadline - time.time())
            try:
                proc.wait(timeout=rem)
            except Exception:  # noqa: BLE001
                try:
                    proc.kill()
                except Exception:  # noqa: BLE001
                    pass
            ch.proc = None

    def write_status(self, now: float) -> None:
        children: dict[str, Any] = {}
        for ch in self.children:
            alive = bool(ch.proc is not None and ch.proc.poll() is None)
            children[ch.spec.name] = {
                "pid": ch.proc.pid if ch.proc is not None else 0,
                "alive": alive,
                "starts": ch.starts,
                "restarts": ch.restarts,
                "last_start_ts": round(ch.last_start_ts, 3),
                "last_exit_ts": round(ch.last_exit_ts, 3),
                "last_exit_code": ch.last_exit_code,
                "next_start_ts": round(ch.next_start_ts, 3),
                "log": str(LOG_DIR / ch.spec.log_file),
                "script": ch.spec.script,
            }
        payload = {
            "version": 1,
            "updated_at": time.time(),
            "pid": os.getpid(),
            "started_at": self.started_at,
            "uptime_s": round(now - self.started_at, 1),
            "project_root": str(ROOT),
            "job_object": bool(self.job.handle),
            "job_error": self.job.error,
            "engine_state": read_engine_state(),
            "children": children,
        }
        try:
            atomic_write_json(STATUS_PATH, payload)
        except Exception as exc:  # noqa: BLE001
            self.log(f"写 supervisor_status.json 失败：{exc}")

    def run(self) -> int:
        if not self.lock.acquire():
            print("已有 supervisor 实例在运行，拒绝重复启动", file=sys.stderr)
            return 2
        self.log(f"supervisor 启动 pid={os.getpid()} python={self.python_exe} "
                 f"children={[s.name for s in self.specs]}"
                 + (f" （{self.job.error}）" if self.job.error else ""))
        self.write_status(time.time())

        def _stop(signum, _frame):  # noqa: ANN001
            self.log(f"收到停止信号 {signum}，正在停止子进程...")
            self.stopping = True

        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                try:
                    signal.signal(sig, _stop)
                except Exception:  # noqa: BLE001
                    pass
        try:
            while not self.stopping:
                now = time.time()
                for ch in self.children:
                    if ch.proc is not None:
                        self._reap_child(ch, now)
                    if ch.proc is None and ch.next_start_ts <= now:
                        self._start_child(ch, now)
                if now - self._last_status_ts >= STATUS_INTERVAL_S:
                    self.write_status(now)
                    self._last_status_ts = now
                # 分段 sleep，保证停止信号/子进程退出能及时响应
                end = time.time() + LOOP_SLEEP_S
                while not self.stopping and time.time() < end:
                    time.sleep(min(0.5, max(0.0, end - time.time())))
        finally:
            self._terminate_all()
            self.write_status(time.time())
            self.job.close()
            self.lock.release()
            self.log("supervisor 已停止，全部子进程已结束")
        return 0


def print_status() -> int:
    if not STATUS_PATH.exists():
        print(f"未找到托管状态文件：{STATUS_PATH}")
        return 1
    try:
        data = json.loads(STATUS_PATH.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        print(f"状态文件读取失败：{exc}")
        return 1
    age = max(0.0, time.time() - float(data.get("updated_at") or 0.0))
    print(f"supervisor pid={data.get('pid')} 状态更新 {age:.1f}s 前 uptime={data.get('uptime_s')}s "
          f"job_object={data.get('job_object')}")
    eng = data.get("engine_state") or {}
    print(f"engine_state: halted={eng.get('halted')} runtime={eng.get('runtime_state')} "
          f"heartbeat_age={eng.get('heartbeat_age_s')}s mode={eng.get('heartbeat_mode')}")
    for name, ch in (data.get("children") or {}).items():
        print(f"  {name}: alive={ch.get('alive')} pid={ch.get('pid')} starts={ch.get('starts')} "
              f"restarts={ch.get('restarts')} last_exit={ch.get('last_exit_code')} log={ch.get('log')}")
    return 0 if age <= 30 else 2


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="cex-arb-hedge 常驻进程托管")
    ap.add_argument("--status", action="store_true", help="打印托管状态后退出")
    ap.add_argument("--python", default="", help="覆盖子进程使用的 python 解释器路径")
    args = ap.parse_args(argv)
    if args.status:
        return print_status()
    sup = Supervisor(python_exe=args.python or None)
    return sup.run()


if __name__ == "__main__":
    sys.exit(main())
