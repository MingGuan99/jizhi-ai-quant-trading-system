"""e2e/heavy 子进程覆盖率插桩（分域覆盖口径扩展, 2026-08-28 用户裁决）.

背景
====
heavy 批跑真 NT 沙箱能吃到策略深分支（on_event 事件流/引擎订单查询）,
但其四进程经 ``subprocess.Popen`` 直启, 覆盖率产物不进 L3 coverage.json ——
策略库域分支覆盖的单测层天花板(~73%)由此而来。

机制
====
``maybe_start_coverage(tag)`` 由四个 run_* 入口的 ``__main__`` 块调用:
- env ``MT_E2E_COVERAGE_RC`` 未设 → 零副作用直接返回（生产/常规路径无感）。
- 已设 → 以该 rc 起 Coverage（rc 含 ``parallel=true``, 产物 ``.coverage.<tag>.*``
  落 cwd）, 同时起 watcher 线程轮询 ``MT_E2E_COVERAGE_STOP`` 指定的停机**目录**下自己的
  ``<pid>.flag`` 出现 → ``cov.stop()/save()`` 后 ``os._exit(0)`` —— Windows 下宿主硬杀
  (TerminateProcess) 不跑 atexit, 覆盖数据必须先于退出落盘; 引擎自身的
  pid 文件清理在 coverage 模式下被跳过, 残留由 watchdog 既有机制收。

关闭面
======
仅测试基建（env 双开关全设才激活）; 与 MT_LIVE_TRADING_ALLOW 互斥由
run_e2e_heavy 的 env 构造保证（真单绝不插桩）。
"""

from __future__ import annotations

import atexit
import os
import threading
import time
from pathlib import Path

_WATCH_INTERVAL_S = 0.25


def maybe_start_coverage(tag: str) -> object | None:
    """env 守卫的子进程覆盖率启动; 未配置时零副作用。

    返回 cov 实例(供调用方/测试在进程内显式 stop, 防 collector 栈泄漏 ——
    2026-08-28 L3: 测试进程内 start 后不 stop 会撞 pytest-cov 会话末
    "Expected current collector" INTERNALERROR 实证)."""
    from my_trader_pkg.env_utils import env_str_raw

    rc_file = env_str_raw("MT_E2E_COVERAGE_RC", "").strip()
    if not rc_file or not Path(rc_file).exists():
        return None
    import coverage  # gate-venv/dev 环境已装; 生产路径不 import

    import sys as _sys

    print(f"[e2e_cov] {tag} pid={os.getpid()} coverage started", file=_sys.stderr, flush=True)

    # data_file 必须显式传(构造参数优先级 > COVERAGE_FILE 环境变量 > rc): L3 门禁批
    # 给 pytest-5e 注入 COVERAGE_FILE=.cov-<pid>/coverage_gate_pytest-5e, 不显式传时
    # 该环境变量会劫持 rc 的 data_file → 插桩数据落进门禁覆盖率目录且为 statement
    # 模式(rc 无 branch), 污染 pytest-coverage 的 combine(2026-09-05 根因, 十轮
    # coverage.json 未产出的元凶)。显式取 rc 同目录与正式/测试 rc 的 data_file 等价。
    cov = coverage.Coverage(config_file=rc_file, data_file=str(Path(rc_file).parent / ".coverage"))
    cov.start()
    _saved = threading.Event()

    def _save_once() -> None:
        if _saved.is_set():
            return
        _saved.set()
        try:
            cov.stop()
            cov.save()
        except (OSError, ValueError, RuntimeError) as e:  # 落盘失败不拦退出(仅留痕)
            import sys as _sys

            print(f"[e2e_cov] 覆盖数据落盘失败: {e!r}", file=_sys.stderr, flush=True)

    atexit.register(_save_once)  # 主线程落盘: coverage 的 collector 栈约束
    # stop()/save() 只能在 start 线程调用 —— watcher 线程直接落盘会撞
    # "Expected current collector" 断言(实证)。故停机路径为: watcher 向主线程
    # 注入 KeyboardInterrupt(纯 ctypes, asyncio/业务循环向上传播) → 解释器
    # 正常关闭 → atexit 在主线程完成 stop+save。
    stop_dir = env_str_raw("MT_E2E_COVERAGE_STOP", "").strip()
    if stop_dir:
        # 停机信号按 PID 分文件: harness stop() 只 touch 目标进程的 flag ——
        # 全局单文件会让任一子进程的正常关停误触发全体退出(四进程 smoke 实证)。
        flag_path = Path(stop_dir) / f"{os.getpid()}.flag"

        def _watcher() -> None:
            import ctypes

            main_tid = threading.main_thread().ident
            deadline = time.monotonic() + 900  # 15 分钟兜底(heavy 单测试上限)
            while time.monotonic() < deadline:
                if flag_path.exists():
                    # SystemExit(0) 而非 KeyboardInterrupt: 退出码保持 0 ——
                    # shutdown 专测断言退出码, 插桩不应改变退出语义。
                    # 注入上限 20 次: 主线程忙于不可中断区/测试拦截注入时自灭。
                    for _ in range(20):
                        if _saved.is_set():
                            return
                        ctypes.pythonapi.PyThreadState_SetAsyncExc(
                            main_tid, ctypes.py_object(SystemExit)
                        )
                        time.sleep(_WATCH_INTERVAL_S)
                    return
                time.sleep(_WATCH_INTERVAL_S)

        threading.Thread(target=_watcher, name=f"e2e-cov-stop-{tag}", daemon=True).start()
    return cov
