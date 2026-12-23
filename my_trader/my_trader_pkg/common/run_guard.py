"""单轮任务护栏：单次调用限时与整轮硬截止（2026-12-14）.

现场：``theme_radar`` 分钟任务的单飞实例被无超时的数据源调用挂起 25 小时，
日志静默、CPU 零增量；看门狗 12 分钟后已报「心跳停滞」，但没有任何机制回收
挂起实例，单飞锁一直被占。本模块给「单轮任务」两条通用护栏：

- :func:`call_with_timeout`：单次调用放守护线程限时，超时抛 ``TimeoutError``，
  由调用方走既有失败/退避路径；线程不可强杀，但进程退出即回收。
- :func:`arm_run_deadline` / :func:`disarm_run_deadline`：整轮硬截止，到点把
  全部线程栈写进 dump 文件后硬退出，释放单飞锁给下一轮。
- :func:`run_cli_and_exit`：单轮 CLI 的正常/异常出口。先刷新输出，再用
  ``os._exit`` 结束进程，绕过第三方析构在解释器终结阶段可能发生的死锁。

阈值由调用方决定；本模块不读环境/业务配置、不做业务判断。
"""

from __future__ import annotations

import contextlib
import faulthandler
import os
import sys
import threading
import traceback
from pathlib import Path
from typing import Any, Callable, NoReturn, TypeVar

from my_trader_pkg.common.tz_utils import now_cn

_T = TypeVar("_T")


def call_with_timeout(fn: Callable[[], _T], timeout_s: float, label: str) -> _T:
    """在守护线程里跑一次调用；超时抛 ``TimeoutError``（``label`` 标注来源）。"""
    if timeout_s <= 0:
        return fn()
    outcome: list[_T] = []
    failure: list[Exception] = []

    def _target() -> None:
        try:
            outcome.append(fn())
        except Exception as exc:  # 原样回抛给调用线程
            failure.append(exc)

    worker = threading.Thread(target=_target, name=f"{label}-bounded", daemon=True)
    worker.start()
    worker.join(timeout_s)
    if worker.is_alive():
        raise TimeoutError(f"{label} 抓取超时 {timeout_s:.0f}s")
    if failure:
        raise failure[0]
    if not outcome:
        raise RuntimeError(f"{label} 抓取线程异常退出")
    return outcome[0]


def arm_run_deadline(
    seconds: float, dump_path: Any, *, exit_code: int = 3
) -> dict[str, Any] | None:
    """装整轮硬截止：到点把全部线程栈写进 dump 文件后 ``os._exit(exit_code)``。"""
    if seconds <= 0:
        return None
    path = Path(dump_path)

    def _expire() -> None:
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as handle:
                handle.write(
                    f"\n[run-guard] 单轮硬截止 {seconds:.0f}s 到点，转储线程栈后退出: "
                    f"{now_cn().isoformat()}\n"
                )
                handle.flush()
                faulthandler.dump_traceback(file=handle, all_threads=True)
                handle.flush()
        finally:
            os._exit(exit_code)

    timer = threading.Timer(seconds, _expire)
    timer.daemon = True
    timer.start()
    return {"timer": timer, "path": path}


def disarm_run_deadline(state: dict[str, Any] | None) -> None:
    """解除硬截止；``None``（已关闭）时无操作。"""
    if not state:
        return
    timer = state.get("timer")
    if timer is not None:
        timer.cancel()


def run_cli_and_exit(main_fn: Callable[[], int]) -> NoReturn:
    """运行单轮 CLI 入口并以硬退出结束，绕过解释器终结阶段的第三方析构。

    2026-12-14 现场：``theme_radar`` 已完成一轮并写出心跳，但解释器退出时
    ``py_mini_racer.MiniRacer.__del__`` 的 ``join`` 永久等待（akshare 调用留下
    的 V8 线程）。此时业务结果已经落盘，正常 ``sys.exit`` 却会把分钟任务挂住。
    本函数在入口返回/抛错后刷新标准流再 ``os._exit``，不让析构环节阻塞进程退出；
    业务资源必须已在入口内用上下文/``finally`` 释放完毕。
    """
    code = 1
    try:
        code = int(main_fn())
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 1
    except BaseException:
        traceback.print_exc()
    finally:
        for stream in (sys.stdout, sys.stderr):
            if stream is None:
                continue
            with contextlib.suppress(OSError, ValueError):
                stream.flush()
        os._exit(code)
