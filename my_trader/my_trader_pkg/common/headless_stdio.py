"""无控制台 (pythonw) 进程 std 流守卫 —— **跨域公共权威件**。

**迁移说明（2026-09-26）**：本模块原为 ``my_trader_pkg/intel/headless_stdio.py``
（``#4857``，2026-09-08，采集层公共咽喉）。因同类缺陷在 **web 域**再次发生 ——
``start_web.py`` 在 pythonw 下 ``sys.stdout is None`` ⇒ uvicorn 的 ``DefaultFormatter``
调 ``sys.stdout.isatty()`` 抛 ``AttributeError`` ⇒ ``dictConfig`` 抛
``ValueError: Unable to configure formatter 'default'`` ⇒ 启动即死且零留痕
（跨 2026-09-19→09-26 共 7 天排查，见台账 ``P-20260926-1``）—— 守卫提升到 ``common/``
供**全域**复用。``intel/headless_stdio.py`` 保留为 **re-export**，既有调用点零改动。

历史背景（保留）：计划任务经 ``run_hidden.vbs`` 用 ``pythonw.exe`` 隐藏启动时，
``sys.stdout`` / ``sys.stderr`` 为 ``None``（GUI 子系统无标准句柄）；akshare 系接口内部
tqdm 默认 ``file=sys.stdout`` ⇒ ``'NoneType' object has no attribute 'write'`` ——
单批崩溃 13253+ 次，多个源静默零落库数周。

两级权威件：

- :func:`ensure_headless_stdio` —— **进程级**一次性顶替（不恢复）：进程入口调用一次，
  覆盖进程内全部后续输出（含未来新增依赖）；
- :func:`headless_stdio_guard` —— **窗口级**上下文管理器（退出恢复）：单次外部调用边界用。

**sink 选择（重要）**：

- ``sink=None``（默认）⇒ 顶替为 ``io.StringIO()``（**无 ``fileno``**）—— 与既有 intel 行为一致；
  ⚠ 需要 ``fileno`` 的下游（``faulthandler.dump_traceback_later()`` 等）会抛
  ``io.UnsupportedOperation``（``intel/market_data_sync.py`` 已记该坑）；
- ``sink=<目录>`` ⇒ 顶替为**按流命名的文件句柄**（``headless_stdout.log`` /
  ``headless_stderr.log``，行缓冲、**有 ``fileno``**）—— 适合"既要兜底又要留痕"的
  **长驻 / 发行入口**（如 web 进程）。

两者均只在流缺失时介入 —— 有控制台 / 已重定向的环境**零行为变化**。
"""

from __future__ import annotations

import contextlib
import io
import logging
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import TextIO

logger = logging.getLogger("common.headless_stdio")

_patched_once = False

_STREAM_FILES = {"stdout": "headless_stdout.log", "stderr": "headless_stderr.log"}


def _build_sink(name: str, sink: str | Path | None) -> TextIO:
    """按 ``sink`` 参数构造顶替流：``None`` ⇒ StringIO；目录 ⇒ 行缓冲文件句柄。"""
    if sink is None:
        return io.StringIO()
    try:
        d = Path(sink)
        d.mkdir(parents=True, exist_ok=True)
        return (d / _STREAM_FILES[name]).open("a", buffering=1, encoding="utf-8")
    except OSError:
        # 落盘不可用 → 退回 StringIO（仍能挡住 NoneType 崩溃，只是不留痕）
        logger.debug("headless_stdio: sink=%s 不可写, 退回 StringIO", sink, exc_info=True)
        return io.StringIO()


def ensure_headless_stdio(*, sink: str | Path | None = None) -> None:
    """进程级守卫：``stdout``/``stderr`` 任一为 ``None`` → 顶替（幂等，不恢复）。

    pythonw 进程整个生命周期无标准句柄，任何库任何时刻写流都安全；
    正常进程（有控制台 / 已重定向）**零介入**。

    Parameters
    ----------
    sink
        ``None``（默认）⇒ ``io.StringIO()``（兼容既有 intel 行为）；
        ``<目录>`` ⇒ 该目录下的行缓冲日志文件（**有 ``fileno``**，且内容留痕）。
    """
    global _patched_once
    if _patched_once:
        return
    _patched_once = True
    for name in ("stdout", "stderr"):
        if getattr(sys, name, None) is None:
            setattr(sys, name, _build_sink(name, sink))
            logger.debug(
                "headless_stdio: sys.%s 为 None, 已顶替 %s (进程级)",
                name,
                "文件" if sink is not None else "StringIO",
            )


@contextlib.contextmanager
def headless_stdio_guard(*, sink: str | Path | None = None) -> Iterator[None]:
    """窗口级守卫：调用窗口内顶替缺失流，退出恢复原状（外部调用边界用）。"""
    patched: list[str] = []
    try:
        for name in ("stdout", "stderr"):
            if getattr(sys, name, None) is None:
                setattr(sys, name, _build_sink(name, sink))
                patched.append(name)
        yield
    finally:
        for name in patched:
            setattr(sys, name, None)


__all__ = ["ensure_headless_stdio", "headless_stdio_guard"]
