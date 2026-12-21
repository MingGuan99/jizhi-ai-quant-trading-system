"""无控制台 (pythonw) std 流守卫 —— **向后兼容 re-export**（2026-09-26 迁移）。

实现已**提升到** :mod:`my_trader_pkg.common.headless_stdio` —— 原因是同类缺陷在
**web 域**再次发生（``start_web.py`` 在 pythonw 下 ``sys.stdout is None`` ⇒ uvicorn 的
``DefaultFormatter`` 调 ``sys.stdout.isatty()`` 抛 ``AttributeError`` ⇒ 启动即死、
零留痕；跨 2026-09-19→09-26 共 7 天排查，见台账 ``P-20260926-1``）。
**守卫不能按域各写一份** —— 这正是本次迁移的理由。

本模块保留**原名与导出**，既有调用点**零改动**：

- ``intel/run_batch.py``（``ensure_headless_stdio()``）
- ``intel/live_scan.py``
- ``intel/ths_fetch.py``（``headless_stdio_guard``）

**新代码请直接 import** :mod:`my_trader_pkg.common.headless_stdio`。

⚠ 参数语义见该模块 docstring：``sink=None``（默认）⇒ ``io.StringIO()``（**无 ``fileno``**，
与迁移前行为逐字一致）；``sink=<目录>`` ⇒ 行缓冲日志文件（**有 ``fileno``**，且内容留痕，
适合长驻 / 发行入口，如 web 进程）。

历史背景（原模块 docstring 保留于此，不再维护两份）：计划任务经 ``run_hidden.vbs`` 用
``pythonw.exe`` 隐藏启动时 ``sys.stdout``/``sys.stderr`` 为 ``None``；akshare 系接口内部
tqdm 默认 ``file=sys.stdout`` ⇒ ``'NoneType' object has no attribute 'write'`` ——
单批崩溃 13253+ 次，多个源静默零落库数周（``#4834`` 只护住 ``ths_fetch._call`` 咽喉）。
"""

from __future__ import annotations

from my_trader_pkg.common.headless_stdio import (
    ensure_headless_stdio,
    headless_stdio_guard,
)

__all__ = ["ensure_headless_stdio", "headless_stdio_guard"]
