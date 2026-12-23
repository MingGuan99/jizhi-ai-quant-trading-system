#!/usr/bin/env python
"""计划任务注册守卫 —— register_*_tasks.py 共用的两道防线。

事故背书 (2026-08 半月复盘):
- #3683/#3684: 注册脚本曾在 git worktree 里跑 → 任务路径指向 worktree →
  worktree 删除后任务路径悬空, 只能回主树重注册。
- schtasks 注册晚于当日触发点 → 当日不运行、次日生效; 任务管理器里
  「上次运行时间 30/11/1999」= 从未运行, 属正常语义, 勿当故障
  (2026-08-19 排障教训)。

任务注册只保留主树守卫；部署树、代次和控制面生命周期已经退役。
"""

from __future__ import annotations

import logging
import datetime as _dt
import os
import sys
from pathlib import Path


def ensure_primary_tree(root: Path, *, task_id: str | None = None) -> None:
    """Reject registration from a linked worktree; task registration is single-machine only."""
    del task_id
    marker = root.parent / ".git"
    if marker.is_file():
        print(
            "[REFUSE] 当前目录是 git worktree (.git 是指针文件)。计划任务必须注册在"
            f" 主树 ({root.parent}), worktree 删除后任务路径即悬空。请到主树执行本脚本。",
            file=sys.stderr,
        )
        raise SystemExit(2)


def warn_if_trigger_passed(time_str: str, now: _dt.datetime | None = None) -> None:
    """/st 触发点已过今日 → schtasks 当日不运行 (次日生效)。只提醒, 不阻断。

    now 仅测试注入用 (调用方不传时取真实时钟)。
    """
    try:
        hh, mm = (int(x) for x in time_str.split(":"))
        now = now or _dt.datetime.now()
        if (now.hour, now.minute) >= (hh, mm):
            print(
                f"[NOTE] 触发点 {time_str} 已过今日 {now:%H:%M} —— 今日不运行,"
                " 次日生效 (schtasks 语义); 任务管理器里「上次运行时间 30/11/1999」"
                " 属从未运行, 勿当故障。"
            )
    except (ValueError, TypeError):
        logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
        pass
