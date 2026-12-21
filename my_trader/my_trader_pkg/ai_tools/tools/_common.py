"""AI 工具模块共享的返回封装.

I1 单源化 (2026-09-17): ``_ok`` / ``_err`` 原在 ``ai_tools/tools/`` 下 **13 个**
工具模块里各自逐字重复一份，收敛到本模块。

各宿主以 ``from ._common import err as _err, ok as _ok`` 取用 —— **保留既有私有名**，
使全部调用点、``__all__`` 引用与既有测试（含 ``monkeypatch`` 目标名）零改动，
同时实现唯一。
"""

from __future__ import annotations

from typing import Any

__all__ = ["err", "ok"]


def ok(**fields: Any) -> dict[str, Any]:
    """工具成功返回：``{"success": True, ...}``。"""
    return {"success": True, **fields}


def err(msg: str, **extra: Any) -> dict[str, Any]:
    """工具失败返回：``{"success": False, "error": msg, ...}``。"""
    return {"success": False, "error": msg, **extra}
