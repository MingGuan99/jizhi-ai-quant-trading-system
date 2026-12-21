"""对外错误文案收敛（X 组横向专项复核 X-003/X-004/X-005，2026-08-16）

背景
----
生产环境对外通道（HTTP 响应体 / 200 响应的 ``error`` 字段）不得回传内部异常原文：
``str(e)`` 常含本地路径、库版本、SQL 片段、socket 地址、引擎内部细节，对任意已认证
用户构成信息泄漏面（X-003/X-004/X-005 同族，K1-007/K1-013 亦属此族）。

两个收敛工具
------------
- :func:`internal_http` —— 替换 ``HTTPException(detail=str(e))`` 与
  ``detail=f"...: {e}"`` 型**内部错误**：真实异常只进日志，对外只发固定 detail
  （生产/开发一致，不随部署形态改变）。用户输入回显类 detail（如
  ``"Invalid price: {e}"``）不适用本工具，保持原样以便前端自助纠错。
- :func:`public_error_text` —— 200 响应体 ``error`` 字段收敛：生产返回固定文案，
  开发保留原文便于排查。与 ``api.get_risk_summary`` 的 D-13 模式一致。

生产环境判定口径与全局异常处理器一致：``web_monitor.config.config.is_production``。
"""

from __future__ import annotations

import logging
import re

from fastapi import HTTPException

# 纯 snake_case 业务错误码(如 unknown_agent / reward_model_unavailable)白名单口径:
# 单个小写词, 无空格/路径/多行 —— 含内部细节的文本不匹配, 走 fallback 收敛。
_SAFE_ERROR_CODE_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


def public_error_text(raw: str, fallback: str = "Internal error") -> str:
    """生产环境收敛内部错误文本；开发环境保留原文便于排查。

    惰性导入 ``web_monitor.config``，便于测试侧 monkeypatch 生产开关。
    """
    from web_monitor.config import config

    # F-002 (2026-08-16 审计): 空串即"无错误", 直接返回 —— 成功路径(如 agent_run
    # 无 error 键)不得被固化为 fallback, 否则前端按 error 非空渲染错误框.
    if not raw:
        return raw
    if config.is_production:
        return fallback
    return raw


def public_error_code(raw: str, fallback: str) -> str:
    """业务错误码透传型收敛（F-007，2026-08-16 审计修复）。

    AI/引擎侧经 IPC 回传的错误有两类：纯 snake_case 业务错误码（对用户有指引
    价值且无泄漏面）与进程内部异常原文（含 traceback/路径/库细节）。前者生产
    也透传；后者生产收敛为固定 fallback。空串原样返回（成功路径，F-002 口径）。
    """
    if not raw:
        return raw
    from web_monitor.config import config

    if not config.is_production:
        return raw
    return raw if _SAFE_ERROR_CODE_RE.match(raw) else fallback


def internal_http(
    status: int,
    detail: str,
    exc: BaseException,
    logger: logging.Logger,
) -> HTTPException:
    """记录真实异常并返回固定 detail 的 HTTPException。

    调用方 ``raise internal_http(503, "engine_unavailable", e, logger)``；
    异常文本只进日志，不进入对外响应。
    """
    logger.warning("%s: %s", detail, exc)
    return HTTPException(status_code=status, detail=detail)
