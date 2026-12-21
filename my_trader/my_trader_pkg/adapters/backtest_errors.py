"""回测结构化错误码 —— 方案文档 §六-B1 权威源。

worker 捕获顶层异常后写入 result 文件的 ``error_code`` / ``message`` /
``detail`` / ``traceback_tail``；runner 优先透传；前端 ``JobFailureCard``
按 ``error_code`` 精确映射建议动作（无码时仍走文本启发式）。
"""

from __future__ import annotations

import asyncio
import re
import traceback
from typing import Any

DATA_NOT_FOUND = "DATA_NOT_FOUND"
DATA_INSUFFICIENT = "DATA_INSUFFICIENT"
STRATEGY_PARAM_INVALID = "STRATEGY_PARAM_INVALID"
STRATEGY_IMPORT_ERROR = "STRATEGY_IMPORT_ERROR"
ENGINE_CRASH = "ENGINE_CRASH"
CANCELLED = "CANCELLED"
TIMEOUT = "TIMEOUT"

ALL_ERROR_CODES = frozenset(
    {
        DATA_NOT_FOUND,
        DATA_INSUFFICIENT,
        STRATEGY_PARAM_INVALID,
        STRATEGY_IMPORT_ERROR,
        ENGINE_CRASH,
        CANCELLED,
        TIMEOUT,
    }
)

ERROR_HINTS: dict[str, str] = {
    DATA_NOT_FOUND: "catalog 无该标的/区间数据，请检查数据源与回测区间",
    DATA_INSUFFICIENT: "可用数据不足暖机需求，请扩大回测区间或更换数据类型",
    STRATEGY_PARAM_INVALID: "策略参数校验失败，请检查参数字段后重试",
    STRATEGY_IMPORT_ERROR: "策略或依赖导入失败，请查看日志定位缺失模块",
    ENGINE_CRASH: "回测引擎异常退出，请查看日志 traceback",
    CANCELLED: "任务已被取消",
    TIMEOUT: "任务执行超时被终止，请缩短区间或减少标的后重跑",
}

# 进度阶段（B4）—— worker 旁路 progress 文件与 WS 共用
STAGE_LOADING_DATA = "loading_data"
STAGE_WARMUP = "warmup"
STAGE_RUNNING = "running"
STAGE_AGGREGATING = "aggregating"

STAGE_LABELS: dict[str, str] = {
    STAGE_LOADING_DATA: "加载数据",
    STAGE_WARMUP: "暖机",
    STAGE_RUNNING: "运行策略",
    STAGE_AGGREGATING: "汇总结果",
}


def traceback_tail(exc: BaseException | None = None, *, limit: int = 8) -> str:
    """截取 traceback 末尾若干行，避免 result 文件膨胀。"""
    if exc is not None:
        lines = traceback.format_exception(type(exc), exc, exc.__traceback__)
    else:
        lines = traceback.format_exc().splitlines(keepends=True)
    text = "".join(lines).strip()
    if not text:
        return ""
    parts = text.splitlines()
    return "\n".join(parts[-limit:])


def classify_exception(exc: BaseException) -> dict[str, str]:
    """将异常归类为结构化字段。

    Returns
    -------
    dict
        ``error_code`` / ``message`` / ``detail`` / ``traceback_tail``
    """
    msg = str(exc).strip() or type(exc).__name__
    tb = traceback_tail(exc)
    code = ENGINE_CRASH

    if isinstance(exc, (ImportError, ModuleNotFoundError)):
        code = STRATEGY_IMPORT_ERROR
    elif isinstance(exc, (TypeError, ValueError)) and re.search(
        r"param|参数|config|invalid|非法|校验|missing required|unexpected keyword",
        msg,
        re.IGNORECASE,
    ):
        code = STRATEGY_PARAM_INVALID
    elif re.search(
        r"no data|not found|无历史|empty|拒绝静默回退合成|P0-4|data_source|"
        r"catalog|缺少 strategy",
        msg,
        re.IGNORECASE,
    ):
        code = DATA_NOT_FOUND
    elif re.search(r"insufficient|不足|warmup|暖机|too few", msg, re.IGNORECASE):
        code = DATA_INSUFFICIENT
    elif re.search(r"timeout|超时", msg, re.IGNORECASE):
        code = TIMEOUT
    # BUG-BT-403 (审计 2026-08-19, H-E1 一轮遗留复核维持有罪): 旧分支用裸 "cancel"
    # 子串匹配 —— 消息含 "failed to cancel order" 的引擎错误、以及
    # make_failed_from_exit 的 stderr 再分类把 traceback 帧内 ``cancel_guards.py``
    # 等路径都误归 CANCELLED。收紧为: ①isinstance CancelledError 优先（类型名
    # "CancelledError" 因 ``ed`` 后紧跟词字符不再命中词边界正则，必须显式分支）;
    # ②词边界匹配 canceled/cancelled/cancelling/cancellation 及中文取消语义。
    elif isinstance(exc, asyncio.CancelledError) or re.search(
        r"\bcancell?ed\b|\bcancell?ing\b|\bcancellation\b|已取消|被取消|取消了",
        msg,
        re.IGNORECASE,
    ):
        code = CANCELLED

    detail = ERROR_HINTS.get(code, ERROR_HINTS[ENGINE_CRASH])
    return {
        "error_code": code,
        "message": msg,
        "detail": detail,
        "traceback_tail": tb,
    }


def make_failed_result(job_id: str, exc: BaseException) -> dict[str, Any]:
    """构造 worker/runner 共用的 FAILED result dict（含向后兼容 ``error``）。"""
    classified = classify_exception(exc)
    return {
        "job_id": job_id,
        "status": "FAILED",
        "error": classified["message"],
        "error_code": classified["error_code"],
        "error_hint": classified["detail"],
        "message": classified["message"],
        "detail": classified["detail"],
        "traceback_tail": classified["traceback_tail"],
    }


def make_failed_from_exit(
    job_id: str,
    returncode: int,
    *,
    stderr_tail: str = "",
) -> dict[str, Any]:
    """无结果文件时的降级 FAILED（仍带 error_code，避免裸「退出码」文案独占）。"""
    if returncode == 0:
        return {
            "job_id": job_id,
            "status": "CANCELLED",
            "error": "Canceled",
            "error_code": CANCELLED,
            "error_hint": ERROR_HINTS[CANCELLED],
            "message": "Canceled",
            "detail": ERROR_HINTS[CANCELLED],
            "traceback_tail": stderr_tail[-2000:] if stderr_tail else "",
        }
    msg = f"子进程退出码 {returncode}, 无结果文件"
    if stderr_tail:
        # 尝试从 stderr 再分类一次
        class _StderrError(RuntimeError):
            pass

        classified = classify_exception(_StderrError(stderr_tail[-500:]))
        if classified["error_code"] != ENGINE_CRASH:
            return {
                "job_id": job_id,
                "status": "FAILED",
                "error": classified["message"] or msg,
                "error_code": classified["error_code"],
                "error_hint": classified["detail"],
                "message": classified["message"] or msg,
                "detail": classified["detail"],
                "traceback_tail": stderr_tail[-2000:],
            }
    return {
        "job_id": job_id,
        "status": "FAILED",
        "error": msg,
        "error_code": ENGINE_CRASH,
        "error_hint": ERROR_HINTS[ENGINE_CRASH],
        "message": msg,
        "detail": ERROR_HINTS[ENGINE_CRASH],
        "traceback_tail": stderr_tail[-2000:] if stderr_tail else "",
    }


def enrich_failed_result(result: dict[str, Any]) -> dict[str, Any]:
    """确保 FAILED/CANCELLED result 带齐 error_code / error_hint（幂等）。"""
    status = result.get("status")
    if status == "CANCELLED":
        result.setdefault("error_code", CANCELLED)
        result.setdefault("error_hint", ERROR_HINTS[CANCELLED])
        return result
    if status != "FAILED":
        return result
    code = result.get("error_code")
    if code not in ALL_ERROR_CODES:
        msg = str(result.get("message") or result.get("error") or "")

        class _MsgError(RuntimeError):
            pass

        classified = classify_exception(_MsgError(msg or "unknown failure"))
        result["error_code"] = classified["error_code"]
        result["error_hint"] = classified["detail"]
        result.setdefault("message", classified["message"])
        result.setdefault("detail", classified["detail"])
        result.setdefault("traceback_tail", classified["traceback_tail"])
    else:
        result.setdefault("error_hint", ERROR_HINTS.get(str(code), ERROR_HINTS[ENGINE_CRASH]))
        if not result.get("error"):
            result["error"] = str(result.get("message") or result["error_hint"])
    return result


def error_hint_for_code(code: str | None) -> str:
    if not code:
        return ERROR_HINTS[ENGINE_CRASH]
    return ERROR_HINTS.get(str(code), ERROR_HINTS[ENGINE_CRASH])
