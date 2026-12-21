"""基础设施错误与业务拒绝的分流契约（发布错误语义）。

发布链路上的失败是两类互不相同的事实：

- **业务拒绝**：输入缺失 / 输入无效 / 泳道未授权 / 补件未合入，表达为
  ValueError 或 RuntimeError("QUALITY_*")，落 status=BLOCKED 并把
  blocked_batches / excluded_inputs 等业务证据写全；
- **基础设施错误**：OSError 家族（I/O、路径、磁盘满、权限、句柄占用）。
  它不是「这份包缺了哪些输入」，必须可辨识，且不得被折成
  「缺少 required 输入」。

2026-11-23 现场代价：Windows MAX_PATH 下 os.open/mkstemp/replace 抛
[Errno 2] No such file or directory（与「文件真的不存在」同码，且错误文本
不带任何长度线索）。旧实现把它折进 excluded_inputs，消费侧只剩一句
「batch bc_scan 缺少 required 输入: limit_pool」，一轮把 6 个互不相干的簇全部
误判成同一类夹具污染。

本模块是该分类与诊断文本的**唯一实现**：调用方只判断
is_infrastructure_error，并把 infrastructure_failure 产出的
error_kind / infra_error 原样并入失败记录；不要在别处再写第二份
errno/路径长度判定。
"""

from __future__ import annotations

import errno as errno_module
import os
from typing import Any, TypeGuard

#: 失败记录的 error_kind 三态（不得把未知异常默认成业务拒绝）。
INFRASTRUCTURE = "infrastructure"
REJECTION = "rejection"
UNCLASSIFIED = "unclassified"

#: Windows 传统路径上限（MAX_PATH）。超过后 os.open/mkstemp/replace 报 ENOENT。
WINDOWS_MAX_PATH = 260

#: 触发「疑似 MAX_PATH」提示的最小路径长度。取 250 而不是 260：临时名
#: （<name>.tmp.<pid>.<tid> / mkstemp 随机后缀）会再追加 15~25 字符，
#: 250 已足够在真正落位时顶破 260。
MAX_PATH_SUSPECT_MIN_LEN = 250

#: 宿主平台是否 Windows。测试可显式传入 platform_is_windows 或打桩本常量，
#: 使 MAX_PATH 提示的断言与运行宿主解耦。
WINDOWS = os.name == "nt"

#: 从异常回溯里认出的 I/O 操作名（最内层命中优先）。
_IO_OPERATION_NAMES = frozenset(
    {
        "close",
        "fsync",
        "link",
        "mkdir",
        "mkstemp",
        "open",
        "read_bytes",
        "read_text",
        "rename",
        "replace",
        "unlink",
        "write_bytes",
        "write_text",
    }
)


def is_infrastructure_error(exc: BaseException | None) -> TypeGuard[OSError]:
    """是否为基础设施错误。

    只认 OSError（Python 3 的 IOError 即其别名，FileNotFoundError /
    PermissionError / OSError(ENOSPC) 都在内）。业务拒绝一律用
    ValueError / RuntimeError 表达，两者不重叠；故本函数可作为唯一判据。
    """
    return isinstance(exc, OSError)


def classify_error(exc: BaseException | None) -> str:
    """失败三态分类：基础设施 / 业务拒绝 / 未分类。

    MarketInputError 继承 ValueError（见 errors.MarketDataContractError），
    因此 ValueError 分支已覆盖「输入缺失/无效」这一族；QUALITY_* RuntimeError
    是既有质量消费闸的拒绝码。其余异常（TypeError、非 QUALITY_* 的
    RuntimeError、KeyError 等）一律 unclassified —— 它们是程序缺陷或未知
    故障，不得冒充业务拒绝。
    """
    if is_infrastructure_error(exc):
        return INFRASTRUCTURE
    if isinstance(exc, ValueError):
        return REJECTION
    if isinstance(exc, RuntimeError) and str(exc).startswith("QUALITY_"):
        return REJECTION
    return UNCLASSIFIED


def annotate_infrastructure_error(
    exc: OSError, *, operation: str | None = None, **context: Any
) -> OSError:
    """给已捕获的异常补操作名/上下文（不新增异常类，不改变原类型与回溯）。

    调用方必须用裸 raise 重抛，让原 traceback 与异常原文完整保留 —— 这是
    「上抛信息不丢」的落点。返回同一个异常对象只为便于链式写法。
    """
    holder: Any = exc
    if operation:
        holder.mt_operation = operation
    if context:
        merged = dict(getattr(holder, "mt_context", {}) or {})
        merged.update(context)
        holder.mt_context = merged
    return exc


def _path_candidates(exc: BaseException) -> list[str]:
    """异常携带的路径（filename2 与 filename 都收，更长者由调用方选）。

    不做 broad except：旧写法在 str(value) 失败时静默跳过，会让 path /
    path_len 与 MAX_PATH 提示无声消失（与本模块要消灭的静默同型）。
    """
    raw: list[str] = []
    for attribute in ("filename2", "filename"):
        value = getattr(exc, attribute, None)
        if value is None:
            continue
        if isinstance(value, (bytes, bytearray)):
            text = os.fsdecode(bytes(value))
        elif isinstance(value, str):
            text = value
        else:
            text = str(value)
        if text:
            raw.append(text)
    return raw


def _infer_operation(exc: BaseException) -> str:
    """回溯里最内层命中的 I/O 操作名；认不出时退 "io"。"""
    inferred = "io"
    traceback = exc.__traceback__
    while traceback is not None:
        name = traceback.tb_frame.f_code.co_name
        if name in _IO_OPERATION_NAMES:
            inferred = name
        traceback = traceback.tb_next
    return inferred


def describe_infrastructure_error(
    exc: BaseException,
    *,
    operation: str | None = None,
    platform_is_windows: bool | None = None,
) -> dict[str, Any]:
    """把基础设施异常收成可判读的结构化证据（原文一律不丢）。"""
    err = getattr(exc, "errno", None)
    err_number = err if isinstance(err, int) else None
    candidates = _path_candidates(exc)
    # 路径越长越可能才是顶破上限的那一个（os.replace 的 filename2 常是目标）。
    path = max(candidates, key=len) if candidates else None
    path_len = len(path) if path is not None else None
    windows = WINDOWS if platform_is_windows is None else bool(platform_is_windows)
    resolved_operation = operation or getattr(exc, "mt_operation", None) or _infer_operation(exc)
    max_path_suspect = bool(
        windows
        and err_number == errno_module.ENOENT
        and path_len is not None
        and path_len >= MAX_PATH_SUSPECT_MIN_LEN
    )
    hint = None
    if max_path_suspect:
        hint = (
            f"疑似 MAX_PATH：path_len={path_len} 已达 Windows 传统上限 "
            f"{WINDOWS_MAX_PATH} 附近，临时名/最终名会再超限；"
            "请启用 Windows 长路径支持或缩短目录"
        )
    detail: dict[str, Any] = {
        "errno": err_number,
        "errno_name": errno_module.errorcode.get(err_number) if err_number is not None else None,
        "exception": type(exc).__name__,
        "message": str(exc),
        "path": path,
        "path_len": path_len,
        "operation": resolved_operation,
        "max_path_suspect": max_path_suspect,
        "hint": hint,
    }
    context = getattr(exc, "mt_context", None)
    if isinstance(context, dict) and context:
        detail["context"] = dict(context)
    return detail


def format_infrastructure_error(detail: dict[str, Any]) -> str:
    """把结构化证据压成一行错误文本（含 errno/操作/path_len 与 MAX_PATH 提示）。"""
    identity = detail.get("exception") or "OSError"
    errno_name = detail.get("errno_name")
    err_number = detail.get("errno")
    if errno_name:
        identity = f"{identity}/{errno_name}"
    elif err_number is not None:
        identity = f"{identity}/errno={err_number}"
    path_len = detail.get("path_len")
    operation = detail.get("operation") or "io"
    message = detail.get("message") or ""
    text = (
        f"基础设施错误[{identity}] operation={operation}"
        f" path_len={path_len if path_len is not None else '-'}: {message}"
    )
    hint = detail.get("hint")
    if hint:
        text = f"{text}；{hint}"
    return text


def infrastructure_failure(
    exc: BaseException,
    *,
    operation: str | None = None,
    platform_is_windows: bool | None = None,
) -> dict[str, Any]:
    """生成可直接并入失败记录的三件套：错误文本 / error_kind / infra_error。

    记录侧只要把返回值展开即可，不重复解释 errno 或 MAX_PATH。
    """
    detail = describe_infrastructure_error(
        exc, operation=operation, platform_is_windows=platform_is_windows
    )
    return {
        "error": format_infrastructure_error(detail),
        "error_kind": INFRASTRUCTURE,
        "infra_error": detail,
    }


__all__ = [
    "INFRASTRUCTURE",
    "MAX_PATH_SUSPECT_MIN_LEN",
    "REJECTION",
    "UNCLASSIFIED",
    "WINDOWS",
    "WINDOWS_MAX_PATH",
    "annotate_infrastructure_error",
    "describe_infrastructure_error",
    "format_infrastructure_error",
    "infrastructure_failure",
    "is_infrastructure_error",
]
