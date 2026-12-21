"""对外错误文案中文化（R10-D-2，2026-09-22 第十轮复核）。

## 问题

`web_monitor/` 共 403 条 `detail="..."` 对外文案，其中约 284 条纯英文
（`Not authenticated` / `Admin role required` / `IPC bridge unavailable (Engine
offline)` / `date must be YYYYMMDD` …），前端把 `detail` 原样渲染 —— zh-CN 定位的
付费客户在登录失败、权限拒绝、引擎离线等高频触点看到英文，观感是半成品。

## 方案（单点收口，非 284 处改写）

在**响应出口**加一层中间件：JSON 响应体里的字符串 `detail` 依次过

1. **精确映射表**（认证/权限/IPC/常见业务码，人工审定措辞）；
2. **族规则**（校验类模板，如 ``X must be YYYYMMDD`` → 「X」格式须为 YYYYMMDD）；
3. **兜底**：仍是纯 ASCII 且未命中的，替换为中文通用文案，并把原文放进
   ``detail_raw`` —— 客户看到中文，支持/研发仍拿得到原文（不丢证据）。

含中文的 detail（119 条）与 ``public_error.py`` 已收敛的固定文案原样透传；
非 JSON 响应、流式响应、``/docs`` 等文档路径不介入。

这样覆盖率是 100%（含未来新增文案），而改动面只有本模块 + 一处中间件注册；
后端 284 条字符串本身不动 —— 它们是研发/API 契约的一部分，逐条改写会无谓地
触碰大量路由与既有断言。
"""

from __future__ import annotations

import json
import logging
import re
from typing import Any

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

logger = logging.getLogger(__name__)

_CJK_RE = re.compile(r"[\u4e00-\u9fff]")

#: 精确映射（人工审定）。键为后端 detail 原文，值为客户看到的中文。
_EXACT_ZH: dict[str, str] = {
    # ── 认证 / 会话 ──
    "Not authenticated": "未登录或登录状态已失效，请重新登录",
    "Invalid credentials": "用户名或密码不正确",
    "Invalid or expired token": "登录状态已过期，请重新登录",
    "Invalid or expired session": "登录状态已过期，请重新登录",
    "password_required": "请输入密码",
    "password_invalid": "密码不正确",
    "password_too_short": "密码长度不足（至少 12 位）",
    "too_many_attempts": "尝试次数过多，账户已被暂时锁定，请稍后再试",
    "rate_limit_exceeded": "操作过于频繁，请稍后再试",
    # ── 权限 ──
    "Admin role required": "此操作需要管理员权限",
    "Operator permission required": "此操作需要操作员权限",
    "Trade permission required": "此操作需要交易权限",
    "Trade permission required (production no-auth: viewer read-only)": (
        "此操作需要交易权限（生产环境关闭鉴权时仅只读）"
    ),
    # ── 引擎 / IPC ──
    "IPC bridge not initialized": "交易引擎尚未就绪，请稍候重试（引擎可能仍在启动）",
    "IPC bridge unavailable (Engine offline)": "交易引擎未运行，无法执行该操作，请先启动引擎",
    "Engine offline": "交易引擎未运行，请先启动引擎",
    "engine_not_ready": "交易引擎尚未就绪，请稍候重试",
    # ── 通用业务码 ──
    "job_not_found": "未找到该任务",
    "Job not found": "未找到该任务",
    "Invalid job_id format": "任务编号格式不正确",
    "scenario_not_found": "未找到该情景",
    "scenario_already_exists": "该情景已存在",
    "shadow_module_unavailable": "该功能模块当前不可用（影子模式未启用）",
    "scenario_stress module not available": "压力测试模块当前不可用",
    "risk_analytics module not available": "风险分析模块当前不可用",
    "table_not_in_catalog": "数据表不在允许清单内",
    "share_locked": "分享链接已锁定",
    "approval_not_found": "未找到该审批单",
    "experiment_not_found": "未找到该实验",
    "order_id required": "缺少订单编号",
    "symbol required": "缺少证券代码",
    "date required": "缺少日期",
    "Invalid JSON body": "请求内容不是合法 JSON",
    "expression is required": "缺少表达式",
    "pandas/pyarrow not available for parquet export": (
        "缺少导出组件（pandas/pyarrow），无法导出 parquet"
    ),
    "seed must be an integer": "随机种子须为整数",
    # ── 锚点配置 ──
    "X-Account-Id header format invalid": "账户编号请求头格式不正确",
    "signal_root must be within project directory": "信号目录必须位于项目目录内",
    # ── 通道 ──
    "channel_not_variable_name": "通道名不是合法变量名",
    "channel_not_found": "未找到该通道",
}

#: 族规则（模板化校验文案）。按序匹配，``{0}``/``{1}`` 用捕获组填充。
_RULES: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"^(.+) must be YYYYMMDD$"), "「{0}」格式须为 YYYYMMDD（如 20260922）"),
    (re.compile(r"^(.+) must be YYYY-MM-DD$"), "「{0}」格式须为 YYYY-MM-DD（如 2026-09-22）"),
    (
        re.compile(r"^(.+) must be one of (.+)$"),
        "「{0}」须为以下之一：{1}",
    ),
    (re.compile(r"^(.+) must be an integer, got bool$"), "「{0}」须为整数（布尔值不被接受）"),
    (re.compile(r"^(.+) must be an integer$"), "「{0}」须为整数"),
    (re.compile(r"^(.+) must be a list of strings$"), "「{0}」须为字符串列表"),
    (re.compile(r"^(.+) must be a dict$"), "「{0}」须为对象"),
    # 冠词可选：仓内实际文案是 ``must be str (max N chars)``（无 a），
    # 旧写法只认 ``must be a str`` ⇒ 该规则在 303 条英文 detail 里零命中（死规则），
    # 4 处 ``data_source must be str (max 500 chars)`` 全部掉进兜底文案。
    (
        re.compile(r"^(.+) must be (?:a )?str \(max (\d+) chars\)$"),
        "「{0}」须为字符串（最长 {1} 字）",
    ),
    (re.compile(r"^(.+) must be int$"), "「{0}」须为整数"),
    (re.compile(r"^(.+) must be > 0$"), "「{0}」须大于 0"),
    (re.compile(r"^(.+) in \[(\d+), (\d+)\]$"), "「{0}」取值范围为 [{1}, {2}]"),
    (re.compile(r"^(.+) not found$"), "未找到「{0}」"),
    (re.compile(r"^Too many parameters \(max (\d+)\)$"), "参数过多（上限 {0} 个）"),
    (re.compile(r"^(.+) is required$"), "缺少「{0}」"),
    (re.compile(r"^Invalid (.+) format$"), "「{0}」格式不正确"),
]

#: 兜底文案（未命中映射与规则时）。原文经 ``detail_raw`` 保留。
_FALLBACK_ZH = "操作失败，请稍后重试；如持续失败请导出诊断包联系技术支持"

#: ``detail_raw`` 长度上限（防把超长内部文本整段回传前端）。
_RAW_MAX_CHARS = 500


def has_cjk(text: str) -> bool:
    """文本是否已含中文（含中文的 detail 视为已本地化，原样透传）。"""
    return bool(_CJK_RE.search(text))


def localize_detail(raw: str) -> tuple[str, str | None]:
    """把一条 detail 文案本地化。

    Returns
    -------
    tuple[str, str | None]
        ``(display_text, raw_or_none)``。``raw_or_none`` 非空表示发生了「兜底替换」
        —— 调用方应把原文放进 ``detail_raw``（支持/研发取证用）。
        已含中文、命中精确表或规则时第二个元素为 ``None``。
    """
    text = raw.strip()
    if not text or has_cjk(text):
        return raw, None
    mapped = _EXACT_ZH.get(text)
    if mapped is not None:
        return mapped, None
    for pattern, template in _RULES:
        m = pattern.match(text)
        if m is not None:
            try:
                return template.format(*m.groups()), None
            except IndexError:  # pragma: no cover - 模板与捕获组数不匹配属开发期错误
                break
    return _FALLBACK_ZH, text[:_RAW_MAX_CHARS]


def localize_detail_payload(payload: Any) -> dict[str, Any] | None:
    """就地本地化 JSON 响应体里的 ``detail``；无改动返回 ``None``。

    只处理「顶层 dict + detail 为字符串」形态（FastAPI ``HTTPException`` 与
    业务 JSON 的标准形态）；其它形态（detail 为对象/列表、非 dict 顶层）不动 ——
    例如紧急停止接口把 ``{"report": ...}`` 放进 detail，属结构化数据而非文案。
    """
    if not isinstance(payload, dict):
        return None
    detail = payload.get("detail")
    if not isinstance(detail, str):
        return None
    display, raw = localize_detail(detail)
    if display == detail and raw is None:
        return None
    updated = dict(payload)
    updated["detail"] = display
    if raw is not None:
        updated["detail_raw"] = raw
    return updated


#: 不介入的路径（OpenAPI 文档自带英文说明，本地化无意义且易干扰工具链）。
_SKIP_PATH_PREFIXES = ("/docs", "/redoc", "/openapi.json")


class DetailLocalizationMiddleware(BaseHTTPMiddleware):
    """把 JSON 响应里的英文 ``detail`` 就地中文化（R10-D-2）。

    - 仅处理 ``application/json`` 响应；``/docs`` 等文档路径不介入；
    - ``BaseHTTPMiddleware`` 下 ``call_next`` 返回的是流式包装对象（无 ``body``
      属性），因此统一从 ``body_iterator`` 收集体字节后再判定；
    - 解析失败 / 形态不符 / 无改动时**原样回放**（本地化是体验项，绝不因它破坏响应）；
    - 含中文 / 已收敛文案（如紧急停止的结构化 detail）不受影响。
    """

    async def dispatch(self, request: Request, call_next: Any) -> Response:
        response = await call_next(request)
        path = request.url.path
        if any(path.startswith(prefix) for prefix in _SKIP_PATH_PREFIXES):
            return response
        content_type = response.headers.get("content-type", "")
        if not content_type.startswith("application/json"):
            return response

        chunks: list[bytes] = []
        async for chunk in response.body_iterator:
            chunks.append(chunk if isinstance(chunk, bytes) else str(chunk).encode("utf-8"))
        body = b"".join(chunks)

        headers = {k: v for k, v in response.headers.items() if k.lower() != "content-length"}
        updated: dict[str, Any] | None = None
        if body:
            try:
                payload = json.loads(body)
            except (ValueError, UnicodeDecodeError):
                payload = None
            if payload is not None:
                updated = localize_detail_payload(payload)
        if updated is None:
            # 无改动：原样回放已收集的体（防「检查了但丢了响应」）
            return Response(
                content=body,
                status_code=response.status_code,
                headers=headers,
                background=response.background,
            )
        return JSONResponse(
            content=updated,
            status_code=response.status_code,
            headers=headers,
            background=response.background,
        )
