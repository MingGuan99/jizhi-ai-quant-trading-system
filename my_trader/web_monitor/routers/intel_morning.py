"""intel 晨报 API (1D-⑩ 最小版) — 读 data/intel/reports 晨报.

端点:
- GET /api/intel/morning          → {date, path, exists, markdown} (JSON)
- GET /api/intel/morning/raw      → 晨报 markdown 原文 (text/markdown)
- GET /api/intel/morning/page     → 极简 HTML 页 (<pre> 直出, 无渲染依赖)

无晨报文件时 exists=false + 404 语义由前端决定 (API 不炸).
"""

from __future__ import annotations

import asyncio
import html
import logging
import sqlite3
from pathlib import Path
from typing import Any

from fastapi import APIRouter
from fastapi.responses import HTMLResponse, PlainTextResponse
from pydantic import BaseModel, Field

intel_morning_router = APIRouter(tags=["intel"])


class MarkdownResponse(PlainTextResponse):
    """text/markdown 响应类（raw 端点实际 media_type；只用于 OpenAPI 媒体类型声明）。"""

    media_type = "text/markdown"


# ── 响应模型（response_model_debt 清偿 2026-10-18 B-2 批）────────────────────
# raw / page 两站返回 Response 子类（text/markdown、text/html），契约载荷是**字符串**：
# 声明 response_model=str + 对应 response_class（raw=MarkdownResponse、page=HTMLResponse），
# OpenAPI 记 type: string 且媒体类型与运行期一致；不是 JSON 模型占位。


class IntelMorningOut(BaseModel):
    """来源：GET /api/intel/morning（有/无晨报同键集，4 键）。"""

    date: str | None = Field(description="晨报日期 YYYY-MM-DD；无晨报为 null")
    path: str | None = Field(
        description="晨报文件名（B8-02 收敛：不回显服务器绝对路径）；无晨报为 null"
    )
    exists: bool = Field(description="是否存在晨报文件")
    markdown: str = Field(description="晨报 markdown 原文；无晨报为空串")


class IntelSLevelOut(BaseModel):
    """来源：GET /api/intel/s_level（events 为 IntelStore.latest_s_levels 原始行）。"""

    events: list[dict[str, Any]] = Field(description="S 级事件行（降级时为空列表）")


class IntelPolicyTurnOut(BaseModel):
    """来源：GET /api/intel/policy_turn（重大政策转折点，2026-12-05 用户裁决）。"""

    ok: bool = Field(description="读库是否成功；false 时 events 为空且不代表“无事件”")
    events: list[dict[str, Any]] = Field(
        description="窗口内识别出的转折点事件（新→旧；level=red 为最高级别警报）"
    )


logger = logging.getLogger(__name__)


def _latest_report() -> Path | None:
    # 读盘目录与写盘侧 IntelConfig 同源（MT_INTEL_DATA_DIR 可覆盖）。
    from web_monitor.intel_state import guarded_intel_config

    root = guarded_intel_config().report_dir
    if not root.exists():
        return None
    files = sorted(root.glob("morning_*.md"))
    return files[-1] if files else None


def _load_markdown(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except OSError:
        return ""


@intel_morning_router.get("/api/intel/morning", response_model=IntelMorningOut)
async def intel_morning() -> dict:
    path = _latest_report()
    if path is None:
        return {"date": None, "path": None, "exists": False, "markdown": ""}
    return {
        "date": path.stem.replace("morning_", ""),
        # B8-02 (2026-10-25): 旧实现 str(path) 把服务器绝对路径（盘符/用户目录）
        # 回显给任意登录用户；前端 DecisionDailyCard 只声明不渲染该字段，
        # 收敛为文件名（唯一文件标识），全量路径零消费方。
        "path": path.name,
        "exists": True,
        "markdown": _load_markdown(path),
    }


@intel_morning_router.get(
    "/api/intel/morning/raw", response_class=MarkdownResponse, response_model=str
)
async def intel_morning_raw() -> PlainTextResponse:
    path = _latest_report()
    if path is None:
        return PlainTextResponse("暂无晨报 (afterclose/preopen 批尚未产出)", status_code=404)
    return PlainTextResponse(_load_markdown(path), media_type="text/markdown")


@intel_morning_router.get(
    "/api/intel/morning/page", response_class=HTMLResponse, response_model=str
)
async def intel_morning_page() -> HTMLResponse:
    path = _latest_report()
    body = "<p>暂无晨报</p>" if path is None else f"<pre>{html.escape(_load_markdown(path))}</pre>"
    return HTMLResponse(
        "<!doctype html><html><head><meta charset='utf-8'>"
        "<title>初级利好池晨报</title></head>"
        f"<body style='font-family:monospace;max-width:960px;margin:2rem auto'>{body}</body></html>"
    )


@intel_morning_router.get("/api/intel/s_level", response_model=IntelSLevelOut)
async def intel_s_level(limit: int = 20) -> dict:
    """S 级盘中实时事件 (只读研究产物, 公开白名单).

    P2-37: 只读查询走 store.read_s_level_rows（短命只读连接，免 IntelStore 构造的
    connect/WAL/30s busy_timeout/ensure_schema/_migrate 写副作用）并经 asyncio.to_thread
    卸载到工作线程 —— 事件循环不被 DB 初始化/锁等待阻塞，同 loop 的其它请求可继续推进。
    P2-38: 缺库零副作用（不建库）；本端点与 intel_themes/intel_st 同批收口。
    """
    from my_trader_pkg.intel.store import read_s_level_rows
    from web_monitor.intel_state import guarded_intel_config

    # 同 _latest_report：runtime 模式缺键/错根 fail-closed，不静默读代码树第二份库
    # （2026-10-15 双写事故；同一 router 内半修会留同型洞）。
    cfg = guarded_intel_config()
    try:
        events = await asyncio.to_thread(read_s_level_rows, cfg.db_path, max(1, min(limit, 50)))
        return {"events": events}
    except (sqlite3.Error, OSError) as e:
        # J4-25 (2026-09-22, TH-O-06 同款): 原为裸 `except Exception` 静默空列表
        # 零日志 —— 库故障降级与代码缺陷一律吞成「无事件」。现捕获面收窄到
        # 库不存在/损坏/不可读 (降级保留 + 留痕), 其余照常上抛。
        logger.warning("s_level 读取失败, 降级为空列表: %r", e)
        return {"events": []}


@intel_morning_router.get("/api/intel/policy_turn", response_model=IntelPolicyTurnOut)
async def intel_policy_turn(hours: int = 24, limit: int = 20) -> dict:
    """近 ``hours`` 小时识别出的重大政策转折点 (只读研究产物; 走常规鉴权, 不进公开白名单).

    终端全屏警报每 10 秒轮询本端点; 已确认 (acked) 只记在前端本地, 后端无写入口。
    读库失败返回 ``ok=false`` —— 前端据此显示「警报通道异常」而不是当作平安无事。
    """
    from datetime import datetime, timedelta

    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.intel.store import read_policy_turn_rows
    from web_monitor.intel_state import guarded_intel_config

    cfg = guarded_intel_config()
    since = (datetime.now(CN_TZ) - timedelta(hours=max(1, min(hours, 168)))).isoformat(
        timespec="seconds"
    )
    try:
        events = await asyncio.to_thread(
            read_policy_turn_rows, cfg.db_path, since, max(1, min(limit, 50))
        )
        return {"ok": True, "events": events}
    except (sqlite3.Error, OSError) as e:
        logger.warning("policy_turn 读取失败, 返回 ok=false: %r", e)
        return {"ok": False, "events": []}


__all__ = ["intel_morning_router"]
