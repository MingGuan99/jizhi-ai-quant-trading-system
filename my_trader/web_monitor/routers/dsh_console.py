"""DSH 研究控制台接缝路由（《前端UI与DSH集成接缝_SPEC_20260828.md》裁-A 落地）。

主终端侧「AI 研究控制台」入口的状态探测与启动联动：
- ``GET /api/dsh/status``：3081 端口探活 + Node 可用性 + 启动脚本存在性（只读，登录即可）。
- ``POST /api/dsh/launch``：幂等拉起 ``dsh/start_dsh_web.bat``（detached，管理员）。

边界约定：
- 启动命令**唯一权威** = ``dsh/start_dsh_web.bat``（版本钉 0.2.2-rc.1，见 ``dsh/README.md``）；
  本路由只负责「找 bat / 判 Node / 探端口」，不复制 npx 命令行（禁止同语义双实现）。
- 降级语义：DSH 未安装 / 无 Node / 未启动时 status 如实上报，前端入口置灰 + 指引，
  不阻塞主终端其余功能（AI 控制台是增强，不硬依赖）。
- 发行包形态：dsh 工作区随包入 ``resources/app/my_trader/dsh/``（裁-B），bat 落点
  保持相对形状 ``my_trader/dsh``（其 ``%~dp0..\\..`` 与 ``--patch my_trader/dsh/cordis.yml``
  契约依赖该层）。本模块 dev 探 ``parents[2]/dsh``、打包探 ``parents[2]/my_trader/dsh``，
  由 :func:`_resolve_bat` 按存在性二选一。
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from fastapi import APIRouter, Body, Depends, HTTPException

from my_trader_pkg.env_utils import env_str_raw
from web_monitor.auth import User, get_current_user, require_admin

logger = logging.getLogger(__name__)

dsh_router = APIRouter(tags=["dsh"])

DSH_PORT = 3081
DSH_URL = f"http://127.0.0.1:{DSH_PORT}"
_PROBE_TIMEOUT_SEC = 1.5

# dsh 0.1.2-rc.1 起默认 token 鉴权: 入口 URL 带 ?token= 由启动日志打印 (PR #4690)
_TOKEN_URL_RE = re.compile(r"https?://127\.0\.0\.1:3081[^\s\"'<>]*token=[^\s\"'<>]+")
_ENTRY_LOG_TAIL_BYTES = 65536  # 只扫日志尾部 (重启后旧 token 作废, 取最后一次)

# dev: web_monitor/routers/dsh_console.py → parents[2] = my_trader → dsh/
_BASE = Path(__file__).resolve().parents[2]
_BAT = _BASE / "dsh" / "start_dsh_web.bat"
# 打包: parents[2] = app → my_trader/dsh/（stager _copy_dsh_workspace 保持相对形状，
# 24h 审计 2026-08-29：旧实现只探 _BAT，打包形态恒 miss → bat_available 恒 False）
_BAT_PACKAGED = _BASE / "my_trader" / "dsh" / "start_dsh_web.bat"


def _resolve_bat() -> Path:
    """按存在性解析 bat 实际落点（dev 平铺 / 打包带 my_trader 层）。"""
    return _BAT if _BAT.is_file() else _BAT_PACKAGED


def _probe_dsh() -> bool:
    """3081 端口 HTTP 探活（stdlib，非阻塞路径由调用方 to_thread）。

    dsh 0.1.2-rc.1（PR #4690）起默认 token 鉴权：裸 GET 返回 401/403
    （HTTPError）—— 鉴权层应答 = 健康实例在听，视为运行中；其余 HTTP 错误码
    （500 半死 / 404 错配）视为未运行 —— /api/dsh/launch 才能重启半死实例
    （2026-09-07 午间审计：旧版任何 HTTPError 都按运行中，半死实例被
    「已在运行」挡住只能手工杀进程）；连接层失败（拒绝/超时，URLError/
    OSError 族）也是未运行。
    """
    try:
        req = Request(DSH_URL, headers={"User-Agent": "mynautilustrader-dsh-console"})
        with urlopen(req, timeout=_PROBE_TIMEOUT_SEC) as resp:  # nosec B310 —— 固定本地回环地址
            return resp.status == 200
    except HTTPError as exc:
        if exc.code in (401, 403):
            return True  # token 鉴权层应答: 服务在听即活
        logger.debug(f"dsh_console: 3081 探活非鉴权 HTTP 错误 {exc.code}, 视为未运行")
        return False
    except OSError as exc:
        logger.debug(f"dsh_console: 3081 探活未通: {type(exc).__name__}")
        return False


def _dsh_log_candidates() -> list[Path]:
    """dsh web 启动日志候选路径（bat 是唯一写者；打包/开发两种落点）。

    打包形态 ``_spawn_dsh`` 注入 ``DSH_LOG_DIR=MT_INTEL_DATA_DIR/dsh_logs``；
    dev 手工启动不设 env，日志落 bat 同目录（见 start_dsh_web.bat 注释）。
    """
    cands: list[Path] = []
    raw = env_str_raw("MT_INTEL_DATA_DIR").strip()
    if raw:
        cands.append(Path(raw) / "dsh_logs" / "web-3081.log")
    cands.append(_resolve_bat().parent / "web-3081.log")
    return cands


def _entry_url_from_log() -> str | None:
    """从启动日志尾部提取带 token 的入口 URL（dsh 0.1.2-rc.1+）。

    入口 URL 每次启动重新生成，取**最后一次**出现；多候选（打包/开发）都有
    token 时取 **mtime 新者**（盲审 P1：混用形态下旧日志短路返回已作废
    token，前端打开 401）。解析不到返回 None（前端回落裸 URL，与升级前
    行为一致，不劣化）。URL 含 token：只随鉴权响应返回给已登录用户，不写
    任何日志。
    """
    best: tuple[float, str] | None = None  # (mtime, url)
    for path in _dsh_log_candidates():
        try:
            if not path.is_file():
                continue
            with path.open("rb") as f:
                size = f.seek(0, 2)
                f.seek(max(0, size - _ENTRY_LOG_TAIL_BYTES))
                tail = f.read().decode("utf-8", errors="replace")
            urls = _TOKEN_URL_RE.findall(tail)
            if urls:
                mtime = path.stat().st_mtime
                if best is None or mtime >= best[0]:
                    best = (mtime, urls[-1])
        except OSError:
            logger.debug(f"dsh_console: 读 dsh 启动日志失败 {path}")
            continue
    return best[1] if best is not None else None


def _status_detail(running: bool, node_available: bool, bat_available: bool) -> str:
    if running:
        return "DSH 控制台运行中"
    if not bat_available:
        return "DSH 工作区未随发行包安装（AI 控制台为增强可选，主终端不受影响）"
    if not node_available:
        return "未检测到 Node.js，无法启动 DSH（可选安装：https://nodejs.org/）"
    return "DSH 未启动"


@dsh_router.get("/api/dsh/status", response_model=dict[str, Any])
async def dsh_status(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """DSH 控制台状态（前端入口据此置灰/亮起，轮询等就绪）。

    B8-03 (2026-10-25)：``entry_url`` 内嵌 token，仅对 admin 透出（与
    launch 的 admin 门对齐）；非 admin ``entry_url=None``，其余状态字段照常。
    """
    node_available = shutil.which("node") is not None
    bat_available = _resolve_bat().is_file()
    running = await asyncio.to_thread(_probe_dsh)
    # token 鉴权入口 (dsh 0.1.2-rc.1+): 只在运行中才有意义 (旧 token 已作废)
    entry_url = await asyncio.to_thread(_entry_url_from_log) if running else None
    if entry_url is not None and not user.is_admin:
        # B8-03 (2026-10-25): entry_url 内嵌 token，等于控制台钥匙 —— 拉起侧
        # /api/dsh/launch 已是 require_admin，读取侧对齐：仅 admin 透出，
        # 非 admin 拿裸 url（前端回落 401 引导，与「日志无 token 行」降级同形）。
        entry_url = None
    return {
        "running": running,
        "url": DSH_URL,
        "entry_url": entry_url,
        "port": DSH_PORT,
        "node_available": node_available,
        "bat_available": bat_available,
        "detail": _status_detail(running, node_available, bat_available),
    }


def _is_windows() -> bool:
    """平台判定抽函数，供测试窄化 monkeypatch（dev_checklist：禁 monkeypatch os.name）。"""
    return os.name == "nt"


def _spawn_dsh() -> None:
    """detached 拉起 start_dsh_web.bat（Windows 专属，发行终端目标平台）。"""
    env = dict(os.environ)
    # 打包布局下安装目录（Program Files）不可写，日志落点经 DSH_LOG_DIR 覆盖到
    # 数据目录；dev 不设时 bat 保持既有口径（dsh/web-3081.log，见 bat 注释）。
    raw = env_str_raw("MT_INTEL_DATA_DIR").strip()
    if raw:
        log_dir = Path(raw) / "dsh_logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        env["DSH_LOG_DIR"] = str(log_dir)
    # Windows 专属进程常量 typeshed 不可见, 经 getattr 取 (调用方已守 _is_windows())
    flags = (
        getattr(subprocess, "DETACHED_PROCESS", 0)
        | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        | getattr(subprocess, "CREATE_NO_WINDOW", 0)
    )
    cmd = env_str_raw("COMSPEC").strip() or "cmd.exe"
    subprocess.Popen(
        [cmd, "/c", str(_resolve_bat())],
        cwd=str(_BASE.parent),
        env=env,
        creationflags=flags,
        close_fds=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


@dsh_router.post("/api/dsh/launch", response_model=dict[str, Any])
async def dsh_launch(
    payload: dict[str, Any] = Body(default_factory=dict),
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """幂等启动 DSH 控制台：已在运行不重复拉起；缺前置给出可操作指引。

    显式 intent 门：盲探针（api-contract 等对 POST 端点的存在性探测）不带
    intent 一律 422 拒绝，防止无意图请求触发本机进程拉起（2026-08-29 实证：
    契约探针曾真实拉起 DSH）。前端入口始终携带 intent。
    """
    if payload.get("intent") != "open_console":
        raise HTTPException(status_code=422, detail="launch 需要显式 intent=open_console")
    bat_available = _resolve_bat().is_file()
    node_available = shutil.which("node") is not None
    running = await asyncio.to_thread(_probe_dsh)
    if running:
        return {"ok": True, "launched": False, "url": DSH_URL, "detail": "DSH 已在运行"}
    if not bat_available:
        raise HTTPException(
            status_code=409,
            detail="DSH 工作区未随发行包安装；AI 控制台为增强可选功能，主终端不受影响",
        )
    if not node_available:
        raise HTTPException(
            status_code=409,
            detail="未检测到 Node.js；请先安装 Node（https://nodejs.org/）再启动 DSH",
        )
    if not _is_windows():
        raise HTTPException(status_code=501, detail="DSH 启动仅支持 Windows 发行终端")
    try:
        await asyncio.to_thread(_spawn_dsh)
    except OSError as exc:
        logger.warning(f"dsh_console: 启动失败 {type(exc).__name__}: {exc}")
        raise HTTPException(
            status_code=500, detail="DSH 启动失败，请查看 dsh/web-3081.log"
        ) from exc
    return {
        "ok": True,
        "launched": True,
        "url": DSH_URL,
        "detail": "启动指令已发出（首次联网下载 npm 包可能较慢），请轮询 /api/dsh/status 等待就绪",
    }
