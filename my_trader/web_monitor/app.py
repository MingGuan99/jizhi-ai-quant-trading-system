"""Web Monitor 后端主应用 —— FastAPI 服务入口。

管理 WebSocket 连接、REST API 路由注册、模拟数据生成。
REST 路由已抽取至 routers/api.py，通过 APIRouter 注册。
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import threading
import time
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from my_trader_pkg.adapters.backtest_scheduler import init_scheduler, shutdown_scheduler
from my_trader_pkg.common.product_version import resolve_product_version
from typing import Any

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from starlette.middleware.base import BaseHTTPMiddleware  # AUDIT-BUG-007

from .auth import (
    APIKeyAuthMiddleware,
    AccountLockedError,
    RateLimitMiddleware,
    RequestBodyLimitMiddleware,
    RequestTimeoutMiddleware,
    TraceIdMiddleware,
    WebSocketAuthValidator,
    init_auth,
    verify_jwt_token,
    ws_auth_error_is_no_credentials,
)
from .config import config
from .detail_localization import DetailLocalizationMiddleware
from .ipc_bridge import close_bridge, get_bridge, init_bridge
from .routers import api_router, extras_router, trade_channel_router
from .routers.ab_live import ab_live_router
from .routers.data_admin import data_admin_router
from .routers.api import _INSTRUMENT_ID_RE, init_api_deps
from .routers.approvals import approvals_router
from .routers.audit_events import audit_router
from .routers.intel_morning import intel_morning_router
from .routers.intel_st import intel_st_router
from .routers.intel_themes import intel_themes_router
from .routers.preopen_brief import router as preopen_brief_router
from .routers.intel_collection import router as intel_collection_router
from .routers.scheduled_tasks import router as scheduled_tasks_router
from .routers.scheduled_tasks_actions import router as scheduled_tasks_actions_router
from .routers.backtest_analysis import backtest_analysis_router
from .routers.backtest_common import init_backtest_deps
from .routers.backtest_deploy import backtest_deploy_router
from .routers.backtest_jobs import backtest_jobs_router
from .routers.backtest_optimization import backtest_optimization_router
from .routers.backtest_schedule import backtest_schedule_router
from .routers.backtest_universes import backtest_universes_router
from .routers.counterfactual import cf_router
from .routers.dsh_console import dsh_router
from .routers.factor_research import factor_router
from .routers.gate_health import gate_health_router
from .routers.lakehouse import lakehouse_router
from .routers.pool_comparisons import router as pool_comparisons_router
from .routers.pools import pools_router
from .routers.prometheus import prometheus_router
from .routers.review_credentials import review_credentials_router
from .routers.shadow import shadow_router
from .routers.topology import topology_router
from .routers.trade_channel import init_trade_channel_deps
from .routers.xtquant_admin import init_xtquant_admin_deps, xtquant_admin_router
from .schemas import (
    DataStore,
)
from .ws_manager import (
    AlertManager,
    SystemMetricsCollector,
    WebSocketManager,
)

logger = logging.getLogger(__name__)

# 全局单例
data_store = DataStore()
ws_manager: WebSocketManager
metrics_collector = SystemMetricsCollector()
alert_manager = AlertManager(max_size=2000)

TICKER_INTERVAL = config.ticker_interval


# ═══════════════════════════════════════════════════════════════
# 行情数据由 IPC 桥从 HFT Engine 推入，无本地模拟回退。
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# FastAPI 应用初始化
# ═══════════════════════════════════════════════════════════════


@asynccontextmanager
async def lifespan(app: FastAPI) -> Any:
    global ws_manager, data_store

    # ipc_bridge 模块导入时已把 python/ 加入 sys.path，此处可直接 import error_reporting
    from my_trader_pkg.common.error_reporting import init_sentry

    init_sentry("hx-web")

    logger.info(
        f"Starting Web Monitor backend (auth={'enabled' if config.auth_enabled else 'disabled'})"
    )

    # 显式初始化认证模块：从 SQLite 恢复 JTI 撤销记录
    auth_persistence_ready = init_auth()
    if config.is_production and config.auth_enabled and not auth_persistence_ready:
        raise RuntimeError("生产认证启用但 JTI 撤销持久化不可用，拒绝启动 Web Monitor")

    # wm-3 修复 (web_monitor 自愈舰队 2026-06-26): 旧实现 `WebSocketManager()` 不传参,
    # 运行期权威上限被硬编码默认值覆盖 (max_connections=100 / heartbeat=30 / cleanup=60),
    # 使 config 里运维可调的 web.max_connections (1–10000) 等对 ws_manager.connect 的原子
    # 上限 (ws_manager.py:139) 完全失效 —— 端点预检读 config、权威 cap 读硬编码 100,二者
    # 不同源。设 web.max_connections=500 时主 /ws 实际仍卡死在 100。此处把 config 三项一并
    # 注入,使预检与权威 cap 同源、配置真正生效(默认值与硬编码相同,默认配置下行为不变)。
    ws_manager = WebSocketManager(
        max_connections=config.max_connections,
        heartbeat_interval=config.heartbeat_interval,
        cleanup_interval=config.cleanup_interval,
        # E-13（RD-807）：未鉴权连接上限 / 未鉴权超时此前同样只走构造函数默认值 30,
        # 使 MT_WEB_MAX_UNAUTH_WS / MT_WEB_UNAUTH_TIMEOUT 与对应 yaml 键形同虚设。
        # 与上三项同源注入(三处默认值均为 30,默认配置下行为不变)。
        max_unauthenticated_connections=config.max_unauthenticated_ws,
        unauth_timeout_seconds=config.unauth_timeout_seconds,
    )
    ws_manager._metrics_collector = metrics_collector
    await ws_manager.start_cleanup()

    DataStore._reset_instance()
    data_store = DataStore()

    # 初始化 IPC 桥：默认启用（生产模式）；通过 MT_IPC_DISABLED=1 可关掉用于单测
    from my_trader_pkg.env_utils import env_bool

    if not env_bool("MT_IPC_DISABLED"):
        try:
            init_bridge(data_store, ws_manager)
            logger.info("IPC bridge started")
        except Exception as exc:
            logger.warning(f"IPC bridge start failed: {exc}, continuing in local mode")
    else:
        logger.info("IPC bridge disabled (MT_IPC_DISABLED set)")

    # 注入共享依赖到路由模块
    init_api_deps(data_store, ws_manager, metrics_collector, alert_manager)
    # xtquant 数据开关/自愈状态端点需要同进程 DataStore 的行情健康摘要
    # （避免 HTTP 自调用 /api/health，见 routers/xtquant_admin.py）。
    init_xtquant_admin_deps(data_store)
    init_trade_channel_deps(ws_manager)
    init_backtest_deps(ws_manager)

    # DSH 迁移 (2026-08-17): LLM 凭证 bootstrap / Echo 门控已随自研
    # llm_gateway + credential_store 退役删除 —— AI 对话能力移交 dsh,
    # Web Monitor 不再内联任何 LLM 装配.

    # ── 反事实预测器 bootstrap (Phase 4 S4.3) ────────────────────
    # 注册 LGBM champion predictor 到 CFSimulator,否则 /api/cf/* 跑会返
    # predictor_not_found (cf_router 自陈). model_id 经 MT_CF_CHAMPION_MODEL_ID
    # 覆盖; 工厂为惰性构造 (champion 由 InferenceGateway 在 predict 时解析),
    # 故无 champion 模型时也不阻断启动, 只在真跑反事实时优雅报错.
    # 任何失败都不阻断 web_monitor 启动 (counterfactual / ml 缺失时 skip).
    try:
        from my_trader_pkg.counterfactual import get_default_simulator
        from my_trader_pkg.counterfactual.predictors import build_lgbm_champion_predictor

        cf_model_id = os.environ.get("MT_CF_CHAMPION_MODEL_ID", "alpha158_lgbm")
        get_default_simulator().register_predictor(
            "lgbm_champion", build_lgbm_champion_predictor(model_id=cf_model_id)
        )
        logger.info(f"反事实模拟器: 已注册 lgbm_champion predictor (model_id={cf_model_id})")
    except Exception:
        logger.exception("反事实 predictor bootstrap 异常 (non-fatal)")

    # ENG-01 修复 (2026-07-20): 接入 backtest_scheduler 到 lifespan.
    # backtest_scheduler.py 定义了 init_scheduler/shutdown_scheduler 但此前从未被
    # app.py 调用, 导致定时回测调度循环 (_run_loop) 永不启动, 用户通过 API 创建的
    # cron 调度任务永不到点触发. 此处接入使调度循环随 web_monitor 启停.
    try:
        await init_scheduler()
    except Exception:
        logger.exception("backtest_scheduler 启动失败 (non-fatal)")

    # 冷启动修复 (2026-09-15 延迟实测): /api/backtest/strategies 首次请求会同步
    # 拉起 strategies 全链 import (nautilus_trader+pandas 平台级冷态 ~7-17s,
    # 满载争抢更甚), 在事件循环内阻塞令客户端 6s 超时"假死" (三轮实测两轮中招).
    # 此处 daemon 线程后台预热: 同步 import 移出事件循环, 完成后回填端点缓存;
    # 预热期间的请求由端点限时等待/降级承接 (见 backtest_jobs.py 端点注释).
    try:
        from my_trader_pkg.env_utils import env_bool
        from .routers.backtest_jobs import warmup_backtest_strategies

        _loop = asyncio.get_running_loop()
        _warmup_reported: dict[str, bool] = {}

        def _run_warmup() -> None:
            ok = warmup_backtest_strategies(_loop)
            if not _warmup_reported.get("logged"):
                _warmup_reported["logged"] = True
                (logger.info if ok else logger.warning)(
                    "backtest 策略清单预热%s", "完成" if ok else "失败(端点将走兜底)"
                )

        # 2026-09-22 契约测试红修复（api-contract 偶发 rc=1，取证自 L3 官方轮日志）:
        # 预热线程会**并发** import scipy/nautilus 全链，与测试 fixture 自身的 import
        # 争抢**文件系统路径解析**。门禁 api-contract 带 --cov=web_monitor 时，coverage
        # 插桩把每次 import 的 canonical_filename → os.path.realpath 放大成瓶颈 ——
        # 实测两线程同时卡在路径解析（MainThread 卡在
        # importlib._bootstrap_external._path_stat；预热线程卡在
        # coverage/files.abs_file → ntpath.realpath），致 MainThread 的
        # `import my_trader_pkg.audit.security_event_auditor` 超过 --timeout=60 →
        # 该用例超时 → api-contract rc=1（整批 ~518s 才暴露，非死锁）。
        # 契约测试只验 HTTP 可达、不依赖策略清单预热性能，故测试侧禁用之。
        # **不设此 env 时行为与既往完全一致（默认预热）**，生产零行为变更。
        if env_bool("MT_DISABLE_STRATEGIES_WARMUP"):
            logger.info("backtest 策略清单预热已禁用 (MT_DISABLE_STRATEGIES_WARMUP=1)")
        else:
            threading.Thread(target=_run_warmup, name="bt-strategies-warmup", daemon=True).start()
    except Exception:
        logger.exception("backtest 策略清单预热线程启动失败 (non-fatal)")

    # R11-C-2：授权到期提醒（启动时查一次 + 此后每日 08:00 一次）。
    # 到期后引擎 fail-closed 拒绝启动，而客户往往到那天开盘才发现 ⇒ 到期前必须
    # 有提醒。整条链自带异常包裹，任何失败都不阻断 Web Monitor 启动。
    try:
        from .license_watch import start_license_watch

        start_license_watch()
    except Exception:
        logger.exception("授权到期检查启动失败 (non-fatal)")

    # P0-A（2026-09-29 三次应用层卡死事故）：进程内「事件环存活自检 + 自终止」。
    # 卡死时进程内**所有** async 机制（含 ipc_bridge 断连 watchdog）一起停摆 ⇒
    # 只有非 async 线程能察觉；而 launcher 监管只报退出、stack_watchdog 因锁闸
    # 不补位 ⇒ 无人恢复，只能人工 kill。此处起监护：滞后超阈值则自退，
    # 交回监管链当一次正常子进程退出处理（阈值/开关见 web_monitor/loop_guard.py）。
    try:
        from .loop_guard import start_loop_guard

        await start_loop_guard()
    except Exception:
        logger.exception("loop_guard 启动失败 (non-fatal)")

    yield

    # 先停监护线程：触发链在 grace 窗口内看到 stop 就不会再 os._exit，
    # 让本次正常关停走完（顺序反了会把优雅关停变成强制退出）。
    try:
        from .loop_guard import stop_loop_guard

        stop_loop_guard()
    except Exception:
        logger.warning("loop_guard 停止失败 (non-fatal)")
    try:
        from .license_watch import stop_license_watch

        stop_license_watch()
    except Exception:
        logger.warning("授权到期检查停止失败 (non-fatal)")
    try:
        await shutdown_scheduler()
    except Exception:
        logger.warning("backtest_scheduler 停止失败 (non-fatal)")
    await ws_manager.stop_cleanup()
    try:
        await close_bridge()
    except Exception as exc:
        logger.warning(f"IPC bridge stop failed: {exc}")

    logger.info("Web Monitor backend shut down")


def _resolve_product_version() -> str:
    """产品版本解析 —— 委托唯一实现 ``my_trader_pkg.common.product_version``。

    R10-D-4（2026-09-22）曾在此**就地**实现一次：此前更早是硬编码一个版本串，
    与 `tauri.conf.json` / `package.json` / `src-tauri/Cargo.toml` 漂移，且
    FastAPI title 残留旧华鑫品牌名（R9-D-1「四处一致」结论漏掉了这第五、第六处）。

    2026-09-25 收敛：`web_monitor/app.py` / `web_monitor/__init__.py` /
    `run_xtquant_launcher.py` 三处消费方统一委托
    ``my_trader_pkg.common.product_version``（登记见
    `.trae/rules/authority_sources.md`「产品版本号」行），本处**不再自持解析实现** ——
    同一语义三份实现的「两处必须同步修改」注释本身就是双实现的征兆。
    """
    return resolve_product_version()


app = FastAPI(
    title="迅投 MiniQMT 量化交易终端 Web Monitor",
    version=_resolve_product_version(),
    lifespan=lifespan,
)


@app.exception_handler(AccountLockedError)
async def _account_locked_handler(_request: Request, exc: AccountLockedError) -> JSONResponse:
    """账号锁定 ⇒ 429 + 剩余秒数（2026-12-02 现场修复）。

    旧行为把锁定与凭据错误一并回 401 ``Invalid credentials``，客户/运维据此反复试错，
    锁定不断续期；前端也把锁定渲染成「用户名或密码不正确」。这里在 app 级独立映射，
    不改 ``routers/api.py``（契约闭环来源，改动需走已审核刷新流程）。
    """
    remaining = max(1, int(exc.remaining_sec))
    minutes, seconds = divmod(remaining, 60)
    return JSONResponse(
        status_code=429,
        content={
            "detail": {
                "message": (
                    f"账号已锁定，请在 {minutes} 分 {seconds} 秒后重试；"
                    "连续失败会累加锁定，请先核对管理员密码；首启密码与恢复步骤见安装与使用指南"
                ),
                "lockout_remaining_sec": remaining,
            }
        },
    )


# ⚠️ CORS 不在此处注册：必须**最后 add = 最外层**，否则 Auth 直返的 401/403 不经
# CORS（跨源 fetch 读不到状态码，token 过期无法回登录页）。注册点见本函数下方
# 「CORS（最外层，必须最后 add）」段；新增中间件请插在它之前添加。

from my_trader_pkg.env_utils import env_float as _env_float_timeout
from my_trader_pkg.common.logging_setup import ensure_basic_logging

# 30s 对正常 API 够,但 K 线 xtdata fallback 首次访问一只新股票要触发
# download_history_data 增量下载, 可能几十秒. 用 env 兜底, 默认 30 保持向后兼容.
app.add_middleware(
    RequestTimeoutMiddleware,
    timeout_seconds=_env_float_timeout("MT_REQUEST_TIMEOUT_SECONDS", 30.0),
)
app.add_middleware(RequestBodyLimitMiddleware)
# TraceId 中间件最里层（最先 dispatch）→ request.state.trace_id 立即可用
app.add_middleware(TraceIdMiddleware)

# 中间件顺序: Starlette LIFO, 后 add 的更靠外 (先 dispatch).
# 我们要让 Auth 先跑、把 request.state.user 设上, 再交给 RateLimit 按用户分桶.
# 所以 RateLimit 必须先 add (内层), Auth 后 add (外层). 否则所有 authenticated
# 请求都会被算到 anon@<ip> 共桶, 多 tab / 轮询场景下默认 120/min 直接打爆.
app.add_middleware(RateLimitMiddleware)  # type: ignore[arg-type]

app.add_middleware(APIKeyAuthMiddleware)
if config.auth_enabled:
    logger.info("Authentication enabled")
else:
    logger.warning("Authentication disabled — API key / JWT validation skipped")

# Rate limiting always active regardless of auth mode
logger.info("Rate limiting and request timeout always enabled")


# AUDIT-BUG-007 修复: 安全响应头中间件
# D-006 (2026-08-16): 浏览器版此前无任何 CSP（index.html 无 meta、后端无响应头），
# XSS 防护完全依赖 React 转义，无纵深。仅生产环境对 HTML 响应加严格 CSP；
# dev 前端走 Vite 不经后端，且 /docs 依赖内联脚本（production 下 /docs 本就 404）。
_WEB_CSP_STATIC = (
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data: blob:; font-src 'self' data:; "
)
# AD-018 (PR3425 审计尾巴): CSP3 中 'self' 已匹配同源 ws/wss(生产单端口部署 8765
# 同时服务 SPA 与 WS, 同源), 裸 ws:/wss: 会放行任意 WS 源。异源 WS 需求可经
# MT_CSP_EXTRA_CONNECT_SRC 注入(F-005 机制天然兜底), 零风险收紧。
_WEB_CSP_CONNECT = "connect-src 'self' https://*.sentry.io https://*.ingest.sentry.io"
_WEB_CSP_TAIL = "; worker-src 'self' blob:; object-src 'none'; base-uri 'self'"


def _build_web_csp() -> str:
    """F-005 (2026-08-16 审计修复轮): 自托管错误上报源（GlitchTip 等，见
    web_frontend/SENTRY_DEPLOY.md 路线 B）经 ``MT_CSP_EXTRA_CONNECT_SRC`` 注入
    （逗号/空白分隔的 origin 列表，如 ``http://localhost:8000``），追加到
    connect-src——固定 CSP 会静默拦截非 sentry.io 的上报请求，生产错误监控
    失效且仅 console 可见。每 HTML 响应构建一次，开销可忽略。
    """
    extra = " ".join(os.getenv("MT_CSP_EXTRA_CONNECT_SRC", "").replace(",", " ").split())
    connect = _WEB_CSP_CONNECT + (f" {extra}" if extra else "")
    return f"{_WEB_CSP_STATIC}{connect}{_WEB_CSP_TAIL}"


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """为所有 HTTP 响应添加安全头，防止点击劫持、MIME 嗅探和 XSS."""

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["X-XSS-Protection"] = "1; mode=block"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        if config.is_production and "text/html" in response.headers.get("content-type", ""):
            response.headers["Content-Security-Policy"] = _build_web_csp()
        return response


app.add_middleware(SecurityHeadersMiddleware)

# R10-D-2（2026-09-22 第十轮复核）：对外错误文案中文化 —— 后端 284 条英文 detail
# 在响应出口单点收口（精确映射 → 族规则 → 中文兜底 + detail_raw 保留原文），
# 避免前端把 "Not authenticated" / "IPC bridge unavailable" 这类英文直接渲染给
# zh-CN 客户。注册在 Auth 之外层，异常处理器的 401/403 响应同样覆盖（仅被 CORS 包裹）。
app.add_middleware(DetailLocalizationMiddleware)

# CORS（最外层，必须最后 add）—— Starlette LIFO：后 add 的更靠外、先 dispatch。
# 2026-11-16 审计修复：此前 CORS 是**首个** add_middleware ⇒ 实际最内层；
# APIKeyAuthMiddleware 等直接 `return JSONResponse(...)` 的 401/403 绕过全部内层
# 中间件，跨源 fetch 拿到的是「无 ACAO 的 401」→ 浏览器按网络错误处理（TypeError:
# Failed to fetch），无法区分「未登录/过期」与「后端挂了」，token 过期回不到登录页。
# 放到最后 ⇒ 401/403/429/413/504 等所有提前返回的响应都经 CORS 出口补 CORS 头；
# 预检 OPTIONS 也由最外层直接应答，不再受鉴权/限流影响。其余中间件相对顺序不变。
app.add_middleware(
    CORSMiddleware,
    allow_origins=config.cors_origins,
    # dev 环境 (MT_ENV != production) 默认放开 localhost/127.0.0.1 任意端口 +
    # tauri origin (config.py::_DEV_CORS_REGEX). 解决 Vite 端口飘 (1420→1422) /
    # Tauri Win prod 用 http://tauri.localhost 引起的 CORS 400. prod 默认 None.
    allow_origin_regex=config.cors_origin_regex,
    allow_credentials=config.cors_allow_credentials,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    # X-Account-Id：前端 authHeaders() 给所有跨域请求带的多账户 header
    # （web_frontend/src/lib/auth.ts:27）。漏了它会让 CORS preflight 拒掉
    # 所有 POST，浏览器 fetch 抛 TypeError "Failed to fetch"（部署/下单全挂）。
    allow_headers=["Authorization", "X-API-Key", "Content-Type", "X-Trace-Id", "X-Account-Id"],
    expose_headers=["X-Trace-Id"],
)

# P1-8: 系统级健康检查端点（本机进程健康探针）
# 不在 /api/* 路由下，且在 APIKeyAuthMiddleware.PUBLIC_PATHS 白名单内 → 无 auth
# /livez 仅检查进程存活；/readyz 还检查 engine 是否在线；/healthz 综合
_HP_START_TS = time.time()


# ── 探针响应模型（response_model_debt 清偿 2026-10-26 批 Q17）──────────────
# 逐站按处理器真实返回键集建模；/readyz 的 not_ready 分支直返 JSONResponse(503)
# 不经响应模型（FastAPI 对 Response 实例旁路），模型只承接 200 ready 分支。


class LivezOut(BaseModel):
    """GET /livez 响应（来源：端点字面量）。"""

    status: str = Field(description="固定 alive")
    pid: int = Field(description="进程号")
    terminal_mode: str = Field(description="当前终端模式")


class ReadyzOut(BaseModel):
    """GET /readyz 200 分支响应（来源：端点字面量；503 分支为 JSONResponse 旁路）。"""

    status: str = Field(description="固定 ready")
    engine_online: bool = Field(description="engine 是否在线")


class HealthzOut(BaseModel):
    """GET /healthz 响应（来源：端点字面量）。"""

    status: str = Field(description="ok / degraded")
    pid: int = Field(description="进程号")
    uptime_sec: int = Field(description="进程启动至今秒数")
    engine_online: bool = Field(description="engine 是否在线")


@app.get("/livez", response_model=LivezOut)
async def _liveness_probe() -> Any:
    """进程存活探针：进程能响应 = 活着。"""
    from my_trader_pkg.common.terminal_mode import current_mode

    return {"status": "alive", "pid": os.getpid(), "terminal_mode": current_mode()}


@app.get("/readyz", response_model=ReadyzOut)
async def _readiness_probe() -> Any:
    """引擎就绪探针：engine 在线才算 ready，否则 503。"""
    bridge = get_bridge()
    engine_online = bool(bridge and bridge.engine_online)
    if not engine_online:
        from fastapi.responses import JSONResponse

        return JSONResponse(
            status_code=503,
            content={"status": "not_ready", "reason": "engine_offline"},
        )
    return {"status": "ready", "engine_online": True}


@app.get("/healthz", response_model=HealthzOut)
async def _healthz() -> Any:
    """综合健康端点（无 auth、轻量、可被 LB 探活）。

    历史 ``ai_agent_online`` 字段探测 19882 Agent 触发 socket —— 该 server
    已随 DSH 迁移 (#3571) 删除, 探针恒 offline, 字段与探针一并移除
    (2026-08-18)。
    """
    bridge = get_bridge()
    engine_online = bool(bridge and bridge.engine_online)
    degraded = not engine_online
    return {
        "status": "degraded" if degraded else "ok",
        "pid": os.getpid(),
        "uptime_sec": int(time.time() - _HP_START_TS),
        "engine_online": engine_online,
    }


# 注册路由
app.include_router(api_router)
app.include_router(extras_router)
app.include_router(backtest_jobs_router)
app.include_router(backtest_optimization_router)
app.include_router(backtest_analysis_router)
app.include_router(backtest_universes_router)
app.include_router(backtest_schedule_router)
app.include_router(backtest_deploy_router)
# C-D6（清账 SPEC 20260917 §2.2#9，ED-A10 2026-09-22）：原 alertmanager_router
# （POST /api/alertmanager/webhook）为零生产者接收端且不触通知渠道，已随 Web 告警
# 双接收链收敛下线 —— Alertmanager 告警接收单源 = scripts/alertmanager_webhook.py
# （9094，经 alert_notifier 推渠道）；Web UI 告警走既有 WS 告警 topic（ws_manager）。
# R10-B-5/B-6/D-6/D-9/D-7（2026-09-22 第十轮复核）：客户自助服务面 ——
# 数据导出（换机迁移）/ 关于+数据盘水位 / 首启状态 / 风险揭示同意留痕。
app.include_router(data_admin_router)
app.include_router(review_credentials_router)
# intel 初级利好池晨报 (1D-⑩) + 题材库 (SPEC G2)
app.include_router(intel_morning_router)
app.include_router(preopen_brief_router)
app.include_router(intel_themes_router)
app.include_router(intel_collection_router)
# 动作路由先于只读路由：GET /holds 是固定路径，不能被只读路由的 /{task} 抢先匹配。
app.include_router(scheduled_tasks_actions_router)
app.include_router(scheduled_tasks_router)
# st 假设状态机人工判定权写入口 (ADR 决议 B, 2026-09-13: 读登录 / 写 admin)
app.include_router(intel_st_router)
# F-3 可观测性：Prometheus /metrics scrape 端点（无鉴权，在 PUBLIC_PATHS 白名单内）
app.include_router(prometheus_router)
app.include_router(factor_router)
app.include_router(trade_channel_router)
# 门禁健康只读聚合 (CI SPEC R17/AR-04: gate_junit/latest.json 消费方)
app.include_router(gate_health_router)
# P2-10 (2026-09-26): 运行拓扑只读快照 —— 过渡期口径(heartbeat + workload_manifest),
# 供 HMI「运行拓扑屏」一屏判读; 正式态由 orchestrator 供给(P2-01)。
app.include_router(topology_router)
# Phase 1 S1.6 (2026-05-15): AI 工具审批工作流
app.include_router(approvals_router)
# DSH 迁移 (2026-08-17): Agent Chat / Agent Run / AI meta / 决策溯源 / RLHF /
# KG 展示 / 多模态 七组路由随自研 AI 层删除 —— AI 对话控制台移交 dsh.
# Phase 4 S4.1 (2026-05-15): 影子模型每日报告 (只读)
app.include_router(shadow_router)
# Phase 4 S4.2 (2026-05-15): 灰度发单 / 流量切分 A/B 框架
app.include_router(ab_live_router)
# Phase 4 S4.3 (2026-05-15): 反事实模拟器 + 解释面板
app.include_router(cf_router)
# Phase 2 S2.1-S2.3 L1 集成 (2026-05-24): Lakehouse (Iceberg + DuckDB + FeatureStore) 浏览
# 集成审计 F5 修复 — 把 lakehouse 接到 web 进程, 让用户能看见
app.include_router(lakehouse_router)
# 股票池目录 / 部署 (SPEC 2026-08-23)
app.include_router(pools_router)
app.include_router(pool_comparisons_router)
# DSH 研究控制台接缝 (前端UI与DSH集成接缝 SPEC 裁-A: 状态探测 + 幂等启动)
app.include_router(dsh_router)
# B24 审计事件查询 API: /api/audit/events|stats|metrics（E2E 补缺发现未注册）
app.include_router(audit_router)
# xtquant 数据开关 + 自动修复控制面（2026-12-03）：
# Web 只写 <data>/xtquant/control.json、只读 selfheal_status.json，自愈动作由
# launcher 侧轮询文件执行（进程间文件控制面，不直连 launcher 内部状态）。
app.include_router(xtquant_admin_router)


# 前端静态资源 mount 已移至文件末尾（所有 @app.websocket / @app.get 路由注册之后），
# 避免 catch-all Mount("/") 抢先匹配 /ws 等 websocket 路由（StaticFiles 只处理 HTTP，
# 拦到 websocket 会 assert scope["type"]=="http" 失败）。见文件末尾 _mount_frontend_static()。


# 全局异常处理器：确保所有错误都返回 JSON 而非 HTML.
def _sanitize_non_finite(obj: object) -> object:
    """把结构里的非有限浮点 (inf/-inf/nan) 转成字符串, 保证 JSON 可序列化。"""
    if isinstance(obj, float) and not math.isfinite(obj):
        return repr(obj)
    if isinstance(obj, dict):
        return {k: _sanitize_non_finite(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_non_finite(v) for v in obj]
    return obj


@app.exception_handler(RequestValidationError)
async def request_validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    """422 渲染防御 —— 校验错误明细内含 inf/nan 输入值时, 默认 handler 的
    JSONResponse (allow_nan=False) 会在序列化阶段抛 ValueError, 把本应的 422
    变成 500 (后端巡检 2026-08-08 发现, price=Infinity 可触发)。统一先把
    非有限浮点降级为字符串再渲染, 响应结构保持 {"detail": [...]} 不变。
    """
    return JSONResponse(
        status_code=422,
        content={"detail": _sanitize_non_finite(jsonable_encoder(exc.errors()))},
    )


# 注意：BaseHTTPMiddleware 子类（auth / rate-limit / timeout / body-limit）
# 抛的 HTTPException 会绕过 Starlette ExceptionMiddleware（后者在 middleware
# stack 内层），落到 ServerErrorMiddleware → 这里。如果直接 ``raise exc``，
# ServerErrorMiddleware 会把 HTTPException 当作未处理异常并返回 500——
# 把本应是 401/403/429/504 的语义全部掩盖成 500。所以这里必须显式构造
# JSONResponse 把 status_code 和 detail 透传出去。
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    if isinstance(exc, HTTPException):
        # D-03 FIX: 生产环境对 HTTPException detail 也做脱敏
        detail = exc.detail
        if config.is_production and isinstance(detail, str) and exc.status_code >= 500:
            detail = "Internal server error"
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": detail},
            headers=exc.headers or None,
        )
    logger.exception(f"Unhandled exception: {exc}")
    detail = "Internal server error" if config.is_production else f"Internal server error: {exc}"
    return JSONResponse(
        status_code=500,
        content={"detail": detail},
    )


# ═══════════════════════════════════════════════════════════════
# WebSocket 端点
# ═══════════════════════════════════════════════════════════════

VALID_WS_TOPICS = {
    "quotes",
    "orders",
    "positions",
    "strategies",
    "dashboard",
    "system.metrics",
    "system.status",
    "tca",
    "attribution",
    "backtest.walkforward",
    "backtest.grid",  # Grid 网格搜索进度, 与 walkforward 姊妹功能
    "backtest.progress",  # H-09: 单次回测进度, ipc_bridge EVT_BACKTEST_UPDATE → 前端 backtestProgressStore
    "l2_metrics",
    "l2_aggregated",
    "nav",  # NAVActor 实时估值, EVT_NAV_UPDATE → 前端 NAV 卡片/曲线
    "kline",  # 服务端 1m K 线增量, KlineBarAggregator → 前端 klinecharts subscribeBar
    "accounts",  # 账户连接状态, ipc_bridge _event_type_to_topic(EVT_ACCOUNT_STATUS) → 前端 accounts store is_connected 实时更新
    "algo",  # 算法订单状态/进度, ipc_bridge _event_type_to_topic(EVT_ALGO_UPDATE) → 前端 AlgoOrdersView 实时刷新
    "risk",  # 实时风险摘要, ipc_bridge 随 EVT_DASHBOARD_METRICS tick 广播 → 前端 RiskView
}

# WebSocket 允许的 action 类型白名单，拒绝非白名单 action 防恶意消息注入
_VALID_WS_ACTIONS = frozenset({"subscribe", "unsubscribe", "ping", "auth"})

# WS 长连接周期 re-auth 的检测间隔(秒)。/ws 与 /ws/level2_stream 两端点共用,
# 提到模块级以便(a)两端点对称、(b)测试可 monkeypatch 成 0 强制每条消息复验。
# 用户撤销/ token 过期后,≤ 本间隔内被踢出。
_WS_REAUTH_INTERVAL_SEC = 30.0


class _WSRateLimiter:
    MAX_MESSAGES_PER_WINDOW = 120
    WINDOW_SECONDS = 60.0
    MAX_ENTRIES = 1000
    CLEANUP_INTERVAL = 120.0

    def __init__(self) -> None:
        self._counts: dict[str, int] = {}
        self._window_starts: OrderedDict[str, float] = OrderedDict()
        self._lock = threading.Lock()
        self._last_cleanup = 0.0

    def _cleanup_expired(self, now: float) -> None:
        expired = [
            k for k, s in list(self._window_starts.items()) if now - s > self.WINDOW_SECONDS * 2
        ]
        for k in expired:
            self._counts.pop(k, None)
            self._window_starts.pop(k, None)
        while len(self._window_starts) > self.MAX_ENTRIES:
            k, _ = self._window_starts.popitem(last=False)
            self._counts.pop(k, None)

    def check(self, user_identity: str) -> bool:
        acquired = self._lock.acquire(timeout=0.01)
        if not acquired:
            logger.warning(f"WS限速器锁获取超时，保守拒绝 user={user_identity}")
            return False
        try:
            now = time.monotonic()
            if now - self._last_cleanup > self.CLEANUP_INTERVAL:
                self._cleanup_expired(now)
                self._last_cleanup = now
            start = self._window_starts.get(user_identity, 0.0)
            if now - start > self.WINDOW_SECONDS:
                if user_identity in self._window_starts:
                    self._window_starts.move_to_end(user_identity)
                self._window_starts[user_identity] = now
                self._counts[user_identity] = 1
                return True
            count = self._counts.get(user_identity, 0) + 1
            self._counts[user_identity] = count
            return count <= self.MAX_MESSAGES_PER_WINDOW
        finally:
            self._lock.release()


_ws_rate_limiter = _WSRateLimiter()


def _ws_session_still_valid(user_identity: str, credential: str | None) -> bool:
    """WS 长连接周期 re-auth 的会话有效性判定.

    wm-1 修复 (audit/opus48-20260615): 旧实现只查 ``user_identity in USERS``,**不复验**
    token 的 exp / jti 撤销 → 用户 logout(``revoke_jti``,不删 USERS)或 token 过期后,
    已建立的 WS 连接仍持续推送 positions/orders/nav(只读 → 信息泄漏)。此处对建链所用
    token 复跑 ``verify_jwt_token``(覆盖 exp + ``is_jti_revoked``),再叠加 USERS 成员检查
    (管理员删用户场景)。

    F-032 修复 (2026-08-16): ``api_client`` 的 ``credential`` 是建链时的 API key 指纹
    (config.api_key_fingerprint)。旧实现 api_client 恒 True —— API key 热轮换(reload)
    后旧 key 建成的连接仍持续接收推送;现在轮换/删除 key 后 ≤ 周期 re-auth 间隔被踢出。
    指纹为 None 的历史调用(无指纹可比对)保持旧语义。
    """
    from .auth import _USERS_LOCK, USERS, verify_jwt_token

    if user_identity == "api_client":
        if credential is None:
            return True
        return credential == config.api_key_fingerprint
    if credential is not None and verify_jwt_token(credential) is None:
        # token 已过期或其 jti 已被撤销(logout)
        return False
    with _USERS_LOCK:
        return user_identity in USERS


def _ws_prefer_cookie_token(
    websocket: Any, stored_token: str | None, user_identity: str
) -> str | None:
    """周期 re-auth 前的凭证接管（会话静默续期 D-002 竞态修复, 2026-11-23）。

    refresh 端点会先撤销旧 jti 再签发新 token（``auth.refresh_access_token``），浏览器侧
    新 token 经 Set-Cookie 更新 ``hx_token``。若 re-auth 仍用建链时的旧 token，刚续期成功
    的连接会在 ≤30s 内被 4001 误杀，前端把「轮换竞态」当「会话失效」而完整登出
    （生产 web.log 每 20 分钟一次的 logout 根因）。

    这里在复验前先看 cookie：cookie 里已有**新的有效 token**（验签 + exp + jti 均通过）
    则返回新 token 供接管会话；否则返回 None（沿用建链 token，撤销/过期/删除仍会被
    关断，安全姿态不变）。Tauri 无 cookie 时行为与旧逻辑一致。
    """
    if not stored_token:
        return None
    cookie_now = websocket.cookies.get("hx_token")
    if not cookie_now or cookie_now == stored_token:
        return None
    return cookie_now if _ws_session_still_valid(user_identity, cookie_now) else None


def _ws_must_change_block(user_identity: str) -> bool:
    """P1-27：WS 数据面 must_change 闸（建链 + 周期 re-auth 共用，防绕过 HTTP 403）。

    未改密用户即使持有有效 JWT 也不得接收 orders/positions/nav/accounts/algo/risk
    推送；返回 True 时调用侧 close(4003, "password_change_required")。
    api_client（API key）与匿名（无鉴权 dev）不受该闸影响。
    """
    if user_identity in ("anonymous", "api_client"):
        return False
    from .auth import must_change_required

    try:
        return bool(must_change_required(user_identity))
    except Exception:
        # fail-closed：用户表异常时不放行数据面推送。
        logger.exception("WS must_change 判定失败，按需改密处理（fail-closed）")
        return True


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    # 已知风险：浏览器 WebSocket API 不允许在握手阶段附加自定义 Header，因此
    # 客户端可能将 JWT 通过 query parameter（``ws://host/ws?token=...``）传入。
    # query 参数会出现在以下位置 → 必须在生产环境过滤/脱敏：
    #   1. 浏览器 history（不会写硬盘但仍在内存）；
    #   2. 任何反向代理 / LB 的 access log（nginx、ELB 等）；
    #   3. 服务器自身访问日志中（uvicorn 默认会把 query string 写入访问日志）；
    #   4. 跨域跳转时的 Referer 头（自家 WS 端点通常不构成此风险）。
    # 缓解措施：
    #   - 已实现"首条消息认证"作为补充路径（见下方 ``auth_action == "auth"`` 分支），
    #     生产环境应禁用 query 路径，改由前端先建立连接、再以首条消息发 token；
    #   - 反向代理需要：``proxy_set_header X-Original-URI $request_uri;`` 之类的
    #     trick 必须避免；access log 中应过滤 ``token=`` / ``api_key=`` 字段；
    #   - 部署前请确认：uvicorn 的 ``--access-log`` 已禁用或日志格式已脱敏。
    origin = websocket.headers.get("origin", "")
    # 关键：白名单严格相等 + 可选 regex 兜底 (dev 模式覆盖 localhost 任意端口).
    # 不允许 startswith — `http://example.com` startswith 会把 `http://example.com.evil.com`
    # 也放行 (origin 走私). 复用 config.is_origin_allowed 与 CORSMiddleware 同源
    # 判断逻辑, 避免 HTTP 通过 / WS 被拒的不一致.
    # F-028: 旧条件 `(config.cors_origins or config.cors_origin_regex_compiled)` 让
    # 生产误配(白名单为空)时整个 Origin 校验静默短路 → fail-open。改为只要携带
    # Origin 就校验:未配置白名单时 is_origin_allowed 恒 False → 拒绝(fail-closed)。
    # 非浏览器客户端(无 Origin 头)不受影响。
    if origin and not config.is_origin_allowed(origin):
        logger.warning(f"WebSocket Origin 校验失败: origin={origin!r}")
        await websocket.close(code=4003, reason="Origin not allowed")
        return

    # 鉴权来源优先级：HttpOnly cookie ``hx_token`` > query ``token`` > 首条 auth 消息。
    # cookie 优先是 M13 的关键：把 JWT 从浏览器 JavaScript 可读的 localStorage 移到
    # HttpOnly cookie 后，XSS 攻击者无法直接窃取 token；浏览器 WebSocket API
    # 同源时会自动附带 cookie，不需要前端手工传 query 参数。
    #
    # P0-04 Phase 2 (2026-06-10): 生产环境禁用 query token 路径。
    # query 参数中的 token 会被反向代理/uvicorn 写入 access log，
    # 造成 JWT 凭证泄露。生产环境仅允许 HttpOnly cookie 和首条 auth 消息认证。
    cookie_token = websocket.cookies.get("hx_token")
    # P1 修复 (2026-06-15): cookie_token 一并传入,使 cookie-only 的合法浏览器用户
    # 不在此被判"未提供凭证"而 close(4001);cookie 内 JWT 仍由下方 verify_jwt_token 真正校验。
    auth_error = WebSocketAuthValidator.validate_connection(
        dict(websocket.query_params), cookie_token
    )
    user_identity = "anonymous"
    # wm-1 修复 (audit/opus48-20260615): 记住建链时校验通过的 JWT,供周期 re-auth 复验
    # exp/jti 撤销(见 _ws_session_still_valid)。api_client(API key)路径保持为 None。
    _ws_auth_token: str | None = None
    # F-032: 记住建链时验证通过的 API key 指纹,供周期 re-auth 检测 key 轮换。
    _ws_api_key_fp: str | None = None
    if not auth_error:
        query_token = websocket.query_params.get("token") if not config.is_production else None
        token = cookie_token or query_token
        # V-01 修复 (2026-06-10): api_key 同样受生产环境门控，
        # 且必须验证值而非仅检查存在性，否则 ?api_key=anything 即可绕过认证。
        # 使用 config.verify_api_key()（HMAC 常量时间比较）而非自定义验证。
        api_key = websocket.query_params.get("api_key") if not config.is_production else None
        if api_key and not config.verify_api_key(api_key):
            api_key = None  # 无效 key 视同未提供
        if token:
            if len(token) > config.max_token_length:
                await websocket.close(code=4003, reason="Token too long")
                return
            payload = verify_jwt_token(token)
            if payload:
                user_identity = payload.get("sub", "token_user")
                _ws_auth_token = token
        if user_identity == "anonymous" and api_key:
            user_identity = "api_client"
            _ws_api_key_fp = config.api_key_fingerprint

    # P1-27：未改密用户不得通过 WS 数据面绕过 HTTP 业务面 403。
    if _ws_must_change_block(user_identity):
        logger.warning("WS 建链被拒：用户未完成首启改密")
        await websocket.close(code=4003, reason="password_change_required")
        return

    if auth_error:
        # P1 修复 (2026-06-15): 仅"完全未提供任何凭证"(no-cred)才放行到下方"首条消息
        # 认证"分支(Tauri 桌面端:不带 cookie/query,靠 onopen 首条 {action:"auth"} 发 token)。
        # 旧实现对任何非空 auth_error 都在 accept() 之前 close(4001),使握手被拒、
        # Tauri 的 onopen 永不触发,下方"首条消息认证"块对无凭证用户彻底不可达
        # (P0-04 Phase 2 移除 query token 后引入的接缝断裂)。
        # 凭证已提供但无效/过期、或服务器未正确配置(auth_error 非 no-cred)则立即 close,
        # 安全不打折。注:本端点有首条消息认证兜底;level2_stream 无此兜底,
        # 故 level2 对任何 auth_error 仍立即 close(其防匿名连接安全依赖前置硬拒,不可削弱)。
        if not ws_auth_error_is_no_credentials(auth_error):
            await websocket.close(code=4001, reason=auth_error)
            return
        # no-cred 放行:不在此 close,落到下方"首条消息认证"块(authenticated 仍为 False)。
        # 下方 _token_valid 会读取 api_key,而 no-cred 未进入上面的 `if not auth_error`
        # 块赋值,这里兜底为 None,避免 UnboundLocalError。
        api_key = None

    # wm-3 修复 (web_monitor 自愈舰队 2026-06-26): 主 /ws 预检须与 level2 端点对称地计入
    # level2 已占用连接 —— 否则 connection_count 只反映主 /ws 自身,在大量 level2 连接已
    # 占满资源时主 /ws 仍可放行至各自上限,全局 socket/内存可逼近 2×max_connections(预算
    # 实为单向)。此处 + len(_level2_ws_objects) 使两端点真正共享 max_connections 预算。
    if ws_manager.connection_count + len(_level2_ws_objects) >= config.max_connections:
        await websocket.close(code=1008, reason="Server capacity exceeded")
        return

    # ESCALATION-20260614-05 修复：authenticated 基于验证结果而非参数存在性。
    # 旧实现 `bool(cookie_token or api_key or _effective_token)` 检查 cookie 是否存在
    # 而非 token 是否有效，过期 JWT 的 cookie 仍存在 → authenticated=True。
    # 修复：基于 token 验证结果（payload 非空 = token 有效）。
    _token_valid = user_identity != "anonymous" or bool(api_key)
    authenticated = _token_valid

    auth_success_sent = False
    if not authenticated and config.auth_enabled:
        # M14 修复 (2026-05-14): ASGI/Starlette 协议要求先 accept() 再 receive_text()，
        # 旧实现在第374行 receive_text() 时才尚未 accept，导致 RuntimeError:
        #   "WebSocket is not connected. Need to call 'accept' first."
        # 修复：在此分支入口处先 accept()，认证失败则 close(code=40xx)。
        await websocket.accept()
        try:
            # A-16 收敛 (2026-05-09): WS 鉴权握手超时走 ConfigManager 单源.
            from my_trader_pkg.configs.ipc_config import ipc_config as _ipc_cfg

            auth_msg_raw = await asyncio.wait_for(
                websocket.receive_text(),
                timeout=_ipc_cfg.ws_auth_timeout(),
            )
            if len(auth_msg_raw.encode("utf-8")) > config.ws_max_message_size:
                await websocket.close(code=4003, reason="Auth message too large")
                return
            auth_msg = json.loads(auth_msg_raw)
            auth_action = auth_msg.get("action", "")
            if auth_action == "auth":
                token = auth_msg.get("token", "")
                api_key = auth_msg.get("api_key", "")
                if token:
                    # F-035: 首条认证路径与 cookie/query 路径对称地做长度守卫,
                    # 超长 token 直接 4003,不进入 verify。
                    if len(token) > config.max_token_length:
                        await websocket.close(code=4003, reason="Token too long")
                        return
                    payload = verify_jwt_token(token)
                    if payload:
                        authenticated = True
                        user_identity = payload.get("sub", "token_user")
                        _ws_auth_token = token
                    else:
                        await websocket.close(code=4001, reason="Invalid or expired token")
                        return
                elif api_key:
                    if config.verify_api_key(api_key):
                        authenticated = True
                        user_identity = "api_client"
                        _ws_api_key_fp = config.api_key_fingerprint
                    else:
                        await websocket.close(code=4001, reason="Invalid API key")
                        return
                else:
                    await websocket.close(code=4001, reason="Authentication required")
                    return
            else:
                await websocket.close(code=4001, reason="Authentication required as first message")
                return
            if not authenticated:
                await websocket.close(code=4001, reason="Authentication failed")
                return
            if _ws_must_change_block(user_identity):
                # 首条消息认证路径（Tauri）同样拦截未改密会话。
                await websocket.close(code=4003, reason="password_change_required")
                return
        except TimeoutError:
            await websocket.close(code=4001, reason="Authentication timeout")
            return
        except json.JSONDecodeError:
            await websocket.close(code=4001, reason="Invalid authentication message format")
            return
        except WebSocketDisconnect:
            return
        except Exception:
            logger.warning("WebSocket 认证异常: conn_id=unauthenticated", exc_info=True)
            try:
                await websocket.close(code=4001, reason="Authentication error")
            except Exception:
                logger.debug("WebSocket close after auth error failed (expected)")
            return
        # 认证失败以上已 close，到这里就是认证通过——但 ws 已经被 accept() 了。
        # 跳过第426行第二次 accept()（Starlette 不允许重复 accept）。
        ws_already_accepted = True
    else:
        ws_already_accepted = False

    # 认证成功后才 accept 连接（首条消息认证分支已在上面提前 accept）
    if not ws_already_accepted:
        await websocket.accept()
    conn_id = f"conn_{uuid.uuid4().hex[:16]}"

    await ws_manager.connect(conn_id, websocket)
    logger.info(
        f"WebSocket connected: {conn_id}, user={user_identity}, total: {ws_manager.connection_count}"
    )

    if authenticated or not config.auth_enabled:
        auth_ok = await ws_manager.authenticate(conn_id)
        if not auth_ok:
            logger.warning(
                f"WebSocket {conn_id} authenticate failed (connection already removed), closing"
            )
            try:
                await websocket.close(code=1011, reason="Internal error: connection lost")
            except Exception:
                logger.debug("WebSocket close on internal error failed (expected)")
            return

    if authenticated or not config.auth_enabled:
        try:
            await websocket.send_json({"type": "auth_success"})
            # 关键：仅在 send 真的成功后才置位。旧实现把赋值放在 try 块外，
            # send 抛异常时也会标记 auth_success_sent=True，导致客户端永远收
            # 不到 ack 但也不会再重发；前端不知所措。
            auth_success_sent = True
        except Exception:
            logger.debug(f"auth_success send failed for {conn_id}")

    try:
        # 用户撤销检测改为时间间隔（30s），不再以"消息条数"为节拍。
        # 旧实现 `% 100 == 0` 在低频订阅场景下管理员禁用某用户后，最多还能再
        # 发 99 条才被踢；交易系统对权限及时性敏感，统一为 ≤30s 检测窗口。
        _ws_last_reauth_ts = time.monotonic()
        while True:
            raw_data = await websocket.receive_text()

            # BUG-006 修复（2026-06-17 审计）：使用连接级标识替代共享的 user_identity
            # 做限速键，防止匿名/API-key 用户共享同一限速桶导致 DoS。
            _rate_limit_key = (
                user_identity if user_identity not in ("anonymous", "api_client") else conn_id
            )
            if not _ws_rate_limiter.check(_rate_limit_key):
                logger.warning(f"WS {conn_id} 消息速率超限，关闭连接")
                await websocket.close(code=4008, reason="Rate limit exceeded")
                return

            if config.auth_enabled:
                _now = time.monotonic()
                if _now - _ws_last_reauth_ts >= _WS_REAUTH_INTERVAL_SEC:
                    _ws_last_reauth_ts = _now
                    try:
                        # wm-1 修复: 复验 token(exp + jti 撤销)+ USERS 成员,不再只查表。
                        # F-032: api_client 会话复验 API key 指纹(轮换即失效)。
                        # 会话静默续期竞态修复: cookie 已有新 token 则接管,避免续期后被误杀。
                        _cookie_cred = _ws_prefer_cookie_token(
                            websocket, _ws_auth_token, user_identity
                        )
                        if _cookie_cred is not None:
                            _ws_auth_token = _cookie_cred
                        _reauth_cred = (
                            _ws_auth_token if _ws_auth_token is not None else _ws_api_key_fp
                        )
                        user_still_valid = _ws_session_still_valid(user_identity, _reauth_cred)
                        _reauth_must_change = _ws_must_change_block(user_identity)
                    except Exception as e:
                        logger.warning(f"WS {conn_id} 用户表访问失败，出于安全断开连接: {e}")
                        await websocket.close(code=1011, reason="Auth verification failed")
                        return
                    if not user_still_valid:
                        logger.warning(
                            f"WS {conn_id} session for {user_identity!r} no longer valid "
                            "(revoked/expired/removed), closing"
                        )
                        await websocket.close(code=4001, reason="User revoked")
                        return
                    if _reauth_must_change:
                        # P1-27：周期 re-auth 发现仍未改密 → 断开数据面推送。
                        logger.warning(
                            f"WS {conn_id} 用户 {user_identity!r} 未完成首启改密，断开连接"
                        )
                        await websocket.close(code=4003, reason="password_change_required")
                        return

            if len(raw_data.encode("utf-8")) > config.ws_max_message_size:
                logger.warning(f"WS {conn_id} sent oversized message, closing")
                await websocket.close(code=4003, reason="Message too large")
                return
            try:
                msg = json.loads(raw_data)
                action = msg.get("action", "")
                topics = msg.get("topics") or []
                if not isinstance(topics, list):
                    topics = []

                # P1-016: 拒绝非白名单 action，防恶意消息注入
                if action not in _VALID_WS_ACTIONS:
                    logger.warning(f"WS {conn_id} sent unknown action: {action!r}")
                    await websocket.send_json({"type": "error", "message": "Unknown action"})
                    continue

                if action == "subscribe":
                    valid_topics = [
                        t for t in topics if t and isinstance(t, str) and t in VALID_WS_TOPICS
                    ]
                    if valid_topics:
                        await ws_manager.subscribe(conn_id, valid_topics)
                        await websocket.send_json({"type": "subscribed", "topics": valid_topics})
                    else:
                        await websocket.send_json(
                            {"type": "error", "message": "No valid topics provided"}
                        )
                elif action == "unsubscribe":
                    valid_topics = [
                        t for t in topics if t and isinstance(t, str) and t in VALID_WS_TOPICS
                    ]
                    if valid_topics:
                        await ws_manager.unsubscribe(conn_id, valid_topics)
                        await websocket.send_json({"type": "unsubscribed", "topics": valid_topics})
                    else:
                        await websocket.send_json(
                            {"type": "error", "message": "No valid topics provided"}
                        )
                elif action == "ping":
                    await ws_manager.update_heartbeat(conn_id)
                    await websocket.send_json({"type": "pong", "ts": time.time()})
                elif action == "auth":
                    if authenticated or not config.auth_enabled:
                        if not auth_success_sent:
                            await websocket.send_json({"type": "auth_success"})
                            auth_success_sent = True
                    else:
                        await websocket.close(
                            code=4001, reason="Authentication required as first message"
                        )
                        break
                else:
                    logger.warning(f"WS {conn_id} sent unknown action: {action!r}")
                    await websocket.send_json({"type": "error", "message": "Unknown action"})
            except json.JSONDecodeError:
                await websocket.send_json({"type": "error", "message": "Invalid JSON"})
    except WebSocketDisconnect:
        logger.debug("WS %r 客户端断开连接，按正常结束处理", conn_id, exc_info=True)
        pass
    except Exception as e:
        logger.error(f"WebSocket error for {conn_id}: {e}")
    finally:
        await ws_manager.disconnect(conn_id)


# ═══════════════════════════════════════════════════════════════
# Level2 图像帧流 WebSocket 端点（Layer 4，合规兜底）
# ═══════════════════════════════════════════════════════════════

_level2_stream_connections: dict[str, set[str]] = {}
_level2_ws_objects: dict[str, WebSocket] = {}  # BUG-005 修复: 存储 Level2 WebSocket 对象
_level2_stream_lock = threading.Lock()


@app.websocket("/ws/level2_stream")
async def level2_stream_endpoint(websocket: WebSocket) -> None:
    # M14 (audit/deepseek-v4): 修复 P0-01 匿名可连接漏洞 —— 与主 /ws 端点对齐,
    # 先做 Origin 校验再做鉴权。Origin 校验复用 config.is_origin_allowed
    # (与 CORSMiddleware 同源判断, 严格相等 + 可选 regex 兜底, 防 origin 走私),
    # 不用 startswith / 内联 == 循环。
    origin = websocket.headers.get("origin", "")
    # F-028: 与主 /ws 同规则 —— 只要携带 Origin 就校验(不再因白名单未配置而短路)。
    if origin and not config.is_origin_allowed(origin):
        logger.warning(f"Level2 WS Origin 校验失败: origin={origin!r}")
        await websocket.close(code=4003, reason="Origin not allowed")
        return

    # P1-7 修复 (2026-06-12): 生产环境禁用 query token, 与主 /ws 对齐.
    # query 参数中的 token 会被反向代理/uvicorn 写入 access log 造成凭证泄露.
    # wm-2 修复 (web_monitor 自愈舰队 2026-06-19): 记住建链时校验通过的身份与 JWT,
    # 供接收循环的周期 re-auth 复验(与主 /ws 端点的 _ws_auth_token / user_identity 对齐)。
    # api_client(API key 路径,无 JWT)按 _ws_session_still_valid 原语义保持有效。
    user_identity = "anonymous"
    _l2_auth_token: str | None = None
    # F-032: 记住建链时验证通过的 API key 指纹,供周期 re-auth 检测 key 轮换。
    _l2_api_key_fp: str | None = None
    if config.auth_enabled:
        cookie_token = websocket.cookies.get("hx_token")
        # P1 修复 (2026-06-15): 与主 /ws 端点一致,把 cookie_token 传入,让 cookie-only
        # 的合法浏览器用户不在前置校验被判"未提供凭证"而 close(4001)。
        auth_error = WebSocketAuthValidator.validate_connection(
            dict(websocket.query_params), cookie_token
        )
        if not auth_error:
            query_token = websocket.query_params.get("token") if not config.is_production else None
            token = cookie_token or query_token
            api_key = websocket.query_params.get("api_key") if not config.is_production else None
            if api_key and not config.verify_api_key(api_key):
                api_key = None
            error = None
            if token:
                if len(token) > config.max_token_length:
                    error = "Token too long"
                else:
                    payload = verify_jwt_token(token)
                    if not payload:
                        error = "Invalid token"
                    else:
                        user_identity = payload.get("sub", "token_user")
                        _l2_auth_token = token
            elif api_key:
                user_identity = "api_client"  # api_key 认证通过
                _l2_api_key_fp = config.api_key_fingerprint
            if error is None and _ws_must_change_block(user_identity):
                # P1-27：Level2 数据面同样不得绕过 must_change。
                await websocket.close(code=4003, reason="password_change_required")
                return
            # 注:旧实现这里有 `elif not cookie_token: error = auth_error` 死分支 ——
            # 进入本块的前提是 auth_error is None,该赋值恒为 None(no-op),且 no-cred
            # 情形已在 validate_connection 返回非空 error 走下方 else 分支,故删除。
            if error:
                await websocket.close(code=4001, reason=error)
                return
        else:
            await websocket.close(code=4001, reason=auth_error)
            return

    # D-02 FIX: Level2 WebSocket 连接数限制，与主 /ws 端点一致。
    # wm-3 修复 (web_monitor 自愈舰队 2026-06-26): level2 连接**从不注册到 ws_manager**
    # (它只塞进模块级 _level2_ws_objects),故 ws_manager.connection_count 永远只反映主
    # /ws 连接数。旧实现仅比较 connection_count → 在 0 条主 /ws 时该检查恒为 False,
    # level2 连接数实际上无上限,config.max_connections 对本端点形同虚设(资源耗尽防护缺失)。
    # 修复:把 level2 自身已建立的连接数 (_level2_ws_objects) 一并计入上限(与主 /ws 共享预算)。
    if ws_manager.connection_count + len(_level2_ws_objects) >= config.max_connections:
        await websocket.close(code=1008, reason="Server capacity exceeded")
        return

    await websocket.accept()
    conn_id = str(uuid.uuid4())
    _level2_ws_objects[conn_id] = websocket  # BUG-005 修复: 注册 WebSocket 对象
    subscribed_instruments: set[str] = set()
    # D-10 FIX: Level2 WebSocket 消息速率限制
    _l2_msg_count = 0
    _l2_msg_window_start = asyncio.get_event_loop().time()
    _L2_RATE_LIMIT = 30  # 每秒最大消息数
    _L2_RATE_WINDOW = 1.0  # 秒
    # wm-2 修复 (2026-06-19): level2 接收循环的周期 re-auth 节拍(与主 /ws 对齐)。
    _l2_last_reauth_ts = time.monotonic()
    try:
        while True:
            raw = await asyncio.wait_for(websocket.receive_text(), timeout=120.0)
            # D-08 FIX: Level2 WebSocket 消息大小限制
            if len(raw.encode("utf-8")) > config.ws_max_message_size:
                logger.warning(f"WS L2 {conn_id} sent oversized message, closing")
                await websocket.close(code=4003, reason="Message too large")
                return
            # D-10 FIX: 速率限制检查
            _now = asyncio.get_event_loop().time()
            if _now - _l2_msg_window_start > _L2_RATE_WINDOW:
                _l2_msg_count = 0
                _l2_msg_window_start = _now
            _l2_msg_count += 1
            if _l2_msg_count > _L2_RATE_LIMIT:
                logger.warning(f"WS L2 {conn_id} rate limit exceeded, closing")
                await websocket.close(code=4008, reason="Rate limit exceeded")
                return
            # wm-2 修复 (2026-06-19): 周期 re-auth。主 /ws 端点建链后会周期复验 token
            # (exp + jti 撤销),用户 logout/token 过期后 ≤30s 被踢;level2 接收循环此前
            # **完全没有**对应逻辑(wm-1 给 /ws 补了却漏了 level2)→ 已撤销/过期会话仍
            # 持续接收 Level2 行情推送。此处与 /ws 对称:动作处理之前先复验,失效即 close。
            if config.auth_enabled:
                _ra_now = time.monotonic()
                if _ra_now - _l2_last_reauth_ts >= _WS_REAUTH_INTERVAL_SEC:
                    _l2_last_reauth_ts = _ra_now
                    try:
                        # F-032: api_client 会话复验 API key 指纹(轮换即失效)。
                        # 会话静默续期竞态修复: cookie 已有新 token 则接管,避免续期后被误杀。
                        _l2_cookie_cred = _ws_prefer_cookie_token(
                            websocket, _l2_auth_token, user_identity
                        )
                        if _l2_cookie_cred is not None:
                            _l2_auth_token = _l2_cookie_cred
                        _l2_reauth_cred = (
                            _l2_auth_token if _l2_auth_token is not None else _l2_api_key_fp
                        )
                        _l2_still_valid = _ws_session_still_valid(user_identity, _l2_reauth_cred)
                        _l2_reauth_must_change = _ws_must_change_block(user_identity)
                    except Exception as e:
                        logger.warning(f"WS L2 {conn_id} 用户表访问失败，出于安全断开连接: {e}")
                        await websocket.close(code=1011, reason="Auth verification failed")
                        return
                    if not _l2_still_valid:
                        logger.warning(
                            f"WS L2 {conn_id} session for {user_identity!r} no longer valid "
                            "(revoked/expired/removed), closing"
                        )
                        await websocket.close(code=4001, reason="User revoked")
                        return
                    if _l2_reauth_must_change:
                        logger.warning(
                            f"WS L2 {conn_id} 用户 {user_identity!r} 未完成首启改密，断开连接"
                        )
                        await websocket.close(code=4003, reason="password_change_required")
                        return
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                logger.debug("WS L2 %r 非法 JSON 消息，跳过该帧继续", conn_id, exc_info=True)
                continue
            action = msg.get("action", "")
            if action not in _VALID_WS_ACTIONS:
                logger.warning(f"WS L2 {conn_id} sent unknown action: {action!r}")
                with suppress(Exception):
                    await websocket.send_json({"type": "error", "message": "Unknown action"})
                continue
            if action == "subscribe":
                instr_id = msg.get("instrument_id", "")
                # D-09 FIX: Level2 WebSocket instrument_id 输入验证
                if instr_id and _INSTRUMENT_ID_RE.match(instr_id):
                    with _level2_stream_lock:
                        _level2_stream_connections.setdefault(instr_id, set()).add(conn_id)
                    subscribed_instruments.add(instr_id)
                elif instr_id:
                    logger.warning(f"WS L2 {conn_id} invalid instrument_id: {instr_id!r}")
            elif action == "unsubscribe":
                instr_id = msg.get("instrument_id", "")
                if instr_id and instr_id in _level2_stream_connections:
                    with _level2_stream_lock:
                        _level2_stream_connections.get(instr_id, set()).discard(conn_id)
                        if not _level2_stream_connections.get(instr_id):
                            _level2_stream_connections.pop(instr_id, None)
                    subscribed_instruments.discard(instr_id)
            elif action == "ping":
                # F-038: ping 在 _VALID_WS_ACTIONS 白名单内却无处理分支 ——
                # 补 pong,与主 /ws 端点对称(level2 无心跳表,仅回 pong)。
                with suppress(Exception):
                    await websocket.send_json({"type": "pong", "ts": time.time()})
    except (TimeoutError, WebSocketDisconnect):
        logger.debug("WS L2 %r 流式连接超时或客户端断开，按正常结束处理", conn_id, exc_info=True)
        pass
    finally:
        _level2_ws_objects.pop(conn_id, None)  # BUG-005 修复: 注销 WebSocket 对象
        for instr_id in subscribed_instruments:
            with _level2_stream_lock:
                conn_set = _level2_stream_connections.get(instr_id)
                if conn_set:
                    conn_set.discard(conn_id)
                    if not conn_set:
                        _level2_stream_connections.pop(instr_id, None)


# ═══════════════════════════════════════════════════════════════
# 前端静态资源 mount（生产单端口部署：:8000 同时服务 API + SPA）
#
# ⚠️ 必须在所有 @app.websocket / @app.get / include_router 注册之后再 mount：
#    Mount("/") 是 catch-all，会匹配任意路径（含 /ws）。若在 /ws 路由之前注册，
#    StaticFiles 拦到 websocket 请求会 ``assert scope["type"]=="http"`` 失败，
#    导致所有 WS 端点 500（2026-07-31 e2e test_e2e_websocket_local 回归）。
#    放在末尾即可让 /ws、/ws/level2_stream、/api/*、/livez 等具体路由优先匹配。
#
# - dist 不存在时跳过（dev 走 Vite :1420，proxy /api → :8765/:8000）
# - 非 /api/ 路径不经 APIKeyAuthMiddleware 鉴权（auth.py:876 仅 /api/ 要求 auth），
#   静态资源天然放行
# - SPA fallback：Starlette StaticFiles(html=True) 只对"目录"返回 index.html，
#   不存在的路径（如 /dashboard 深链刷新）默认返 404；这里覆写 get_response，
#   文件不存在时回 index.html，让前端客户端路由接管（不破坏 /api/* 的 404 JSON，
#   因 /api/* 已注册路由优先匹配，不会落到此 mount）
# ═══════════════════════════════════════════════════════════════
_FRONTEND_DIST = Path(__file__).resolve().parent.parent / "web_frontend" / "dist"
if _FRONTEND_DIST.is_dir():
    from starlette.staticfiles import StaticFiles as _StaticFiles
    from starlette.types import Scope as _Scope

    class _SPAStaticFiles(_StaticFiles):
        """StaticFiles 子类：未命中文件时回 index.html（SPA 客户端路由）。

        仅对非 /api/ 路径 fallback；/api/* 未注册路径保持 404（由 global_exception_handler
        转 JSON），不破坏 API 错误语义。
        """

        async def get_response(self, path: str, scope: _Scope) -> Any:
            try:
                return await super().get_response(path, scope)
            except Exception:
                # /api/* 路径不 fallback（保持 404 JSON 语义）。
                # 用 scope["path"] 判断（始终正斜杠 URL），不依赖 path 参数
                # （Windows 上 path 是反斜杠 "api\\foo"，正斜杠 startswith 会漏判）
                scope_path = scope.get("path", "")
                if scope_path == "/api" or scope_path.startswith("/api/"):
                    raise
                # 其余未命中文件 → 回 index.html 让前端路由接管
                return await super().get_response("index.html", scope)

    app.mount("/", _SPAStaticFiles(directory=str(_FRONTEND_DIST), html=True), name="frontend")


def start_backend(host: str = "127.0.0.1", port: int = 8765) -> Any:
    import uvicorn

    from my_trader_pkg.env_utils import assert_production_bind_safe

    # SEC-W03 收紧（2026-09-24）：生产 + 全网监听 + 无可信反代 ⇒ 启动即拒（原仅 WARNING）
    assert_production_bind_safe(host)
    uvicorn_config = uvicorn.Config(app=app, host=host, port=port, log_level="info")
    server = uvicorn.Server(uvicorn_config)
    # P0-A（2026-09-29）：把 Server 引用交给事件环存活自检 —— 卡死时置
    # should_exit 走优雅关停（拿不到引用则退化为 grace 后 os._exit）；
    # 此处早于 lifespan（监护器在 lifespan 内创建），故由 loop_guard 挂起补交。
    from .loop_guard import attach_server

    attach_server(server)
    return server


if __name__ == "__main__":
    try:
        from my_trader_pkg.common.logging_setup import setup_logging

        setup_logging()
    except ImportError:
        ensure_basic_logging(
            level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
        )
    server = start_backend()
    server.run()
