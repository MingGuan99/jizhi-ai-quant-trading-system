"""xtquant 数据开关与自动修复控制面 Web API（2026-12-03）。

Web 进程与 launcher 自愈进程之间**只经文件控制面通信**（不直读 launcher 内存、
不 HTTP 自调用），契约由双方共同遵守：

- 控制文件 ``<data>/xtquant/control.json``（Web 原子写、launcher 轮询消费）::

      {"schema": 1, "request_id": "<uuid>", "data_enabled": true|false|null,
       "repair": true|false, "requested_at": "<ISO>"}

  数据开关写 ``data_enabled=bool, repair=false``；自动修复写
  ``data_enabled=null, repair=true``（修复不隐含改开关）。

  launcher 消费后原子回写 ``applied_at`` / ``applied_action``：同一请求此时
  **不再算「待生效」**，改由状态端点的 ``last_control`` 透出，供面板确认落地结果
  （修复可能只重探环境而不重启，不能只靠 ``repair_count`` 判定完成）。

- 状态文件 ``<data>/xtquant/selfheal_status.json``（launcher 原子写、Web 只读）::

      {"schema": 1, "checked_at": "<ISO>", "data_enabled": bool,
       "userdata_dir": "", "engine_state": "started|failed|restarting|unknown",
       "quote_state": "active|stale|none|unknown", "quote_source": "xtquant",
       "last_repair_at": "<ISO>|null", "repair_count": 0, "last_error": ""}

  文件可能不存在（launcher 未启动/未到首轮自检）⇒ 状态端点返回缺失态
  （engine/quote = unknown），并另附 **同进程内** 的 engine/quote 健康摘要，
  不把「读不到文件」伪装成「一切正常」。

数据目录解析（禁止硬编码盘符/状态根，两个来源都是仓内既有单点）：

- 环境变量 ``MT_INTEL_DATA_DIR``（``my_trader_pkg.intel.config.IntelConfig.from_env``
  同键口径，launcher 与批次链均注入该键）；
- 缺失时回落 ``runtime_data_dirs()["intel"]`` = ``<state_root>/data/intel``
  （``my_trader_pkg.common.runtime_paths`` 的 STATE 布局唯一权威）。

鉴权（沿既有 ``web_monitor.auth`` 依赖）：

- ``GET  /api/xtquant/status``      —— 登录即可读（viewer 只读）；
- ``POST /api/xtquant/data-switch`` —— 写开关，``require_trade``（trader/admin；
  生产关鉴权时匿名 viewer 只读 → 403）；
- ``POST /api/xtquant/repair``      —— 触发修复，登录即可（viewer 允许自助修复，
  与任务契约「repair 允许只读 viewer」一致）。
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.env_utils import env_bool, env_str_raw

try:
    from ..auth import User, get_current_user, require_trade
    from ..ipc_bridge import classify_quote_state, get_bridge
except ImportError:  # 兼容 pytest 直接导入
    from web_monitor.auth import User, get_current_user, require_trade
    from web_monitor.ipc_bridge import classify_quote_state, get_bridge

if TYPE_CHECKING:
    from ..schemas import DataStore

logger = logging.getLogger("web.xtquant_admin")

xtquant_admin_router = APIRouter(tags=["xtquant-admin"])

#: intel 数据根覆盖键（与 launcher / 批次链同键同口径）。
INTEL_DATA_DIR_ENV = "MT_INTEL_DATA_DIR"
#: 控制/状态文件所在子目录名（launcher 契约，禁止单侧改名）。
XTQUANT_SUBDIR = "xtquant"
CONTROL_FILE_NAME = "control.json"
STATUS_FILE_NAME = "selfheal_status.json"
#: 控制面文件 schema（单侧升级须双方同步，未知高版本只读降级不覆盖）。
CONTROL_SCHEMA = 1
STATUS_SCHEMA = 1
#: 状态文件大小上限：防御远端/损坏文件把 Web 进程读爆（正常 <1KB）。
_MAX_STATUS_FILE_BYTES = 64 * 1024
_ENGINE_STATES = frozenset({"started", "failed", "restarting", "unknown"})
_QUOTE_STATES = frozenset({"active", "stale", "none", "unknown"})

EngineState = Literal["started", "failed", "restarting", "unknown"]
QuoteState = Literal["active", "stale", "none", "unknown"]

# 由 app.py lifespan 注入（与 init_api_deps 同款：web 进程内共享 DataStore，
# 用于在状态端点里取同进程的行情健康摘要，避免 HTTP 自调用）。
_data_store: DataStore | None = None


def init_xtquant_admin_deps(data_store: DataStore) -> None:
    """由 app.py lifespan 调用，注入共享 DataStore（行情健康摘要数据源）。"""
    global _data_store
    _data_store = data_store


# ──────────────────────────────────────────────────────────────────────────
# 路径解析
# ──────────────────────────────────────────────────────────────────────────


def _resolve_data_dir() -> Path:
    """解析 intel 数据根（``MT_INTEL_DATA_DIR`` 优先，缺失回落 STATE 布局）。"""
    raw = env_str_raw(INTEL_DATA_DIR_ENV).strip()
    if raw:
        return Path(raw).expanduser()
    # 调用期导入：web_monitor 被 pytest 直接导入时不把终端路径模块的导入期
    # 成本摊到 routers 导入面（与 api.py 的 health 段同款惰性口径）。
    from my_trader_pkg.common.runtime_paths import runtime_data_dirs

    return runtime_data_dirs()["intel"]


def _xtquant_dir() -> Path:
    return _resolve_data_dir() / XTQUANT_SUBDIR


def _control_path() -> Path:
    return _xtquant_dir() / CONTROL_FILE_NAME


def _status_path() -> Path:
    return _xtquant_dir() / STATUS_FILE_NAME


# ──────────────────────────────────────────────────────────────────────────
# 读文件（状态文件缺失/损坏一律显式降级，不伪造）
# ──────────────────────────────────────────────────────────────────────────


def _read_json_object(path: Path) -> tuple[dict[str, Any] | None, bool, str]:
    """读 JSON 对象文件 → ``(payload, exists, error)``。

    ``exists`` 表示「文件在盘上」（即使内容损坏）；``error`` 为可展示的降级原因。
    任一键缺失时由调用方逐字段回落，不因单个坏字段丢弃整份状态。
    """
    try:
        if not path.is_file():
            return None, False, ""
        if path.stat().st_size > _MAX_STATUS_FILE_BYTES:
            return None, True, "状态文件超过 64KB，已拒绝解析"
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("xtquant 控制面文件读取失败: %s (%s)", path, exc)
        return None, True, f"状态文件不可读（{type(exc).__name__}）"
    if not isinstance(payload, dict):
        return None, True, "状态文件不是 JSON 对象"
    return payload, True, ""


def _text(value: Any, limit: int) -> str:
    """字符串字段消毒：非 str 视为缺失，去首尾空白并限长（防超长错误串）。"""
    if not isinstance(value, str):
        return ""
    return value.strip()[:limit]


def _bool_or(value: Any, fallback: bool) -> bool:
    return value if type(value) is bool else fallback


def _non_negative_int(value: Any, fallback: int) -> int:
    if type(value) is not int or value < 0:
        return fallback
    return value


def _enum_or(value: Any, allowed: frozenset[str], fallback: str) -> str:
    return value if isinstance(value, str) and value in allowed else fallback


def _env_summary() -> dict[str, Any]:
    """当前进程 env 摘要（面板「生效中的环境」与状态文件对照用）。"""
    return {
        "data_enabled": env_bool("XTQUANT_DATA_ENABLED"),
        "userdata_dir": env_str_raw("XTQUANT_USERDATA_DIR").strip(),
    }


def _health_summary() -> dict[str, Any]:
    """同进程内 engine/quote 健康摘要（口径与 ``/api/health`` 同源，无 HTTP 自调用）。

    engine：IPC 桥在线态 + 命令管道三态（``bridge.cmd_health`` 纯内存读；
    原始异常串 ``last_cmd_error`` 不透出，与 /api/health 公开面 F-01 口径一致）。
    quote：``DataStore`` 里由 Engine 推送的 ``quote_channel`` 经唯一权威
    ``classify_quote_state`` 分类（Web 是独立进程，不直读 Engine 单例）。
    """
    bridge = get_bridge()
    engine_online = bool(bridge and bridge.engine_online)
    cmd_state = "unknown"
    if bridge is not None:
        try:
            cmd_state = str(bridge.cmd_health().get("cmd_state", "unknown"))
        except Exception:  # 桥健康信号异常不拖垮状态端点
            logger.warning("xtquant 状态：IPC 桥 cmd_health 读取失败", exc_info=True)
    quote_channel: dict[str, Any] = {}
    if _data_store is not None:
        try:
            metrics = _data_store.get_engine_metrics() or {}
            raw_channel = metrics.get("quote_channel")
            quote_channel = raw_channel if isinstance(raw_channel, dict) else {}
        except Exception:  # 同一进程 DataStore 读失败时降级
            logger.warning("xtquant 状态：DataStore 行情指标读取失败", exc_info=True)
    age = quote_channel.get("last_emit_age_sec")
    return {
        "engine_online": engine_online,
        "cmd_state": cmd_state,
        "quote_state": classify_quote_state(quote_channel),
        "quote_source": _text(quote_channel.get("source"), 32) or None,
        "quote_age_sec": age
        if isinstance(age, (int, float)) and not isinstance(age, bool)
        else None,
    }


def _read_control_state() -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """读控制文件 → ``(pending, last_applied)``。

    launcher 消费后会原子回写 ``applied_at`` / ``applied_action``：带 ``applied_at``
    的请求**不再是待生效请求**（否则徽标会一直挂着），改由 ``last_applied`` 透出，
    供面板按 request_id 确认「已重启 / 仅重探环境」等真实落地结果。
    """
    payload, present, error = _read_json_object(_control_path())
    if not present or error or payload is None:
        return None, None
    if _non_negative_int(payload.get("schema"), -1) != CONTROL_SCHEMA:
        return None, None
    request_id = _text(payload.get("request_id"), 64)
    if not request_id:
        return None, None
    control: dict[str, Any] = {
        "schema_version": CONTROL_SCHEMA,
        "request_id": request_id,
        "data_enabled": payload.get("data_enabled")
        if type(payload.get("data_enabled")) is bool
        else None,
        "repair": _bool_or(payload.get("repair"), False),
        "requested_at": _text(payload.get("requested_at"), 64),
    }
    applied_at = _text(payload.get("applied_at"), 64)
    if not applied_at:
        return control, None
    return None, {
        **control,
        "applied_at": applied_at,
        "applied_action": _text(payload.get("applied_action"), 128),
    }


def _build_status() -> dict[str, Any]:
    """组装状态响应：状态文件（缺失降级）+ 同进程健康摘要 + env 摘要。"""
    env = _env_summary()
    pending_control, last_control = _read_control_state()
    payload, present, error = _read_json_object(_status_path())
    checked_at = now_cn().isoformat()
    data_enabled = env["data_enabled"]
    userdata_dir = env["userdata_dir"]
    engine_state: str = "unknown"
    quote_state: str = "unknown"
    quote_source = ""
    last_repair_at: str | None = None
    repair_count = 0
    last_error = ""
    if payload is not None:
        file_checked_at = _text(payload.get("checked_at"), 64)
        if file_checked_at:
            checked_at = file_checked_at
        data_enabled = _bool_or(payload.get("data_enabled"), data_enabled)
        # 键在场（即使是空串）即 launcher 的权威结论，不再回落 env —— 空串表示
        # 「自愈进程当前没有可用 userdata」，不能拿 Web 进程的 env 值冒充。
        if isinstance(payload.get("userdata_dir"), str):
            userdata_dir = _text(payload.get("userdata_dir"), 512)
        engine_state = _enum_or(payload.get("engine_state"), _ENGINE_STATES, "unknown")
        quote_state = _enum_or(payload.get("quote_state"), _QUOTE_STATES, "unknown")
        quote_source = _text(payload.get("quote_source"), 32)
        last_repair_at = _text(payload.get("last_repair_at"), 64) or None
        repair_count = _non_negative_int(payload.get("repair_count"), 0)
        last_error = _text(payload.get("last_error"), 500)
    return {
        "schema_version": STATUS_SCHEMA,
        "data_dir": str(_resolve_data_dir()),
        "status_file_path": str(_status_path()),
        "status_file_present": present,
        "status_file_error": error,
        "checked_at": checked_at,
        "data_enabled": data_enabled,
        "userdata_dir": userdata_dir,
        "engine_state": engine_state,
        "quote_state": quote_state,
        "quote_source": quote_source,
        "last_repair_at": last_repair_at,
        "repair_count": repair_count,
        "last_error": last_error,
        "env": env,
        "health": _health_summary(),
        "pending_control": pending_control,
        "last_control": last_control,
    }


# ──────────────────────────────────────────────────────────────────────────
# 写控制文件（原子写；失败显式报错，绝不假装成功）
# ──────────────────────────────────────────────────────────────────────────


def _write_control(*, data_enabled: bool | None, repair: bool) -> dict[str, Any]:
    """原子写控制文件 → 请求载荷。目录不可写时抛 OSError 由端点显式映射 5xx。"""
    request_id = str(uuid.uuid4())
    payload: dict[str, Any] = {
        "schema": CONTROL_SCHEMA,
        "request_id": request_id,
        "data_enabled": data_enabled,
        "repair": repair,
        "requested_at": now_cn().isoformat(),
    }
    atomic_write_json(_control_path(), payload)
    return payload


async def _write_control_or_500(*, data_enabled: bool | None, repair: bool) -> dict[str, Any]:
    """在线程池里写控制文件；不可写 → 500 显式错误（不返回 accepted）。"""
    try:
        return await asyncio.to_thread(_write_control, data_enabled=data_enabled, repair=repair)
    except OSError as exc:
        logger.exception("xtquant 控制文件写入失败: %s", _control_path())
        raise HTTPException(
            status_code=500,
            detail=(
                "xtquant 控制文件写入失败（状态目录不可写）："
                f"{_xtquant_dir()}；请检查环境变量 {INTEL_DATA_DIR_ENV} 指向的目录权限"
            ),
        ) from exc


# ──────────────────────────────────────────────────────────────────────────
# 响应模型（字段化 schema）
# ──────────────────────────────────────────────────────────────────────────


class XtquantEnvOut(BaseModel):
    """当前 Web 进程生效的 xtquant 环境摘要。"""

    data_enabled: bool = Field(description="XTQUANT_DATA_ENABLED 生效值")
    userdata_dir: str = Field(description="XTQUANT_USERDATA_DIR 生效值（未配置为空串）")


class XtquantHealthOut(BaseModel):
    """同进程 /api/health 口径的 engine/quote 摘要。"""

    engine_online: bool = Field(description="IPC 桥判定 engine 在线")
    cmd_state: str = Field(description="命令管道三态 ok/error/stale/unknown")
    quote_state: Literal["active", "stale", "none"] = Field(
        description="行情三态（classify_quote_state 唯一权威）"
    )
    quote_source: str | None = Field(description="行情源标记（如 xtquant）；未知为 null")
    quote_age_sec: float | None = Field(description="距最近一条行情秒数；不可读为 null")


class XtquantControlOut(BaseModel):
    """控制文件内容（accepted 请求或当前待消费请求）。"""

    schema_version: int = Field(description="控制文件 schema 版本")
    request_id: str = Field(description="请求 id（uuid）")
    data_enabled: bool | None = Field(description="数据开关目标值；修复请求为 null")
    repair: bool = Field(description="是否请求自动修复")
    requested_at: str = Field(description="请求时间 ISO")


class XtquantControlAckOut(BaseModel):
    """POST data-switch / repair 的受理回执。"""

    accepted: Literal[True] = Field(description="控制文件已原子落盘才为 true")
    request_id: str = Field(description="请求 id（uuid），launcher 回写/排障用")
    data_enabled: bool | None = Field(description="数据开关目标值；修复请求为 null")
    repair: bool = Field(description="是否请求自动修复")
    requested_at: str = Field(description="请求时间 ISO")


class XtquantControlAppliedOut(BaseModel):
    """launcher 已消费的控制请求（``applied_at`` 回执）。"""

    schema_version: int = Field(description="控制文件 schema 版本")
    request_id: str = Field(description="请求 id（uuid）")
    data_enabled: bool | None = Field(description="数据开关目标值；修复请求为 null")
    repair: bool = Field(description="是否请求自动修复")
    requested_at: str = Field(description="请求时间 ISO")
    applied_at: str = Field(description="launcher 消费时间 ISO")
    applied_action: str = Field(
        description="launcher 实际动作（如 repair:restart / repair:env_refreshed / repair:no_env）"
    )


class XtquantStatusOut(BaseModel):
    """GET /api/xtquant/status 响应：状态文件 + 健康摘要 + env 摘要。"""

    schema_version: int = Field(description="响应 schema（状态文件契约 v1）")
    data_dir: str = Field(description="解析后的 intel 数据根")
    status_file_path: str = Field(description="自愈状态文件绝对路径")
    status_file_present: bool = Field(description="状态文件是否存在（内容损坏也 true）")
    status_file_error: str = Field(description="状态文件读取降级原因；正常为空串")
    checked_at: str = Field(description="状态文件自检时间；缺失时取本次读取时间")
    data_enabled: bool = Field(description="launcher 视图的数据开关；文件缺失回落 env")
    userdata_dir: str = Field(description="launcher 视图的 userdata 目录；缺失回落 env")
    engine_state: EngineState = Field(description="launcher 自愈引擎状态")
    quote_state: QuoteState = Field(description="launcher 自愈行情状态")
    quote_source: str = Field(description="行情源；状态文件缺失时为空串")
    last_repair_at: str | None = Field(description="最近一次修复时间 ISO；从未修复为 null")
    repair_count: int = Field(description="累计修复次数")
    last_error: str = Field(description="最近一次自愈错误（空串 = 无错误记录）")
    env: XtquantEnvOut = Field(description="当前进程 env 摘要")
    health: XtquantHealthOut = Field(description="同进程 engine/quote 健康摘要")
    pending_control: XtquantControlOut | None = Field(
        description="盘上尚未被 launcher 消费的控制请求；无则 null"
    )
    last_control: XtquantControlAppliedOut | None = Field(
        description="launcher 最近一次已消费的控制请求（applied_at 回执）；无则 null"
    )


class XtquantDataSwitchIn(BaseModel):
    """POST /api/xtquant/data-switch 请求体。"""

    enabled: bool = Field(strict=True, description="目标数据开关（严格 bool）")


# ──────────────────────────────────────────────────────────────────────────
# 端点
# ──────────────────────────────────────────────────────────────────────────


@xtquant_admin_router.get("/api/xtquant/status", response_model=XtquantStatusOut)
async def get_xtquant_status(user: User = Depends(get_current_user)) -> Any:
    """xtquant 数据开关/自愈只读状态（登录即可；viewer 允许）。"""
    return _build_status()


@xtquant_admin_router.post(
    "/api/xtquant/data-switch", response_model=XtquantControlAckOut, status_code=202
)
async def post_xtquant_data_switch(
    payload: XtquantDataSwitchIn, user: User = Depends(require_trade)
) -> Any:
    """切换 xtquant 数据开关：原子写控制文件，等待 launcher 消费生效。

    鉴权：``require_trade``（trader/admin）—— 生产关鉴权时匿名 viewer 只读 → 403；
    非生产关鉴权匿名按 admin 同权（既有开发姿态，见 ``web_auth_posture.md``）。
    写入失败显式 500，不返回 accepted。
    """
    control = await _write_control_or_500(data_enabled=payload.enabled, repair=False)
    return {"accepted": True, **control}


@xtquant_admin_router.post(
    "/api/xtquant/repair", response_model=XtquantControlAckOut, status_code=202
)
async def post_xtquant_repair(user: User = Depends(get_current_user)) -> Any:
    """触发一次 xtquant 自动修复（登录即可；viewer 允许自助修复）。

    只写 ``repair=true`` 且 ``data_enabled=null``：修复不隐含改数据开关，
    由 launcher 按自愈策略执行并回写状态文件。
    """
    control = await _write_control_or_500(data_enabled=None, repair=True)
    return {"accepted": True, **control}
