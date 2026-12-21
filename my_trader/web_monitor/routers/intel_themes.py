"""intel 题材库 API (SPEC G2) — 只读研究产物, 公开白名单同晨报口径.

端点:
- GET /api/intel/themes                  → 题材列表 (status/category/tier 筛选)
- GET /api/intel/themes/status-counts    → 生命周期状态计数
- GET /api/intel/theme/{theme_id}        → 主题详情 (成分权重/强度曲线/关系/别名)
"""

from __future__ import annotations

import asyncio
import getpass
import json
import logging
import os
import sqlite3
import stat
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field, FiniteFloat, ValidationError, field_validator

from ..auth import User, get_current_user, require_admin
from ..ops_evidence import OPS_DOMAIN_DEFAULTS as _OPS_DOMAIN_DEFAULTS

logger = logging.getLogger(__name__)

intel_themes_router = APIRouter(tags=["intel"])

# 运维面板只消费这一组后置域。域状态由运行期收据生成器写入，面板缺收据时
# 必须显示 deferred/blocked，不能用空数据伪造 ready。
_OPS_STATE_FILE = "platform_readiness.json"
_OPS_DOMAINS_FILE = "deferred_domains.json"
_OPS_MAX_FILE_BYTES = 1024 * 1024


def _ops_state_root() -> Path:
    """返回唯一运行期状态根；运维接口本身不创建目录或文件。"""
    from my_trader_pkg.common.runtime_paths import terminal_state_root

    return terminal_state_root()


def _read_ops_json(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    """读取小型状态收据，返回 (对象, 明确的阻断原因)。"""
    try:
        if not path.is_file():
            return None, "state_missing"
        if path.stat().st_size > _OPS_MAX_FILE_BYTES:
            return None, "state_too_large"
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None, "state_unreadable"
    if not isinstance(value, dict):
        return None, "state_schema_invalid"
    return value, None


def _ops_default_domains(reason: str) -> list[dict[str, Any]]:
    return [
        {
            "domain": domain,
            "blocker_id": blocker,
            "status": "blocked"
            if reason not in {"state_missing", "core_receipts_missing"}
            else "deferred",
            "enabled_by_default": False,
            "consumer_policy": "no_production_reader_or_writer",
            "output_policy": "no_research_or_backtest_input",
            "owner": owner,
            "activation_predicate": predicate,
            "evidence_ref": None,
            "reason_code": reason,
        }
        for domain, blocker, owner, predicate in _OPS_DOMAIN_DEFAULTS
    ]


def _ops_normalize_domains(value: dict[str, Any] | None) -> tuple[list[dict[str, Any]], str | None]:
    """校验唯一的 deferred_domains.json envelope，不兼容旧数组形态。"""
    if value is None:
        return _ops_default_domains("core_receipts_missing"), "core_receipts_missing"
    rows = value.get("domains")
    if not isinstance(rows, list):
        return _ops_default_domains("state_schema_invalid"), "state_schema_invalid"
    by_name: dict[str, dict[str, Any]] = {}
    allowed = {item[0] for item in _OPS_DOMAIN_DEFAULTS}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("domain"), str):
            return _ops_default_domains("state_schema_invalid"), "state_schema_invalid"
        name = row["domain"]
        if name not in allowed or name in by_name:
            return _ops_default_domains("state_schema_invalid"), "state_schema_invalid"
        if row.get("status") not in {"passed", "deferred", "blocked"}:
            return _ops_default_domains("state_schema_invalid"), "state_schema_invalid"
        by_name[name] = row
    result: list[dict[str, Any]] = []
    missing = False
    for name, blocker, owner, predicate in _OPS_DOMAIN_DEFAULTS:
        row = by_name.get(name)
        if row is None:
            missing = True
            row = {
                "domain": name,
                "blocker_id": blocker,
                "status": "blocked",
                "enabled_by_default": False,
                "consumer_policy": "no_production_reader_or_writer",
                "output_policy": "no_research_or_backtest_input",
                "owner": owner,
                "activation_predicate": predicate,
                "evidence_ref": None,
                "reason_code": "registration_missing",
            }
        else:
            row = dict(row)
            row.setdefault("blocker_id", blocker)
            row.setdefault("owner", owner)
            row.setdefault("activation_predicate", predicate)
            row.setdefault("enabled_by_default", False)
            row.setdefault("consumer_policy", "no_production_reader_or_writer")
            row.setdefault("output_policy", "no_research_or_backtest_input")
            row.setdefault("evidence_ref", None)
            row.setdefault("reason_code", None)
        result.append(row)
    return result, "registration_missing" if missing else None


class IntelOpsStatusOut(BaseModel):
    """运维收据摘要的公共响应合同。"""

    schema_version: int
    generated_at: str | None
    source_revision: str | None
    candidate_id: str | None
    platform_scope: str
    core_ready: bool
    full_ready: bool
    core: dict[str, Any]
    domains: list[dict[str, Any]]
    state: dict[str, Any]


class IntelCoreSummaryOut(BaseModel):
    """核心账本正常与阻断分支共用的只读响应合同。"""

    observed_at: str | None
    source: Literal["core_ledger"]
    state: Literal["healthy", "empty", "blocked"]
    as_of: str | None
    run_id: str | None
    artifact_ids: list[str]
    error_code: str | None
    detail_ref: str
    data: dict[str, Any]


class ThemeRow(BaseModel):
    theme_id: str
    name: str
    category: str
    tier: str
    status: str
    keywords: list[str]
    intensity: float
    intensity_date: str
    version: int
    grade: str | None = None


ThemeReadState = Literal[
    "ok", "empty", "no_match", "not_found", "missing_store", "unavailable", "partial"
]


class ThemeReadStatus(BaseModel):
    read_state: ThemeReadState | None = None
    reason_code: str | None = None


class ThemesOut(ThemeReadStatus):
    themes: list[ThemeRow]


class StatusCountsOut(ThemeReadStatus):
    status_counts: dict[str, int]
    total: int


class MemberRow(BaseModel):
    code: str
    name: str
    segment: str
    chain_role: str
    relevance: str
    business_pct: float | None
    weight: float
    elasticity: float | None
    verified: int
    evidence: list


class ThemeDetailOut(ThemeReadStatus):
    theme: dict | None  # 主题不存在时 null (对齐晨报 exists 语义)
    members: list[MemberRow]
    intensity_series: list[dict]
    relations: list[dict]
    aliases: list[dict]


class _CheckedTheme(ThemeRow):
    intensity: FiniteFloat


class _CheckedDetailTheme(_CheckedTheme):
    description: str
    status_since: str
    status_reason: str


class _CheckedMember(MemberRow):
    business_pct: FiniteFloat | None
    weight: FiniteFloat
    elasticity: FiniteFloat | None


class _CheckedIntensity(BaseModel):
    date: str
    heat: FiniteFloat
    fund_flow: FiniteFloat
    trend: FiniteFloat
    purity: FiniteFloat
    composite: FiniteFloat
    grade: str
    meta: dict[str, Any]
    snapshot_at: str
    promotion_eligible: bool
    lineage_reason: str


class _CheckedRelation(BaseModel):
    left_theme: str
    right_theme: str
    kind: str
    weight: FiniteFloat
    note: str
    neighbor_status: str | None = None


class _CheckedAlias(BaseModel):
    alias: str
    source: str
    exact: Literal[0, 1]


def _read_status(
    payload: dict, opted_in: bool, state: ThemeReadState, reason: str | None = None
) -> dict:
    if opted_in:
        payload.update(read_state=state, reason_code=reason)
    return payload


def _store_missing(db_path: Path, opted_in: bool) -> bool:
    if not opted_in:
        return not db_path.is_file()
    try:
        if not stat.S_ISREG(db_path.stat().st_mode):
            raise OSError("题材库路径不是常规文件")
    except FileNotFoundError:
        return True
    return False


def _valid_rows(
    rows: list[dict], model: type[BaseModel], invalid_blocks: set[str], block: str
) -> list[dict]:
    usable = []
    for row in rows:
        try:
            model.model_validate(row, strict=True)
        except ValidationError:
            invalid_blocks.add(block)
            continue
        usable.append(row)
    return usable


def _read_themes_projection(
    db_path: Path, status: str, opted_in: bool, *, include_grade: bool = False
) -> tuple[list[dict], bool]:
    from my_trader_pkg.intel.store import read_themes

    if not opted_in:
        return read_themes(db_path, status=status or None), False
    invalid: set[str] = set()
    # 在一次列表读取内确认全库存在题材，再在同一行集上筛选。
    rows = read_themes(db_path, invalid_blocks=invalid, include_grade=include_grade)
    return _valid_rows(rows, _CheckedTheme, invalid, "themes"), bool(invalid)


def _project_rows(rows: list[dict], model: type[BaseModel]) -> list[dict]:
    return [
        {
            key: row[key]
            for key, field in model.model_fields.items()
            if field.is_required() or (key in row and row[key] is not None)
        }
        for row in rows
    ]


@intel_themes_router.get(
    "/api/intel/themes", response_model=ThemesOut, response_model_exclude_unset=True
)
async def intel_themes(
    status: str = "", category: str = "", tier: str = "", include_read_state: bool = False
) -> dict:
    """按状态、类别、层级读取题材。显式模式区分空库、筛空和坏行。"""
    from web_monitor.intel_state import guarded_intel_db_path

    db_path = guarded_intel_db_path()
    empty: dict[str, Any] = {"themes": []}
    try:
        if _store_missing(db_path, include_read_state):
            return _read_status(empty, include_read_state, "missing_store", "store_missing")
        rows, partial = await asyncio.to_thread(
            _read_themes_projection, db_path, status, include_read_state, include_grade=True
        )
        matched = [
            row
            for row in rows
            if (not include_read_state or not status or row["status"] == status)
            and (not category or row["category"] == category)
            and (not tier or row["tier"] == tier)
        ]
        payload = {"themes": _project_rows(matched, ThemeRow)}
        if partial:
            return _read_status(payload, include_read_state, "partial", "invalid_rows")
        state: ThemeReadState = "ok" if matched else "no_match" if rows else "empty"
        return _read_status(payload, include_read_state, state)
    except (sqlite3.Error, OSError) as exc:
        logger.exception("题材列表读取失败, 降级为空列表: %r", exc)
        return _read_status(empty, include_read_state, "unavailable", "store_unreadable")


@intel_themes_router.get(
    "/api/intel/themes/status-counts",
    response_model=StatusCountsOut,
    response_model_exclude_unset=True,
)
async def intel_theme_status_counts(include_read_state: bool = False) -> dict:
    """生命周期计数。显式部分可读时，计数只覆盖有效行。"""
    from web_monitor.intel_state import guarded_intel_db_path

    db_path = guarded_intel_db_path()
    empty: dict[str, Any] = {"status_counts": {}, "total": 0}
    try:
        if _store_missing(db_path, include_read_state):
            return _read_status(empty, include_read_state, "missing_store", "store_missing")
        rows, partial = await asyncio.to_thread(
            _read_themes_projection, db_path, "", include_read_state
        )
        counts: dict[str, int] = {}
        for row in rows:
            status = row["status"]
            counts[status] = counts.get(status, 0) + 1
        payload = {"status_counts": counts, "total": len(rows)}
        if partial:
            return _read_status(payload, include_read_state, "partial", "invalid_rows")
        return _read_status(payload, include_read_state, "ok" if rows else "empty")
    except (sqlite3.Error, OSError) as exc:
        logger.exception("题材状态计数读取失败, 降级为空计数: %r", exc)
        return _read_status(empty, include_read_state, "unavailable", "store_unreadable")


_THEME_DETAIL_BLOCK_MODELS: dict[str, type[BaseModel]] = {
    "members": _CheckedMember,
    "intensity_series": _CheckedIntensity,
    "relations": _CheckedRelation,
    "aliases": _CheckedAlias,
}


def _read_detail_projection(db_path: Path, theme_id: str, opted_in: bool) -> tuple[dict, bool]:
    from my_trader_pkg.intel.store import read_theme_detail_bundle

    if not opted_in:
        return read_theme_detail_bundle(db_path, theme_id), False
    invalid: set[str] = set()
    detail = read_theme_detail_bundle(db_path, theme_id, invalid_blocks=invalid)
    if detail["theme"] is not None:
        detail["theme"] = next(
            iter(_valid_rows([detail["theme"]], _CheckedDetailTheme, invalid, "theme")), None
        )
    for block, model in _THEME_DETAIL_BLOCK_MODELS.items():
        detail[block] = _valid_rows(detail[block], model, invalid, block)
    return detail, bool(invalid)


@intel_themes_router.get(
    "/api/intel/theme/{theme_id}", response_model=ThemeDetailOut, response_model_exclude_unset=True
)
async def intel_theme_detail(theme_id: str, include_read_state: bool = False) -> dict:
    """主题详情。公开读取保持既有缺库和失败 HTTP 语义。"""
    from web_monitor.intel_state import guarded_intel_db_path

    empty: dict[str, Any] = {
        "theme": None,
        "members": [],
        "intensity_series": [],
        "relations": [],
        "aliases": [],
    }
    try:
        db_path = guarded_intel_db_path()
        if _store_missing(db_path, include_read_state):
            return _read_status(empty, include_read_state, "missing_store", "store_missing")
        detail, partial = await asyncio.to_thread(
            _read_detail_projection, db_path, theme_id, include_read_state
        )
        theme = detail["theme"]
        if theme is None and not partial:
            return _read_status(empty, include_read_state, "not_found", "theme_missing")
        payload = {
            "theme": _project_rows([theme], _CheckedDetailTheme)[0] if theme is not None else None,
            "members": _project_rows(detail["members"], MemberRow),
            "intensity_series": detail["intensity_series"],
            "relations": detail["relations"],
            "aliases": detail["aliases"],
        }
        if partial:
            return _read_status(payload, include_read_state, "partial", "invalid_rows")
        return _read_status(payload, include_read_state, "ok")
    except HTTPException:
        raise
    except Exception as exc:
        # 公开端点只对外返回固定错误消息，异常细节仅进入服务端日志。
        logger.exception("题材库读取失败")
        raise HTTPException(status_code=500, detail="题材库读取失败") from exc


@intel_themes_router.get("/api/intel/ops/status", response_model=IntelOpsStatusOut)
async def intel_ops_status(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """投研平台运维只读状态聚合。

    只读消费 ``platform_readiness.json`` 与 ``deferred_domains.json`` 两个运行期
    收据。文件缺失代表尚未闭合收据，不代表成功；损坏/篡改则明确返回 blocked。
    后置域在 ``passed`` 前不允许生产读写，也不会被此接口替换为默认成功值。
    """
    del user  # 依赖仅用于保持运维页与其它研究端点相同的登录边界
    try:
        root = _ops_state_root()
        readiness, readiness_error = _read_ops_json(root / _OPS_STATE_FILE)
        domains_payload, domains_error = _read_ops_json(root / _OPS_DOMAINS_FILE)
    except (OSError, RuntimeError, ImportError):
        # 状态根解析失败仍返回同构阻断载荷，前端可判定而无需重试风暴。
        readiness = None
        readiness_error = "state_unreadable"
        domains_payload = None
        domains_error = "state_unreadable"

    domains, domain_error = _ops_normalize_domains(domains_payload)
    # readiness 收据损坏/过大时，后置域同样视为阻断；不能因另一份文件缺失
    # 把损坏态稀释成普通 deferred。
    if domains_payload is None and readiness_error not in {None, "state_missing"}:
        domains = _ops_default_domains(readiness_error or "state_unreadable")
        domain_error = readiness_error
    reason = readiness_error or domains_error or domain_error
    if readiness is None:
        core = {
            "status": "blocked"
            if reason not in {"state_missing", "core_receipts_missing"}
            else "deferred",
            "reason_code": reason or "core_receipts_missing",
            "owner": "core-platform",
            "activation_predicate": "核心候选收据闭合后生成 platform_readiness.json",
            "evidence_ref": None,
        }
        core_ready = False
        generated_at = None
        source_revision = None
        candidate_id = None
        platform_scope = "core"
    else:
        core_ready = readiness.get("core_ready") is True
        full_ready = readiness.get("full_ready") is True
        if not isinstance(readiness.get("core_ready"), bool) or not isinstance(
            readiness.get("full_ready"), bool
        ):
            reason = reason or "state_schema_invalid"
            core_ready = False
            full_ready = False
        raw_core = readiness.get("core")
        if not isinstance(raw_core, dict) or raw_core.get("status") not in {
            "passed",
            "deferred",
            "blocked",
        }:
            reason = reason or "state_schema_invalid"
            core_ready = False
            full_ready = False
            core = {
                "status": "blocked",
                "reason_code": reason,
                "owner": "core-platform",
                "activation_predicate": "核心候选收据闭合后生成 platform_readiness.json",
                "evidence_ref": None,
            }
        else:
            core = dict(raw_core)
            if core_ready and core.get("status") != "passed":
                core_ready = False
                reason = reason or "core_status_mismatch"
            if core_ready and not isinstance(core.get("evidence_ref"), str):
                core_ready = False
                reason = reason or "core_evidence_missing"
        generated_at = readiness.get("generated_at")
        source_revision = readiness.get("source_revision")
        candidate_id = readiness.get("candidate_id")
        for field_name in ("generated_at", "source_revision", "candidate_id"):
            value = readiness.get(field_name)
            if value is not None and not isinstance(value, str):
                reason = "state_schema_invalid"
                readiness_error = "state_schema_invalid"
                if field_name == "generated_at":
                    generated_at = None
                elif field_name == "source_revision":
                    source_revision = None
                else:
                    candidate_id = None
                core_ready = False
                full_ready = False
                if isinstance(core, dict):
                    core = dict(core)
                    core["status"] = "blocked"
                    core["reason_code"] = reason
        platform_scope = readiness.get("platform_scope", "core")
        if not isinstance(platform_scope, str):
            platform_scope = "core"

    if readiness is None:
        full_ready = False
    if domain_error and reason is None:
        reason = domain_error
    for item in domains:
        if item.get("status") == "passed" and not isinstance(item.get("evidence_ref"), str):
            item["status"] = "blocked"
            item["reason_code"] = "evidence_missing"
            domain_error = domain_error or "evidence_missing"
    if domain_error and reason is None:
        reason = domain_error
    # full_ready 只能在核心收据和全部后置域通过时成立，防止过期/不完整收据误报。
    if not core_ready or any(item.get("status") != "passed" for item in domains):
        full_ready = False
    return {
        "schema_version": 1,
        "generated_at": generated_at,
        "source_revision": source_revision,
        "candidate_id": candidate_id,
        "platform_scope": platform_scope,
        "core_ready": core_ready,
        "full_ready": full_ready,
        "core": core,
        "domains": domains,
        "state": {
            "readiness_file": _OPS_STATE_FILE,
            "domains_file": _OPS_DOMAINS_FILE,
            "read_only": True,
            "reason_code": reason,
        },
    }


@intel_themes_router.get("/api/intel/ops/core/summary", response_model=IntelCoreSummaryOut)
async def intel_ops_core_summary(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """返回核心运行账本的有界只读摘要。"""

    del user
    from my_trader_pkg.intel.platform_service import CorePlatformService

    try:
        return CorePlatformService.from_state_root(_ops_state_root()).summary()
    except (OSError, RuntimeError, ImportError, ValueError) as exc:
        logger.exception("核心账本摘要读取失败")
        return {
            "observed_at": None,
            "source": "core_ledger",
            "state": "blocked",
            "as_of": None,
            "run_id": None,
            "artifact_ids": [],
            "error_code": "core_service_unavailable",
            "detail_ref": "/api/intel/ops/core/summary",
            "data": {"detail": str(exc)},
        }


# ── 当日一键补跑（运维面）────────────────────────────────────────────────
# 编排在独立进程 ``my_trader_pkg.common.catchup_sweep`` 里执行，本处只做：
#   POST 拉起（argv 列表、无 shell、不带用户可控路径）、GET 读进度文件。
# 不碰账本、不取注册锁、不直接调用批复通道；实际写入全部由被拉起的进程经
# ``manual_approval.approve()`` 完成。方案：docs/排程补跑方案_20261123.md。

_CATCHUP_LAUNCH_MAX_BYTES = 64 * 1024


class CatchupRequest(BaseModel):
    """补跑请求：只收原因，业务日/任务集合/操作人一律由服务端决定。"""

    reason: str = Field(min_length=1, max_length=200)

    @field_validator("reason")
    @classmethod
    def _reason_not_blank(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("原因不能为空")
        return value


class IntelCatchupStartOut(BaseModel):
    started: bool


class IntelCatchupStatusOut(BaseModel):
    """补跑进度：``progress`` 为当日 latest.json；``launch_error`` 为拉起即被拒的原因。"""

    running: bool
    progress: dict[str, Any] | None = None
    progress_readable: bool = True
    launch_error: dict[str, str] | None = None


def _catchup_launch_out(state: Path, day: date) -> Path:
    return state / "data" / "catchup-sweep" / day.isoformat() / "launch.out"


def _catchup_launch_error(path: Path) -> dict[str, str] | None:
    """子进程在前置检查就被拒时会往 stdout 写 ``{"ok": false, "code", "message"}``。"""
    raw = ""
    try:
        if path.stat().st_size <= _CATCHUP_LAUNCH_MAX_BYTES:
            raw = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        raw = ""  # 文件不存在或不可读：当作没有拉起错误输出
    value: Any = None
    try:
        value = json.loads(raw) if raw else None
    except ValueError:
        value = None  # 非 JSON（例如编排器正常结束时的完整报告之外的杂项输出）
    if not isinstance(value, dict) or value.get("ok") is not False:
        return None
    return {"code": str(value.get("code", "")), "message": str(value.get("message", ""))}


def _spawn_catchup_sweep(argv: list[str], state: Path, day: date) -> None:
    """脱离 Web 进程拉起编排器；输出落 launch.out，供 GET 展示拉起即被拒的原因。"""
    out_path = _catchup_launch_out(state, day)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.setdefault("MT_TASK_STATE_ROOT", str(state))
    options: dict[str, Any] = {}
    if os.name == "nt":
        options["creationflags"] = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(
            subprocess, "CREATE_NEW_PROCESS_GROUP", 0
        )
    else:
        options["start_new_session"] = True
    app_root = Path(__file__).resolve().parents[2]
    with out_path.open("wb") as out:
        subprocess.Popen(  # nosec B603 —— argv 为列表且全部由服务端构造，无 shell
            argv,
            cwd=app_root,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=subprocess.STDOUT,
            close_fds=True,
            **options,
        )


@intel_themes_router.get("/api/intel/ops/catchup", response_model=IntelCatchupStatusOut)
async def intel_ops_catchup_status(user: User = Depends(require_admin)) -> dict[str, Any]:
    """当日补跑进度（只读）；进度含任务明细，仅管理员可见。"""
    del user
    from my_trader_pkg.common import catchup_sweep
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.common.unknown import is_unknown

    try:
        state = _ops_state_root()
    except (OSError, RuntimeError, ImportError):
        return {
            "running": False,
            "progress": None,
            "progress_readable": False,
            "launch_error": None,
        }
    day = now_cn().date()
    running = await asyncio.to_thread(catchup_sweep.sweep_running, state)
    progress = await asyncio.to_thread(catchup_sweep.latest_progress, state, day)
    error = await asyncio.to_thread(_catchup_launch_error, _catchup_launch_out(state, day))
    unreadable = is_unknown(progress)
    return {
        "running": running,
        "progress": None if unreadable else progress,
        "progress_readable": not unreadable,
        "launch_error": error,
    }


@intel_themes_router.post(
    "/api/intel/ops/catchup", response_model=IntelCatchupStartOut, status_code=202
)
async def intel_ops_catchup_start(
    body: CatchupRequest, user: User = Depends(require_admin)
) -> dict[str, bool]:
    """拉起当日补跑；业务日固定为今日，操作人为服务进程本机用户，原因与登录名入工单号。"""
    from my_trader_pkg.common import catchup_sweep
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.env_utils import env_str_raw

    try:
        state = _ops_state_root()
    except (OSError, RuntimeError, ImportError) as exc:
        raise HTTPException(status_code=503, detail="状态根不可用") from exc
    if await asyncio.to_thread(catchup_sweep.sweep_running, state):
        raise HTTPException(status_code=409, detail="补跑正在进行")
    now = now_cn()
    operator = env_str_raw("MT_MANUAL_APPROVAL_OPERATOR", "").strip() or getpass.getuser()
    argv = [
        sys.executable,
        "-m",
        "my_trader_pkg.common.catchup_sweep",
        "--business-day",
        "today",
        "--operator",
        operator,
        "--reason",
        body.reason,
        "--ticket",
        f"web-{user.username}-{now:%Y%m%dT%H%M%S}",
        "--state-root",
        str(state),
    ]
    try:
        await asyncio.to_thread(_spawn_catchup_sweep, argv, state, now.date())
    except OSError as exc:
        logger.exception("补跑进程拉起失败")
        raise HTTPException(status_code=500, detail="补跑进程拉起失败") from exc
    logger.warning("当日补跑已由 %r 拉起，原因 %r", user.username, body.reason)
    return {"started": True}


__all__ = ["intel_themes_router"]
