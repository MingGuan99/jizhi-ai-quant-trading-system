"""客户数据资产与产品信息路由（R10-B-5 / R10-B-6 / R10-D-6 / R10-D-9，2026-09-22 第十轮复核）。

五个职责，都是「客户自助」面（此前完全缺失）：

1. ``GET  /api/data/export``    —— **换机迁移导出**：state_db 一致性快照（sqlite
   backup API）+ 清单 manifest（含每文件 sha256、schema 版本、产品版本），打包 zip
   流式下载。R10-B-5 的另一半「恢复脚本是孤儿」在导出侧用 manifest 自描述解决：
   客户/支持按 manifest 即可核对完整性。
   **凭证明文不入包**：``credentials.env``（JWT secret + admin 密码）与 IPC 密钥
   一律排除 —— 换机后新机器重新生成凭证更安全（也避免 zip 被转发时泄密）。
2. ``GET  /api/about``          —— 产品名/版本（单一权威 pyproject）/构建信息/支持
   联系方式/运行时路径/**各数据盘水位**（R10-B-2 的前端面：数据目录面板数据源）。
   **构建信息与支持联系方式都回读随包烙印**（R11-C-3①）：``build_commit`` /
   ``build_time`` 回落 env → ``my_trader_pkg/release_source_commit.json`` →
   ``unknown``（原文只读 env，而全仓无 setter ⇒ 发行包里恒 unknown，About 页
   那句「报障请提供版本 + 构建提交」自断一环）；``support_contact`` 回落 env →
   ``my_trader_pkg/release_support_contact.json`` → 「未配置」（出包脚本注入）。
3. ``GET/POST /api/setup/*``    —— 首启完成标记落**用户目录文件**（R10-D-9）：此前
   只写 WebView2 localStorage，清缓存/换 WebView2 profile 就反复回向导。
4. ``GET/POST /api/consent``    —— 真实资金**风险揭示同意**留痕（R10-D-6）：记录
   协议版本、时间、用户与会话，落用户目录（append-only 列表），供纠纷时取证。
5. ``GET/PUT /api/settings/optional-services`` —— Strategy Worker / AI Service 两个
   「可选能力」开关（R11-A-3）：此前只有命令行开关、设置页无入口。读写走
   ``my_trader_pkg.common.optional_services`` 单一权威（偏好落 ``hot_config_dir()``
   派生子目录），**下次启动生效**（Worker/AI 是启动期进程，不做假的即时生效）。

落盘位置一律 ``runtime_paths.terminal_state_root()``（用户可写状态根，唯一权威）；
每个资产文件带 ``_schema_version``（R10-B-6：用户目录资产版本化，未知高版本
fail-closed 只读不覆盖）。
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import io
import json
import logging
import platform
import sqlite3
import sys
import tempfile
import time
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from my_trader_pkg.common.product_version import (
    FALLBACK_VERSION as _VERSION_FALLBACK,
)
from my_trader_pkg.common.product_version import (
    resolve_product_version,
)
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_str_raw

try:
    from ..auth import User, get_current_user, require_admin
except ImportError:  # 兼容 pytest 直接导入
    from web_monitor.auth import User, get_current_user, require_admin

logger = logging.getLogger("web.data_admin")

data_admin_router = APIRouter(tags=["data-admin"])

#: 用户目录资产 schema 版本（R10-B-6：键结构变更时 +1；读到更高版本只读不覆盖）
ASSET_SCHEMA_VERSION = 1

#: 支持联系方式（发行包由出包脚本注入；缺省不编造）
SUPPORT_CONTACT_ENV = "MT_SUPPORT_CONTACT"

#: 构建信息环境变量（CI / 手工注入，优先级高于随包烙印）
BUILD_COMMIT_ENV = "MT_BUILD_COMMIT"
BUILD_TIME_ENV = "MT_BUILD_TIME"

#: 产品名（与 tauri.conf.json productName / 引导 EXE 文案一致）
PRODUCT_NAME = "极智AI量化交易终端"

_CONSENT_KINDS = frozenset({"risk_disclosure", "privacy_policy"})


# ──────────────────────────────────────────────────────────────────────────
# 基础设施（用户目录资产读写）
# ──────────────────────────────────────────────────────────────────────────


def _state_root() -> Path:
    """用户可写状态根（runtime_paths 唯一权威；不可用时回落用户主目录）。"""
    try:
        from my_trader_pkg.common.runtime_paths import terminal_state_root

        return terminal_state_root()
    except Exception:
        logger.debug("runtime_paths 不可用，回落用户主目录", exc_info=True)
        return Path.home() / "jizhi-ai-quant-public"


def _asset_path(name: str) -> Path:
    return _state_root() / name


def _read_asset(name: str) -> dict[str, Any] | None | Unknown:
    """读用户目录资产；版本高于本进程认知时 fail-closed（读但不改，返回 ``None`` 由调用方报错）。

    exec-20260926 三态收敛: ``is_file()`` 前置守承载「确定缺失」；except（读失败 /
    JSON 损坏）为纯「读值未知」→ ``Unknown``。消费点 ``_asset_append`` 以
    「文件在盘上却读不回 ⇒ 拒写」区分，``Unknown`` 与旧 ``None`` 同处置（行为不变）。
    """
    path = _asset_path(name)
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        logger.warning("用户目录资产 %s 损坏 (读值未知): %s", path, e)
        return Unknown("asset unreadable")
    if not isinstance(payload, dict):
        return None
    version = payload.get("_schema_version")
    if isinstance(version, int) and version > ASSET_SCHEMA_VERSION:
        logger.warning(
            "用户目录资产 %s 版本 %s 高于本进程 %s（疑似降级运行），拒绝改动",
            path,
            version,
            ASSET_SCHEMA_VERSION,
        )
        return None
    return payload


def _write_asset(name: str, payload: dict[str, Any]) -> Path:
    """原子写用户目录资产（``atomic_io`` 权威，tmp 名含 pid/线程 id）。"""
    from my_trader_pkg.common.atomic_io import atomic_write_text

    path = _asset_path(name)
    path.parent.mkdir(parents=True, exist_ok=True)
    body = dict(payload)
    body["_schema_version"] = ASSET_SCHEMA_VERSION
    body["_updated_at"] = _iso_now()
    atomic_write_text(
        # allow_nan=False：NaN/Infinity 不是合法 JSON（Python 默认会写裸 NaN，其它
        # 解析器读不回 ⇒ 资产文件静默变污染态）。资金/资产路径一律 fail-closed：
        # 宁可抛 ValueError 由路由层显式报错，也不落一份读不回的资产。
        path,
        json.dumps(body, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False),
    )
    return path


class AssetUnreadableError(RuntimeError):
    """用户目录资产**存在但读不回**（损坏 / schema 高于本进程）—— 拒写。

    2026-09-23 24h 审计：``_read_asset`` 的 docstring 明写「读但不改，返回 None 由调用方
    报错」，而 ``_asset_append`` 把 None 当 ``{}`` 后**无条件回写** —— 降级运行的二进制
    会把整份同意台账覆盖成「只剩本条 + 当前版本号」的文件：真实资金风险揭示的取证证据
    整份丢失且无痕迹。
    """


def _asset_append(name: str, record: dict[str, Any], *, list_key: str) -> dict[str, Any]:
    """向用户目录资产的列表追加一条记录（append-only 语义，供取证/审计）。

    fail-closed（2026-09-23 24h 审计）：只有「文件**不存在**」才允许从空台账起建；
    「文件在盘上却读不回」（损坏 / 版本高于本进程的降级运行）一律抛
    :class:`AssetUnreadableError` 拒写，绝不静默覆盖既有取证记录。
    """
    current = _read_asset(name)
    if current is None or is_unknown(current):
        if _asset_path(name).is_file():
            raise AssetUnreadableError(
                f"用户目录资产 {_asset_path(name)} 不可读（损坏或版本高于本进程），"
                "拒绝追加写入以免覆盖既有取证记录"
            )
        current = {}
    records = current.get(list_key)
    if not isinstance(records, list):
        records = []
    records.append(record)
    payload = {k: v for k, v in current.items() if not k.startswith("_")}
    payload[list_key] = records
    _write_asset(name, payload)
    return record


def _iso_now() -> str:
    """统一时间口径：本地带时区 ISO8601（审计/取证用，与 tz_utils CN_TZ 无冲突）。"""
    return _project_as_cn(datetime.now(UTC)).isoformat(timespec="seconds")


def _pyproject_version() -> str | None:
    """委托唯一运行时版本解析；回落值转为 ``None`` 供来源判定。"""
    version = resolve_product_version()
    return None if version == _VERSION_FALLBACK else version


def _product_version() -> str:
    """产品版本单一权威 = pyproject.toml（与批次 1 的五副本归一钉同源）。"""
    return _pyproject_version() or _VERSION_FALLBACK


def _version_info() -> tuple[str, str]:
    """``(版本号, 来源)``：来源如实反映解析结果，不无条件宣称 pyproject。

    原实现把 ``version_source`` 写死 ``"pyproject.toml"``：一旦 pyproject 不可读，
    版本已是回落值 ``0.0.0+unknown``，About 页却仍向客户/支持陈述一个不成立的
    来源（R11-C-3 如实化）。
    """
    version = _pyproject_version()
    return (version, "pyproject.toml") if version else (_VERSION_FALLBACK, "unknown")


# ──────────────────────────────────────────────────────────────────────────
# 随包元数据回读（R11-C-3①）：构建烙印 + 支持联系方式
# ──────────────────────────────────────────────────────────────────────────
#
# 两个 json 都由出包链写进暂存树的 ``my_trader_pkg/``，随 MSI 进包（tauri.conf.json
# 的 ``resources/app/my_trader_pkg/**/*.json`` 已挂 glob），装完即可回读。
#
# **同一套相对解析兼容源码树与发行树** —— ``Path(__file__).resolve().parents[2]``
# 恒为「应用根」，与上方 ``_pyproject_version()`` 读 pyproject.toml 的锚点同源同深度：
#
#   源码树: <repo>/my_trader/web_monitor/routers/data_admin.py  → parents[2] = my_trader/
#           <repo>/my_trader/my_trader_pkg/release_source_commit.json
#   发行树: <resources>/app/web_monitor/routers/data_admin.py   → parents[2] = <resources>/app/
#           <resources>/app/my_trader_pkg/release_source_commit.json
#           （web_monitor/ 与 my_trader_pkg/ 在两侧都是应用根下的同级兄弟目录）
#
# 为什么**不能**把这笔信息挂到安装根 ``.env`` 或 ``web_frontend/.env.production``：
# 前者不在 tauri resources 白名单里（写了也不进包），后者只在 vite 构建期被读、
# 后端进程永远看不到 —— 两者都会「注入成功但读不到」，正是本卡要消灭的断链形态。

#: 随包构建烙印文件名（scripts/stage_windows_release_tree.py::_write_source_stamp 写；
#: 键：commit / branch / subject / built_at）
BUILD_STAMP_FILENAME = "release_source_commit.json"

#: 随包支持联系方式文件名（scripts/build_installer.ps1 出包期注入；键：support_contact）
SUPPORT_CONTACT_FILENAME = "release_support_contact.json"

#: 随包元数据进程内缓存（键 = 解析后的绝对路径；「缺失」也缓存，避免每请求打盘）
_PACKAGED_JSON_CACHE: dict[str, dict[str, Any] | None] = {}


def _packaged_json_path(name: str) -> Path:
    """随包元数据落点（源码树/发行树同一套解析；布局见上方注释）。"""
    return Path(__file__).resolve().parents[2] / "my_trader_pkg" / name


def _read_packaged_json(name: str) -> dict[str, Any] | None:
    """惰性读随包元数据（进程内按路径缓存）；缺失/损坏一律静默回退 ``None``。

    **绝不抛**：开发树没有任何随包 json，About 页仍须照常渲染（回退 unknown /
    未配置）。异常只进 debug 日志，不进 warning —— 开发机无包内元数据是常态。
    """
    path = _packaged_json_path(name)
    key = str(path)
    if key not in _PACKAGED_JSON_CACHE:
        payload: dict[str, Any] | None = None
        try:
            if path.is_file():
                loaded = json.loads(path.read_text(encoding="utf-8"))
                payload = loaded if isinstance(loaded, dict) else None
        except (OSError, ValueError) as e:  # ValueError 覆盖 JSONDecodeError / UnicodeDecodeError
            logger.debug("随包元数据 %s 不可读（静默回退）: %s", path, e)
        _PACKAGED_JSON_CACHE[key] = payload
    return _PACKAGED_JSON_CACHE[key]


def _build_stamp() -> dict[str, str]:
    """随包构建烙印的健康字段（``commit`` / ``built_at``）；缺失即空 dict。"""
    raw = _read_packaged_json(BUILD_STAMP_FILENAME) or {}
    return {k: str(raw.get(k) or "").strip() for k in ("commit", "built_at")}


def _build_info() -> dict[str, str]:
    """构建信息三元组 ``{commit, built_at, source}``：env → 随包烙印 json → unknown。

    逐字段回退（env 只给了 commit 时 built_at 仍能取到烙印值）；``source`` 只认
    **实际用上**的来源，因此不会出现「值来自 env 却标 json」的假标注。
    """
    env_commit = env_str_raw(BUILD_COMMIT_ENV).strip()
    env_time = env_str_raw(BUILD_TIME_ENV).strip()
    stamp = _build_stamp()
    stamp_commit = stamp.get("commit", "")
    stamp_time = stamp.get("built_at", "")

    from_env = bool(env_commit or env_time)
    from_stamp = (not env_commit and bool(stamp_commit)) or (not env_time and bool(stamp_time))
    if from_env and from_stamp:
        source = f"env+{BUILD_STAMP_FILENAME}"
    elif from_env:
        source = "env"
    elif from_stamp:
        source = BUILD_STAMP_FILENAME
    else:
        source = "unknown"
    return {
        "commit": env_commit or stamp_commit or "unknown",
        "built_at": env_time or stamp_time or "unknown",
        "source": source,
    }


def _support_contact() -> str:
    """支持联系方式：env → 随包注入 json → 「未配置」（缺省不编造）。

    env 优先是为了让支持现场能临时覆盖包内写死的渠道；两者都没有时返回中文
    「未配置」而非空串（About 页必须显示得出来，客户才知道该找谁）。
    """
    env_value = env_str_raw(SUPPORT_CONTACT_ENV).strip()
    if env_value:
        return env_value
    raw = _read_packaged_json(SUPPORT_CONTACT_FILENAME) or {}
    return str(raw.get("support_contact") or "").strip() or "未配置"


#: 授权校验密钥环境变量（R10-D-1 方案 B）：优先 verify 专名，兼容既有 signing 名。
LICENSE_VERIFY_KEY_ENVS = ("MT_LICENSE_VERIFY_KEY", "MT_LICENSE_SIGNING_KEY")


def _license_file_path() -> Path:
    """客户授权文件落点（与 launcher 同源：用户目录 / license.license）。"""
    return _state_root() / "license.license"


def _license_verify_key() -> str:
    for name in LICENSE_VERIFY_KEY_ENVS:
        value = env_str_raw(name).strip()
        if value:
            return value
    return ""


def _license_status() -> dict[str, Any]:
    """读取并（在密钥可用时）校验授权文件，返回给 UI/关于面板的状态块。

    统一三种形态：未授权（无文件）/ 无法校验（有文件但部署未配密钥）/ 已授权（含
    edition、客户号、到期时间，过期单列 ``expired``）。所有分支都不抛 —— 授权状态
    展示不得让页面炸掉。

    R11-C-2：实现体下沉到 ``common.license.inspect_license_file``（launcher 秒退
    归因要复用同一判据，避免两处各判一遍「过期」出现口径漂移），本函数只负责
    注入本模块的**路径与密钥**取法 —— 两者仍是 monkeypatch 面（既有测试依赖）。
    返回值新增 ``days_left``（剩余自然日；签名不可信时为 ``None``）。
    """
    from my_trader_pkg.common.license import inspect_license_file

    return inspect_license_file(_license_file_path(), verify_key=_license_verify_key())


class LicenseRequest(BaseModel):
    """授权码录入（R10-D-1 方案 B）。"""

    license: str = Field(min_length=8, max_length=8192, description="授权码字符串")


class LicenseStatusOut(BaseModel):
    """授权状态块 —— ``common.license.inspect_license_file`` 的**恒 9 键**输出。

    该函数所有分支（未授权 / 无法校验 / 签名无效 / 已过期 / 正常）都先构造一份
    完整 9 键 dict 再返回，键集不随分支变化，故此处 9 字段一律必填（缺键即暴露）。
    ``edition`` / ``customer_id`` / ``expires_at`` / ``expired`` / ``days_left``
    在「未授权 / 无法校验」分支为 ``None``（签名不可信时不报剩余天数是假精度）。
    """

    licensed: bool = Field(description="是否处于已授权（且未过期）形态")
    path: str = Field(description="授权文件路径")
    file_present: bool = Field(description="授权文件是否存在")
    edition: str | None = Field(description="授权版本；未授权/无法校验时为 None")
    customer_id: str | None = Field(description="客户号；未授权/无法校验时为 None")
    expires_at: str | None = Field(description="到期时刻；未授权/无法校验时为 None")
    expired: bool | None = Field(description="是否已过期；签名不可信时为 None")
    days_left: int | None = Field(description="剩余自然日；签名不可信时为 None")
    reason: str = Field(description="not_licensed|verify_key_missing|invalid_signature|expired|ok")


class LicenseSubmitOut(BaseModel):
    """授权码录入成功响应（``POST /api/license``；失败分支一律 raise 4xx/5xx）。"""

    ok: bool = Field(description="是否录入成功（恒 True，失败已 raise）")
    status: LicenseStatusOut = Field(description="录入后重新读取的授权状态块")


@data_admin_router.get("/api/license", response_model=LicenseStatusOut)
async def get_license(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """当前授权状态（未授权 / 无法校验 / 已授权 + edition/到期）。"""
    return _license_status()


@data_admin_router.post("/api/license", response_model=LicenseSubmitOut)
async def post_license(
    req: LicenseRequest,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """录入授权码 → 校验 → 落用户目录（引擎下次启动走正式 fail-closed 校验）。"""
    key = _license_verify_key()
    if not key:
        raise HTTPException(
            status_code=503,
            detail="license_verify_key_missing（部署侧未配置 MT_LICENSE_VERIFY_KEY）",
        )
    try:
        from my_trader_pkg.common.license import features_from_payload, verify_license

        payload = verify_license(req.license.strip(), key)
        features = features_from_payload(payload)
        if features.is_expired():
            raise HTTPException(status_code=422, detail="license_expired")
    except HTTPException:
        raise
    except Exception as e:
        logger.warning("授权码校验失败: %s", e)
        raise HTTPException(status_code=422, detail="license_invalid_signature") from e

    path = _license_file_path()
    from my_trader_pkg.common.atomic_io import atomic_write_text

    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(path, req.license.strip())
    logger.info(
        "授权码已录入: edition=%s customer=%s expires=%s by=%s",
        payload.get("edition"),
        payload.get("customer_id"),
        payload.get("expires_at"),
        getattr(user, "username", "unknown"),
    )
    return {"ok": True, "status": _license_status()}


def _sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


# ──────────────────────────────────────────────────────────────────────────
# 1) 关于 / 数据目录（R10-D-7 + R10-B-2 前端面）
# ──────────────────────────────────────────────────────────────────────────


class AboutOut(BaseModel):
    """About / 数据目录面板响应（``GET /api/about``）。

    ``data_dirs`` 用 ``list[dict[str, Any]]``：元素键集**分支相关** —— 缓存盘条目
    额外带 ``used_gb`` / ``file_count`` / ``cache_limit_gb`` / ``over_limit``，
    其余采样点不得带（``tests/test_data_admin_r10.py`` 有钉：这些键不得扩散到
    非缓存条目）⇒ 不能用统一嵌套模型（会向非缓存条目注入四键）。
    """

    product_name: str = Field(description="产品名（与 tauri.conf.json productName 一致）")
    version: str = Field(description="版本号（pyproject.toml 单一权威）")
    version_source: str = Field(description="版本号出处：pyproject.toml|unknown")
    build_commit: str = Field(description="构建提交（env → 随包烙印 json → unknown）")
    build_time: str = Field(description="构建时刻（同上回落链）")
    build_source: str = Field(description="构建烙印出处：env|env+json|json|unknown")
    python: str = Field(description="运行时 Python 版本")
    platform: str = Field(description="运行平台（system + release）")
    support_contact: str = Field(description="支持联系方式（未配置时为「未配置」）")
    state_root: str = Field(description="用户可写状态根")
    log_dir: str = Field(description="日志目录")
    data_dirs: list[dict[str, Any]] = Field(description="各数据盘水位采样（缓存盘多占用键）")
    license: LicenseStatusOut = Field(description="授权状态块")
    requested_by: str = Field(description="请求用户名")


@data_admin_router.get("/api/about", response_model=AboutOut)
async def get_about(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """产品与运行时信息 + 各数据盘水位（About 页 / 数据目录面板 数据源）。"""
    dirs: list[dict[str, Any]] = []
    try:
        from my_trader_pkg.common.host_resources import disk_thresholds, qmt_data_paths, sample_disk
        from my_trader_pkg.engine.persistence import _resolved_db_path

        paths: dict[str, Any] = {"state_db 盘": _resolved_db_path()}
        log_dir = env_str_raw("MT_WEB_LOG_DIR").strip()
        if log_dir:
            paths["日志盘"] = log_dir
        try:
            from my_trader_pkg.reconciliation.eod_reconciliation import _get_report_dir

            paths["EOD 产物盘"] = _get_report_dir()
        except Exception:
            logger.debug("EOD 报告目录不可用", exc_info=True)
        paths.update(qmt_data_paths())
        min_pct, min_gb = disk_thresholds()
        # R10-B-2「占用查看」：``sample_disk`` 回答的是「这个盘还剩多少」，不是
        # 「行情缓存占了多少」—— 两者可以同时为真（大盘 + 缓存吃掉几百 GB）。
        # 此处补上 datadir 目录自身占用（带 TTL 缓存，见 cached_dir_usage）。
        from my_trader_pkg.common.host_resources import cache_max_gb, cached_dir_usage

        cache_label = "QMT 行情缓存盘"
        cache_path = paths.get(cache_label)
        cache_limit_gb = cache_max_gb()
        usage = cached_dir_usage(cache_path, label=cache_label) if cache_path is not None else None
        for s in sample_disk(paths):
            entry: dict[str, Any] = {
                "label": s.label,
                "path": s.path,
                "free_gb": None if s.free_gb is None else round(s.free_gb, 2),
                "pct_free": None if s.pct_free is None else round(s.pct_free, 1),
                "low": bool(
                    s.free_gb is not None
                    and (s.free_gb < min_gb or (s.pct_free is not None and s.pct_free < min_pct))
                ),
            }
            if usage is not None and s.label == cache_label:
                used = usage.total_gb
                entry["used_gb"] = None if used is None else round(used, 2)
                entry["file_count"] = usage.file_count
                entry["cache_limit_gb"] = None if cache_limit_gb <= 0 else round(cache_limit_gb, 2)
                entry["over_limit"] = bool(
                    cache_limit_gb > 0 and used is not None and used > cache_limit_gb
                )
            dirs.append(entry)
    except Exception:
        logger.debug("数据盘水位采集失败（About 仍可渲染）", exc_info=True)

    build = _build_info()
    version, version_source = _version_info()
    return {
        "product_name": PRODUCT_NAME,
        "version": version,
        "version_source": version_source,
        "build_commit": build["commit"],
        "build_time": build["built_at"],
        # R11-C-3①：构建信息的**出处**（env / 随包烙印 json / unknown）。与
        # version_source 分工明确 —— 后者是版本号出处，前者是构建烙印出处，
        # 这样两者的前缀都指向「如实」，不会出现「值来自 json 却标 pyproject」。
        "build_source": build["source"],
        "python": platform.python_version(),
        "platform": f"{platform.system()} {platform.release()}",
        "support_contact": _support_contact(),
        "state_root": str(_state_root()),
        "log_dir": env_str_raw("MT_WEB_LOG_DIR").strip() or str(_state_root() / "logs"),
        "data_dirs": dirs,
        # R10-D-1 方案 B：授权状态进关于面板（客户/支持一眼看到是否已授权、何时到期）
        "license": _license_status(),
        "requested_by": getattr(user, "username", "unknown"),
    }


# ──────────────────────────────────────────────────────────────────────────
# 2) 首启完成标记（R10-D-9）
# ──────────────────────────────────────────────────────────────────────────


class SetupCompleteRequest(BaseModel):
    """首启完成上报（前端向导最后一步调用）。"""

    steps_done: list[str] = Field(default_factory=list, max_length=32)
    miniqmt_detected: bool | None = None


class SetupStateOut(BaseModel):
    """首启状态读取响应（``GET /api/setup/state``）。

    ``record`` 用 ``dict[str, Any] | None``：它是**用户目录文件的原始内容**，
    除业务字段外还含 ``_schema_version`` / ``_updated_at`` 两个资产元键（版本守卫
    用），键集由落盘文件决定 ⇒ 不逐字段建模。
    """

    completed: bool = Field(description="是否已完成首启（以 completed_at 为准）")
    record: dict[str, Any] | None = Field(
        description="落盘记录原文（含 _schema_version）；无则 None"
    )
    unreadable: bool = Field(description="资产存在但读不回（损坏/版本过高），B2-10 消歧")
    detail: str | None = Field(description="unreadable 时的消歧文案；否则 None")
    state_path: str = Field(description="setup_state.json 路径")


class SetupRecordOut(BaseModel):
    """首启完成登记记录（``POST /api/setup/complete`` 的内存记录，含 5 键）。"""

    completed_at: str = Field(description="完成时刻（本地带时区 ISO8601）")
    completed_by: str = Field(description="登记用户名")
    app_version: str = Field(description="登记时的产品版本")
    steps_done: list[str] = Field(description="已完成步骤（截断至 32 项）")
    miniqmt_detected: bool | None = Field(description="是否检测到 miniQMT（可空）")


class SetupCompleteOut(BaseModel):
    """首启完成登记响应（``POST /api/setup/complete``）。"""

    ok: bool = Field(description="是否登记成功（恒 True）")
    record: SetupRecordOut = Field(description="本次登记的内存记录（不含资产元键）")
    state_path: str = Field(description="setup_state.json 路径")


@data_admin_router.get("/api/setup/state", response_model=SetupStateOut)
async def get_setup_state(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """首启状态（用户目录文件为权威；localStorage 仅前端快路径缓存）。

    B2-10（J4 batch2A 2026-10-24）：「文件在盘上却读不回」（JSON 损坏 /
    ``_schema_version`` 高于本进程）此前与「无记录」同形（``completed=false,
    record=None``），首启向导会把「读不回」误当「未完成」。复用 consent
    （2026-09-23 24h 审计）的 ``unreadable`` / ``detail`` 口径显式消歧。
    """
    asset = _read_asset("setup_state.json")
    unreadable = asset is None and _asset_path("setup_state.json").is_file()
    if is_unknown(asset):
        # exec-20260926 三态收敛：读值未知（损坏/读失败）与「读不回」同处置
        # （unreadable=True，仍返 200），与 get_consent 同口径。
        unreadable = True
    # 读值未知 ⇒ 与「无记录」同处置（响应体不携带 Unknown 哨兵）。
    # 用 is_unknown 收窄到 else 分支的确定值（含 None），避免 None 赋给窄类型。
    record: dict[str, Any] | None = None if is_unknown(asset) else asset
    return {
        "completed": bool(record and record.get("completed_at")),
        "record": record,
        "unreadable": unreadable,
        "detail": "setup_state_asset_unreadable" if unreadable else None,
        "state_path": str(_asset_path("setup_state.json")),
    }


@data_admin_router.post("/api/setup/complete", response_model=SetupCompleteOut)
async def post_setup_complete(
    req: SetupCompleteRequest,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """登记首启完成（幂等：重复调用只更新时间戳）。"""
    record = {
        "completed_at": _iso_now(),
        "completed_by": getattr(user, "username", "unknown"),
        "app_version": _product_version(),
        "steps_done": list(req.steps_done)[:32],
        "miniqmt_detected": req.miniqmt_detected,
    }
    path = _write_asset("setup_state.json", record)
    logger.info("首启完成标记已登记: %s", path)
    return {"ok": True, "record": record, "state_path": str(path)}


# ──────────────────────────────────────────────────────────────────────────
# 3) 风险揭示同意留痕（R10-D-6）
# ──────────────────────────────────────────────────────────────────────────


class ConsentRequest(BaseModel):
    """风险揭示/隐私政策同意上报。"""

    kind: str = Field(description="risk_disclosure | privacy_policy")
    text_version: str = Field(min_length=1, max_length=64, description="客户所读文本版本号")
    text_sha256: str = Field(default="", max_length=64, description="所读文本哈希（可选）")


class ConsentGetOut(BaseModel):
    """同意留痕读取响应（``GET /api/consent``）。

    ``latest`` 用 ``dict[str, Any]``：键是**动态**的 ``kind``（``risk_disclosure`` /
    ``privacy_policy``，未来可能扩展），值是「该 kind 最新一条留痕」的原始记录
    dict ⇒ 不能固定键集。
    """

    latest: dict[str, Any] = Field(description="各 kind 的最新一条留痕（kind → 记录）")
    count: int | None = Field(description="留痕条数；资产读不回时为 None（未知≠零）")
    unreadable: bool = Field(description="资产存在但读不回（损坏/版本过高）")
    detail: str | None = Field(description="unreadable 时的消歧文案；否则 None")
    path: str = Field(description="consent.json 路径")
    requires: list[str] = Field(description="必读同意类别清单")


class ConsentRecordOut(BaseModel):
    """单条同意留痕记录（``GET`` 的 latest 值 / ``POST`` 的 record，7 键）。"""

    kind: str = Field(description="同意类别")
    text_version: str = Field(description="客户所读文本版本号")
    text_sha256: str = Field(description="所读文本哈希（可空串）")
    accepted_at: str = Field(description="同意时刻（本地带时区 ISO8601）")
    accepted_by: str = Field(description="留痕用户名")
    app_version: str = Field(description="登记时的产品版本")
    client: str = Field(description="留痕来源（web_monitor）")


class ConsentSubmitOut(BaseModel):
    """同意留痕登记响应（``POST /api/consent``；失败分支 raise 409/422）。"""

    ok: bool = Field(description="是否登记成功（恒 True，失败已 raise）")
    record: ConsentRecordOut = Field(description="本次追加的记录")


@data_admin_router.get("/api/consent", response_model=ConsentGetOut)
async def get_consent(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """读取同意留痕（含每类最新一条）；资产读不回时**显式消歧**，与 POST 同口径（不静默）。

    2026-09-23 24h 审计：``_read_asset`` 对「文件不存在 / JSON 损坏 / 非 dict /
    ``_schema_version`` 高于本进程」四种原因一律返回 None，旧实现 ``or {}`` 把它吞成
    空台账 ⇒ GET 恒返 ``count=0`` + HTTP 200，与「客户从未同意」**不可区分**；而同一
    资产的 POST 在同样条件下抛 :class:`AssetUnreadableError`（409）。此处保留 200
    （读取不该报冲突/服务故障），但用 ``unreadable`` / ``detail`` 与**可空**的 ``count``
    点明「计数未知 ≠ 计数为零」。
    """
    asset = _read_asset("consent.json")
    unreadable = asset is None and _asset_path("consent.json").is_file()
    if is_unknown(asset):
        # exec-20260926 三态收敛：读失败/损坏 ⇒ ``Unknown``。读值未知与「读不回」
        # **同处置**（``unreadable=True`` / ``count=None``，仍返 200）—— 绝不因
        # 新哨兵落进 ``or {}`` 而折成空台账（那正是本节要消灭的不可区分）。
        unreadable = True
    # 「确定缺失 / 读值未知」⇒ 空台账（响应体不携带 Unknown 哨兵）；确定值原样。
    # 用 is_unknown 收窄到 else 分支的 ``dict[str, Any] | None``，避免 Unknown 顶穿。
    record: dict[str, Any] = {} if (asset is None or is_unknown(asset)) else asset
    records = record.get("records")
    records = records if isinstance(records, list) else []
    latest: dict[str, Any] = {}
    for item in records:
        if isinstance(item, dict) and item.get("kind"):
            latest[str(item["kind"])] = item
    return {
        "latest": latest,
        "count": None if unreadable else len(records),
        "unreadable": unreadable,
        "detail": "consent_asset_unreadable" if unreadable else None,
        "path": str(_asset_path("consent.json")),
        "requires": ["risk_disclosure"],
    }


@data_admin_router.post("/api/consent", response_model=ConsentSubmitOut)
async def post_consent(
    req: ConsentRequest,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """登记一次同意（append-only，含版本/时间/用户/来源）。"""
    if req.kind not in _CONSENT_KINDS:
        raise HTTPException(status_code=422, detail=f"unknown consent kind: {req.kind}")
    record = {
        "kind": req.kind,
        "text_version": req.text_version,
        "text_sha256": req.text_sha256,
        "accepted_at": _iso_now(),
        "accepted_by": getattr(user, "username", "unknown"),
        "app_version": _product_version(),
        "client": "web_monitor",
    }
    try:
        _asset_append("consent.json", record, list_key="records")
    except AssetUnreadableError as e:
        # 409 而非 500：这不是服务端故障，而是「先修资产再重试」的可操作状态；
        # 前端据此提示客户（不允许静默丢留痕）。
        logger.error("同意留痕被拒（fail-closed，未改动既有台账）: %s", e)
        raise HTTPException(status_code=409, detail="consent_asset_unreadable") from e
    logger.info("已登记 %s 同意留痕（version=%s）", req.kind, req.text_version)
    return {"ok": True, "record": record}


# ──────────────────────────────────────────────────────────────────────────
# 3.5) 可选能力开关 Worker / AI Service（R11-A-3）
# ──────────────────────────────────────────────────────────────────────────


class OptionalServicesRequest(BaseModel):
    """设置页开关写入：只写显式给的键（缺省字段保持原值）。"""

    worker: bool | None = None
    ai: bool | None = None


class OptionalServiceInfo(BaseModel):
    """单个可选能力的**有效值 + 来源 + 生效时机**（设置页读面单行）。"""

    enabled: bool
    source: str
    env_var: str
    takes_effect: str


class OptionalServicesReadResponse(BaseModel):
    """``GET /api/settings/optional-services`` 的响应契约（显式声明，避免无形状端点）。"""

    services: dict[str, OptionalServiceInfo]
    state_path: str
    takes_effect: str


class OptionalServicesWriteResponse(BaseModel):
    """``PUT /api/settings/optional-services`` 的响应契约。"""

    ok: bool
    changed: list[str]
    services: dict[str, OptionalServiceInfo]
    state_path: str
    takes_effect: str


@data_admin_router.get(
    "/api/settings/optional-services",
    response_model=OptionalServicesReadResponse,
)
async def get_optional_services(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """读 Worker / AI 开关的**有效值 + 来源 + 生效时机**（设置页数据源）。

    有效值由 ``my_trader_pkg.common.optional_services`` 单一权威给出：
    **进程环境显式覆盖 > 设置页落盘偏好 > 缺省关**。返回 ``source`` 让设置页能
    如实说明「这个值是谁定的」（env 覆盖时开关点不动是有意行为，不是 bug）。
    """
    from my_trader_pkg.common.optional_services import describe, state_path

    return {
        "services": describe(),
        "state_path": str(state_path()),
        "takes_effect": "next_start",
    }


@data_admin_router.put(
    "/api/settings/optional-services",
    response_model=OptionalServicesWriteResponse,
)
async def put_optional_services(
    req: OptionalServicesRequest,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """写 Worker / AI 开关（落用户热配置目录；**下次启动生效**，admin）。

    刻意**不做**运行期热启停：Worker / AI 是启动期进程（launcher 才决定拉不拉），
    这里只落偏好 —— 与设置页文案「下次启动生效」同口径，不给假的即时生效。
    """
    from my_trader_pkg.common.optional_services import describe, set_flag, state_path

    changed: list[str] = []
    if req.worker is not None:
        set_flag("worker", req.worker)
        changed.append("worker")
    if req.ai is not None:
        set_flag("ai", req.ai)
        changed.append("ai")
    logger.info("可选能力开关已更新: %s (by=%s)", changed, getattr(user, "username", "unknown"))
    return {
        "ok": True,
        "changed": changed,
        "services": describe(),
        "state_path": str(state_path()),
        "takes_effect": "next_start",
    }


# ──────────────────────────────────────────────────────────────────────────
# 4) 客户数据导出（R10-B-5）
# ──────────────────────────────────────────────────────────────────────────


def _snapshot_state_db(target: Path) -> dict[str, Any] | None:
    """用 sqlite backup API 做**一致性快照**（不中断运行中的引擎连接）。"""
    from my_trader_pkg.engine.persistence import _resolved_db_path

    src = Path(_resolved_db_path())
    if not src.is_file():
        return None
    src_conn = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    dst_conn = sqlite3.connect(str(target))
    try:
        src_conn.backup(dst_conn)
        dst_conn.commit()
        with contextlib.suppress(Exception):
            dst_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        dst_conn.close()
        src_conn.close()
    return {
        "source": str(src),
        "size_bytes": target.stat().st_size,
        "sha256": _sha256_of(target),
    }


def _build_export_zip() -> tuple[io.BytesIO, dict[str, Any]]:
    """组装导出包（内存 zip；内容有界：单库快照 + manifest）。"""
    manifest: dict[str, Any] = {
        "product_name": PRODUCT_NAME,
        "version": _product_version(),
        "exported_at": _iso_now(),
        "asset_schema_version": ASSET_SCHEMA_VERSION,
        "files": [],
        "excluded": ["credentials.env", "ipc_secret", "ipc_launch_token"],
        "note": (
            "仅含业务数据快照；凭证明文不入包（换机后由新机器重新生成）。"
            "恢复方式：停终端 → 用本包内 hx_state.db 覆盖目标机 state_db → 启动终端。"
        ),
    }
    buf = io.BytesIO()
    with tempfile.TemporaryDirectory(prefix="hx-export-") as tmp:
        db_file = Path(tmp) / "hx_state.db"
        snap = _snapshot_state_db(db_file)
        with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            if snap is not None:
                zf.write(db_file, arcname="hx_state.db")
                manifest["files"].append({"name": "hx_state.db", **snap})
            else:
                manifest["files"].append({"name": "hx_state.db", "note": "state_db 不存在，未包含"})
            for asset in ("setup_state.json", "consent.json"):
                path = _asset_path(asset)
                if path.is_file():
                    zf.write(path, arcname=asset)
                    manifest["files"].append(
                        {
                            "name": asset,
                            "size_bytes": path.stat().st_size,
                            "sha256": _sha256_of(path),
                        }
                    )
            zf.writestr(
                "manifest.json",
                # allow_nan=False：导出清单（名字/字节数/sha256）恒无浮点，纯前向护栏
                # —— 防未来有人在 manifest 里塞 NaN 让 ZIP 内 JSON 变非法。
                json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False),
            )
    buf.seek(0)
    return buf, manifest


@data_admin_router.get("/api/data/export", response_model=None, response_class=StreamingResponse)
async def get_data_export(user: User = Depends(require_admin)) -> StreamingResponse:
    """导出客户业务数据包（admin）。

    响应是 **ZIP 二进制流**（``StreamingResponse``），无 JSON 响应体 ⇒ 按 FastAPI
    官方对「处理器直接返回 ``Response``」的声明方式显式置 ``response_model=None``
    （禁止 FastAPI 为其自动推导/生成 JSON schema）。同时补 ``response_class=
    StreamingResponse``：仅 ``response_model=None`` 时 FastAPI 仍沿用默认
    ``JSONResponse`` ⇒ OpenAPI 会把它错列进 ``200.content.application/json``；
    显式声明响应类后该端点 200 不再带任何 JSON content（实测 ``StreamingResponse``
    的 ``media_type`` 为 ``None`` ⇒ 无 content 条目），与「二进制流」事实一致。

    J4-06 (2026-09-22): ``_build_export_zip``（全库 backup + sha256 + 压缩）为
    同步重 I/O，此前直跑事件循环冻结所有并发请求 —— 下沉工作线程。
    """
    started = time.time()
    try:
        # 2026-09-23 24h 审计：整库 sqlite 一致性快照（`src_conn.backup`）+ 整文件
        # sha256 + deflate 压缩都是**同步阻塞**动作，修前直接在事件循环线程里跑 ⇒
        # state_db 大时 WS 行情/告警停摆、其余 API 排队（admin 专属、低频，故非 P1）。
        # 下沉到工作线程与同仓既有形态一致（见 routers/backtest_analysis.py 的 zip 打包）。
        buf, manifest = await asyncio.to_thread(_build_export_zip)
    except Exception as e:
        logger.warning("数据导出失败: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="data_export_failed") from e
    # DTZ005：显式带时区（导出名用本地时间戳，便于客户辨认导出时刻）
    _stamp = _project_as_cn(datetime.now(UTC)).strftime("%Y%m%d-%H%M%S")
    filename = f"hx-terminal-export-{_stamp}.zip"
    logger.info(
        "数据导出完成: %s（%d 个文件，%.2fs，by=%s）",
        filename,
        len(manifest["files"]),
        time.time() - started,
        getattr(user, "username", "unknown"),
    )
    return StreamingResponse(
        buf,
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "X-Export-File-Count": str(len(manifest["files"])),
        },
    )


def _module_version_note() -> str:
    """自检：确认本模块依赖的 stdlib 能力可用（zip/sqlite/tomllib）。"""
    return f"python={sys.version_info.major}.{sys.version_info.minor}"
