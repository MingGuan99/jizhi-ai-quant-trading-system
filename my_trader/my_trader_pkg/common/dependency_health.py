"""统一依赖健康快照。

落点目录 env 键（登记表, R11-A-6）：``MT_DEPENDENCY_HEALTH_DIR`` → 缺省
``runtime_paths.log_dir() / "dependency-health"``（即 ``MT_WEB_LOG_DIR`` 派生，
顶级缺省 ``<state_root>/logs/dependency-health``）。
"""

from __future__ import annotations
import contextlib
from dataclasses import dataclass, asdict
from datetime import datetime, UTC
import math
import os
from pathlib import Path
import re
from time import monotonic
from typing import Callable, Any, Mapping
import logging
import json

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DependencyHealth:
    name: str
    status: str
    checked_at: str
    detail: str = ""
    required: bool = True
    elapsed_ms: float = 0.0


def qmt_runtime_health() -> bool:
    """返回 MiniQMT 只读健康状态，不连接交易 API或打开实盘门控。"""
    from scripts.qmt_runtime_probe_v1_2 import snapshot

    return snapshot().get("status") == "healthy"


def collect_dependency_health(
    checkers: Mapping[str, Callable[[], Any] | tuple[Callable[[], Any], bool]],
    *,
    ttl_seconds: float = 30.0,
    deadline_seconds: float = 2.0,
) -> dict[str, Any]:
    """执行探针并返回稳定快照。

    探针本身必须拥有自己的 I/O 超时；这里不为每次检查创建后台线程，
    只以单调钟记录 deadline/TTL，避免超时后遗留无法回收的线程。
    """
    now = datetime.now(UTC).isoformat()
    if not isinstance(checkers, dict) or not checkers:
        return {
            "schema_version": "dependency-health.v1",
            "checked_at": now,
            "dependencies": [],
            "healthy": False,
            "error": "no_dependency_checkers",
        }
    if (
        not math.isfinite(ttl_seconds)
        or ttl_seconds <= 0
        or not math.isfinite(deadline_seconds)
        or deadline_seconds <= 0
    ):
        return {
            "schema_version": "dependency-health.v1",
            "checked_at": now,
            "dependencies": [],
            "healthy": False,
            "error": "invalid_health_window",
        }
    items: list[dict[str, Any]] = []
    required_statuses: list[str] = []
    for name in sorted(checkers):
        entry = checkers[name]
        if isinstance(entry, tuple) and len(entry) == 2 and callable(entry[0]):
            checker, required = entry
        elif callable(entry):
            checker, required = entry, True
        else:
            checker, required = (lambda: None), True
        started = monotonic()
        try:
            result = checker()
            elapsed_ms = round((monotonic() - started) * 1000, 3)
            if isinstance(result, bool):
                status, detail = (
                    ("healthy", "") if result else ("unhealthy", "probe returned false")
                )
            elif isinstance(result, dict) and isinstance(result.get("healthy"), bool):
                status = "healthy" if result["healthy"] else "unhealthy"
                detail = str(result.get("detail", ""))
            elif isinstance(result, dict) and result.get("status") in {
                "healthy",
                "unhealthy",
                "not_configured",
            }:
                status = str(result["status"])
                detail = str(result.get("detail", ""))
            elif result is None:
                status, detail = "unknown", "probe returned None"
            else:
                status, detail = "unknown", "probe must return bool or health mapping"
            if elapsed_ms > deadline_seconds * 1000 and status == "healthy":
                status, detail = "unhealthy", f"probe deadline exceeded ({elapsed_ms:.1f}ms)"
            items.append(asdict(DependencyHealth(name, status, now, detail, required, elapsed_ms)))
        # 单探针失败记 unhealthy 条目, 不阻断其余探针（BLE001 已全局 ignore, 无需 noqa）
        except Exception as exc:
            elapsed_ms = round((monotonic() - started) * 1000, 3)
            items.append(
                asdict(
                    DependencyHealth(
                        name, "unhealthy", now, f"{type(exc).__name__}: {exc}", required, elapsed_ms
                    )
                )
            )
        if required:
            required_statuses.append(items[-1]["status"])
    # 只有显式标记为可选的未配置依赖才能不影响总健康；必需依赖的
    # not_configured/unknown/过期状态都必须阻断，避免缺失探针被当作健康。
    healthy = all(status == "healthy" for status in required_statuses)
    return {
        "schema_version": "dependency-health.v1",
        "checked_at": now,
        "ttl_seconds": ttl_seconds,
        "deadline_seconds": deadline_seconds,
        "dependencies": items,
        "healthy": healthy,
    }


def dependency_health_snapshot(
    *, include_qmt: bool = False, profile: str = "release"
) -> dict[str, Any]:
    """统一入口，返回平台依赖快照。

    ``profile="release"``（默认）→ 装配 4 个真实发行版探针
    （``common/dependency_probes.build_release_checkers``：xtquant 可导入 /
    xtdata datadir / MiniQMT 运行时 / 解释器契约，全部 required=True → fail-closed）。
    ``profile="research"``（或其他）→ 仅本地可验证依赖，避免研究/回测进程
    因不存在 MiniQMT 终端而被误判为不健康。

    ``include_qmt=True`` 为兼容保留：在装配结果上 ``setdefault`` 挂
    ``mini_qmt``（``release`` profile 已有 ``qmt_runtime`` 探针时不会重复）。

    默认值由「仅 python_runtime」变为 ``profile="release"`` 属**有意契约变更**：
    发行版启动门控（``engine/pre_flight_check``）必须看到真实依赖探针。
    既有无参调用方若依赖旧的「仅本地依赖」语义，应显式传
    ``profile="research"``（本次已 rg 全仓核对，见 PR 说明）。
    """
    from my_trader_pkg.common.dependency_probes import build_release_checkers

    checkers: dict[str, Callable[[], Any] | tuple[Callable[[], Any], bool]] = (
        build_release_checkers() if profile == "release" else {"python_runtime": lambda: True}
    )
    if include_qmt:
        checkers.setdefault("mini_qmt", qmt_runtime_health)
    # R2-06 修复（2026-09-16，P0 假阳拒启）：release 装配含「会 spawn 子进程」的
    # qmt_runtime 探针，实测空闲即 ~1.1-1.4s、高负载下 tasklist+回退可达数秒。
    # 默认 deadline_seconds=2.0 余量不足 → 探针**成功**也会被判 "deadline exceeded"
    # 而误判 unhealthy（进而 pre_flight 假阳拒启）。此处显式放宽到 8.0：修复后
    # 最坏（tasklist 超时 3s + 回退超时 3s）仍有余量，且不放宽 fail-closed 语义
    # （超时仍判 unhealthy，只是阈值贴合真实探针耗时）。
    return collect_dependency_health(checkers, deadline_seconds=8.0)


def emit_startup_dependency_health(
    process_name: str, *, profile: str | None = None
) -> dict[str, Any]:
    """在每个发行进程启动时落盘同一格式的依赖健康快照。

    生产/实盘模式未显式指定 profile 时必须使用 ``release``，确保
    MiniQMT/xtquant 探针不会因环境变量遗漏而退化为 research。每个进程写入
    独立文件并采用同目录临时文件替换，Web/发行检查可直接按进程聚合，
    不需要共享写句柄。
    """
    from my_trader_pkg.env_utils import env_str

    configured_profile = env_str("MT_DEPENDENCY_HEALTH_PROFILE", "").strip().lower()
    if profile:
        selected = profile.strip().lower()
    elif configured_profile:
        selected = configured_profile
    else:
        env_name = env_str("MT_ENV", "dev").strip().lower()
        live_enabled = (
            env_str("MT_LIVE_TRADING_ALLOW", "").strip() == "1"
            or env_str("XTQUANT_ALLOW_LIVE_TRADING", "").strip() == "1"
        )
        selected = "release" if env_name in {"prod", "production"} or live_enabled else "research"
    snapshot = dependency_health_snapshot(profile=selected)
    safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(process_name).strip()) or "unknown"
    snapshot["process_name"] = safe_name
    snapshot["profile"] = selected
    snapshot["emitted_at"] = datetime.now(UTC).isoformat()
    # R11-A-6: 旧缺省 "logs/dependency-health" 是 CWD 相对 —— 计划任务链
    # (schtasks → wscript → bat) 从不 cd, CWD=C:\Windows\System32 ⇒ 写系统目录,
    # 非管理员必败（发行态本就无 MT_DEPENDENCY_HEALTH_DIR 注入）。缺省改锚
    # runtime_paths：MT_WEB_LOG_DIR 派生子目录 → <state_root>/logs/dependency-health。
    from my_trader_pkg.common.runtime_paths import log_dir

    output_dir = Path(env_str("MT_DEPENDENCY_HEALTH_DIR", str(log_dir() / "dependency-health")))
    output_path = output_dir / f"{safe_name}.json"
    snapshot["snapshot_path"] = str(output_path)
    temp_path = output_dir / f".{safe_name}.{os.getpid()}.tmp"
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        snapshot["emission_status"] = "written"
        temp_path.write_text(
            json.dumps(snapshot, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
            + "\n",
            encoding="utf-8",
        )
        os.replace(temp_path, output_path)
    except Exception as exc:
        with contextlib.suppress(OSError):
            temp_path.unlink(missing_ok=True)
        snapshot["emission_status"] = "failed"
        snapshot["emission_error"] = f"{type(exc).__name__}: {exc}"
        # 发行 profile 缺少进程级快照时必须 fail-closed；研究 profile 仍保留
        # 诊断能力，避免本地研究因日志目录权限问题被误判为不可运行。
        if selected == "release":
            snapshot["healthy"] = False
        logger.exception("依赖健康快照落盘失败 process=%s path=%s", safe_name, output_path)
    if snapshot.get("healthy"):
        logger.info("依赖健康检查通过 process=%s profile=%s", process_name, selected)
    else:
        logger.warning(
            "依赖健康检查未通过 process=%s profile=%s snapshot=%s", process_name, selected, snapshot
        )
    return snapshot
