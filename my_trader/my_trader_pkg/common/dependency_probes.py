"""Windows 单通道真实依赖探针（R2-06）。

U4 裁决**扩展（2026-09-19）**：U4 原定「只落 3 个已有真实探针」——
``xtquant_importable`` / ``xtdata_datadir`` / ``qmt_runtime`` —— 并明确
``state_db_writable`` / ``ipc_bus_available`` **本轮不写**、
**绝不为凑数写假探针**。本次新增**第 4 个**探针 ``python_runtime_contract``：
它是**真实**探针（纯内存判据、零 I/O、判据取自 ``pyproject.toml`` 的
``requires-python``），不属于 U4 所禁的「凑数假探针」，新增理由见该函数
docstring（解释器契约违约在启动门控上此前不可见）。U4 对
``state_db_writable`` / ``ipc_bus_available`` 的「不写」裁决**继续有效**。
不引入 Redis / Catalog / Vault（本平台不用）。

探针语义契约（设计 §3.7）
--------------------------
所有探针**一律返回 ``dict``**（含 ``status`` 或 ``healthy`` + ``detail``），
绝不返回裸对象 —— 供 ``common.dependency_health.collect_dependency_health``
按强类型契约解析（bool / ``{"healthy": bool}`` /
``{"status": "healthy|unhealthy|not_configured"}`` / None→unknown / 其他→unknown）。
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Any, Callable

from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.version import InvalidVersion, Version

logger = logging.getLogger(__name__)

__all__ = [
    "xtquant_importable",
    "xtdata_datadir",
    "qmt_runtime",
    "python_runtime_contract",
    "build_release_checkers",
]


def xtquant_importable() -> dict[str, Any]:
    """xtquant 包可导入 → ``{"healthy": bool, "detail": origin|""}``。

    真实 ``import`` 一次（不 mock），成功取包 ``__file__`` 作为 detail；
    失败把异常摘要写进 detail（不吞根因）。
    """
    try:
        import xtquant  # 仅探测可导入性，不调用交易 API
    except Exception as exc:  # 任何导入期异常（含 ImportError / OSError）
        return {"healthy": False, "detail": f"{type(exc).__name__}: {exc}"}
    # ``__file__`` 是**模块的公共属性**（Python 导入系统契约的一部分，
    # 见 PEP 451 / importlib 文档），不是私有实现细节 —— 故直接读取并**显式**
    # 处理缺失形态（PEP 420 命名空间包的 loader 不提供 get_filename，没有该
    # 属性），而不是 ``getattr(xtquant, "__file__", "")`` 式的静默默认值兜底：
    # 后者是 code_debt_private_getattr 棘轮所钉之型 —— 载体换形态/改名时静默
    # 走降级分支，「读不到」与「读到空」不可区分（本探针的 detail 会静默变 ""，
    # 而 healthy 仍为 True）。
    try:
        origin = str(xtquant.__file__ or "")
    except AttributeError:  # 命名空间包（PEP 420）无 __file__
        origin = ""
    return {"healthy": True, "detail": origin}


def xtdata_datadir() -> dict[str, Any]:
    """xtdata 本地历史数据目录是否可解析。

    复用 ``adapters/xtquant/xtdata_history.resolve_datadir_candidates``
    （datadir 解析的唯一权威入口）。无候选目录 → healthy=False。
    """
    try:
        from my_trader_pkg.adapters.xtquant.xtdata_history import (
            resolve_datadir_candidates,
        )

        candidates = resolve_datadir_candidates()
    except Exception as exc:
        return {"healthy": False, "detail": f"{type(exc).__name__}: {exc}"}
    if not candidates:
        return {"healthy": False, "detail": "no xtdata datadir candidates"}
    return {"healthy": True, "detail": ";".join(str(c) for c in candidates)}


def qmt_runtime() -> dict[str, Any]:
    """MiniQMT 终端运行时只读探针。

    复用 ``scripts/qmt_runtime_probe_v1_2.py::snapshot``（已只读：仅查进程 /
    xtquant 包 / userdata_mini 目录，**不调用交易 API**、不开实盘门控）。
    该探针返回 ``{"status": "healthy"|"degraded"}`` 形态 → 映射为本模块的
    ``{"healthy": bool, "detail": status}``；探测本身失败 → healthy=False。
    """
    try:
        from scripts.qmt_runtime_probe_v1_2 import snapshot as _qmt_snapshot

        raw = _qmt_snapshot()
    except Exception as exc:
        return {"healthy": False, "detail": f"{type(exc).__name__}: {exc}"}
    status = str(raw.get("status", "")) if isinstance(raw, dict) else ""
    return {"healthy": status == "healthy", "detail": status or "unknown"}


def _pyproject_path() -> Path:
    """仓库内 ``pyproject.toml`` 路径（模块位于 ``my_trader/my_trader_pkg/common``）。"""
    return Path(__file__).resolve().parents[2] / "pyproject.toml"


def _read_requires_python(path: Path) -> str:
    """读取 ``[project].requires-python``；缺失/非字符串返回空串（由调用方 fail-closed）。"""
    import tomllib

    data = tomllib.loads(path.read_text(encoding="utf-8"))
    project = data.get("project")
    if not isinstance(project, dict):
        return ""
    value = project.get("requires-python")
    return value.strip() if isinstance(value, str) else ""


def _evaluate_python_contract(
    version_info: tuple[int, int, int], requires_python: str
) -> dict[str, Any]:
    """按 ``requires-python`` specifier 判定给定解释器版本；无法解析/判定则 fail-closed。"""
    version_text = ".".join(str(part) for part in version_info)
    display = str(tuple(version_info))
    try:
        specifier = SpecifierSet(requires_python)
        current = Version(version_text)
    except (InvalidSpecifier, InvalidVersion) as exc:
        return {
            "healthy": False,
            "detail": f"invalid requires-python {requires_python!r} / version {version_text}: {exc}",
        }
    if not specifier.contains(current):
        return {
            "healthy": False,
            "detail": f"requires-python {requires_python!r} excludes CPython {display}",
        }
    return {"healthy": True, "detail": f"cpython {display}"}


def python_runtime_contract() -> dict[str, Any]:
    """解释器是否满足 ``pyproject.toml`` 的 ``requires-python`` 契约（GAP-15）。

    基线来源：``pyproject.toml`` 的 ``requires-python``（P1-b 已收紧
    ``>=3.13,<3.14``：开发/门禁/内嵌统一 3.13.16）——
    华鑫 PyO3 扩展的 ABI 与解释器版本绑定，不在 specifier 内时扩展无法加载。
    ``dependency_health_snapshot`` 在非 release profile 下的 ``python_runtime``
    是恒真占位（``lambda: True``），release profile 的其余真实探针也不覆盖
    解释器本身 ⇒ 解释器契约违约在快照上不可见（fail-open）。本探针补齐该缺口。

    判据（任一条不满足即 fail-closed，返回 ``{"healthy": False, "detail": 原因}``）：
      * ``sys.implementation.name`` 必须为 ``cpython``（PyO3 ABI 绑定）；
      * 能读取 ``pyproject.toml`` 且含 ``[project].requires-python``；
      * 当前 ``sys.version_info[:3]`` 满足该 specifier（``packaging.SpecifierSet``）。

    消费面现状（2026-10-01 G10 审计 F-1 对齐，ED-D05 登记口径）：探针级
    fail-closed —— ``required=True`` ⇒ 违约时快照 ``healthy=False``、启动预检
    项 FAIL；但 launcher 的自动消费面（``_run_pre_flight_checks_log_only``）
    **只留痕、不阻断启动**，阻断启动须独立裁决；人肉 CLI（pre_flight_check.py
    main）以退出码 1 拦。勿按「拦启动」理解本探针的端到端效力。
    """
    implementation = getattr(sys, "implementation", None)
    impl_name = str(getattr(implementation, "name", "") or "unknown")
    if impl_name != "cpython":
        return {
            "healthy": False,
            "detail": f"requires CPython (PyO3 ABI), got {impl_name}",
        }
    raw_version = sys.version_info
    version_info = (int(raw_version[0]), int(raw_version[1]), int(raw_version[2]))
    path = _pyproject_path()
    try:
        requires_python = _read_requires_python(path)
    except (OSError, ValueError) as exc:
        return {
            "healthy": False,
            "detail": f"requires-python unavailable from {path}: {type(exc).__name__}: {exc}",
        }
    if not requires_python:
        return {
            "healthy": False,
            "detail": f"requires-python missing in {path}",
        }
    return _evaluate_python_contract(version_info, requires_python)


def build_release_checkers() -> dict[str, Callable[[], Any] | tuple[Callable[[], Any], bool]]:
    """装配发行版探针表（四个探针全部 ``required=True``，fail-closed）。

    ``xtquant`` / ``data_dir`` / ``qmt_runtime`` 三探针为发行版硬依赖；
    ``python_runtime_contract`` 为**解释器契约**探针（纯内存、零 I/O）——
    非 CPython 3.12.x 时 PyO3 扩展无法加载，必须使快照 ``healthy=False``
    （探针级 fail-closed），而不是像旧 ``python_runtime`` 占位那样恒报健康。

    任一探针缺失 / 未配置 / 未知 / 超时都判 ``healthy=False``（消费面分级见
    ``python_runtime_contract`` docstring 的「消费面现状」——launcher 自动面
    只留痕，阻断启动须独立裁决）。
    """
    return {
        "xtquant_importable": (xtquant_importable, True),
        "xtdata_datadir": (xtdata_datadir, True),
        "qmt_runtime": (qmt_runtime, True),
        "python_runtime_contract": (python_runtime_contract, True),
    }
