"""MiniQMT 运行时只读探针。

探针只检查进程、xtquant 包和 userdata_mini 目录，不调用交易 API；真实委托
只能由受控真连脚本显式触发。
"""

from __future__ import annotations

import importlib.util
import argparse
import json
import logging
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

# Windows 上「无控制台宿主启动控制台程序」必须带 CREATE_NO_WINDOW（否则弹出可见控制台窗口）:
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

logger = logging.getLogger(__name__)
_SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
_STAMP_NAME = "release_source_commit.json"


def _path_is_within(path: Path | None, parent: Path | None) -> bool:
    """判断路径是否位于父目录内（Windows 下按不区分大小写处理）。"""
    if path is None or parent is None:
        return False
    try:
        path.resolve().relative_to(parent.resolve())
    except (OSError, ValueError):
        return False
    return True


def _git(repo_root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """读取 Git 身份收据；该调用只读。"""
    git = shutil.which("git") or "git"
    try:
        return subprocess.run(
            [git, "-C", str(repo_root), *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
            check=False,
            creationflags=_NO_WINDOW,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return subprocess.CompletedProcess([git, "-C", str(repo_root), *args], 127, "", str(exc))


def _git_value(repo_root: Path, *args: str) -> str:
    result = _git(repo_root, *args)
    if result.returncode != 0:
        return ""
    return (result.stdout or "").strip()


def _source_stamp(target: Path) -> tuple[Path | None, dict[str, Any]]:
    """读取安装包内的来源烙印。"""
    candidates = [
        target / "my_trader_pkg" / _STAMP_NAME,
        target / "my_trader" / "my_trader_pkg" / _STAMP_NAME,
    ]
    for path in candidates:
        try:
            if not path.is_file():
                continue
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, ValueError):
            return path, {}
        return path, payload if isinstance(payload, dict) else {}
    return None, {}


def _source_value(value: Any) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _source_tree_valid(value: str | None) -> bool:
    """来源树既可用 40 位树哈希，也可用已存在的来源树目录。"""
    if not value:
        return False
    if _SHA_RE.fullmatch(value):
        return True
    try:
        return Path(value).expanduser().is_dir()
    except OSError:
        return False


def _identity(
    repo_root: Path,
    *,
    source_revision: str | None = None,
    source_tree: str | None = None,
) -> dict[str, Any]:
    """采集目标树身份，禁止回落到进程当前目录。"""
    target = repo_root.expanduser().resolve()
    worktree = _git_value(target, "rev-parse", "--show-toplevel")
    common = _git_value(target, "rev-parse", "--git-common-dir")
    head = _git_value(target, "rev-parse", "HEAD")
    tree = _git_value(target, "rev-parse", "HEAD^{tree}")
    worktree_path = Path(worktree).resolve() if worktree else None
    common_path = Path(common) if common else None
    if common_path is not None and not common_path.is_absolute():
        common_path = (worktree_path or target) / common_path
    canonical = common_path.parent.resolve() if common_path else None
    stamp_path, stamp = _source_stamp(target)
    stamp_revision = _source_value(
        stamp.get("source_revision") or stamp.get("source_commit") or stamp.get("commit")
    )
    stamp_tree = _source_value(stamp.get("source_tree") or stamp.get("tree"))
    if stamp_revision and stamp_revision.lower() == "unknown":
        stamp_revision = None
    if stamp_revision and not _SHA_RE.fullmatch(stamp_revision):
        stamp_revision = None
        stamp_issue = "release source revision invalid"
    else:
        stamp_issue = None
    if stamp_tree and not _source_tree_valid(stamp_tree):
        stamp_tree = None
        stamp_issue = stamp_issue or "release source tree invalid"
    if stamp_path is not None:
        if stamp_revision is None:
            stamp_issue = stamp_issue or "release source revision missing"
        if stamp_tree is None:
            stamp_issue = stamp_issue or "release source tree missing"
    requested_revision = _source_value(source_revision)
    requested_tree = _source_value(source_tree)
    issues: list[str] = []
    if source_revision is not None and not _SHA_RE.fullmatch(requested_revision or ""):
        issues.append("source revision invalid")
    if source_tree is not None and not _source_tree_valid(requested_tree):
        issues.append("source tree invalid")
    for label, requested, stamped in (
        ("revision", requested_revision, stamp_revision),
        ("tree", requested_tree, stamp_tree),
    ):
        if requested and stamped and requested.lower() != stamped.lower():
            issues.append(f"source {label} differs from release stamp")
    git_valid = bool(worktree_path and head and tree)
    bound_head: str | None
    bound_tree: str | None
    if git_valid:
        if requested_revision and requested_revision.lower() != head.lower():
            issues.append("source revision differs from HEAD")
        if (
            requested_tree
            and _SHA_RE.fullmatch(requested_tree)
            and requested_tree.lower() != tree.lower()
        ):
            issues.append("source tree differs from HEAD tree")
        bound_head, bound_tree, identity_source = head, tree, "git"
    else:
        bound_head = requested_revision or stamp_revision
        bound_tree = requested_tree or stamp_tree
        identity_source = "explicit" if requested_revision or requested_tree else "release_stamp"
        if stamp_path is None and not (requested_revision or requested_tree):
            issues.append("release source stamp missing")
        if stamp_path is not None and not stamp:
            issues.append("release source stamp invalid")
    if stamp_issue:
        issues.append(stamp_issue)
    return {
        "repo_root": str(target),
        "worktree": str(worktree_path) if worktree_path else None,
        "canonical_root": str(canonical) if canonical else None,
        "head": bound_head or None,
        "tree": bound_tree or None,
        "head_sha": bound_head or None,
        "tree_sha": bound_tree or None,
        "source_revision": bound_head or None,
        "source_tree": bound_tree or None,
        "source_identity": identity_source,
        "release_stamp": str(stamp_path) if stamp_path else None,
        "_runtime_root": str(target),
        "_issues": issues,
        "_valid": bool((worktree_path and head and tree) or (bound_head and bound_tree))
        and not issues,
    }


def _find_xtquant_origin() -> tuple[bool, str | None]:
    """在当前解释器查找 xtquant；损坏的 spec 一律按不可用处理。"""
    try:
        package = importlib.util.find_spec("xtquant")
    except (ValueError, ModuleNotFoundError):
        package = None
    if package is None:
        return False, None
    origin = str(package.origin) if package.origin else None
    return True, origin


def _probe_interpreter(
    executable: Path,
) -> tuple[str, bool, bool, str | None, str | None]:
    """返回 ``(executable, probe_ok, importable, origin, error)``。

    当前解释器直接检查已运行的导入机制，便于测试注入损坏的 ``xtquant`` spec；显式
    ``--python`` 则在子进程中探测，避免父进程 editable 安装污染收据。
    """
    selected = executable.expanduser().resolve()
    current = Path(sys.executable).expanduser().resolve()
    if selected == current:
        importable, origin = _find_xtquant_origin()
        return str(selected), True, importable, origin, None
    if not selected.is_file():
        return str(selected), False, False, None, "指定解释器不存在"
    code = (
        "import importlib.util,json,sys; "
        "s=importlib.util.find_spec('xtquant'); "
        "print(json.dumps({'executable':sys.executable,'origin':"
        "str(s.origin) if s and s.origin else None,'importable':s is not None}))"
    )
    try:
        result = subprocess.run(
            [str(selected), "-c", code],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
            check=False,
            creationflags=_NO_WINDOW,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return str(selected), False, False, None, str(exc)
    if result.returncode != 0:
        return (
            str(selected),
            False,
            False,
            None,
            (result.stderr or "").strip() or "解释器探针失败",
        )
    try:
        payload = json.loads((result.stdout or "").strip())
    except (TypeError, ValueError):
        return str(selected), False, False, None, "解释器探针输出无效"
    actual = str(payload.get("executable") or selected)
    return actual, True, bool(payload.get("importable")), payload.get("origin"), None


def _identity_issues(
    identity: dict[str, Any], executable: Path, origin: str | None, *, xtquant_importable: bool
) -> list[str]:
    """拒绝 linked worktree 静默使用主树运行时的情况。"""
    issues = list(identity.get("_issues") or [])
    if not identity.get("_valid"):
        return issues or ["source identity unavailable"]
    worktree_raw = identity.get("worktree")
    worktree = Path(str(worktree_raw)) if worktree_raw else None
    target = Path(str(identity["repo_root"]))
    canonical_raw = identity.get("canonical_root")
    canonical = Path(str(canonical_raw)) if canonical_raw else None
    selected = executable.resolve()
    # 探针可以传入 worktree 根或其 ``my_trader`` 子目录，但运行时文件必须落在目标
    # worktree 内，不能落到主树。
    if worktree is None:
        if not _path_is_within(selected, target):
            issues.append("interpreter is outside installation tree")
        if origin and not _path_is_within(Path(origin).expanduser(), target):
            issues.append("xtquant origin is outside installation tree")
    elif canonical and worktree.resolve() != canonical.resolve():
        if _path_is_within(selected, canonical):
            issues.append("interpreter comes from primary checkout")
        elif not _path_is_within(selected, worktree):
            issues.append("interpreter is outside target worktree")
        if origin:
            origin_path = Path(origin).expanduser().resolve()
            if _path_is_within(origin_path, canonical):
                issues.append("xtquant comes from primary checkout")
            elif not _path_is_within(origin_path, worktree):
                issues.append("xtquant origin is outside target worktree")
    elif canonical:
        if not _path_is_within(selected, canonical):
            issues.append("interpreter is outside canonical checkout")
        if origin and not _path_is_within(Path(origin).expanduser(), canonical):
            issues.append("xtquant origin is outside canonical checkout")
    if xtquant_importable and origin is None:
        issues.append("xtquant origin unavailable")
    return sorted(set(issues))


def _env_value(name: str) -> str:
    value = os.getenv(name, "").strip()
    if value:
        return value
    env_file = Path(__file__).resolve().parents[1] / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.strip() and not line.lstrip().startswith("#") and "=" in line:
                key, raw = line.split("=", 1)
                if key.strip() == name:
                    return raw.strip().strip('"').strip("'")
    return ""


def _running_processes() -> list[dict[str, Any]]:
    if os.name != "nt":
        return []
    try:
        completed = subprocess.run(  # nosec B607 - 固定 tasklist，只读进程探针
            ["tasklist", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
            encoding="mbcs",
            errors="replace",
            timeout=3,
            check=False,
            creationflags=_NO_WINDOW,
        )
    except (OSError, subprocess.SubprocessError):
        completed = None
    found = []
    for row in (completed.stdout if completed else "").splitlines():
        if any(name.lower() in row.lower() for name in ("XtMiniQmt.exe", "miniquote.exe")):
            found.append({"raw": row})
    # tasklist 正常跑完（rc==0）时其结果即权威：有就是有、没有就是没有，
    # **不得**再跑 PowerShell 回退 —— 否则「终端没开」这一正常态每次都要白跑
    # 一次回退（实测把 ~1s 放大到 ~10s，并在高负载下把在线终端误判为离线）。
    # 仅当 tasklist **未能执行**（completed is None：OSError/超时/被编码权限卡住，
    # 见下方注释）或非 0 退出时，才走回退。
    ran_ok = completed is not None and completed.returncode == 0
    if found or os.name != "nt" or ran_ok:
        return found
    # tasklist 在部分中文 Windows 会因控制台编码/权限卡住；用同机
    # PowerShell Get-Process 作只读回退，避免把真实在线终端误判为离线。
    try:
        fallback = subprocess.run(  # nosec B607 - 固定 powershell Get-Process，只读回退
            [
                "powershell.exe",
                "-NoProfile",
                "-Command",
                "Get-Process -Name XtMiniQmt,miniquote -ErrorAction SilentlyContinue "
                "| Select-Object -ExpandProperty ProcessName",
            ],
            capture_output=True,
            text=True,
            # 系统工具族 (中文 Windows 输出 GBK): 与同文件 tasklist 站点的
            # mbcs 同理, 统一走 GBK 显式编码, 避免 reader 线程解码崩后
            # stdout 静默变 None (2026-09-17 棘轮扫描补口)。
            encoding="gbk",
            errors="replace",
            # Windows PowerShell 冷启动在实盘机上实测约 3.6s；3s 会把
            # tasklist 超时后的正常回退误报为终端离线。
            timeout=10,
            check=False,
            creationflags=_NO_WINDOW,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    return [
        {"raw": line.strip()}
        for line in fallback.stdout.splitlines()
        if line.strip().lower() in {"xtminiqmt", "miniquote"}
    ]


def _discover_userdata() -> str:
    configured = _env_value("XTQUANT_USERDATA_DIR")
    if configured:
        return configured
    # 本机单机发行版的自动探测：只看盘符根目录一级，不扫描用户文件树。
    for drive in (Path("D:/"), Path("C:/")):
        if not drive.exists():
            continue
        try:
            candidates = list(drive.iterdir())
        except OSError as e:
            # 盘符不可枚举（光驱/未挂载/无权限）只跳过该盘, 不阻断探测 ——
            # 留痕不静默（棘轮 scripts_code_debt_silent_swallow 口径）。
            logger.debug("盘符不可枚举, 跳过: %s: %s", drive, e, exc_info=True)
            continue
        for root in candidates:
            if not root.is_dir() or not any(
                marker in root.name.lower() for marker in ("qmt", "迅投", "mini")
            ):
                continue
            userdata = root / "userdata_mini"
            if userdata.is_dir() and (root / "bin.x64" / "XtMiniQmt.exe").exists():
                return str(userdata)
    return ""


def snapshot(
    repo_root: str | Path | None = None,
    python: str | Path | None = None,
    source_revision: str | None = None,
    source_tree: str | None = None,
) -> dict[str, Any]:
    """采集绑定到明确 worktree 的只读 QMT 收据。

    ``repo_root`` 默认取脚本所在应用树，不使用调用方 cwd；``python`` 指定检查 xtquant
    来源的解释器，避免静默报告父进程的 editable 安装。
    """
    target = Path(repo_root) if repo_root is not None else Path(__file__).resolve().parents[1]
    identity = _identity(target, source_revision=source_revision, source_tree=source_tree)
    selected_python = Path(python) if python is not None else Path(sys.executable)
    executable, interpreter_ok, xtquant_importable, origin, interpreter_error = _probe_interpreter(
        selected_python
    )
    # 包不存在属于普通 degraded 状态；包可用但没有来源则属于身份核验失败。
    identity_issues = _identity_issues(
        identity,
        Path(executable),
        origin,
        xtquant_importable=xtquant_importable,
    )
    if not interpreter_ok:
        identity_issues = [interpreter_error or "interpreter probe failed"]
    userdata = _discover_userdata()
    userdata_path = Path(userdata) if userdata else None
    processes = _running_processes()
    runtime_ready = bool(
        xtquant_importable and userdata_path and userdata_path.is_dir() and processes
    )
    if not identity.get("_valid") or not interpreter_ok:
        status = "NOT_VERIFIED"
    elif identity_issues:
        status = "BLOCKED"
    elif runtime_ready:
        status = "healthy"
    else:
        status = "degraded"
    return {
        "schema_version": "qmt-runtime-probe.v1",
        "platform": os.name,
        "repo_root": identity["repo_root"],
        "canonical_root": identity["canonical_root"],
        "worktree": identity["worktree"],
        "head": identity["head"],
        "tree": identity["tree"],
        "head_sha": identity["head_sha"],
        "tree_sha": identity["tree_sha"],
        "source_revision": identity.get("source_revision"),
        "source_tree": identity.get("source_tree"),
        "source_identity": identity.get("source_identity"),
        "release_stamp": identity.get("release_stamp"),
        "sys.executable": executable,
        "sys_executable": executable,
        "interpreter_error": interpreter_error,
        "xtquant_importable": xtquant_importable,
        "xtquant_origin": origin,
        "identity_issues": identity_issues,
        "userdata_dir_configured": bool(userdata),
        "userdata_dir_exists": bool(userdata_path and userdata_path.is_dir()),
        "userdata_dir": str(userdata_path) if userdata_path else None,
        "qmt_processes": processes,
        "terminal_running": bool(processes),
        "trade_api_called": False,
        "live_order_gate_opened": False,
        "status": status,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="MiniQMT 只读运行时探针")
    parser.add_argument("--repo-root", default=None, help="显式指定目标 worktree/app 根")
    parser.add_argument(
        "--python", dest="python_executable", default=None, help="显式指定探针解释器"
    )
    parser.add_argument("--source-revision", default=None, help="无 Git 安装树的来源提交 SHA")
    parser.add_argument("--source-tree", default=None, help="无 Git 安装树的来源树 SHA")
    args = parser.parse_args()
    print(
        json.dumps(
            snapshot(
                repo_root=args.repo_root,
                python=args.python_executable,
                source_revision=args.source_revision,
                source_tree=args.source_tree,
            ),
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
    )
