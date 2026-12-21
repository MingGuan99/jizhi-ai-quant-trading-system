"""历史回补沙箱的泳道中立实现（2026-11-19，自 ``intel.bc.historical_sandbox`` 下沉）。

历史回补入口原先在检查路径重叠之前就 mkdir 并删除沙箱库，若 ``--sandbox`` 指向生产
data_dir、其父目录或链接别名，目标库可能等于生产库。本模块把路径身份判断集中到
一处，并在任何 mkdir/unlink/连接之前 fail-closed：

- 沙箱 root/data/目标库任一是符号链接或 Windows junction 一律拒绝；
- 沙箱 data_dir 与生产 data_dir 相同、互为父子或同目录别名一律拒绝；
- 与生产库路径重叠或 samefile 一律拒绝；
- 每个 run 使用独立目录，目录或库已存在即拒绝，绝不清理未知已有库。

**为什么在 common**：路径隔离与独占 run 目录与泳道无关。原实现在 ``intel.bc`` 包内，
``st.historical_backfill`` 反向 import 它形成 ``st → bc → st`` 泳道回边；本模块只依赖
stdlib，并且**禁 import 任何泳道**。bc 侧 ``bc.historical_sandbox`` 保留 re-export，
既有调用面与错误类型身份不变。
"""

from __future__ import annotations

import dataclasses
import os
import shutil
import sqlite3
from pathlib import Path
from typing import Any

#: 沙箱需带出的只读缓存文件名（生产 ``bc_pools`` 下的 PIT 缓存；缺失只降级不伪造）。
#: 两个泳道的回补共用同一沙箱构建器，故默认一致携带；bc 侧以 ``BC_CACHES`` re-export。
HISTORICAL_SANDBOX_CACHE_FILES: tuple[str, ...] = (
    "bc_disclosure_calendar.json",
    "bc_seat_roster.json",
    "bc_top_turnover.json",
)


class SandboxIsolationError(RuntimeError):
    """沙箱路径身份不可隔离或 run 目录不独占（显式拒绝，不做任何清理）。"""


def norm_path(path: Path) -> str:
    """规范化路径身份：展开相对段/符号链接，Windows 下大小写不敏感。"""
    return os.path.normcase(os.path.realpath(os.fspath(path)))


def is_same_or_descendant(child: Path, parent: Path) -> bool:
    """child 等于 parent 或位于其下（按规范化后的真实路径）。"""
    child_key = norm_path(child)
    parent_key = norm_path(parent)
    if child_key == parent_key:
        return True
    # 不同盘符不可能是父子关系；同盘再比较公共前缀，避免 commonpath 抛错被折叠。
    if os.path.splitdrive(child_key)[0].casefold() != os.path.splitdrive(parent_key)[0].casefold():
        return False
    return os.path.commonpath([child_key, parent_key]) == parent_key


def is_link_like(path: Path) -> bool:
    """符号链接或 Windows 目录联接（junction）都视为身份不明。"""
    if path.is_symlink():
        return True
    is_junction = getattr(path, "is_junction", None)
    return bool(is_junction()) if callable(is_junction) else False


def sandbox_run_dir(sandbox_root: Path, run_id: str) -> Path:
    """每次回补独占的新沙箱 run 目录（base/run_id），不复用旧目录。"""
    return Path(sandbox_root).resolve() / run_id


def assert_isolated_sandbox(production: Any, sandbox_root: Path) -> Path:
    """在任何 mkdir/unlink/连接之前核沙箱身份，返回可用的沙箱 data_dir。"""
    root = Path(sandbox_root)
    data_dir = root / "intel"
    production_data = Path(production.data_dir)
    production_db = Path(production.db_path)
    target_db = data_dir / "intel.sqlite"
    for label, candidate in (
        ("沙箱根目录", root),
        ("沙箱 data 目录", data_dir),
        ("沙箱目标库", target_db),
    ):
        if candidate.exists() and is_link_like(candidate):
            raise SandboxIsolationError(
                f"{label} 是符号链接/联接点，身份不明，拒绝使用: {candidate}"
            )
    if is_same_or_descendant(data_dir, production_data) or is_same_or_descendant(
        production_data, data_dir
    ):
        raise SandboxIsolationError(
            "沙箱 data 目录与生产 data 目录重叠（父子/别名），拒绝使用: "
            f"sandbox={data_dir} production={production_data}"
        )
    if is_same_or_descendant(data_dir, production_db) or is_same_or_descendant(
        production_db, data_dir
    ):
        raise SandboxIsolationError(
            "沙箱 data 目录与生产库路径重叠，拒绝使用: "
            f"sandbox={data_dir} production_db={production_db}"
        )
    if (
        data_dir.exists()
        and production_data.exists()
        and os.path.samefile(data_dir, production_data)
    ):
        raise SandboxIsolationError(
            f"沙箱 data 目录与生产 data 目录是同一目录，拒绝使用: {data_dir}"
        )
    if target_db.exists() and production_db.exists() and os.path.samefile(target_db, production_db):
        raise SandboxIsolationError(f"沙箱目标库与生产库是同一文件，拒绝使用: {target_db}")
    if root.exists():
        raise SandboxIsolationError(
            f"沙箱 run 目录已存在，拒绝复用或清理未知库（每次回补必须独占新目录）: {root}"
        )
    return data_dir


def build_sandbox_config(
    production: Any,
    sandbox_root: Path,
    *,
    cache_files: tuple[str, ...] = HISTORICAL_SANDBOX_CACHE_FILES,
) -> Any:
    """复制生产库到独占新沙箱并返回指向沙箱的 cfg（生产 data_dir 只读）。

    ``cache_files`` 是随沙箱带出的只读缓存白名单（生产 ``bc_pools`` 下的 PIT 缓存），
    默认与历史行为一致；缺失只降级不伪造，不因缺缓存拒绝回补。
    """
    data_dir = assert_isolated_sandbox(production, sandbox_root)
    source_db = Path(production.db_path)
    if not source_db.is_file():
        raise SandboxIsolationError(f"生产 intel 库不存在: {source_db}")
    try:
        data_dir.mkdir(parents=True, exist_ok=False)
    except FileExistsError as exc:
        raise SandboxIsolationError(f"沙箱 run 目录被并发占用，拒绝复用: {data_dir}") from exc
    (data_dir / "bc_pools").mkdir()
    (data_dir / "st_pools").mkdir()
    (data_dir / "thermometer").mkdir()
    target_db = data_dir / "intel.sqlite"
    if (
        target_db.exists()
        or Path(str(target_db) + "-wal").exists()
        or Path(str(target_db) + "-shm").exists()
    ):
        raise SandboxIsolationError(f"沙箱目标库已存在，拒绝覆盖或清理: {target_db}")
    with (
        sqlite3.connect(f"{source_db.as_uri()}?mode=ro", uri=True) as src,
        sqlite3.connect(str(target_db)) as dst,
    ):
        src.backup(dst)
    for name in cache_files:
        origin = Path(production.bc_dir) / name
        if origin.is_file():
            shutil.copy2(origin, data_dir / "bc_pools" / name)
    return dataclasses.replace(production, data_dir=data_dir)


__all__ = [
    "HISTORICAL_SANDBOX_CACHE_FILES",
    "SandboxIsolationError",
    "assert_isolated_sandbox",
    "build_sandbox_config",
    "is_link_like",
    "is_same_or_descendant",
    "norm_path",
    "sandbox_run_dir",
]
