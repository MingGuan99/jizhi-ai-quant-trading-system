"""bc 泳道同日重跑产物归档（C1 快照不可变精神）—— ``bc_validate`` / ``bc_review`` 共用。

原两处各写一份「指纹比较 + ``bt_versions/<stem>__rNNN.json`` 独占认领 + 失败拒绝替换」
逻辑（2026-12-02 审计 P2-6 修复），本模块是**唯一实现**。调用方只传产物路径、待写文档
与可注入 writer（测试替换 ``atomic_write_file`` 以模拟归档失败）。
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_file

logger = logging.getLogger("intel.bc.version_archive")

#: 归档目录（泳道目录子目录：``bc_validate_*``/``bc_review_*`` 非递归读取不触及归档）。
ARCHIVE_DIR_NAME = "bt_versions"
#: 归档槽标记与序号宽度（与 C1-b 收盘扫描同形：``<stem>__rNNN.json``）。
ARCHIVE_MARK = "__r"
#: 独占建名冲突时的重选上限（不复用/不覆盖既有槽）。
ARCHIVE_CLAIM_ATTEMPTS = 16
#: 幂等判据剔除的运行期字段：同输入连跑只有它变化；未知字段按「不同」处理（只会多归档）。
RUNTIME_FIELDS: tuple[str, ...] = ("generated_at",)


class VersionArchiveError(RuntimeError):
    """旧版产物归档失败；调用方应据此**拒绝替换**当前产物并显式失败。"""


def archive_dir_for(bc_dir: Any) -> Path:
    """bc 泳道版本归档目录（``<bc_dir>/bt_versions``）。"""
    return Path(bc_dir) / ARCHIVE_DIR_NAME


def _fingerprint(document: Any, runtime_fields: tuple[str, ...]) -> str | None:
    """去掉运行期字段后的规范化 JSON；非对象/不可序列化 → ``None``（按不同版本处理）。"""
    if not isinstance(document, dict):
        return None
    fingerprint: str | None = None
    try:
        doc = json.loads(json.dumps(document, ensure_ascii=False, allow_nan=False))
        for key in runtime_fields:
            doc.pop(key, None)
        fingerprint = json.dumps(doc, ensure_ascii=False, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError, OverflowError):
        # 不可序列化即「无法判定同一结论」：None 哨兵由下方统一返回。
        fingerprint = None
    return fingerprint


def same_content(
    previous: bytes, document: dict[str, Any], *, runtime_fields: tuple[str, ...] = RUNTIME_FIELDS
) -> bool:
    """旧版字节与新版是否同一结论（幂等重跑不归档）；旧版不可解析 → 按不同处理。"""
    old: str | None = None
    try:
        old = _fingerprint(json.loads(previous), runtime_fields)
    except (TypeError, ValueError, OverflowError):
        # 旧版不可解析 = 无法证明同一结论，按不同版本处理（下方 None 判据）。
        old = None
    return old is not None and old == _fingerprint(document, runtime_fields)


def claim_archive(
    *,
    bc_dir: Any,
    path: Path,
    writer: Callable[..., Any] = atomic_write_file,
    attempts: int = ARCHIVE_CLAIM_ATTEMPTS,
) -> Path:
    """把 ``path`` 当前字节以独占认领方式归档进下一个 ``__rNNN`` 槽（不可覆盖）。"""
    archive_dir = archive_dir_for(bc_dir)
    try:
        archive_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise VersionArchiveError(f"归档目录不可用：{archive_dir}") from exc
    previous = path.read_bytes()
    seq = len(list(archive_dir.glob(f"{path.stem}{ARCHIVE_MARK}*.json"))) + 1
    last: Path | None = None
    for _ in range(attempts):
        slot = archive_dir / f"{path.stem}{ARCHIVE_MARK}{seq:03d}.json"
        last = slot
        try:
            writer(slot, lambda tmp: tmp.write_bytes(previous), overwrite=False)
        except FileExistsError:
            logger.warning("归档槽被并发写者抢先占用, 换下一个序号: %s", slot)
            seq += 1
            continue
        except OSError as exc:
            raise VersionArchiveError(f"旧版产物归档失败, 拒绝替换: {slot}") from exc
        logger.info("同日重跑前已归档旧版产物: %s → %s", path, slot)
        return slot
    raise VersionArchiveError(f"归档槽连续 {attempts} 次被占用: {path.stem}（{last}）")


def archive_if_changed(
    *,
    bc_dir: Any,
    path: Path,
    document: dict[str, Any],
    runtime_fields: tuple[str, ...] = RUNTIME_FIELDS,
    writer: Callable[..., Any] = atomic_write_file,
) -> Path | None:
    """写盘前归档旧版：目标不存在/内容相同不归档；不可读或归档失败 → 显式异常。"""
    previous: bytes | None = None
    try:
        previous = path.read_bytes()
    except FileNotFoundError:
        logger.debug("产物尚未发布, 无旧版可归档: %s", path)
    except OSError as exc:
        raise VersionArchiveError(f"旧版产物不可读, 拒绝替换: {path}") from exc
    # 首跑（previous 仍为 None）不归档；统一在 handler 外返回 None。
    if previous is None:
        return None
    if same_content(previous, document, runtime_fields=runtime_fields):
        logger.debug("产物结论未变（幂等重跑）, 不归档: %s", path)
        return None
    return claim_archive(bc_dir=bc_dir, path=path, writer=writer)
