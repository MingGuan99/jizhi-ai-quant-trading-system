"""因子发布唯一读面：active 指针绑定不可变清单及其日期对象。

生成失败只留下不可达候选；消费者固定一次解析结果后读整个逻辑请求。
旧平铺格式只允许停写窗口内显式转换，运行期不做兼容读取。
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from collections.abc import Callable
from typing import Any, Iterator, TypeVar
from uuid import uuid4

import pandas as pd

from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_parquet
from my_trader_pkg.common.audit import exclusive_file_lock

SIGNAL_COLUMNS = ["instrument_id", "score", "score_raw", "rank", "score_norm", "industry"]


_T = TypeVar("_T")


@dataclass(frozen=True)
class _MissingPointer:
    """OS 已报告缺失；保留原异常，是否属于业务空态仍由消费方核实。"""

    error: FileNotFoundError


def _pointer_io(operation: Callable[[], _T]) -> _T | _MissingPointer:
    """只物化预期缺失；权限、格式及其他真实 I/O 故障不在这里降级。"""
    try:
        return operation()
    except FileNotFoundError as exc:
        return _MissingPointer(exc)


# 指针经 tmp+os.replace 原子切换；Windows 上读者与替换窗重叠会拿到瞬时
# 共享冲突（PermissionError），与真实 ACL 故障同形。重读一次以区分两者，
# 仍失败则按原语义上抛（2026-10-17 24h 审计：5s 压测 9529 次碰撞实证）。
_POINTER_SHARING_RETRY_S = 0.05


def _read_pointer_bytes(pointer_path: Path) -> bytes:
    for attempt in range(2):
        try:
            return pointer_path.read_bytes()
        except PermissionError:
            if attempt == 0:
                time.sleep(_POINTER_SHARING_RETRY_S)
                continue
            raise
    raise AssertionError("指针共享冲突重试循环未返回")


def _name(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value) or value == "active":
        raise ValueError(f"非法因子或提交身份: {value!r}")
    return value


def _day(value: str | pd.Timestamp) -> str:
    return pd.Timestamp(value).strftime("%Y-%m-%d")


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@contextmanager
def factor_publication_lock(root: Path, factor_id: str) -> Iterator[None]:
    """仅同因子互斥，竞争即时抛 OSError；锁文件不删除，由 OS 释放锁。"""
    locks = root / ".publish-locks"
    locks.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(locks / f"{_name(factor_id)}.lock", blocking=False):
        yield


@dataclass(frozen=True)
class FactorCommit:
    root: Path
    factor_id: str
    commit_id: str
    manifest_sha256: str
    metadata: dict[str, Any]

    def object_path(self, trade_date: str | pd.Timestamp) -> Path | None:
        day = _day(trade_date)
        entry = self.metadata["objects"].get(day)
        if entry is None:
            return None
        return self.root / self.factor_id / "commits" / _name(entry["owner"]) / f"{day}.parquet"

    def read(self, trade_date: str | pd.Timestamp) -> pd.DataFrame:
        day = _day(trade_date)
        entry = self.metadata["objects"].get(day)
        if entry is None:
            return pd.DataFrame(columns=SIGNAL_COLUMNS)
        path = self.object_path(day)
        if path is None:
            raise ValueError(f"因子提交日期未声明: {day}")
        # 同一份字节既验摘要又解析，避免 hash→重开文件的交错。
        data = path.read_bytes()
        if _digest(data) != entry["sha256"]:
            raise ValueError(f"因子提交对象摘要不符: {path}")
        frame = pd.read_parquet(io.BytesIO(data))
        if (
            len(frame) != entry["n_rows"]
            or "instrument_id" not in frame
            or not {"score", "score_norm", "rank"}.intersection(frame.columns)
        ):
            raise ValueError(f"因子提交对象结构不符: {path}")
        frame.attrs["factor_commit_id"] = self.commit_id
        frame.attrs["factor_manifest_sha256"] = self.manifest_sha256
        return frame


def resolve_factor_commit(root: str | Path, factor_id: str) -> FactorCommit | None:
    """只解析一次可变指针；未发布与已声明提交损坏严格区分。"""
    root = Path(root)
    factor_id = _name(factor_id)
    pointer_path = root / "active" / f"{factor_id}.json"
    pointer_data = _pointer_io(lambda: _read_pointer_bytes(pointer_path))
    if isinstance(pointer_data, _MissingPointer):
        try:
            pointer_path.stat()
        except FileNotFoundError:
            pointer_missing = True
        else:
            pointer_missing = False
        if not pointer_missing:
            raise pointer_data.error
        # 撤销发布后留存的 commits 不是活权威；旧格式不能静默当无信号。
        home = root / factor_id
        if not (home / "commits").exists() and (
            (home / "metadata.json").exists() or any(home.glob("*.parquet"))
        ):
            raise ValueError(f"旧因子信号须停写后转换: {home}") from None
        return None
    pointer = json.loads(pointer_data)
    if pointer.get("schema") != 1:
        raise ValueError(f"旧格式或非法因子发布指针: {pointer_path}")
    commit_id = _name(pointer["commit_id"])
    manifest_path = root / factor_id / "commits" / commit_id / "metadata.json"
    data = manifest_path.read_bytes()
    digest = _digest(data)
    if digest != pointer["manifest_sha256"]:
        raise ValueError(f"因子提交清单摘要不符: {manifest_path}")
    meta = json.loads(data)
    if (
        meta["schema"] != 1
        or meta["commit_id"] != commit_id
        or meta["factor_id"] != factor_id
        or meta["dates"] != sorted(meta["objects"])
        or meta["n_dates"] != len(meta["objects"])
        or not meta["objects"]
    ):
        raise ValueError(f"因子提交清单合同不符: {manifest_path}")
    for day, entry in meta["objects"].items():
        if _day(day) != day or entry["n_rows"] < 0:
            raise ValueError(f"因子日期对象非法: {day}")
        _name(entry["owner"])
    return FactorCommit(root, factor_id, commit_id, digest, meta)


def new_factor_candidate(root: Path, factor_id: str) -> tuple[str, Path]:
    commit_id = uuid4().hex
    candidate = root / _name(factor_id) / "commits" / commit_id
    candidate.mkdir(parents=True, exist_ok=False)
    return commit_id, candidate


def commit_factor_candidate(
    root: Path,
    factor_id: str,
    commit_id: str,
    metadata: dict[str, Any],
    objects: dict[str, dict[str, Any]],
) -> FactorCommit:
    """调用方持有同因子锁；完整读回校验后仅一次替换 active 指针。"""
    metadata = dict(
        metadata,
        schema=1,
        commit_id=commit_id,
        objects=objects,
        dates=sorted(objects),
        n_dates=len(objects),
    )
    if not objects:
        raise ValueError("零有效日期不得提交")
    metadata["n_instruments_avg"] = sum(o["n_rows"] for o in objects.values()) / len(objects)
    candidate = root / factor_id / "commits" / commit_id
    manifest_path = candidate / "metadata.json"
    atomic_write_json(manifest_path, metadata, durable=True, overwrite=False)
    data = manifest_path.read_bytes()
    # 校验实际写入清单和每个对象，包括显式保留的历史对象。
    actual = json.loads(data)
    if actual != metadata:
        raise ValueError("因子候选清单读回不一致")
    snapshot = FactorCommit(root, factor_id, commit_id, _digest(data), actual)
    for day in actual["dates"]:
        snapshot.read(day)
    atomic_write_json(
        root / "active" / f"{factor_id}.json",
        {
            "schema": 1,
            "commit_id": commit_id,
            "manifest_sha256": snapshot.manifest_sha256,
        },
        durable=True,
    )
    return snapshot


def describe_factor_object(path: Path, owner: str, n_rows: int) -> dict[str, Any]:
    return {"owner": owner, "sha256": _digest(path.read_bytes()), "n_rows": n_rows}


def deactivate_factor_signal(root: str | Path, factor_id: str) -> bool:
    root = Path(root)
    with factor_publication_lock(root, factor_id):
        path = root / "active" / f"{factor_id}.json"
        removal = _pointer_io(path.unlink)
        # unlink 成功返回 None；明确的缺失结果表示本次没有撤下活指针。
        return removal is None


def convert_flat_factor_signal(
    root: str | Path,
    factor_id: str,
    dates: list[str],
) -> FactorCommit:
    """仅停写、排空全部旧消费者后执行一次；日期须人工显式声明，不扫残留。"""
    root = Path(root)
    with factor_publication_lock(root, factor_id):
        pointer = json.loads((root / "active" / f"{factor_id}.json").read_bytes())
        if pointer.get("schema") == 1:
            raise ValueError("因子信号已经转换，拒绝重复转换")
        days = [_day(d) for d in dates]
        if not days or len(set(days)) != len(days):
            raise ValueError("转换必须声明非空且不重复的日期集合")
        metadata = json.loads((root / factor_id / "metadata.json").read_bytes())
        if metadata["factor_id"] != factor_id:
            raise ValueError("旧元数据因子身份不符")
        commit_id, candidate = new_factor_candidate(root, factor_id)
        objects = {}
        for day in days:
            frame = pd.read_parquet(root / factor_id / f"{day}.parquet")
            target = candidate / f"{day}.parquet"
            atomic_write_parquet(
                target, frame, durable=True, writer=lambda t, p: t.to_parquet(p, index=False)
            )
            objects[day] = describe_factor_object(target, commit_id, len(frame))
        metadata.update(
            conversion="flat-to-commit-v1",
            generated_dates=days,
            retained_dates=[],
            withdrawn_dates=[],
            parent_commit_id=None,
        )
        return commit_factor_candidate(root, factor_id, commit_id, metadata, objects)
