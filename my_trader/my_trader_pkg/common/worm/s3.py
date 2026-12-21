"""S3 Object Lock WORM 后端 — 记录级 batch flush (Sprint 2-B 落地, 现为 stub).

Sprint 1-B 仅给出抽象与最小占位实现; 实际的 S3 PUT + Object Lock 配置已经
在 ``python/audit_worm_uploader.py:_S3WormBackend`` 实现 (文件级, 按日整体
推送). Sprint 2-B 会把本 stub 改造为"记录级 batch flush":

- 累积一定条数 / 时间窗后, 把 :class:`common.worm.local.LocalWORMStore` 的
  增量记录序列化打包成 .jsonl.gz 推到 S3 Object Lock (COMPLIANCE 模式),
  对象 key 形如 ``audit/huaxin/ai_decision_worm_<batch_id>.jsonl.gz``.
- 维护本地与 S3 间的同步指针, 已推送的记录通过 verifier 比对.

R1 守卫
-------
本 stub 仅 stdlib + 引用 ``common.worm.store.WORMRecord``, 不 import 任何
HFT / AI 业务模块, 也不 import ``boto3`` (真正实现挪到 Sprint 2-B 时再加).
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

from my_trader_pkg.common.worm.store import WORMRecord


class S3WORMStore:
    """记录级 S3 Object Lock WORM 占位实现.

    Sprint 1-B 阶段任何方法调用都抛 :class:`NotImplementedError`, 防止上层
    误以为已经接入云端审计而绕过本地链验签.
    """

    _SENTINEL_MSG = (
        "S3WORMStore 为 Sprint 2-B 占位; 当前请用 LocalWORMStore + "
        "audit_worm_uploader.py (文件级日推) 组合"
    )

    def __init__(self, *, bucket: str = "", object_prefix: str = "audit/huaxin/") -> None:
        self.bucket = bucket
        self.object_prefix = object_prefix.rstrip("/") + "/"

    @property
    def path(self) -> Path:
        raise NotImplementedError(self._SENTINEL_MSG)

    def append(self, payload: dict[str, Any]) -> WORMRecord:
        raise NotImplementedError(self._SENTINEL_MSG)

    def iter_records(self) -> Iterator[WORMRecord]:
        raise NotImplementedError(self._SENTINEL_MSG)

    def latest_seq(self) -> int:
        raise NotImplementedError(self._SENTINEL_MSG)


__all__ = ["S3WORMStore"]
