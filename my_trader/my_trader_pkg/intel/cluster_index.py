"""语义聚簇近邻检索的进程内质心矩阵（irm_full 盘后停摆根因修复，2026-12-05）。

现场（2026-12-01/03/04 生产日志 + intel.sqlite 只读统计）：
``IntelStore.find_nearest_cluster`` 旧实现对**每一篇**新文档执行
``SELECT cluster_id, centroid_json FROM clusters`` 全表读取，再逐行
``json.loads`` 384 维质心、Python 循环算余弦。簇表只增不减（2026-12-04 已
11,439 簇、单行质心 JSON 约 8KB），实测单次检索 1.9–2.3 秒；互动易全量批
一天新入库 1.5–2 万篇 ⇒ 仅近邻检索就要 8–12 小时，且随簇数逐日线性变慢
（批内总量 = 文档数 × 簇数）。2026-11-28 #11331 让计划任务能找到模型缓存
之后，聚簇第一次在 irm_full 里真正生效，批从此每天停在「模型加载完成」之后。

修法：质心只在批进程内解码一次，放进 numpy 矩阵；之后每篇文档一次
矩阵-向量乘（万级簇约 1 毫秒）。批内只增量读取新行（``rowid`` 递增），
其他进程提交了写入（``PRAGMA data_version`` 变化）时，按最小间隔全量重载，
防止别的批更新过的质心长期陈旧；间隔内的外部写入只做增量读取，不反复全量重载。

规模与内存（float64，384 维 ⇒ 每簇 3,072 字节）：
- 实测增长：2026-12-01～12-04 每天新增约 700–1,900 簇，12-04 共 11,439 簇
  （矩阵约 35MB）。按此增速约 3–8 周到 5 万簇。
- 5 万簇 ≈ 154MB，10 万簇 ≈ 307MB；矩阵按倍增扩容，峰值占用最多再翻一倍。
- 超过 ``CLUSTER_COUNT_WARN`` 记 warning：届时应裁决「只让近期活跃簇参与近邻」
  一类的规模上限（聚簇语义属产品裁决，本模块不擅自截断）。
- 每次全量载入的簇数与矩阵字节数经 ``load_stats()`` 进批 stats。

语义与旧实现逐项对齐：余弦口径、零范数行跳过；并列（差 ≤ ``_TIE_EPS`` = 1e-12）
时取矩阵行序第一个。行序：全量载入后与表的 rowid 序一致；本进程新建的簇按
创建先后追加在末尾，通常也等于 rowid 序，但严格一致要到下一次全量重载之后。
质心维度不一致或 JSON 损坏照旧抛异常，由调用方既有的「聚簇非预期失败」分支
告警并跳过该文档。

已知边界：
- 外层事务回滚：``create_cluster`` 写库后即登记矩阵，若外层事务随后回滚，矩阵里
  会留下库中不存在的「幽灵簇」。之后若有文档并入它，``add_doc_to_cluster`` 发现
  库内无此行会走建簇分支重新落库 ⇒ 自愈；下一次全量重载也会把它清掉。
- 删除/合并簇：当前没有任何代码删 clusters 行。将来若引入删除或合并，删除时
  必须同步清理本矩阵（或强制全量重载），否则近邻会命中已删除的簇。
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from typing import Any

import numpy as np

logger = logging.getLogger("intel.cluster_index")

#: 其他进程提交写入后，两次全量重载之间的最小间隔（秒）。
#: 全量重载一次约 2 秒（万级簇），间隔内只做 rowid 增量读取。
FULL_RELOAD_MIN_INTERVAL_S = 300.0

#: 簇数告警线：超过即记 warning（内存与单篇检索耗时线性增长，需裁决规模上限）。
CLUSTER_COUNT_WARN = 50_000

#: 余弦并列容差：差值在此以内视为并列，取矩阵行序第一个，与旧实现一致。
_TIE_EPS = 1e-12

#: 重载计时时钟（单调钟；模块级名供测试注入假时钟）。
_index_clock: Callable[[], float] = time.monotonic


class CentroidIndex:
    """clusters 表在本进程内的质心矩阵；行序见模块说明。"""

    def __init__(self, *, clock: Callable[[], float] | None = None) -> None:
        self._clock = clock if clock is not None else _index_clock
        self._ids: list[str] = []
        self._pos: dict[str, int] = {}
        self._mat: Any = np.zeros((0, 0), dtype=float)
        self._norms: Any = np.zeros(0, dtype=float)
        self._n = 0
        self._max_rowid = 0
        self._loaded = False
        self._data_version: int | None = None
        self._last_full_load = 0.0
        self._warned_size = False
        #: 观测计数：累计解码的质心行数 / 全量载入次数（排障与复杂度回归测试用）。
        self.rows_decoded = 0
        self.full_loads = 0

    def __len__(self) -> int:
        return self._n

    def load_stats(self) -> dict[str, Any]:
        """当前规模快照（进批 stats）：簇数、矩阵字节数、全量载入次数、累计解码行数。"""
        return {
            "clusters": self._n,
            "matrix_bytes": int(self._mat.nbytes + self._norms.nbytes),
            "full_loads": self.full_loads,
            "rows_decoded": self.rows_decoded,
        }

    # ---- 与库同步 ----
    def refresh(self, conn: Any) -> None:
        """首次全量载入；之后只读新行，外部写入后按最小间隔全量重载。"""
        version = int(conn.execute("PRAGMA data_version").fetchone()[0])
        if not self._loaded or (
            version != self._data_version
            and self._clock() - self._last_full_load >= FULL_RELOAD_MIN_INTERVAL_S
        ):
            self._reset()
            self._load_since(conn, 0)
            self._loaded = True
            self._data_version = version
            self._last_full_load = self._clock()
            self.full_loads += 1
            stats = self.load_stats()
            logger.info(
                "语义簇质心矩阵全量载入: %d 簇, %.1f MB (第 %d 次)",
                stats["clusters"],
                stats["matrix_bytes"] / 1e6,
                self.full_loads,
            )
            return
        self._load_since(conn, self._max_rowid)

    def _reset(self) -> None:
        self._ids = []
        self._pos = {}
        self._mat = np.zeros((0, 0), dtype=float)
        self._norms = np.zeros(0, dtype=float)
        self._n = 0
        self._max_rowid = 0

    def _load_since(self, conn: Any, rowid: int) -> None:
        # 逐行迭代游标：全量载入时不把万级 8KB 文本行一次性物化成列表。
        cursor = conn.execute(
            "SELECT rowid, cluster_id, centroid_json FROM clusters WHERE rowid > ? ORDER BY rowid",
            (rowid,),
        )
        for row in cursor:
            self.set_centroid(str(row[1]), json.loads(row[2]))
            self.rows_decoded += 1
            self._max_rowid = max(self._max_rowid, int(row[0]))

    # ---- 写入同步 ----
    def set_centroid(self, cluster_id: str, centroid: Any) -> None:
        """登记或覆盖一个簇的质心（载入、建簇、并簇写库后调用）。"""
        vec = np.asarray(centroid, dtype=float)
        if vec.ndim != 1:
            raise ValueError(f"簇 {cluster_id} 质心不是一维向量: shape={vec.shape}")
        if self._n == 0 and self._mat.shape[1] != vec.shape[0]:
            self._mat = np.zeros((16, vec.shape[0]), dtype=float)
            self._norms = np.zeros(16, dtype=float)
        if vec.shape[0] != self._mat.shape[1]:
            raise ValueError(
                f"簇 {cluster_id} 质心维度 {vec.shape[0]} 与已载入维度 {self._mat.shape[1]} 不一致"
            )
        index = self._pos.get(cluster_id)
        if index is None:
            if self._n == self._mat.shape[0]:
                grow = max(16, self._n)
                self._mat = np.vstack([self._mat, np.zeros((grow, self._mat.shape[1]))])
                self._norms = np.concatenate([self._norms, np.zeros(grow)])
            index = self._n
            self._n += 1
            self._ids.append(cluster_id)
            self._pos[cluster_id] = index
            if self._n > CLUSTER_COUNT_WARN and not self._warned_size:
                self._warned_size = True
                logger.warning(
                    "语义簇数 %d 超过告警线 %d (质心矩阵约 %.0f MB, 单篇检索随簇数线性变慢): "
                    "需裁决近邻检索的规模上限",
                    self._n,
                    CLUSTER_COUNT_WARN,
                    (self._mat.nbytes + self._norms.nbytes) / 1e6,
                )
        self._mat[index] = vec
        self._norms[index] = float(np.linalg.norm(vec))

    # ---- 检索 ----
    def nearest(self, vec: Any) -> tuple[str, float] | None:
        """余弦最近簇；无簇或全部零范数返回 None。"""
        if self._n == 0:
            return None
        v = np.asarray(vec, dtype=float)
        if v.shape != (self._mat.shape[1],):
            raise ValueError(f"查询向量维度 {v.shape} 与簇质心维度 {self._mat.shape[1]} 不一致")
        denom = self._norms[: self._n] * float(np.linalg.norm(v))
        valid = denom != 0
        if not bool(valid.any()):
            return None
        dots = self._mat[: self._n] @ v
        sims = np.where(valid, dots / np.where(valid, denom, 1.0), -np.inf)
        # 矩阵乘按行分块累加，相同质心的点积可能差 1 个末位；并列容差内取行序第一个
        best = int(np.flatnonzero(sims >= sims.max() - _TIE_EPS)[0])
        return self._ids[best], float(sims[best])


__all__ = ["CLUSTER_COUNT_WARN", "FULL_RELOAD_MIN_INTERVAL_S", "CentroidIndex"]
