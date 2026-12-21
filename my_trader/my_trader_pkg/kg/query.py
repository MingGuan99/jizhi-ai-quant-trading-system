"""KGQuery — 图谱高阶查询接口 (Phase 4 S4.5, 2026-05-15)."""

from __future__ import annotations

import collections

from .store import KGStore


class KGQuery:
    """图谱常见查询封装. 全部基于 :class:`KGStore` 的索引, 不直接持图.

    Examples
    --------
    ::

        q = KGQuery(store)
        # 一跳邻居
        neigh = q.neighbors("600000.SH", max_hop=1)
        # 实体之间最短路径
        path = q.shortest_path("600000.SH", "001979.SZ")  # 招商 → 招商蛇口
    """

    def __init__(self, store: KGStore) -> None:
        self._store = store

    # ──────────────────────────────────────────────────────────────
    # 邻居 / 一跳查询
    # ──────────────────────────────────────────────────────────────

    def neighbors(
        self,
        entity_id: str,
        *,
        max_hop: int = 1,
        predicates: list[str] | None = None,
        directed: bool = False,
        limit: int = 20,
    ) -> list[tuple[str, int]]:
        """BFS 多跳邻居. 返回 ``[(neighbor_id, distance), ...]``.

        Parameters
        ----------
        entity_id : str
        max_hop : int
            最大跳数, 默认 1.
        predicates : list[str], optional
            限定谓词集合; ``None`` 不限.
        directed : bool
            ``True`` 仅走出边; ``False`` (默认) 出边 + 入边 (无向遍历).
        limit : int
            H-206 修复：结果上限（默认 20）——高扇出实体（如一级行业）的无向
            多跳可扩散至全图，数千条实体 ID 灌入 LLM 上下文；截断防爆量。
        """
        return self.neighbors_with_meta(
            entity_id,
            max_hop=max_hop,
            predicates=predicates,
            directed=directed,
            limit=limit,
        )[0]

    def neighbors_with_meta(
        self,
        entity_id: str,
        *,
        max_hop: int = 1,
        predicates: list[str] | None = None,
        directed: bool = False,
        limit: int = 20,
    ) -> tuple[list[tuple[str, int]], bool]:
        """``neighbors`` 的元信息版（H-206 审计补漏，2026-08-17）。

        返回 ``(pairs, truncated)``：默认 limit=20 此前对所有未适配调用方静默
        截断（REST/CLI/AI 工具三入口都不传 limit、返回值无截断标志——行业节点
        一跳几百成分股只见 20 个且无从得知）。调用方应透传 limit 并把 truncated
        报给前端/LLM。注：结果数恰好等于 limit 时 truncated 也为 True（早停
        无法区分「还有更多」与「恰好填满」，宁可多报）。
        """
        max_hop = max(0, max_hop)
        limit = max(1, int(limit))
        if max_hop == 0:
            return [], False
        seen = {entity_id}
        out: list[tuple[str, int]] = []
        q: collections.deque[tuple[str, int]] = collections.deque()
        q.append((entity_id, 0))
        pred_filter = set(predicates) if predicates else None
        while q:
            cur, dist = q.popleft()
            if dist >= max_hop:
                continue
            edges: list[tuple[str, str]] = []
            # 出边
            for p, o in self._store.out_edges(cur):
                edges.append((p, o))
            if not directed:
                for s, p in self._store.in_edges(cur):
                    edges.append((p, s))
            for p, target in edges:
                if pred_filter and p not in pred_filter:
                    continue
                if target in seen:
                    continue
                seen.add(target)
                out.append((target, dist + 1))
                q.append((target, dist + 1))
                if len(out) >= limit:
                    return out, True
        return out, False

    # ──────────────────────────────────────────────────────────────
    # 最短路径
    # ──────────────────────────────────────────────────────────────

    def shortest_path(
        self,
        src: str,
        dst: str,
        *,
        max_hop: int = 6,
        directed: bool = False,
    ) -> list[str]:
        """BFS 无权最短路径. 返回 ``[src, ..., dst]`` (含端点) 或 ``[]``."""
        if src == dst:
            return [src]
        max_hop = max(1, max_hop)
        parents: dict[str, str | None] = {src: None}
        q: collections.deque[tuple[str, int]] = collections.deque()
        q.append((src, 0))
        while q:
            cur, dist = q.popleft()
            if dist >= max_hop:
                continue
            adj: set[str] = set()
            for _, target in self._store.out_edges(cur):
                adj.add(target)
            if not directed:
                for source, _ in self._store.in_edges(cur):
                    adj.add(source)
            for nxt in adj:
                if nxt in parents:
                    continue
                parents[nxt] = cur
                if nxt == dst:
                    return self._reconstruct_path(parents, dst)
                q.append((nxt, dist + 1))
        return []

    @staticmethod
    def _reconstruct_path(
        parents: dict[str, str | None],
        dst: str,
    ) -> list[str]:
        path: list[str] = []
        cur: str | None = dst
        while cur is not None:
            path.append(cur)
            cur = parents.get(cur)
        return list(reversed(path))

    # ──────────────────────────────────────────────────────────────
    # 按 predicate 找
    # ──────────────────────────────────────────────────────────────

    def find_by_predicate(self, subject: str, predicate: str) -> list[str]:
        """``state[subject ?predicate ?object]`` — 列出所有 object."""
        return [o for p, o in self._store.out_edges(subject) if p == predicate]

    def find_by_predicate_reverse(self, object_id: str, predicate: str) -> list[str]:
        """``state[?subject ?predicate object_id]`` — 列出所有 subject."""
        return [s for s, p in self._store.in_edges(object_id) if p == predicate]

    # ──────────────────────────────────────────────────────────────
    # Companies 所在行业树
    # ──────────────────────────────────────────────────────────────

    def industry_ancestors(self, industry_id: str, *, max_hop: int = 6) -> list[str]:
        """从一个 industry 沿 ``parent_industry`` 上溯, 含起始节点."""
        from .types import PRED_PARENT_INDUSTRY

        out = [industry_id]
        cur = industry_id
        for _ in range(max_hop):
            parents = self.find_by_predicate(cur, PRED_PARENT_INDUSTRY)
            if not parents:
                break
            # 单一父行业 (rough);若多个取第一个
            cur = parents[0]
            if cur in out:
                break
            out.append(cur)
        return out


__all__ = ["KGQuery"]
