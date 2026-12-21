"""KGStore — 内存图存储 + JSON 持久化 (Phase 4 S4.5, 2026-05-15).

存储结构
========
- ``entities: dict[str, KGEntity]`` ——  by entity_id
- ``triples: dict[tuple, KGTriple]`` —— by (s, p, o) 去重
- ``out_index: dict[str, set[tuple]]`` —— ``s -> {(p, o), ...}``  (出边索引)
- ``in_index : dict[str, set[tuple]]`` —— ``o -> {(s, p), ...}``  (入边索引)

线程安全 + mtime hot-reload + 损坏文件回退缓存 (与 ab_live registry 同模式).
"""

from __future__ import annotations

import json
import logging
import os
import threading
from collections import defaultdict
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import replace_with_transient_retry

from .types import EntityType, KGEntity, KGTriple

logger = logging.getLogger("hx.kg.store")

_VERSION = 1


def _resolve_default_path() -> Path:
    explicit = os.environ.get("MT_KG_STORE_PATH", "").strip()
    if explicit:
        return Path(explicit)
    data_dir = os.environ.get("MT_STRATEGY_DATA_DIR", "").strip()
    if data_dir:
        return Path(data_dir) / "kg_store.json"
    return Path(__file__).resolve().parents[2] / "data" / "kg_store.json"


class KGStore:
    """In-memory KG + 可选 JSON 持久化."""

    def __init__(
        self,
        path: str | Path | None = None,
        *,
        autosave: bool = True,
    ) -> None:
        self._path = Path(path) if path is not None else _resolve_default_path()
        self._autosave = autosave
        self._batch_depth = 0
        self._lock = threading.RLock()
        self._entities: dict[str, KGEntity] = {}
        self._triples: dict[tuple[str, str, str], KGTriple] = {}
        self._out_index: dict[str, set[tuple[str, str]]] = defaultdict(set)
        self._in_index: dict[str, set[tuple[str, str]]] = defaultdict(set)
        self._mtime: float = 0.0
        self._size: int = 0
        # R3-05 修复 (2026-09-13, 三轮审计 S1): 上次加载是否失败。失败时内存态
        # 不是盘面真相(空图或陈旧缓存), 而签名已被回写为盘面值 → _maybe_reload
        # 永不重读。该状态位用于两处: ① _maybe_reload 强制重试; ② _write_atomic
        # 拒绝全量回写 —— 否则一次写就把盘面真实数据覆盖为空图, 不可逆。
        self._load_failed = False
        self._load_sig_logged: tuple[float, int] | None = None  # 债-57
        self._load()

    @property
    def path(self) -> Path:
        return self._path

    def _stat_mtime(self) -> float:
        try:
            return self._path.stat().st_mtime
        except OSError:
            return 0.0

    def _stat(self) -> tuple[float, int] | None:
        """(mtime, size) 双签名 —— 2026-08-28 L3 B9-K7 时序型红: 全量轮高负载下
        他进程写盘与本进程 stat 可能落在同一 mtime 刻度, 浮点相等门漏 reload;
        size 与内容强相关, 双签名任一变化即判外部变更."""
        try:
            st = self._path.stat()
            return st.st_mtime, st.st_size
        except OSError:
            return None

    def _load(self) -> None:
        with self._lock:
            # 债-57 (二轮审计复核): 同签名日志节流(重读照做, 刷屏只一次)。
            # PR #5474 初版只读不写 _load_sig_logged(恒 None) → _same_sig 恒
            # False → 节流从不生效(假修)。修复: 各失败日志点落记当前签名,
            # 成功加载清零 —— 同一 (mtime,size) 的重复失败自第二轮起降 debug。
            _st_sig = self._stat()
            _same_sig = (
                _st_sig
                and (_st_sig[0], _st_sig[1]) == (self._mtime, self._size)
                and self._load_sig_logged == (_st_sig[0], _st_sig[1])
            )
            if not self._path.exists():
                self._reset_inner()
                self._mtime = 0.0
                self._size = 0
                # 盘面无文件 ⇒ 空图即真相, 允许后续写入 (清除失败位)
                self._load_failed = False
                return
            # R2-B9 (KG-F2): 签名先回写 —— 损坏文件早退原不更新 mtime/size,
            # _maybe_reload 每次操作都判「外部变更」重读重解析 (MB 级图 = 日志洪水)
            # R2-B9 (KG-F1): 捕获面补 ValueError (UnicodeDecodeError 是其子类,
            # 非 UTF-8 损坏原直接炸 __init__)
            st = self._stat()
            self._mtime = st[0] if st else 0.0
            self._size = st[1] if st else 0
            try:
                raw = self._path.read_text(encoding="utf-8")
                data = json.loads(raw) if raw.strip() else {}
            except (OSError, ValueError):
                # R3-05: 置失败位 —— 内存态(陈旧缓存/空图)不是盘面真相, 且签名已在
                # 上方回写为盘面值; 不置位则 _maybe_reload 永不重读, 下一次写把整库
                # 覆盖为空 (不可逆)。置位后 _maybe_reload 会重试、写路径 fail-closed。
                self._load_failed = True
                if _same_sig:
                    logger.debug("kg store 读取失败(同签名已留痕): %s", self._path)
                else:
                    logger.exception("kg store 读取失败, 保留上次缓存: %s", self._path)
                self._load_sig_logged = _st_sig  # 债-57: 落记签名, 下轮同签名降 debug
                return
            if not isinstance(data, dict):
                # R3-05 同型点: 顶层非 dict (合法 JSON 但形状损坏) 同样留下
                # 「空图 + 签名=盘面」, 与上一分支同险, 一并置失败位。
                self._load_failed = True
                self._reset_inner()
                st = self._stat()
                self._mtime = st[0] if st else 0.0
                self._size = st[1] if st else 0
                return
            self._reset_inner()
            _skipped_invalid = 0
            for raw_e in data.get("entities") or []:
                if isinstance(raw_e, dict):
                    try:
                        e = KGEntity.from_dict(raw_e)
                        self._entities[e.entity_id] = e
                    except (ValueError, KeyError) as exc:
                        # 债-31 (2026-09-14): 记录级损坏 ≠ 可静默剪枝 —— 旧实现
                        # warning 后继续, 下次全量回写把被丢弃记录永久删盘面
                        # (R3-05 只防整库读失败, 未覆盖记录级)。置失败位:
                        # 回写 fail-closed, 由运维修复坏记录, 而非静默毁数。
                        if _same_sig:
                            logger.debug("kg store 跳过非法 entity(同签名已留痕): %s", exc)
                        else:
                            logger.warning("kg store 跳过非法 entity: %s", exc)
                        _skipped_invalid += 1
                else:
                    # KG-A-05 (2026-09-30 首审): 非 dict 记录 = 记录级损坏 (债-31
                    # 同立场) —— 旧实现静默跳过 (无日志/无计数/不置位), 整面非
                    # dict 记录会被下次全量回写静默清空。计数+置位, 与解析失败
                    # 同处理。
                    if _same_sig:
                        logger.debug("kg store 跳过非 dict entity 记录(同签名已留痕): %r", raw_e)
                    else:
                        logger.warning("kg store 跳过非 dict entity 记录: %r", raw_e)
                    _skipped_invalid += 1
            for raw_t in data.get("triples") or []:
                if isinstance(raw_t, dict):
                    try:
                        t = KGTriple.from_dict(raw_t)
                        self._add_triple_locked(t)
                    except (ValueError, KeyError) as exc:
                        if _same_sig:
                            logger.debug("kg store 跳过非法 triple(同签名已留痕): %s", exc)
                        else:
                            logger.warning("kg store 跳过非法 triple: %s", exc)
                        _skipped_invalid += 1
                else:
                    # KG-A-05: 同上, 非 dict triple 记录计数+置位
                    if _same_sig:
                        logger.debug("kg store 跳过非 dict triple 记录(同签名已留痕): %r", raw_t)
                    else:
                        logger.warning("kg store 跳过非 dict triple 记录: %r", raw_t)
                    _skipped_invalid += 1
            st = self._stat()
            self._mtime = st[0] if st else 0.0
            self._size = st[1] if st else 0
            # R3-05: 加载成功 → 内存态即盘面真相, 清除失败位 (允许写)
            self._load_failed = False
            # 债-31: 记录级损坏须**在清位之后**再置失败位 —— 否则被 141 行
            # 清除, 下次写仍把被剪枝记录永久删盘面。
            if _skipped_invalid:
                self._load_failed = True
                self._load_sig_logged = _st_sig  # 债-57: 剪枝留痕一次, 同签名重放降 debug
            else:
                self._load_sig_logged = None  # 债-57: 干净加载 → 节流史清零

    def _reset_inner(self) -> None:
        self._entities.clear()
        self._triples.clear()
        self._out_index.clear()
        self._in_index.clear()

    def _maybe_reload(self) -> None:
        # 2026-08-17 审计修复（H-205×H-213 组合缺陷）：batch 活跃期跳过写前
        # reload。_load 是 _reset_inner 覆盖式重建，批内 autosave=False 的未落盘
        # 数据会在他进程写盘触发 mtime 变化时被整批清空（CLI 长批次 ingest 与
        # Web Monitor 写端点并发时批内数据静默蒸发）。外部变更改为 batch 退出
        # 落盘前经 _merge_external_changes 合并（本进程写入优先，避免反向覆盖）。
        if self._batch_depth > 0:
            return
        if not self._path.exists():
            return
        st = self._stat()
        # R3-05: 上次加载失败时签名虽已等于盘面值 (KG-F2 的防重读风暴回写),
        # 也必须强制重试 —— 否则「读失败 → 签名=盘面 → 永不重读」自我锁定。
        # 债-57 (2026-09-14 二轮审计): R3-05 失败态强制重试语义保持(每次读操作
        # 重读, 自愈优先); 但坏记录修好前每轮都打全量 warning/exception →
        # R2-B9 KG-F2 日志洪水回归。日志节流: 同一(mtime,size)签名下各级日志
        # 只打一次(重读照做 —— 读放是故障态防御代价, 刷屏才是运维杀手)。
        if self._load_failed:
            self._load()
            return
        if st and (st[0], st[1]) != (self._mtime, self._size):
            self._load()

    def _merge_external_changes(self) -> None:
        """batch 退出落盘前，合并期间他进程的落盘变更（审计修复配套）。

        实体按 entity_id 以本进程（含批内新写）优先（setdefault），三元组取
        并集——batch 期跳过的 reload 在这里以不丢批内数据的方式补上；随后
        flush 写出合并结果。不做合并则 flush 整库覆盖，外部写入被静默抹掉。
        """
        if not self._path.exists():
            return
        st = self._stat()
        if not st or (st[0], st[1]) == (self._mtime, self._size):
            return
        try:
            raw = self._path.read_text(encoding="utf-8")
            data = json.loads(raw) if raw.strip() else {}
        except (OSError, json.JSONDecodeError):
            # 债-31: 合并读失败 ≠ 可静默覆盖 —— 旧实现「以本进程状态为准」后
            # batch 退出 flush 整库覆盖, 他进程新增数据静默蒸发。置失败位
            # fail-closed(与 R3-05 整库读失败同纪律)。
            logger.exception("kg store 外部变更合并读取失败: %s", self._path)
            self._load_failed = True
            return
        if not isinstance(data, dict):
            # KG-A-01 (2026-09-30 首审): 顶层非 dict —— 与 _load 的 R3-05 分支同险:
            # 外部写入形状损坏时以本进程内存 flush 整库覆盖, 坏库被"修复"的同时
            # 外部数据蒸发。置失败位 fail-closed, 与 _load 顶层非 dict 纪律一致。
            logger.warning("kg store 外部变更合并: 顶层非 dict, 置失败位拒覆盖: %s", self._path)
            self._load_failed = True
            return
        _merge_skipped = 0
        with self._lock:
            for raw_e in data.get("entities") or []:
                if isinstance(raw_e, dict):
                    try:
                        e = KGEntity.from_dict(raw_e)
                        self._entities.setdefault(e.entity_id, e)
                    except (ValueError, KeyError) as exc:
                        logger.warning("kg store 合并时跳过非法 entity: %s", exc)
                        _merge_skipped += 1
                else:
                    logger.warning("kg store 合并时跳过非 dict entity 记录: %r", raw_e)
                    _merge_skipped += 1
            for raw_t in data.get("triples") or []:
                if isinstance(raw_t, dict):
                    try:
                        t = KGTriple.from_dict(raw_t)
                        self._add_triple_locked(t)
                    except (ValueError, KeyError) as exc:
                        logger.warning("kg store 合并时跳过非法 triple: %s", exc)
                        _merge_skipped += 1
                else:
                    logger.warning("kg store 合并时跳过非 dict triple 记录: %r", raw_t)
                    _merge_skipped += 1
        if _merge_skipped:
            # KG-A-01: 记录级损坏 ≠ 可静默剪枝 (债-31 同族, merge 路径缺口) ——
            # 不置位则 batch 退出 flush 把坏记录永久删盘面。置位后 flush
            # fail-closed (RuntimeError), 由运维修复坏记录而非静默毁数。
            logger.warning(
                "kg store 外部变更合并跳过 %d 条非法记录, 置失败位拒全量回写", _merge_skipped
            )
            self._load_failed = True

    def flush(self) -> None:
        self._write_atomic()

    @contextmanager
    def batch(self: Any) -> Any:
        """批量写上下文：期间禁 autosave，退出时 flush 一次。

        修 O(N²) 全量写放大 —— 批量 upsert（如 ``ingest_universe`` 灌 5000+
        实体）若每次 upsert 都 ``_write_atomic`` 全量序列化整库写盘，总写量
        O(N²)；本上下文期内禁 autosave、仅退出时写一次，降为 O(N)。异常安全：
        ``finally`` 必恢复原 autosave 并 flush 已插入数据（中途异常也不丢）。
        嵌套安全：内层退出恢复为外层的 ``False`` 不提前写盘，最外层退出才落盘。
        """
        prev = self._autosave
        self._autosave = False
        self._batch_depth += 1
        try:
            yield self
        finally:
            self._batch_depth -= 1
            self._autosave = prev
            # 24h 审计补2 (2026-08-29): 嵌套 batch 内层退出不再提前落盘 ——
            # 兑现 docstring「内层退出不提前写盘, 最外层退出才落盘」承诺
            # (旧实现每层退出无条件 flush, 整库全量写放大且批未结束即见中间态)。
            if self._batch_depth == 0:
                # 审计修复：batch 期禁了写前 reload，落盘前合并外部变更
                # （本进程优先），再 flush——两个方向都不静默丢数据。
                self._merge_external_changes()
                self.flush()

    def _write_atomic(self) -> None:
        with suppress(OSError):
            self._path.parent.mkdir(parents=True, exist_ok=True)
        # B9-K2 (2026-08-28): 原实现固定 tmp 名且写盘/replace 在锁外 —— 多进程
        # 并发 flush 共用同一 tmp 交错写, 后写者 replace 半截内容丢写。tmp 掺
        # pid 防互踩; 写盘+replace 全程持锁。
        with self._lock:
            # R3-05 (2026-09-13, 三轮审计 S1): 上次加载失败 ⇒ 内存态不是盘面真相
            # (空图或陈旧缓存)。全量回写会把盘面真实数据覆盖为空/旧图, 且
            # os.replace 不可逆。此处 fail-closed 拒绝落盘, 让调用方 (upsert/flush)
            # 显式感知, 而非静默毁库。与 KG-F5「写盘失败上抛」同一fail-closed纪律。
            if self._load_failed:
                raise RuntimeError(
                    f"kg store 上次加载未成功, 拒绝全量回写以免覆盖盘面数据: {self._path}"
                )
            snap = {
                "version": _VERSION,
                "entities": [e.to_dict() for e in self._entities.values()],
                "triples": [t.to_dict() for t in self._triples.values()],
            }
            payload = json.dumps(snap, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
            tmp = self._path.with_name(f".{self._path.name}.{os.getpid()}.tmp")
            try:
                tmp.write_text(payload, encoding="utf-8")
                # WinError 5/32 瞬时占用（杀软/索引器/宿主）由权威原语有界重试；
                # 耗尽后仍原样上抛为下面的 RuntimeError，失败语义不变。
                replace_with_transient_retry(tmp, self._path)
                # 双签名(mtime, size)须整体回写 —— 只回写 mtime 会让本进程
                # 刚写的盘面与内存签名恒不等, 下次 _maybe_reload 误判外部
                # 变更, autosave 模式每次读写都多一次全量重读重解析
                # (24h 审计 2026-08-29)。
                st = self._stat()
                self._mtime = st[0] if st else 0.0
                self._size = st[1] if st else 0
            except OSError as exc:
                # R2-B9 (KG-F5): 上抛 —— 原仅日志吞掉, upsert/flush 照常返回
                # 成功, 「数据完全未落盘」对调用方零感知 (磁盘满/只读目录)
                try:
                    if tmp.exists():
                        tmp.unlink()
                except OSError:
                    logger.debug("写盘失败后临时文件清理失败按继续上抛: %r", tmp, exc_info=True)
                    pass
                raise RuntimeError(f"kg store 写盘失败 (数据未落盘): {self._path}") from exc

    # ──────────────────────────────────────────────────────────────
    # Entity CRUD
    # ──────────────────────────────────────────────────────────────

    def upsert_entity(self, entity: KGEntity) -> KGEntity:
        # H-205 修复：写路径前强制 reload——多进程写-写竞态下，本进程内存态若
        # 落后于盘上他进程新数据，全量回写会静默覆盖回滚他进程数据。
        self._maybe_reload()
        with self._lock:
            self._entities[entity.entity_id] = entity
        if self._autosave:
            try:
                self._write_atomic()
            except Exception:
                # 债-31: 写盘失败回滚内存(从盘面重载) —— 旧实现内存已改、
                # 盘面未落, 后续任一次成功 flush 把幽灵实体静默落盘(调用方
                # 收到失败但实体已生效)。
                self._load()
                raise
        return entity

    def get_entity(self, entity_id: str) -> KGEntity | None:
        self._maybe_reload()
        with self._lock:
            return self._entities.get(entity_id)

    def list_entities(
        self,
        *,
        entity_type: EntityType | None = None,
    ) -> list[KGEntity]:
        self._maybe_reload()
        with self._lock:
            items = list(self._entities.values())
        if entity_type is not None:
            items = [e for e in items if e.entity_type == entity_type]
        items.sort(key=lambda e: e.entity_id)
        return items

    def delete_entity(self, entity_id: str) -> bool:
        """删 entity 同时删与它相关的所有 triple."""
        # B9-K7 (2026-08-28): 同 upsert_entity/add_triple 的 H-205 写前 reload ——
        # 删除路径缺 reload 时, 本进程内存态落后于盘上他进程新数据, 全量回写
        # 会把他进程刚写入的 entity/triple 静默复活。
        self._maybe_reload()
        with self._lock:
            if entity_id not in self._entities:
                return False
            self._entities.pop(entity_id, None)
            # 删相关 triples
            related_keys = [k for k in self._triples if k[0] == entity_id or k[2] == entity_id]
            for k in related_keys:
                self._remove_triple_locked(self._triples[k])
        if self._autosave:
            try:
                self._write_atomic()
            except Exception:
                # KG-A-06 (2026-09-30 首审): 写盘失败回滚内存 (对齐 upsert_entity
                # 债-31 纪律) —— 旧实现内存已删、盘面未落, 后续任一次成功 flush
                # 把幽灵删除静默落盘 (调用方已感知失败但删除仍生效)。
                self._load()
                raise
        return True

    def search_entities(self, keyword: str) -> list[KGEntity]:
        """简单关键词搜 (name / id / aliases)."""
        if not keyword:
            return []
        kw = keyword.lower()
        self._maybe_reload()
        with self._lock:
            return [e for e in self._entities.values() if e.matches_keyword(kw)]

    # ──────────────────────────────────────────────────────────────
    # Triple CRUD
    # ──────────────────────────────────────────────────────────────

    def add_triple(self, triple: KGTriple, *, strict: bool = False) -> bool:
        """添加 (或覆盖) 一条边. ``strict=True`` 要求两端 entity 必须已存在.

        Returns
        -------
        bool
            ``True`` = 新增 / 覆盖, ``False`` = strict 校验失败.
        """
        # H-205 修复：同 upsert_entity——写前 reload 防跨进程覆盖回滚
        self._maybe_reload()
        with self._lock:
            if strict and (
                triple.subject not in self._entities or triple.object not in self._entities
            ):
                return False
            existed = triple.key in self._triples
            if existed:
                self._remove_triple_locked(self._triples[triple.key])
            self._add_triple_locked(triple)
        if self._autosave:
            try:
                self._write_atomic()
            except Exception:
                # KG-A-06: 写盘失败回滚内存 (对齐 upsert_entity 债-31 纪律) ——
                # 防幽灵 triple 经后续成功 flush 静默落盘。
                self._load()
                raise
        return True

    def _add_triple_locked(self, triple: KGTriple) -> None:
        self._triples[triple.key] = triple
        self._out_index[triple.subject].add((triple.predicate, triple.object))
        self._in_index[triple.object].add((triple.subject, triple.predicate))

    def _remove_triple_locked(self, triple: KGTriple) -> None:
        self._triples.pop(triple.key, None)
        self._out_index[triple.subject].discard((triple.predicate, triple.object))
        self._in_index[triple.object].discard((triple.subject, triple.predicate))
        if not self._out_index[triple.subject]:
            self._out_index.pop(triple.subject, None)
        if not self._in_index[triple.object]:
            self._in_index.pop(triple.object, None)

    def remove_triple(self, subject: str, predicate: str, object_: str) -> bool:
        # B9-K7 (2026-08-28): 同 delete_entity —— 写前 reload 防跨进程覆盖回滚
        self._maybe_reload()
        with self._lock:
            t = self._triples.get((subject, predicate, object_))
            if t is None:
                return False
            self._remove_triple_locked(t)
        if self._autosave:
            try:
                self._write_atomic()
            except Exception:
                # KG-A-06: 写盘失败回滚内存 (对齐 upsert_entity 债-31 纪律) ——
                # 防幽灵删除经后续成功 flush 静默落盘。
                self._load()
                raise
        return True

    def triples(self) -> list[KGTriple]:
        self._maybe_reload()
        with self._lock:
            return list(self._triples.values())

    def out_edges(self, entity_id: str) -> list[tuple[str, str]]:
        """``[(predicate, target_id), ...]`` 出边."""
        self._maybe_reload()
        with self._lock:
            return sorted(self._out_index.get(entity_id, set()))

    def in_edges(self, entity_id: str) -> list[tuple[str, str]]:
        """``[(source_id, predicate), ...]`` 入边."""
        self._maybe_reload()
        with self._lock:
            return sorted(self._in_index.get(entity_id, set()))

    def stats(self) -> dict[str, Any]:
        self._maybe_reload()
        with self._lock:
            by_source: dict[str, int] = {}
            for e in self._entities.values():
                src = str((e.properties or {}).get("source") or "unknown")
                by_source[src] = by_source.get(src, 0) + 1
            return {
                "n_entities": len(self._entities),
                "n_triples": len(self._triples),
                "entity_types": {
                    et: sum(1 for e in self._entities.values() if e.entity_type == et)
                    for et in ("Company", "Industry", "Event")
                },
                "predicates": sorted({t.predicate for t in self._triples.values()}),
                # H-212 修复：source 分型——「5000+ Company」DoD 数字掩盖 filler 占比
                "by_source": by_source,
            }


# ──────────────────────────────────────────────────────────────────────────────
# Default singleton
# ──────────────────────────────────────────────────────────────────────────────


_default: KGStore | None = None
_default_lock = threading.Lock()


def get_default_kg_store() -> KGStore:
    global _default
    if _default is not None:
        return _default
    with _default_lock:
        if _default is None:
            _default = KGStore()
        return _default


def reset_default_kg_store() -> None:
    global _default
    with _default_lock:
        _default = None


__all__ = [
    "KGStore",
    "_resolve_default_path",
    "get_default_kg_store",
    "reset_default_kg_store",
]
