"""JSONRegistryBase —— JSON 单文件 registry 共享基座（RD-105 收敛, 冗余消除专项
A-7, 2026-09-22）。

``ABExperimentRegistry``（ab_live）与 ``CFScenarioRegistry``（counterfactual）
原为 ~230 行复制粘贴孪生（同构 ``_load``/``_stat_mtime``/``_maybe_reload``/
``_write_atomic``/``flush``/``list``/``get``/``upsert``/``delete`` 骨架），且
2026-09-16 同日双修竞态（LV-B5-04/O-002/O-020/OF-009 两文件成对出现）——
「同 bug 修两处」的分叉维护实证。本基座收敛**机械 CRUD/IO 骨架**；两子类保留
各自 schema 校验、env 键、条目类型与业务 ``update``/``archive`` 字段面
（**禁止合并业务语义** —— authority_sources「两泳道保持各自维度与业务策略」）。

并发与一致性契约（与原两实现逐条等价, 竞态修复注释一并收编到单源）：
- **跨进程**: 无全局锁 —— mtime hot-reload + 写前热重载 (O-002) + 原子替换
  (``os.replace``) 尽力而为; tmp 文件名带随机后缀, 避免两进程并发写同一
  ``.tmp`` 互踩。
- **同进程**: 实例持 ``threading.Lock`` 保护内存视图, 写盘在锁内 (快照锁内构建)。
- **热重载**: 任何 ``get/list`` 与写操作前都先比较 ``self._mtime`` 与磁盘 mtime,
  不一致就重新读取 (1ms 量级)。stat-先-读-后 (LV-B5-04): 旧序「先读后 stat」
  在外部写者 ``os.replace`` 落在读与 stat 之间时, 缓存装旧内容却记新 mtime →
  陈旧缓存钉死; stat 先取把竞态翻转为自愈方向 (读期间被替换 → 记旧 mtime →
  下一轮重载收敛)。
- **删除失效** (O-020): 文件被外部删除 → 清空缓存, 不再服务幽灵条目; 从未有过
  文件 (mtime==0, autosave=False 纯内存模式) → 保留内存数据。
- **锁内二次确认** (OF-009): 外层 exists 与拿锁之间文件可能被并发 upsert 重建,
  贸然清会误删刚写的数据。
- **故障容忍**: JSON 解析失败 → 回退 in-memory 上次成功值 + warning, 绝不抛
  反噬路由侧。

子类契约（ClassVar ×3 + 钩子 ×4）::
    _COLLECTION_KEY : ClassVar[str]     # 顶层集合键 ("experiments" / "scenarios")
    _SCHEMA_VERSION : ClassVar[int]     # 落盘 "version" 字段
    _ITEM_TYPE      : ClassVar[type]    # upsert 类型守卫
    _item_key(item) -> str              # 排序/索引键 (experiment_id / scenario_id)
    _decode_item(raw) -> T              # 条目 schema 校验 (from_dict)
    _encode_item(item) -> dict          # 条目序列化 (to_dict)
    _log() -> logging.Logger            # 子类模块 logger (patch 目标保持子类模块)
    _on_upsert(item) -> None            # 可选: upsert 后业务留痕 (ab 侧 info 日志)

条目类型须满足 ``_Timestamped``（``created_at``/``updated_at`` 可写 —— 两域
dataclass 字段同名, 结构化 Protocol 即契约, 不强制共同基类）。

测试桩兼容性：现有 killer 测试 ``patch("<子类模块>.os.replace" / ".time.time")``
打在 stdlib 模块属性上（全局生效），基座经 ``import os`` / ``import time``
模块属性调用即可被拦截；``patch("<子类模块>.logger")`` 打在子类模块全局名上，
故基座一律经 ``self._log()`` 取 logger（子类实现体内引用模块全局, 调用时现取）。
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Generic, Protocol, TypeVar


class _Timestamped(Protocol):
    """registry 条目的时间戳面（两域 dataclass 结构同名, 无共同基类）。"""

    created_at: float
    updated_at: float


T = TypeVar("T", bound=_Timestamped)


class JSONRegistryBase(Generic[T]):
    """JSON 单文件 registry CRUD 骨架（mtime hot-reload + 原子写）。

    Parameters
    ----------
    path : str | Path, optional
        存储文件路径; ``None`` 走 ``default_path`` 工厂（子类模块级
        ``_resolve_default_path``: explicit env > MT_STRATEGY_DATA_DIR > 包根 data/）。
    autosave : bool
        ``True`` (默认) 时每次 mutation 自动落盘; 测试 / 批量导入可置 ``False``
        然后手动 ``flush()``。
    default_path : Callable[[], Path]
        ``path=None`` 时的默认路径解析工厂（env 键与文件名是子类业务面）。
    """

    _COLLECTION_KEY: str
    _SCHEMA_VERSION: int
    _ITEM_TYPE: type

    def __init__(
        self,
        path: str | Path | None,
        *,
        autosave: bool,
        default_path: Callable[[], Path],
    ) -> None:
        self._path = Path(path) if path is not None else default_path()
        self._autosave = autosave
        self._lock = threading.Lock()
        self._cache: dict[str, T] = {}
        #: 磁盘 mtime；``0.0`` = 从未见文件（纯内存模式），``None`` = 曾见文件但
        #: mtime 不可得（读值未知）—— 消费点须区分（见 ``_maybe_reload``）。
        self._mtime: float | None = 0.0
        self._load()

    # ──────────────────────────────────────────────────────────────
    # 子类钩子
    # ──────────────────────────────────────────────────────────────

    def _item_key(self, item: T) -> str:
        """条目排序/索引键（experiment_id / scenario_id）。"""
        raise NotImplementedError

    def _decode_item(self, raw: dict) -> T:
        """原始 dict → 条目（schema 校验, 非法抛 ValueError/KeyError）。"""
        raise NotImplementedError

    def _encode_item(self, item: T) -> dict:
        """条目 → 落盘 dict。"""
        raise NotImplementedError

    def _log(self) -> logging.Logger:
        """子类模块 logger（调用时现取子类模块全局, 保持 patch 目标有效）。"""
        raise NotImplementedError

    def _on_upsert(self, item: T) -> None:  # pragma: no cover - 默认无留痕
        """upsert 成功后的可选业务留痕钩子（默认无操作）。"""

    # ──────────────────────────────────────────────────────────────
    # 内部 IO
    # ──────────────────────────────────────────────────────────────

    @property
    def path(self) -> Path:
        return self._path

    def _ensure_dir(self) -> None:
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            self._log().warning("无法创建 registry 目录 %s: %s", self._path.parent, exc)

    def _load(self) -> None:
        """从磁盘读. 失败 → 保留 in-memory 上次成功状态."""
        with self._lock:
            if not self._path.exists():
                self._cache = {}
                self._mtime = 0.0
                return
            # LV-B5-04 (2026-09-16): 先 stat 后读 —— 旧序「先读后 stat」在外部
            # 写者 os.replace 落在读与 stat 之间时, 缓存装旧内容却记新 mtime →
            # _maybe_reload mtime 恒等不再重读, 陈旧缓存钉死至下一次外部写
            # (窗口无界, 跨进程热重载契约被打破)。stat-先-读-后把竞态翻转为
            # 自愈方向 (读期间被替换 → 记旧 mtime → 下一轮重载收敛)。
            mt_before = self._stat_mtime()
            try:
                raw = self._path.read_text(encoding="utf-8")
                data = json.loads(raw) if raw.strip() else {}
            except (OSError, json.JSONDecodeError) as exc:
                self._log().exception("registry 读取失败 (%s), 保留上次缓存: %s", self._path, exc)
                return
            items = data.get(self._COLLECTION_KEY) if isinstance(data, dict) else None
            if not isinstance(items, dict):
                self._log().warning(
                    "registry %s 格式异常 (无 %s dict), 视为空", self._path, self._COLLECTION_KEY
                )
                self._cache = {}
                self._mtime = mt_before
                return
            new_cache: dict[str, T] = {}
            for item_id, raw_item in items.items():
                if not isinstance(raw_item, dict):
                    continue
                try:
                    new_cache[item_id] = self._decode_item(raw_item)
                except (ValueError, KeyError) as exc:
                    self._log().warning("registry 跳过非法条目 %s: %s", item_id, exc)
            self._cache = new_cache
            self._mtime = mt_before

    def _stat_mtime(self) -> float | None:
        """磁盘 mtime；stat 失败返回 ``None``（= 读值未知）.

        exec-20260926: 旧实现失败返回 ``0.0``，被 ``_maybe_reload`` 的
        ``if mt and ...`` 当假值 ⇒ 把「stat 失败」当「文件未变」⇒ 陈旧缓存钉死。
        ``None`` 与「纯内存模式 ``_mtime == 0.0``」严格区分（后者是确定值）。
        """
        try:
            return self._path.stat().st_mtime
        except OSError:
            self._log().debug("registry mtime stat 失败 (%s), 读值未知", self._path, exc_info=True)
            return None

    def _maybe_reload(self) -> None:
        if not self._path.exists():
            # O-020: 之前见过文件 (mtime>0) 却被外部删除 → 清缓存, 不服务幽灵条目;
            # 从未有过文件 (mtime==0, autosave=False 纯内存模式) → 保留内存数据.
            # ``_mtime is None`` = 曾读到文件但 mtime 不可得（未知 mtime）——仍算
            # 「有过文件」，据此清缓存方向与旧真值语义一致。
            if self._mtime is None or self._mtime > 0:
                with self._lock:
                    # OF-009: 锁内二次确认仍不存在才清 —— 外层 exists 与拿锁之间
                    # 文件可能被并发 upsert 重建, 贸然清会误删刚写的数据
                    if not self._path.exists() and (self._cache or self._mtime):
                        self._cache = {}
                        self._mtime = 0.0
            return
        mt = self._stat_mtime()
        if mt is None:
            # stat 不可得 ≠ 文件未变 → 保守重载（宁可多读一次也不服务陈旧缓存）
            self._load()
            return
        if mt and mt != self._mtime:
            self._load()

    def flush(self) -> None:
        """显式落盘 (autosave=False 时使用)."""
        with self._lock:
            self._write_atomic()

    def _write_atomic(self) -> None:
        """以 ``tmp + os.replace`` 写盘, 失败转 logger 不抛.

        调用方必须已持有 ``self._lock`` (O-002: 快照在锁内构建);
        tmp 文件名带随机后缀, 避免两进程并发写同一 ``.tmp`` 互踩.
        """
        self._ensure_dir()
        snap = {
            "version": self._SCHEMA_VERSION,
            self._COLLECTION_KEY: {
                item_id: self._encode_item(item) for item_id, item in self._cache.items()
            },
        }
        # allow_nan=False：NaN/Infinity 不是合法 JSON（Python 默认写裸 NaN，其它
        # 解析器读不回 → registry 文件静默变污染态，下次加载即失败）。此处 fail-closed：
        # 快照含非有限数就**拒写**，交下方 except 记「写盘失败」并清理 tmp。
        # ⚠ 因此下方 except 必须同时收 `ValueError`/`TypeError`（序列化失败）——原实现
        # 只捕 OSError，加 allow_nan=False 后会让 ValueError 直接外溢击穿调用方
        # （upsert/save 链路），那不是本方法想要的契约。
        payload = json.dumps(snap, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        tmp = self._path.with_name(f"{self._path.name}.tmp-{uuid.uuid4().hex[:8]}")
        try:
            tmp.write_text(payload, encoding="utf-8")
            os.replace(tmp, self._path)
            self._mtime = self._stat_mtime()
        except (OSError, ValueError, TypeError) as exc:
            # ValueError/TypeError = 序列化失败（如 allow_nan=False 命中非有限数）。
            # 与 OSError 同处置：记「写盘失败」+ 清理 tmp，绝不外溢击穿 upsert/save。
            self._log().exception("registry 写盘失败 (%s): %s", self._path, exc)
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError as cleanup_exc:
                self._log().debug("registry 临时文件清理失败 (%s): %s", tmp, cleanup_exc)

    # ──────────────────────────────────────────────────────────────
    # CRUD
    # ──────────────────────────────────────────────────────────────

    def list(self) -> list[T]:
        """全量列表, 按条目键排序."""
        self._maybe_reload()
        with self._lock:
            return sorted(self._cache.values(), key=self._item_key)

    def get(self, item_id: str) -> T | None:
        self._maybe_reload()
        with self._lock:
            return self._cache.get(item_id)

    def upsert(self, item: T) -> T:
        """新增 or 覆盖; 覆盖保留原 ``created_at``, 刷新 ``updated_at``."""
        if not isinstance(item, self._ITEM_TYPE):
            raise TypeError(f"expected {self._ITEM_TYPE.__name__}, got {type(item).__name__}")
        # O-002: 写前热重载, 避免过期缓存整表快照覆盖外部进程的变更
        self._maybe_reload()
        with self._lock:
            existing = self._cache.get(self._item_key(item))
            if existing is not None:
                item.created_at = existing.created_at
            item.updated_at = time.time()
            self._cache[self._item_key(item)] = item
            if self._autosave:
                self._write_atomic()
        self._on_upsert(item)
        return item

    def delete(self, item_id: str) -> bool:
        """硬删除; 通常运维只想 archive, 仅 admin 工具使用."""
        # O-002: 写前热重载, 写盘在锁内
        self._maybe_reload()
        with self._lock:
            removed = self._cache.pop(item_id, None)
            if removed is not None and self._autosave:
                self._write_atomic()
        return removed is not None


__all__ = ["JSONRegistryBase"]
