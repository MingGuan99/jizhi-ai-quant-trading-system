"""本地 append-only WORM 实现 (AI Native Sprint 1-B).

特性
----
- 单文件 JSONL, 每行一条 :class:`WORMRecord`.
- 线程安全 (``threading.Lock``) + 跨进程文件锁 (复用 ``common.audit._flock_ex/un``).
- HMAC 链: 第二条起 ``prev_hash`` 指向前一条 ``hmac_sig``, 任何中段改动都
  让 :func:`common.worm.store.verify_chain` 报错.
- ``MT_AUDIT_HMAC_KEY`` 未设置时拒绝创建 (WORM 无 HMAC 等于无防护).

生产环境守护
------------
- 默认路径: ``logs/ai_decision_worm.jsonl``, 可由 ``MT_WORM_DECISION_FILE`` 覆盖.
- 非 MiniQMT 通道在 ``MT_LIVE_TRADING_ALLOW=1`` 下要求外部 WORM 后端；
  MiniQMT 单通道由 ``XTQUANT_ONLY=1``（可用 ``XTQUANT_WORM_REQUIRED=0``
  显式确认）保留本地策略事件日志。``MT_WORM_ALLOW_LOCAL_IN_LIVE=1`` 仍仅供测试.

R1 守卫
-------
仅依赖 stdlib + ``common.audit._flock_ex/un`` (跨平台文件锁) + ``env_utils``.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import sys
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.env_utils import (
    env_bool,
    env_str,
    env_str_raw,
    env_truthy_strict_one,
    live_worm_required,
)

from my_trader_pkg.common.audit import _flock_ex, _flock_un
from my_trader_pkg.common.worm.store import (
    GENESIS_PREV_HASH,
    WORMRecord,
    make_record,
)

logger = logging.getLogger("hx.common.worm.local")

_HMAC_KEY_ENV: str = "MT_AUDIT_HMAC_KEY"
_DEFAULT_FILENAME: str = "ai_decision_worm.jsonl"


# ──────────────────────────────────────────────────────────────────
# LocalWORMStore
# ──────────────────────────────────────────────────────────────────


class LocalWORMStore:
    """本地文件 + HMAC 链的 WORM 存储实现.

    构造
    ----
    一般通过 :func:`build_local_worm_store` 获取单例; 测试 / 多链场景可直接
    ``LocalWORMStore.open(path, hmac_key=...)``.
    """

    def __init__(
        self,
        path: Path,
        *,
        hmac_key: bytes,
    ) -> None:
        if not hmac_key:
            raise ValueError(
                "LocalWORMStore 拒绝在无 HMAC 密钥时初始化 — "
                f"请设置 {_HMAC_KEY_ENV} 或显式传 hmac_key"
            )
        self._path = Path(path)
        self._lock_path = self._path.with_suffix(self._path.suffix + ".lock")
        self._hmac_key = hmac_key
        self._tlock = threading.Lock()
        # 内存缓存最后一条以避免每次 append 都重扫文件。缓存有效性 = 文件指纹
        # (size, mtime_ns, ino) 与写入时一致（ED-C10 / LV-B7-04，2026-10-18）：
        # 外部进程追加会改变指纹 ⇒ 强制回退 I/O 读，不再依赖「single-writer 假设」。
        # 原注释引用的 ``_read_tail_locked()`` 全仓不存在（幽灵引用），随本次清理。
        self._cached_last: WORMRecord | None = None
        self._cached_sig: tuple[int, int, int] | None = None

    # ── 构造 / 关闭 ────────────────────────────────────────────────

    @classmethod
    def open(
        cls,
        path: str | Path,
        *,
        hmac_key: bytes | None = None,
    ) -> LocalWORMStore:
        """打开 (或创建) 一个本地 WORM 链文件.

        ``hmac_key`` 缺省从 ``MT_AUDIT_HMAC_KEY`` 读取.
        """
        actual_key: bytes
        if hmac_key is None:
            # 只认进程环境(与 common/audit._get_hmac_key 同源): ConfigManager 第二
            # 优先级对 yaml_path=None 的本键仅是 env 镜像回声, delenv 后仍回声旧值
            # 会击穿「无 key 拒绝打开」的 L-06 守卫语义(MT_STATE_DB 同族)。
            key_str = env_str_raw(_HMAC_KEY_ENV, "")
            if not key_str:
                raise RuntimeError(f"{_HMAC_KEY_ENV} 未设置, 拒绝打开本地 WORM 链 ({path})")
            actual_key = key_str.encode("utf-8")
        else:
            actual_key = bytes(hmac_key)
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        store = cls(p, hmac_key=actual_key)
        return store

    @property
    def path(self) -> Path:
        return self._path

    # ── 公共接口 ──────────────────────────────────────────────────

    def append(self, payload: dict[str, Any]) -> WORMRecord:
        """把 ``payload`` 链入 WORM, 返回带链信息的完整记录.

        线程 / 跨进程安全 — 内部锁 + 文件锁串行化.
        """
        with self._tlock:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            # 打开 file handle 拿文件锁, 持锁内读 tail 再追加, 防 race.
            # errors="replace"：截断的多字节 UTF-8 尾不得让读取抛 UnicodeDecodeError
            # （否则 WORM 永久卡死）；坏字节按替换符进入行解析，走 skip/告警路径。
            with open(self._path, "a+", encoding="utf-8", errors="replace") as f:
                self._acquire_flock(f)
                try:
                    # 审计 FAIL 修复（AUDIT-8588，2026-10-18）：文件指纹必须在**持锁内**、
                    # 且先于读 tail 采集 —— 旧实现「读 tail → 释放 flock → _path_sig」留下
                    # 锁外 TOCTOU 窗口：外部 writer 在该窗口追加后，缓存会把 rec1 绑定到追加后
                    # 的新文件状态，下次 append 写出重复 seq / 断 prev_hash。
                    # 取指纹先于读 tail 是保守方向：非协作 writer 若在两者之间插入，
                    # 指纹只会「旧于」实际文件 ⇒ 缓存失效回盘读，不会误信。
                    cur_sig = self._fstat_sig(f)
                    cache_ok = self._cached_last is not None and self._cached_sig == cur_sig
                    if cache_ok:
                        last = self._cached_last
                    else:
                        # LV-B7-05（2026-10-18）：撕裂尾行（崩溃留下半条 JSON 且无换行）先补
                        # 换行隔离，否则新记录会拼在残行后面，把「一条坏行」放大成「整段坏链」。
                        # 仅在 cache-miss（冷启动/外部追加）路径做，命中缓存时零额外 IO。
                        self._ensure_trailing_newline(f)
                        last = self._read_tail_from_handle(f)
                        if last is None and self._file_size(f) > 0:
                            if self._blank_only_file(f):
                                # 纯空白/空行文件没有任何记录可断链：按空链起 seq=1，
                                # 但必须留痕（不把「有内容」静默当空文件）。
                                logger.warning(
                                    "LocalWORMStore: 文件仅含空白行（无任何记录），按空链起 seq=1"
                                )
                            else:
                                # 文件非空却无任何可解析的完整记录 ⇒ 审计链已不可信：
                                # fail-closed 拒写，禁止当作空链重开 seq=1（那等于静默重建信任根）。
                                raise RuntimeError(
                                    "LocalWORMStore: 文件非空但无可解析的完整尾记录, "
                                    "拒绝以 seq=1 重开审计链 (fail-closed)"
                                )
                    next_seq = (last.seq + 1) if last is not None else 1
                    prev_hash = last.hmac_sig if last is not None else GENESIS_PREV_HASH
                    record = make_record(
                        seq=next_seq,
                        payload=payload,
                        prev_hash=prev_hash,
                        key=self._hmac_key,
                    )
                    f.seek(0, 2)
                    f.write(
                        json.dumps(
                            record.to_dict(), ensure_ascii=False, default=str, allow_nan=False
                        )
                        + "\n"
                    )
                    f.flush()
                    try:
                        os.fsync(f.fileno())
                    except OSError:
                        # Windows 上偶发 EBADF / EACCES — 不阻塞 append, 仅 log
                        logger.debug("LocalWORMStore fsync 失败 (non-fatal)")
                    # D（AUDIT-8588-R2，2026-10-18）：写后**不再用 fstat 指纹绑定缓存**。
                    # 非协作 writer 可在「write+flush+fsync 之后、fstat 之前」插入记录，
                    # 若此时取指纹，缓存会把本记录绑到「含外部记录」的新文件状态 ⇒ 下次
                    # append 命中缓存写出重复 seq / 断 prev_hash（R2 复现 [1,2,2]）。
                    # 改为写后清指纹（保留 ``_cached_last``），下次 append 强制回盘读 tail。
                    # 审计信任根优先于 cache-hit 的 O(1) 微优化（本文件量级「千条/日」，
                    # 回盘读一次尾行的代价可接受）。
                    self._cached_last = record
                    self._cached_sig = None
                    return record
                finally:
                    self._release_flock(f)

    def iter_records(self) -> Iterator[WORMRecord]:
        """按 seq 升序迭代所有已落盘的记录.

        每次调用都重读文件, 适合一次性回放; 高频读请缓存调用方.
        """
        if not self._path.exists():
            return iter(())

        def _gen() -> Iterator[WORMRecord]:
            # C（AUDIT-8588-R2）：读取路径也必须容忍截断的多字节 UTF-8 尾 ——
            # 否则「append/latest_seq 已修」只在写侧成立，官方回放/验签仍抛
            # UnicodeDecodeError（可写不可验）。坏字节按替换符进入行解析后走
            # skip/告警路径，不静默改变可解析记录的语义。
            with open(self._path, encoding="utf-8", errors="replace") as f:
                self._acquire_flock(f)
                try:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            data = json.loads(line)
                        except json.JSONDecodeError:
                            logger.warning("LocalWORMStore: 跳过无法解析的行")
                            continue
                        yield WORMRecord.from_dict(data)
                finally:
                    self._release_flock(f)

        return _gen()

    def latest_seq(self) -> int:
        """最新 seq（缓存/回盘读），指纹与读 tail 均在**同一把 flock 内**完成.

        AUDIT-8588（2026-10-18）阻塞项修复：旧实现「读 tail（锁内）→ 释放 flock →
        ``_path_sig()``（锁外）」留下 TOCTOU 窗口 —— 外部 writer 在该窗口追加时，
        缓存会把旧 rec 绑定到追加后的新文件状态，下次 ``append`` 写出重复 seq /
        断 prev_hash（审计确定性复现 seq 序列 [1,2,2]）。现改为「持锁内先 fstat
        取指纹、再读 tail」，两者之间协作 writer 无法插入；非协作 writer 若插入，
        指纹只会旧于文件 ⇒ 缓存失效回盘，方向安全。
        """
        if not self._path.exists():
            return 0
        with self._tlock:
            # errors="replace"：截断的多字节 UTF-8 尾不得抛 UnicodeDecodeError 卡死。
            with open(self._path, encoding="utf-8", errors="replace") as f:
                self._acquire_flock(f)
                try:
                    cur_sig = self._fstat_sig(f)
                    if self._cached_last is not None and self._cached_sig == cur_sig:
                        return self._cached_last.seq
                    rec = self._read_tail_from_handle(f)
                    # B（AUDIT-8588-R2，2026-10-18）：尾行不是完整行（无换行）时**禁止写缓存**。
                    # 否则下次 append 命中缓存会跳过 ``_ensure_trailing_newline``，把新记录
                    # 拼到半条 JSON 后面（iter_records 只见 1 条、verify 仍报链完整 = 静默
                    # 吞一条）。不缓存 ⇒ 下次 append 必走 cache-miss 补换行路径。
                    torn_tail = rec is not None and not self._has_trailing_newline(f)
                finally:
                    self._release_flock(f)
            if rec is None or torn_tail:
                self._cached_last = None
                self._cached_sig = None
                return rec.seq if rec is not None else 0
            self._cached_last = rec
            self._cached_sig = cur_sig
            return rec.seq

    # ── 内部辅助 ──────────────────────────────────────────────────

    def _acquire_flock(self, fh: Any) -> None:
        """获取跨进程文件锁；失败 **raise**（审计链 fail-closed，ED-C10 / LV-B7-06）.

        修复前 ``except Exception: logger.debug(...)`` 吞掉锁失败后照写：两个 writer
        会同时读到同一 tail ⇒ 相同 seq + 同一 prev_hash，链断裂且无任何痕迹。
        锁原语在 Windows 走 ``msvcrt.locking(LK_LOCK)``（库内自带 10×1s 有界重试），
        因此这里的「失败」已是重试耗尽，按 fail-closed 拒绝是最小惊讶选择。
        """
        try:
            if sys.platform == "win32":
                # msvcrt 需要先 seek 0, 锁 1 字节即可串行化 append.
                fh.seek(0, 0)
                ok = _flock_ex(fh.fileno(), 1)
            else:
                ok = _flock_ex(fh.fileno(), 0)
        except Exception as e:
            raise RuntimeError(f"LocalWORMStore: 跨进程文件锁获取异常（fail-closed）: {e}") from e
        if not ok:
            raise RuntimeError(
                "LocalWORMStore: 跨进程文件锁获取失败（fail-closed）—— "
                "审计链不允许在未持锁状态下追加/读取"
            )

    def _release_flock(self, fh: Any) -> None:
        try:
            if sys.platform == "win32":
                fh.seek(0, 0)
                _flock_un(fh.fileno(), 1)
            else:
                _flock_un(fh.fileno(), 0)
        except Exception:
            logger.debug("flock 释放异常，继续关闭句柄: %r", sys.platform, exc_info=True)
            pass

    # ── 缓存指纹 / 撕裂尾修复（ED-C10，2026-10-18） ────────────────

    def _file_size(self, fh: Any) -> int:
        try:
            return int(os.fstat(fh.fileno()).st_size)
        except OSError:
            return 0

    def _fstat_sig(self, fh: Any) -> tuple[int, int, int]:
        """持锁内文件指纹（fstat 于已打开句柄，避免路径级 TOCTOU）."""
        st = os.fstat(fh.fileno())
        return (
            int(st.st_size),
            int(getattr(st, "st_mtime_ns", 0)),
            int(getattr(st, "st_ino", 0)),
        )

    def _blank_only_file(self, fh: Any) -> bool:
        """文件是否仅含空白/空行（无任何记录 ⇒ 判断为「可起空链」而非损坏）.

        用**已持锁的同一句柄**判定：Windows 上 ``msvcrt.locking`` 锁住首字节后，
        另开只读句柄读该字节区间会被拒（AUDIT-8588 复审实测 _blank 判定误 False →
        误抛 fail-closed），故不得另开句柄。
        """
        try:
            fh.seek(0)
            return all(not line.strip() for line in fh)
        except (OSError, UnicodeDecodeError) as e:
            # 判定失败不得折叠成「非空白」（会把读失败伪装成「文件非空且损坏」）；
            # 直接 fail-closed 上抛，保留真实错误语义。
            raise RuntimeError(f"LocalWORMStore: 空白内容判定读取失败（fail-closed）: {e}") from e
        finally:
            with contextlib.suppress(OSError):
                fh.seek(0, os.SEEK_END)

    def _path_sig(self) -> tuple[int, int, int]:
        """路径级指纹（**仅测试/诊断**使用；生产读写路径走持锁内 ``_fstat_sig``）.

        stat 失败向上传播（fail-closed）—— 审计信任根不接受「读不到就当没过期」。
        """
        st = os.stat(self._path)
        return (
            int(st.st_size),
            int(getattr(st, "st_mtime_ns", 0)),
            int(getattr(st, "st_ino", 0)),
        )

    def _cache_valid(self) -> bool:
        """内存缓存是否仍与磁盘一致（size/mtime_ns/ino 三态全等才可信）."""
        if self._cached_last is None or self._cached_sig is None:
            return False
        return self._path_sig() == self._cached_sig

    def _has_trailing_newline(self, fh: Any) -> bool:
        """文件尾字节是否为换行（空文件视为 True）；O(1) 末字节读取.

        读取失败 **raise**（fail-closed）：不得把「读不到末字节」当成「有换行」，
        否则 ``_ensure_trailing_newline`` 会跳过补换行、后续记录可能拼到残行后。
        """
        if self._file_size(fh) == 0:
            return True
        try:
            with open(self._path, "rb") as fb:
                fb.seek(-1, os.SEEK_END)
                return fb.read(1) == b"\n"
        except OSError as e:
            raise RuntimeError(f"LocalWORMStore: 读取文件末字节失败（fail-closed）: {e}") from e

    def _ensure_trailing_newline(self, fh: Any) -> None:
        """尾行缺换行时补 ``\n`` 隔离残行（崩溃留下的半条 JSON，LV-B7-05）.

        不补则新记录会拼在残行尾部：一条坏行变整段坏链，且下次 ``append`` 连
        前驱都定位不到。补换行后残行仍是**独立坏行**：``scripts/worm_verify.py:123-124``
        对该行告警并跳过（skiplines 不计入链违规），``store.verify_chain`` 则不解析
        JSON、只按传入记录验链 —— 因此残行的可见性依赖 verify 的告警日志，不因补换行
        而消失；链仍可从最后一条完整记录继续，不丢已有审计证据。
        """
        # ``_has_trailing_newline`` 读失败会 raise（fail-closed），不会静默「不补换行」。
        if self._has_trailing_newline(fh):
            return
        fh.seek(0, os.SEEK_END)
        fh.write("\n")
        fh.flush()
        logger.warning(
            "LocalWORMStore: 尾行缺少换行（撕裂尾行/崩溃残留），已补换行隔离残行 (ED-C10/LV-B7-05)"
        )

    @staticmethod
    def _read_tail_from_handle(fh: Any) -> WORMRecord | None:
        """从已打开的 handle 读**最后一条可解析的完整记录**；无完整记录返回 None.

        逐行扫一次 — 对决策审计这种"千条级别每日"的体量完全够用.

        LV-B7-05（2026-10-18）：修复前只取「最后一行」——撕裂尾行（无换行）或坏行
        解析失败即返回 None，``append`` 随即以 seq=1 重开审计链。现改为：
        - 只认**以换行结尾的完整行**（撕裂残行不参与前驱判定）；
        - 从后向前取最后一条可解析记录（跳过坏行并告警）；
        - 全部不可解析 → None（``append`` 侧对「非空文件」fail-closed 拒写）。
        """
        fh.seek(0)
        lines = [line for line in fh if line.strip()]
        for line in reversed(lines):
            if not line.endswith("\n"):
                continue
            try:
                data = json.loads(line)
                # from_dict 对缺字段用默认值，不再抛 KeyError；残缺尾记录必须拒绝，
                # 否则哈希链会把空默认当 prev_hash 前驱。
                required = ("seq", "ts_ns", "payload", "prev_hash", "hmac_sig")
                if not isinstance(data, dict) or any(k not in data for k in required):
                    raise KeyError("incomplete WORM tail record")
                return WORMRecord.from_dict(data)
            except (json.JSONDecodeError, KeyError, ValueError, TypeError):
                logger.warning("LocalWORMStore: tail line 解析失败, 继续向更早的完整行定位")
                continue
        if lines:
            logger.warning("LocalWORMStore: tail 行全部不可解析（调用方按 fail-closed 处置）")
        return None


# ──────────────────────────────────────────────────────────────────
# 工厂 — 整合环境变量 / 生产守护
# ──────────────────────────────────────────────────────────────────


def _resolve_default_path() -> Path:
    """``MT_WORM_DECISION_FILE`` > ``MT_WORM_LOG_DIR`` > ``MT_WEB_LOG_DIR`` > 项目 ``logs/``.

    ``MT_WORM_LOG_DIR`` 为目录: 写入其下 ``ai_decision_worm.jsonl``
    (对齐 ``hx-ai-service.service`` 历史 env 名).
    """
    explicit = env_str("MT_WORM_DECISION_FILE", "").strip()
    if explicit:
        return Path(explicit)
    worm_dir = env_str("MT_WORM_LOG_DIR", "").strip()
    if worm_dir:
        return Path(worm_dir) / _DEFAULT_FILENAME
    log_dir = env_str("MT_WEB_LOG_DIR", "").strip()
    if log_dir:
        return Path(log_dir) / _DEFAULT_FILENAME
    # repo_root/logs/
    return runtime_log_dir(root=Path(__file__).resolve().parents[3]) / _DEFAULT_FILENAME


_singleton: LocalWORMStore | None = None
_singleton_lock = threading.Lock()


def build_local_worm_store(
    *,
    path: str | Path | None = None,
    require_external_in_live: bool = True,
) -> LocalWORMStore:
    """获取本地 WORM 单例.

    Parameters
    ----------
    path : str | Path | None
        显式路径; 不传时按环境变量解析.
    require_external_in_live : bool
        非 MiniQMT 通道在 ``MT_LIVE_TRADING_ALLOW=1`` 且本地 backend 未豁免
        时拒绝构建；MiniQMT 单通道允许本地策略事件日志.
    """
    global _singleton
    if path is None and _singleton is not None:
        return _singleton

    if (
        require_external_in_live
        # 实盘判定严格 "1"（audit/#275 M-03/M-04；drift 审计 CD-4 20260915 收编）
        and env_truthy_strict_one("MT_LIVE_TRADING_ALLOW")
        and live_worm_required()
        and not env_bool("MT_WORM_ALLOW_LOCAL_IN_LIVE")
    ):
        raise RuntimeError(
            "[L-06] MT_LIVE_TRADING_ALLOW=1 下 LocalWORMStore 不构成"
            " immutability 合规 — 请配置外部 WORM (S3 Object Lock /"
            " Azure Immutable Blob), 或显式 MT_WORM_ALLOW_LOCAL_IN_LIVE=1"
            " 临时绕过."
        )

    resolved = Path(path) if path is not None else _resolve_default_path()
    with _singleton_lock:
        if path is None and _singleton is not None:
            return _singleton
        store = LocalWORMStore.open(resolved)
        if path is None:
            _singleton = store
        return store


def reset_local_worm_store() -> None:
    """测试辅助: 清掉单例引用."""
    global _singleton
    with _singleton_lock:
        _singleton = None


__all__ = [
    "LocalWORMStore",
    "build_local_worm_store",
    "reset_local_worm_store",
]
