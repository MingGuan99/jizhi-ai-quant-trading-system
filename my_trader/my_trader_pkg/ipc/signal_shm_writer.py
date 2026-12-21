"""AI/Worker → HFT 单向信号 mmap 写端 (AI Native Sprint 1 / 路线图 §4.6).

API
---
::

    from signal_shm_writer import SignalSHMWriter
    from signal_shm_layout import SOURCE_AI_AGENT

    writer = SignalSHMWriter.create("/tmp/hx_signal_shm", default_source=SOURCE_AI_AGENT)
    writer.publish("600519.SH", score=0.85, confidence=0.72)
    writer.close()

读端 (调试 / 单测; 生产 HFT 走 ``src/signal_shm_reader.rs``)
-----------------------------------------------------------
::

    from signal_shm_writer import SignalSHMReader

    reader = SignalSHMReader.open("/tmp/hx_signal_shm")
    sig = reader.read("600519.SH")  # → Signal | None
    reader.close()

Single Writer 原则
------------------
**同一个 shm region 必须只有一个 writer 进程**. 多 writer 会因为槽位竞争
导致 seqlock 协议失效 (两个进程都在改 seq, 读端永远看不到一致状态).
本模块 ``create()`` 会写入 ``writer_pid``, 其他进程 ``create()`` 时会读出
并检查 — 若 ``writer_pid`` 进程仍存活但不是自己, 拒绝接管.

OS 兼容
-------
- Linux: 推荐 ``/dev/shm/hx_signal_shm`` (tmpfs, 真正的内存盘)
- Windows: 任意普通文件路径; ``mmap.mmap(fd, ...)`` 直接映射
  (不需要 tmpfs, 但持久化到磁盘有少量 I/O 开销)
- macOS: 同 Linux

红线 R1
-------
本模块仅依赖标准库 (``mmap``, ``os``, ``struct``, ``time``, ``logging``) +
:mod:`signal_shm_layout` (同样纯净). **不 import 任何 HFT 或 AI 业务模块**,
满足 ``check_ai_isolation.py`` 的 R1 守卫.
"""

from __future__ import annotations

import logging
import mmap
import os
import struct
import sys
import threading
import time
from pathlib import Path
from typing import Final, Self

from .signal_shm_layout import (
    _SLOT_STRUCT,
    FLAG_OVERRIDE,
    HEADER_SIZE,
    MAGIC,
    PROBE_LIMIT,
    SLOT_COUNT,
    SLOT_SIZE,
    SOURCE_UNKNOWN,
    VERSION,
    Signal,
    encode_symbol,
    pack_header,
    slot_index,
    unpack_header,
    unpack_slot,
)

logger = logging.getLogger("hx.signal_shm")

# seqlock 读重试上限 — 单 writer 模型下基本不应该触发, 留余量防 reader 死循环
SEQLOCK_READ_RETRY: Final[int] = 8


# ──────────────────────────────────────────────────────────────────
# Writer
# ──────────────────────────────────────────────────────────────────


class SignalSHMWriter:
    """信号写端 — Single Writer per region.

    线程安全
    --------
    **B-08 修复 (2026-06-10)**: publish() 入口添加 threading.Lock, 防止多线程
    并发写入破坏 seqlock 奇偶协议. 写端是慢路径, 锁开销可忽略.
    """

    def __init__(
        self,
        path: Path,
        slot_count: int,
        mm: mmap.mmap,
        default_source: int,
    ) -> None:
        self._path = path
        self._slot_count = slot_count
        self._mm = mm
        self._default_source = default_source
        self._closed = False
        # 每个 slot 的本地 seq 计数器 (写入次数 × 2 + 起始 seq);
        # 单 writer 下我们只需保证奇偶单调即可
        self._local_seq: dict[int, int] = {}
        # B-08 修复 (2026-06-10): publish() 线程安全锁, 防止并发写入破坏 seqlock.
        self._lock = threading.Lock()

    # ─── 工厂方法 ──────────────────────────────────────────────────

    @classmethod
    def create(
        cls,
        path: str | Path,
        *,
        slot_count: int = SLOT_COUNT,
        default_source: int = SOURCE_UNKNOWN,
        overwrite: bool = False,
    ) -> SignalSHMWriter:
        """创建并初始化一个新的 shm region.

        文件已存在时:

        - ``overwrite=False`` (默认): 若魔数 + ``writer_pid`` 显示前任 writer
          仍活, 抛 :class:`RuntimeError`; 否则原地接管.
        - ``overwrite=True``: 强制覆盖, 用于测试 / 灾备恢复.
        """
        p = Path(path)
        total_size = HEADER_SIZE + SLOT_SIZE * slot_count

        if p.exists():
            cls._check_existing_writer(p, overwrite)
            # 文件大小可能不对 (slot_count 改了) → 重新分配
            if p.stat().st_size != total_size:
                logger.info(
                    "SignalSHM: %s 现有大小 %s != 期望 %s, 重新分配",
                    p,
                    p.stat().st_size,
                    total_size,
                )
                p.unlink()

        # 创建 / 重建 sparse file
        if not p.exists():
            p.parent.mkdir(parents=True, exist_ok=True)
            with p.open("wb") as f:
                f.truncate(total_size)
                # 立即写入 header; 其余 slot 默认为 0 (seq=0 偶数, ts_ns=0 reader 自动忽略)
                f.seek(0)
                f.write(
                    pack_header(
                        version=VERSION,
                        slot_count=slot_count,
                        slot_size=SLOT_SIZE,
                        writer_pid=os.getpid(),
                        created_ts_ns=time.time_ns(),
                    )
                )

        # mmap 整个文件
        fd = os.open(str(p), os.O_RDWR)
        try:
            mm = mmap.mmap(fd, total_size, access=mmap.ACCESS_WRITE)
        finally:
            # mmap 持有引用, fd 可以关
            os.close(fd)

        # 更新 header (writer_pid → 自己; 即便文件已存在也接管)
        mm[0:HEADER_SIZE] = pack_header(
            version=VERSION,
            slot_count=slot_count,
            slot_size=SLOT_SIZE,
            writer_pid=os.getpid(),
            created_ts_ns=time.time_ns(),
        )
        mm.flush(0, HEADER_SIZE)

        logger.debug(
            "SignalSHM: 创建 region %s (slot_count=%d, pid=%d)",
            p,
            slot_count,
            os.getpid(),
        )
        return cls(p, slot_count, mm, default_source)

    @staticmethod
    def _check_existing_writer(p: Path, overwrite: bool) -> None:
        if p.stat().st_size < HEADER_SIZE:
            return
        existing = p.read_bytes()[:HEADER_SIZE]
        if existing[:8] != MAGIC:
            return
        _, _, _, _, prev_pid, _ = unpack_header(existing)
        if prev_pid and prev_pid != os.getpid() and _pid_alive(prev_pid):
            if not overwrite:
                raise RuntimeError(
                    f"SignalSHM {p} 已被 PID={prev_pid} 占用; "
                    f"传 overwrite=True 强制接管 (请确认前任进程已死)"
                )
            logger.warning("SignalSHM: 强制覆盖被 PID=%d 占用的 region", prev_pid)

    # ─── 写入 API ─────────────────────────────────────────────────

    def publish(
        self,
        symbol: str,
        *,
        score: float,
        confidence: float,
        source: int | None = None,
        flags: int = 0,
        ts_ns: int | None = None,
    ) -> int:
        """发布一条信号; 返回最终使用的 slot index.

        若主槽位被占用 (symbol 不同), 探针后续 slot 至多 :data:`PROBE_LIMIT`
        次; 全失败则覆盖主槽位 (设置 :data:`FLAG_OVERRIDE`).

        参数校验:

        - ``score`` 必须 ∈ [-1, 1]
        - ``confidence`` 必须 ∈ [0, 1]

        B-08 修复 (2026-06-10): 线程安全 — publish() 入口持锁保护 seqlock 协议.
        """
        with self._lock:
            if self._closed:
                raise RuntimeError("SignalSHMWriter 已关闭")
            if not -1.0 <= score <= 1.0:
                raise ValueError(f"score 必须在 [-1, 1], 收到 {score}")
            if not 0.0 <= confidence <= 1.0:
                raise ValueError(f"confidence 必须在 [0, 1], 收到 {confidence}")

            used_source = source if source is not None else self._default_source
            used_ts_ns = ts_ns if ts_ns is not None else time.time_ns()

            # 探针起点
            base = slot_index(symbol, self._slot_count)
            chosen: int | None = None

            for probe in range(PROBE_LIMIT):
                idx = (base + probe) % self._slot_count
                seq, sym, _score, _conf, ts_ns_existing, _src, _flg = self._read_slot_raw(idx)
                # 偶数 seq + (槽位空 / 同 symbol) → 可占用
                if (seq & 1) == 0 and (ts_ns_existing == 0 or sym == symbol):
                    chosen = idx
                    break

            if chosen is None:
                # 探针耗尽: 覆盖主槽位, 标 override
                chosen = base
                flags |= FLAG_OVERRIDE
                logger.debug(
                    "SignalSHM: %s 探针 %d 次耗尽, 覆盖主槽位 %d",
                    symbol,
                    PROBE_LIMIT,
                    base,
                )

            self._write_slot_seqlock(
                chosen,
                symbol=symbol,
                score=score,
                confidence=confidence,
                ts_ns=used_ts_ns,
                source=used_source,
                flags=flags,
            )
            return chosen

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._mm.flush()
            self._mm.close()
        finally:
            self._closed = True

    # ─── 私有 ─────────────────────────────────────────────────────

    def _slot_offset(self, idx: int) -> int:
        return HEADER_SIZE + idx * SLOT_SIZE

    def _read_slot_raw(self, idx: int) -> tuple[int, str, float, float, int, int, int]:
        off = self._slot_offset(idx)
        buf = bytes(self._mm[off : off + SLOT_SIZE])
        return unpack_slot(buf)

    def _write_slot_seqlock(
        self,
        idx: int,
        *,
        symbol: str,
        score: float,
        confidence: float,
        ts_ns: int,
        source: int,
        flags: int,
    ) -> None:
        """seqlock 写入: seq → odd → 写 payload → seq → even (+2).

        Single writer 假设: 本进程独占该 slot 的 seq 计数器演进.
        """
        off = self._slot_offset(idx)
        current_seq = self._local_seq.get(idx)
        if current_seq is None:
            # 从 shm 读出当前 seq (可能是接管 / 重启)
            current_seq, *_ = self._read_slot_raw(idx)
            # 若是奇数 (前任写入中被打断), 跳到下一个偶数
            if current_seq & 1:
                current_seq += 1

        # 1. seq → odd (写入中)
        odd_seq = current_seq + 1
        struct.pack_into("<Q", self._mm, off, odd_seq)

        # 2. 写完整 slot payload (seq 字段也写入, 仍是 odd; 第 3 步再翻成 even)
        payload = _SLOT_STRUCT.pack(
            odd_seq,
            encode_symbol(symbol),
            score,
            confidence,
            ts_ns,
            source,
            flags,
            b"\x00" * 72,
        )
        self._mm[off : off + SLOT_SIZE] = payload

        # 3. seq → even (稳定)
        even_seq = odd_seq + 1
        struct.pack_into("<Q", self._mm, off, even_seq)

        self._local_seq[idx] = even_seq

    # ─── 上下文管理 ────────────────────────────────────────────────

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


# ──────────────────────────────────────────────────────────────────
# Reader (调试 / 单测; 生产读侧由 Rust 实现)
# ──────────────────────────────────────────────────────────────────


class SignalSHMReader:
    """信号读端 (Python 版, 调试用).

    生产环境 HFT 读端是 ``src/signal_shm_reader.rs`` 的 Rust 实现, 零拷贝
    + cache line aligned + 显式 atomic load. 本类用 Python 实现给单测和
    调试脚本使用.
    """

    def __init__(self, path: Path, slot_count: int, mm: mmap.mmap) -> None:
        self._path = path
        self._slot_count = slot_count
        self._mm = mm
        self._closed = False

    @classmethod
    def open(cls, path: str | Path) -> SignalSHMReader:
        p = Path(path)
        if not p.exists():
            raise FileNotFoundError(f"SignalSHM region 不存在: {p}")
        size = p.stat().st_size
        if size < HEADER_SIZE:
            raise ValueError(f"SignalSHM region 文件过小 {size} < {HEADER_SIZE}")

        fd = os.open(str(p), os.O_RDONLY)
        try:
            mm = mmap.mmap(fd, size, access=mmap.ACCESS_READ)
        finally:
            os.close(fd)

        # 校验 header
        header = bytes(mm[0:HEADER_SIZE])
        magic, version, slot_count, slot_size, _writer_pid, _ts = unpack_header(header)
        if magic != MAGIC:
            mm.close()
            raise ValueError(f"SignalSHM magic mismatch: {magic!r} != {MAGIC!r}")
        if version != VERSION:
            mm.close()
            raise ValueError(f"SignalSHM version {version} != 期望 {VERSION}")
        if slot_size != SLOT_SIZE:
            mm.close()
            raise ValueError(f"SignalSHM slot_size {slot_size} != 期望 {SLOT_SIZE}")

        return cls(p, slot_count, mm)

    def read(self, symbol: str) -> Signal | None:
        """读取 symbol 的最新信号; 返回 None 表示不存在或重试耗尽.

        seqlock 读协议:

        1. 读 ``seq_before``
        2. 若 ``seq_before`` 是奇数 → 重试 (writer 正在写)
        3. 读完整 slot payload
        4. 读 ``seq_after``
        5. 若 ``seq_before == seq_after`` 且为偶数 → payload 可信
        6. 否则重试
        """
        base = slot_index(symbol, self._slot_count)
        for probe in range(PROBE_LIMIT):
            idx = (base + probe) % self._slot_count
            result = self._read_slot_seqlock(idx)
            if result is None:
                continue
            if result.symbol == symbol and result.ts_ns > 0:
                return result
            # 槽位空或被别的 symbol 占, 继续探针
        return None

    def _read_slot_seqlock(self, idx: int) -> Signal | None:
        off = HEADER_SIZE + idx * SLOT_SIZE
        for _ in range(SEQLOCK_READ_RETRY):
            seq_before = struct.unpack_from("<Q", self._mm, off)[0]
            if seq_before & 1:
                # writer 正在写
                continue
            buf = bytes(self._mm[off : off + SLOT_SIZE])
            seq_after = struct.unpack_from("<Q", self._mm, off)[0]
            if seq_after != seq_before:
                # 被打断, 重试
                continue
            # 稳定快照
            _seq, symbol, score, confidence, ts_ns, source, flags = unpack_slot(buf)
            if ts_ns == 0:
                return None  # 空槽
            return Signal(
                symbol=symbol,
                score=score,
                confidence=confidence,
                ts_ns=ts_ns,
                source=source,
                flags=flags,
                seq=seq_before,
            )
        return None  # 重试耗尽

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._mm.close()
        finally:
            self._closed = True

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


# ──────────────────────────────────────────────────────────────────
# 工具 helper
# ──────────────────────────────────────────────────────────────────


def _pid_alive(pid: int) -> bool:
    """跨平台 pid 存活探测.

    Linux/macOS: ``os.kill(pid, 0)``
    - 成功 → 同用户存活
    - ``ProcessLookupError`` (ESRCH) → 进程不在
    - ``PermissionError`` (EPERM) → 进程存在但跨用户无信号权限,视为 alive
    - ``OSError`` → 进程不在

    Windows: 使用 kernel32.OpenProcess + GetExitCodeProcess 探测,
    避免 ``os.kill(pid, 0)`` 在 Windows 上的非标准行为.

    错误分诊（2026-09-16 并发与判活专项 LV-B0-01，与 my_trader_pkg.common.proc_util.pid_alive
    单源同一口径）: OpenProcess 打不开时 87 (ERROR_INVALID_PARAMETER) = pid
    不存在 → 死; 其余（典型 5 = ERROR_ACCESS_DENIED，异账户/SYSTEM 持有者）
    → 保守按活。一律按死会把「打不开的活持有者」误判可接管 → SHM 双写者
    （09-06 daily.lock 被穿同族）。GetExitCodeProcess 失败同样保守按活。
    """
    if pid <= 0:
        return False
    if sys.platform == "win32":
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
            if not handle:
                # 87 = pid 不存在 → 死; 其余（5=无权等）→ 保守按活
                return ctypes.get_last_error() != 87
            try:
                exit_code = wintypes.DWORD()
                if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return True
                return exit_code.value == STILL_ACTIVE
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            logger.warning("_pid_alive(%d): kernel32 探测失败，保守返回 True", pid, exc_info=True)
            return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
