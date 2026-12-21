"""AI/Worker → HFT 单向信号共享内存布局 (AI Native Sprint 1 / 路线图 §4.6).

定位
----
**写侧在 AI / Worker 域**(慢路径, 允许 LLM 推理几秒钟产生一个信号),
**读侧在 HFT 域**(纳秒级 ``on_tick`` 只读 mmap). 两侧通过本模块定义的
固定布局 + seqlock 协议无锁通信:

- 一个 shm region 容纳 :data:`SLOT_COUNT` 个固定大小 slot
- 每个 slot 用 ``hash(symbol) % SLOT_COUNT`` 选址, 冲突时探针 ≤ :data:`PROBE_LIMIT` 个
- 每次写入用 seqlock(写前 seq+1 = odd, 写完 seq+1 = even)
- 读端读到 odd 表示写入中, 放弃或重试

为什么不用 IPC / SHM Queue / Redis
-----------------------------------
HFT 域 ``on_tick`` 在 < 100ns 内必须返回; **任何系统调用 / 锁 / 网络都不可
接受**. mmap 共享内存的"读"动作就是一次 cache line 加载, 单 reader 无锁,
完美匹配红线 R1.

红线 R1 落地证据
----------------
- 本模块**不 import 任何 HFT 业务模块**, 仅依赖标准库(``struct``, ``hashlib``).
- 反过来 HFT Rust 读端(``src/signal_shm_reader.rs``, Sprint 2 落地)
  **不 import 任何 Python 模块**, 直接通过 ``mmap()`` syscall + 字节偏移读.
- 因此**Python 写端崩溃绝对不会拖垮 Rust 读端**, 反之亦然.

布局
----
::

    ┌─────────────────── Header (固定 64 B) ──────────────────┐
    │ magic[8] │ version (u32) │ slot_count (u32)              │
    │ slot_size (u32) │ writer_pid (u32) │ created_ts_ns (u64) │
    │ reserved[32]                                              │
    ├──────────────────── Slot 0 (128 B) ────────────────────┤
    │ seq (u64) │ symbol[16] │ score (f64) │ confidence (f64) │
    │ ts_ns (u64) │ source (u32) │ flags (u32) │ reserved[72] │
    ├──────────────────── Slot 1 (128 B) ────────────────────┤
    │ ...                                                       │
    └──────────────────────────────────────────────────────────┘

- ``seq`` 偶数 = 稳定可读, 奇数 = 写入中(seqlock 协议)
- ``symbol`` ASCII '\\0' padded, 冲突探针时用来核对槽位是否属于本 symbol
- ``source`` 1=Worker / 2=AI Agent / 3=Research / 4=Manual
- ``flags`` bit0 = expired, bit1 = override(探针耗尽强写)
"""

from __future__ import annotations

import hashlib
import struct
from dataclasses import dataclass
from typing import Final

# ──────────────────────────────────────────────────────────────────
# 协议常量 (Python ↔ Rust 共享; Rust 端 #[repr(C)] 必须与此对齐)
# ──────────────────────────────────────────────────────────────────

MAGIC: Final[bytes] = b"HXAISIG\x01"  # 8 字节魔数 (尾字节也是 schema 版本指示)
VERSION: Final[int] = 1

HEADER_SIZE: Final[int] = 64
SLOT_SIZE: Final[int] = 128
SLOT_COUNT: Final[int] = 1024
SYMBOL_BYTES: Final[int] = 16
PROBE_LIMIT: Final[int] = 4

TOTAL_SIZE: Final[int] = HEADER_SIZE + SLOT_SIZE * SLOT_COUNT  # 64 + 128*1024 = 131_136

# Source 枚举 (与 Rust 侧 enum 同 u32 编码)
SOURCE_UNKNOWN: Final[int] = 0
SOURCE_WORKER: Final[int] = 1
SOURCE_AI_AGENT: Final[int] = 2
SOURCE_RESEARCH: Final[int] = 3
SOURCE_MANUAL: Final[int] = 4

# Flags bitmask
FLAG_EXPIRED: Final[int] = 1 << 0
FLAG_OVERRIDE: Final[int] = 1 << 1

# struct 格式: little-endian 显式声明 (跨平台一致)
# Header: magic(8s) version(I) slot_count(I) slot_size(I) writer_pid(I) created_ts_ns(Q) reserved(32s)
_HEADER_STRUCT: Final = struct.Struct("<8sIIIIQ32s")
assert _HEADER_STRUCT.size == HEADER_SIZE, (
    f"Header struct size {_HEADER_STRUCT.size} != {HEADER_SIZE}"
)

# Slot: seq(Q) symbol(16s) score(d) confidence(d) ts_ns(Q) source(I) flags(I) reserved(72s)
_SLOT_STRUCT: Final = struct.Struct("<Q16sddQII72s")
assert _SLOT_STRUCT.size == SLOT_SIZE, f"Slot struct size {_SLOT_STRUCT.size} != {SLOT_SIZE}"


# ──────────────────────────────────────────────────────────────────
# 公共数据类 (读端解码后的结果, 不直接 mmap)
# ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Signal:
    """从 SHM 读出的稳定信号快照."""

    symbol: str
    score: float
    confidence: float
    ts_ns: int
    source: int
    flags: int = 0
    seq: int = 0  # 仅调试用; reader 看到的偶数 seq

    @property
    def is_expired(self) -> bool:
        return bool(self.flags & FLAG_EXPIRED)

    @property
    def is_override(self) -> bool:
        return bool(self.flags & FLAG_OVERRIDE)


# ──────────────────────────────────────────────────────────────────
# 工具函数: symbol → slot 探针起点
# ──────────────────────────────────────────────────────────────────


def slot_index(symbol: str, slot_count: int = SLOT_COUNT) -> int:
    """计算 symbol 的主槽位索引 (冲突时调用方继续探针).

    用 BLAKE2b 64-bit 截断作为哈希函数 — 比 Python builtin ``hash()`` 稳定
    (后者跨进程随机化), 也避免简单 hash 的低质量分布.
    """
    h = hashlib.blake2b(symbol.encode("ascii", errors="replace"), digest_size=8).digest()
    return int.from_bytes(h, "little") % slot_count


def encode_symbol(symbol: str) -> bytes:
    """将 symbol 编码为 SYMBOL_BYTES 字节定长 ASCII(右侧 \\0 padding).

    超长截断 — 真实场景 A 股 symbol 最长 ``688999.SH`` = 9 字节, 留出余量.
    """
    raw = symbol.encode("ascii", errors="replace")
    if len(raw) > SYMBOL_BYTES:
        raw = raw[:SYMBOL_BYTES]
    return raw.ljust(SYMBOL_BYTES, b"\x00")


def decode_symbol(raw: bytes) -> str:
    """从定长字节中解出 symbol(去除 \\0 padding)."""
    return raw.rstrip(b"\x00").decode("ascii", errors="replace")


def pack_header(
    *,
    version: int,
    slot_count: int,
    slot_size: int,
    writer_pid: int,
    created_ts_ns: int,
) -> bytes:
    return _HEADER_STRUCT.pack(
        MAGIC, version, slot_count, slot_size, writer_pid, created_ts_ns, b"\x00" * 32
    )


def unpack_header(buf: bytes) -> tuple[bytes, int, int, int, int, int]:
    """返回 ``(magic, version, slot_count, slot_size, writer_pid, created_ts_ns)``."""
    magic, version, slot_count, slot_size, writer_pid, created_ts_ns, _reserved = (
        _HEADER_STRUCT.unpack(buf)
    )
    return magic, version, slot_count, slot_size, writer_pid, created_ts_ns


def pack_slot(
    *,
    seq: int,
    symbol: str,
    score: float,
    confidence: float,
    ts_ns: int,
    source: int,
    flags: int = 0,
) -> bytes:
    return _SLOT_STRUCT.pack(
        seq,
        encode_symbol(symbol),
        score,
        confidence,
        ts_ns,
        source,
        flags,
        b"\x00" * 72,
    )


def unpack_slot(buf: bytes) -> tuple[int, str, float, float, int, int, int]:
    """返回 ``(seq, symbol, score, confidence, ts_ns, source, flags)``."""
    seq, raw_symbol, score, confidence, ts_ns, source, flags, _reserved = _SLOT_STRUCT.unpack(buf)
    return seq, decode_symbol(raw_symbol), score, confidence, ts_ns, source, flags
