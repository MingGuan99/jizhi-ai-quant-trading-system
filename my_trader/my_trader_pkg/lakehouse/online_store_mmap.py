"""MMap Online Store — 无 daemon 跨进程特征查询 (Phase 2 S2.3 后续, 共享服务器场景).

定位
====
``feature_server.py`` 的 ``OnlineStore`` 抽象的 mmap 实现。Dev/test 用
``InMemoryOnlineStore`` 进程内字典够; 生产里 strategy_worker / agent /
web_monitor 三方都要读最新特征, 进程间不能共享 Python dict, 又因为部署在
共享服务器上**禁止依赖 Redis / Postgres 等外部 daemon**, 所以走 mmap
共享内存。

为什么不用 Redis / SQLite / Postgres
-------------------------------------
- **Redis**: 共享机器禁装外部 daemon (运维约束)。
- **SQLite**: 多进程并发写有 WAL 锁; A 股盘中 materialize 几千 entity 撞锁。
- **Postgres**: 同 Redis, 还要再起一个 daemon + 协调端口/账号。
- **mmap**: 零 daemon, 单 writer 多 reader 无锁, 读 = cache line 加载,
  共享机上各用户各自 open 自己的 reader, 互不影响。

与 ``signal_shm_writer`` 的关系
---------------------------------
本模块**复用** ``signal_shm_writer`` 的 seqlock + single-writer-per-file 协议
(同样的 odd→write→even 协议), 但布局不一样:

- ``signal_shm``: 定长 slot, payload 是固定的 (score, confidence, ts_ns)
- ``MMapOnlineStore``: **变长** entity_key (tuple) + **变长** payload
  (dict[feature_name → value]) 用 orjson 序列化后塞进可配置大小的 slot

布局
====
一个 FeatureView 一个 mmap 文件 (避免不同 view feature 数/类型导致的对齐
冲突)。文件名 ``<view_name>.shm``, 存到 ``base_dir`` 下。

::

    ┌─── Header (128 B) ───────────────────────────────────────┐
    │ magic[8] = HXFEAT\\x01\\x01                              │
    │ version (u32) │ slot_count (u32) │ slot_size (u32)        │
    │ entity_key_max (u16) │ payload_max (u16)                  │
    │ writer_pid (u32) │ created_ts_ns (u64)                    │
    │ view_name[32] (ASCII)                                     │
    │ reserved[?]                                                │
    ├─── Slot 0 (slot_size B, 默认 512) ──────────────────────┤
    │ seq (u64) │ entity_hash (u64) │ ts_ns (u64)               │  ← 32 B fixed
    │ flags (u32) │ entity_key_len (u16) │ payload_len (u16)    │
    │ entity_key_bytes[entity_key_max] (默认 64 B)              │
    │ payload_bytes[payload_max] (默认 416 B = 512-32-64)       │
    ├─── Slot 1 ──────────────────────────────────────────────┤
    │ ...                                                        │
    └────────────────────────────────────────────────────────────┘

- ``seq`` 偶=稳定 / 奇=写入中 (seqlock, 跟 signal_shm 同协议)
- ``entity_hash`` = BLAKE2b 64-bit of entity_key_bytes; 比 Python ``hash()``
  稳定 (后者跨进程随机化), lookup 用它做主键, 探针碰撞才看 bytes
- 探针 ≤ ``PROBE_LIMIT`` 次, 全失败覆盖主槽 + 标 ``FLAG_OVERRIDE``

跨 OS
=====
- Linux: ``base_dir`` 推荐 ``/dev/shm/hx_feat/`` (tmpfs, 真正内存盘)
- Windows: 任意目录 (``mmap`` 直接映射普通文件), 默认 ``data/online_store/``
- macOS: 同 Linux

红线对齐
========
- R1 HFT 延迟: 本模块和 ``signal_shm_writer`` 一样, 在 AI/Worker 域写,
  HFT 域不读 (HFT 用 ``signal_shm`` 不用 feature store)。
- R2 进程隔离: 没有 daemon 进程, 各调用方独立 mmap, 一方崩溃不影响别人。
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import math
import mmap
import os
import struct
import sys
import threading
import time
import weakref
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Self

import orjson

from my_trader_pkg.lakehouse.feature_server import OnlineStore

logger = logging.getLogger("hx.lakehouse.online_store_mmap")


# mypy 钉死 platform=linux（生产对齐），直接比较 sys.platform 会被折叠为恒真/恒假；
# 经函数/模块常量解折叠（调用方只见 bool 注解），保留运行时平台分支。
def _is_linux_like() -> bool:
    return sys.platform.startswith("linux") or sys.platform == "darwin"


_IS_WINDOWS: bool = sys.platform == "win32"

# 跨平台 file lock primitive (修 #4 #5 启动 race)。
# 实现已收敛到共享库 common/audit (AR-03 / CI SPEC R11, 2026-08-27) ——
# 包域禁止第二份 msvcrt/fcntl 拷贝; 此处仅保留薄委托保住模块内命名。


def _lock_fd(fd: int) -> None:
    # 共享 flock_ex 失败返回 False (吞 OSError); 本模块原语义 = 取不到锁要抛
    # (启动 race 防护宁炸勿默过), 故显式转回异常。
    from my_trader_pkg.common.audit import flock_ex

    if not flock_ex(fd, 1):
        raise OSError(f"跨进程文件锁获取失败 fd={fd}")


def _unlock_fd(fd: int) -> None:
    from my_trader_pkg.common.audit import flock_un

    flock_un(fd, 1)


# ──────────────────────────────────────────────────────────────────
# 协议常量
# ──────────────────────────────────────────────────────────────────


MAGIC: Final[bytes] = b"HXFEAT\x01\x01"  # 8 字节; 尾两字节预留 schema 版本递增
VERSION: Final[int] = 1

HEADER_SIZE: Final[int] = 128
SLOT_FIXED_HEADER_SIZE: Final[int] = 32  # seq+entity_hash+ts_ns+flags+entity_key_len+payload_len
VIEW_NAME_BYTES: Final[int] = 32

DEFAULT_SLOT_COUNT: Final[int] = 8192
DEFAULT_SLOT_SIZE: Final[int] = 512
DEFAULT_ENTITY_KEY_MAX: Final[int] = 64
DEFAULT_PAYLOAD_MAX: Final[int] = 416  # = 512 - 32 - 64

PROBE_LIMIT: Final[int] = 4
SEQLOCK_READ_RETRY: Final[int] = 8

# Flags
FLAG_OVERRIDE: Final[int] = 1 << 1  # 探针耗尽强写; 与 signal_shm 同 bit 位

# Header struct: <8sIIIHHIQ32s60s>
#   magic(8s) version(I) slot_count(I) slot_size(I)
#   entity_key_max(H) payload_max(H) writer_pid(I) created_ts_ns(Q)
#   view_name(32s) reserved(60s)
_HEADER_STRUCT: Final = struct.Struct("<8sIIIHHIQ32s60s")
assert _HEADER_STRUCT.size == HEADER_SIZE, (
    f"Header struct size {_HEADER_STRUCT.size} != {HEADER_SIZE}"
)

# Slot fixed header: <QQQIHH> = 32 B
#   seq(Q) entity_hash(Q) ts_ns(Q) flags(I) entity_key_len(H) payload_len(H)
_SLOT_HDR_STRUCT: Final = struct.Struct("<QQQIHH")
assert _SLOT_HDR_STRUCT.size == SLOT_FIXED_HEADER_SIZE, (
    f"Slot header struct size {_SLOT_HDR_STRUCT.size} != {SLOT_FIXED_HEADER_SIZE}"
)


# ──────────────────────────────────────────────────────────────────
# 编解码 helpers
# ──────────────────────────────────────────────────────────────────


def _serialize_entity_key(key: tuple[Any, ...]) -> bytes:
    """tuple → orjson bytes。orjson 不支持 tuple, 转 list。"""
    return orjson.dumps(list(key))


def _sanitize_value(v: Any) -> Any:
    """递归把 NaN / Inf / -Inf 替换为 None; dict/list/tuple 内部也洗。

    Round-1 修复只洗顶层 dict, list/dict/tuple 嵌套里的 NaN 仍让 orjson 抛
    JSONEncodeError(Round-2 review P1-#1)。Arrow→pandas→to_pylist 的 list 列
    一行就是嵌套结构,必须递归处理。tuple 一律降为 list(orjson 不支持 tuple)。
    """
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, dict):
        return {k: _sanitize_value(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_sanitize_value(x) for x in v]
    return v


def _sanitize_floats(d: dict[str, Any]) -> dict[str, Any]:
    """顶层 dict 入口; 嵌套委托 _sanitize_value。

    与 InMemoryOnlineStore 的"保留 NaN 原样"行为不一致是有意为之: NaN/Inf
    在 orjson 里抛, 让整 batch 失败成本远大于损失这一字段。统一以 None 表示
    "该字段无效值"。调用方在 InMemory↔MMap 间切换时应一律用 ``is None`` 判
    (不要用 ``math.isnan`` —— None 上抛 TypeError)。
    """
    return {k: _sanitize_value(v) for k, v in d.items()}


def _serialize_payload(d: dict[str, Any]) -> bytes:
    return orjson.dumps(_sanitize_floats(d))


def _deserialize_payload(b: bytes) -> dict[str, Any]:
    return orjson.loads(b)


def _entity_hash(entity_key_bytes: bytes) -> int:
    """BLAKE2b 64-bit; 跨进程稳定 (Python ``hash()`` 加了 SipHash random seed)。"""
    return int.from_bytes(
        hashlib.blake2b(entity_key_bytes, digest_size=8).digest(),
        "little",
    )


def _validate_view_name(name: str) -> None:
    """严格校验 view_name (修 #7)。

    - 字符集只允许 ``[a-zA-Z0-9_]``: 避免转义后不同 view_name 撞到同一 .shm
      文件 (如 "a/b" 和 "a_b" 在原 _view_path 都 → "a_b.shm")
    - 长度上限 = VIEW_NAME_BYTES (32): header 里 view_name 字段是 32B 定长,
      超长会被静默截断, 导致 reader register 同名时 file_view != view_name
      → ValueError, writer 自洽但 reader 端炸
    """
    if not name:
        raise ValueError("view_name 不能为空")
    if len(name) > VIEW_NAME_BYTES:
        raise ValueError(
            f"view_name 长度 {len(name)} > 上限 {VIEW_NAME_BYTES} "
            f"(header view_name[32] 截断后 reader 会拒绝)"
        )
    # 注意: Python str.isalnum() 对中文等 unicode 字母也返 True, 必须配 c.isascii() 卡死字符集
    if not all(c.isascii() and (c.isalnum() or c == "_") for c in name):
        raise ValueError(
            f"view_name {name!r} 只允许 [a-zA-Z0-9_] (防止转义后不同名字撞到同一 .shm 文件)"
        )


def _encode_view_name(name: str) -> bytes:
    # 调用前应已通过 _validate_view_name; 此处仍做防御性截断
    raw = name.encode("ascii", errors="replace")
    if len(raw) > VIEW_NAME_BYTES:
        raw = raw[:VIEW_NAME_BYTES]
    return raw.ljust(VIEW_NAME_BYTES, b"\x00")


def _decode_view_name(raw: bytes) -> str:
    return raw.rstrip(b"\x00").decode("ascii", errors="replace")


def _pid_alive(pid: int) -> bool:
    """跨平台 pid 存活探测 (修 #2)。

    Linux/macOS: ``os.kill(pid, 0)``
    - 成功 → 同用户存活
    - ``ProcessLookupError`` (ESRCH) → 进程不在
    - ``PermissionError`` (EPERM) → 进程**存在**但跨用户无信号权限,
      共享服务器 multi-tenant 场景必须视为 alive, 否则 user B 接管
      user A 的 writer 会破坏 single-writer 协议

    Windows: 简化为始终 True(没有 cheap 跨进程信号 API);
    错杀代价是用户重启 worker 时手动清 .shm, 比误判 dead 双写安全
    """
    if pid <= 0:
        return False
    if sys.platform == "win32":
        return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # 跨用户 pid 仍存活
        return True
    except OSError:
        return False


# ──────────────────────────────────────────────────────────────────
# 跨进程 file lock (修 #4 #5) + 同进程 writer 注册表 (修 #6)
# ──────────────────────────────────────────────────────────────────


@contextlib.contextmanager
def _writer_create_lock(view_path: Path) -> Iterator[None]:
    """跨进程独占锁, 保护 open_or_create 的 check + truncate + write header 全段。

    单独用 ``<path>.lock`` 文件做锁, 不复用 .shm 本身 — 因为 mmap 后 fd
    关闭锁也会释放, 起不到保护启动 race 的作用。锁文件残留无害(下次直接
    open 拿锁)。
    """
    lock_path = view_path.with_suffix(view_path.suffix + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        _lock_fd(fd)
        yield
    finally:
        _unlock_fd(fd)
        os.close(fd)


# 同进程内已 active 的 writer handle 注册表 (修 #6)
# 防 same-pid 双 MMapOnlineStore 实例打开同 view 文件破坏 seqlock
_active_writers_lock: Final = threading.Lock()
_active_writers: dict[Path, weakref.ref[Any]] = {}


def _claim_writer_slot(path: Path, handle: Any) -> None:
    abs_path = path.resolve()
    with _active_writers_lock:
        existing = _active_writers.get(abs_path)
        if existing is not None:
            ref = existing()
            if ref is not None and not getattr(ref, "_closed", True):
                raise RuntimeError(
                    f"MMapOnlineStore: 同进程已有 writer 持有 {abs_path}; "
                    f"single-writer 原则禁止双实例 (上一个 writer 还没 close)"
                )
        _active_writers[abs_path] = weakref.ref(handle)


def _release_writer_slot(path: Path, handle: Any) -> None:
    abs_path = path.resolve()
    with _active_writers_lock:
        existing = _active_writers.get(abs_path)
        if existing is not None and existing() is handle:
            del _active_writers[abs_path]


def default_base_dir() -> Path:
    """跨 OS 的默认 mmap 目录,**必须返回绝对路径**。

    - Linux/macOS: ``/dev/shm/hx_feat`` (tmpfs, 进程崩溃 / 重启清空, 适合 online cache 语义)
    - Windows: ``%LOCALAPPDATA%/hx_feat`` 或 ``%USERPROFILE%/.hx_feat``
    - 容器/受限环境 Linux: fallback 到 ``Path.home() / ".cache" / "hx_feat"``

    Round-2 review P1-#5: Windows 之前 fallback 是相对路径 ``Path("data/online_store")``,
    跨进程不同 cwd 时 writer/reader 永远连不到同一 mmap; 现在统一返回绝对路径,
    服务化部署 WorkingDirectory 不同也能共享 mmap。

    本函数**只在 writer 路径**(MMapOnlineStore.__init__ 已在外层守卫)mkdir,
    reader 模式构造时也调本函数但仅用于路径计算 — Round-2 P2: mkdir 副作用
    放到 _ensure_base_dir() 由调用方决定何时建。
    """
    if _is_linux_like():
        candidate = Path("/dev/shm/hx_feat")
        # 不在这里 mkdir, 由 MMapOnlineStore.__init__ 守卫决定
        if candidate.parent.exists():
            return candidate
        # /dev/shm 不存在 (容器/受限环境), fallback 到 home cache
        return Path.home() / ".cache" / "hx_feat"
    if _IS_WINDOWS:  # 平台分支运行时动态
        # 优先 LOCALAPPDATA (Windows 服务用户也通常有), 退到 USERPROFILE
        base = os.environ.get("LOCALAPPDATA") or os.environ.get("USERPROFILE")
        if base:
            return Path(base) / "hx_feat"
        # 极端 fallback: home (绝对路径)
        return Path.home() / "hx_feat"
    # 其他 (Cygwin / BSD): home cache
    return Path.home() / ".cache" / "hx_feat"


# ──────────────────────────────────────────────────────────────────
# View handle — 一个 view 一个 mmap 文件
# ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class _ViewConfig:
    slot_count: int
    slot_size: int
    entity_key_max: int
    payload_max: int

    def total_size(self) -> int:
        return HEADER_SIZE + self.slot_count * self.slot_size

    def validate(self, view_name: str) -> None:
        if self.slot_size < SLOT_FIXED_HEADER_SIZE + self.entity_key_max + self.payload_max:
            raise ValueError(
                f"view {view_name!r}: slot_size={self.slot_size} 不够装 "
                f"header({SLOT_FIXED_HEADER_SIZE}) + entity_key_max({self.entity_key_max}) "
                f"+ payload_max({self.payload_max})"
            )
        if self.slot_count <= 0:
            raise ValueError(f"view {view_name!r}: slot_count 必须 > 0")
        if self.entity_key_max > 65535 or self.payload_max > 65535:
            raise ValueError(
                f"view {view_name!r}: entity_key_max / payload_max 必须 ≤ 65535 (u16 上限)"
            )


class _ViewHandle:
    """一个 view 的 mmap 状态。writer 模式持有 ``_local_seq`` 表; reader 不写。"""

    def __init__(
        self,
        view_name: str,
        path: Path,
        cfg: _ViewConfig,
        mm: mmap.mmap,
        *,
        writable: bool,
    ) -> None:
        self.view_name = view_name
        self.path = path
        self.cfg = cfg
        self._mm = mm
        self._writable = writable
        self._closed = False
        # 仅 writer 用: per-slot seq 单调递增, 避免每次写都先 read
        self._local_seq: dict[int, int] = {}

    # ─── 工厂 ──────────────────────────────────────────────────

    @classmethod
    def open_or_create(
        cls,
        view_name: str,
        path: Path,
        cfg: _ViewConfig,
        *,
        writable: bool,
        overwrite_writer: bool,
    ) -> _ViewHandle:
        cfg.validate(view_name)

        if not writable:
            # reader 模式无需 file lock (单/多 reader 互不影响 + writer 创建期间
            # 的 race 由 writer 端 lock 保证)
            return cls._open_reader(view_name, path, cfg)

        # writer 模式: 整个 check + create + mmap + 接管 header 全程持锁,
        # 防 TOCTOU race (#4: 两进程同时 path.exists() 都为 False; #5: writer A
        # truncate 后还没 write header, writer B 看到 magic=0 fall-through 接管)
        path.parent.mkdir(parents=True, exist_ok=True)
        with _writer_create_lock(path):
            handle = cls._open_writer(view_name, path, cfg, overwrite_writer=overwrite_writer)
        # 拿到 lock 范围内已完成 mmap + 注册同进程 writer slot, 不需再持锁
        return handle

    @classmethod
    def _open_reader(cls, view_name: str, path: Path, cfg: _ViewConfig) -> _ViewHandle:
        if not path.exists():
            raise FileNotFoundError(f"MMapOnlineStore reader 模式打开 {path} 失败: 文件不存在")
        with path.open("rb") as f:
            header_bytes = f.read(HEADER_SIZE)
        if len(header_bytes) < HEADER_SIZE:
            raise ValueError(
                f"MMapOnlineStore reader: {path} 头部不完整 ({len(header_bytes)}B"
                f" < {HEADER_SIZE}B), 文件可能被截断或正在创建"
            )
        file_cfg, file_view = cls._decode_header(header_bytes)
        if file_view != view_name:
            raise ValueError(
                f"MMapOnlineStore: 文件 {path} view 名 {file_view!r} != 期望 {view_name!r}"
            )
        cfg = file_cfg  # reader 以文件为准
        total = cfg.total_size()

        fd = os.open(str(path), os.O_RDONLY)
        try:
            mm = mmap.mmap(fd, total, access=mmap.ACCESS_READ)
        finally:
            os.close(fd)
        return cls(view_name, path, cfg, mm, writable=False)

    @classmethod
    def _open_writer(
        cls,
        view_name: str,
        path: Path,
        cfg: _ViewConfig,
        *,
        overwrite_writer: bool,
    ) -> _ViewHandle:
        # 在 _writer_create_lock 内调用; 跨进程已互斥
        total = cfg.total_size()

        if path.exists():
            cls._check_existing_writer(path, overwrite_writer)
            if path.stat().st_size != total:
                logger.info(
                    "MMapOnlineStore: %s 现有大小 %s != 期望 %s, 重新分配",
                    path,
                    path.stat().st_size,
                    total,
                )
                path.unlink()

        if not path.exists():
            # 真原子创建: 先在 tmp 路径写完整 header + 全 0 slots, 再 os.replace 到目标 path。
            # 解决 Round-2 P1-#3: 原来 path.open("wb") + truncate + write header 会留下
            # "truncate 后但 header 未写完" 的窗口, reader 在另一进程看到的文件已存在
            # 但 magic 是全 0 → _decode_header ValueError。os.replace 在 POSIX 和
            # Windows (Python 3.3+) 上都是原子操作, reader 要么看不到文件, 要么看到完整 header。
            tmp_path = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
            try:
                with tmp_path.open("wb") as f:
                    f.truncate(total)
                    f.seek(0)
                    f.write(
                        _HEADER_STRUCT.pack(
                            MAGIC,
                            VERSION,
                            cfg.slot_count,
                            cfg.slot_size,
                            cfg.entity_key_max,
                            cfg.payload_max,
                            os.getpid(),
                            time.time_ns(),
                            _encode_view_name(view_name),
                            b"\x00" * 60,
                        )
                    )
                os.replace(str(tmp_path), str(path))
            except Exception:
                # 失败清理 tmp, 不污染 base_dir
                with contextlib.suppress(OSError):
                    tmp_path.unlink(missing_ok=True)
                raise

        fd = os.open(str(path), os.O_RDWR)
        try:
            mm = mmap.mmap(fd, total, access=mmap.ACCESS_WRITE)
        finally:
            os.close(fd)

        # 接管: 更新 writer_pid (在 lock 内, reader 不会读到撕裂)
        mm[0:HEADER_SIZE] = _HEADER_STRUCT.pack(
            MAGIC,
            VERSION,
            cfg.slot_count,
            cfg.slot_size,
            cfg.entity_key_max,
            cfg.payload_max,
            os.getpid(),
            time.time_ns(),
            _encode_view_name(view_name),
            b"\x00" * 60,
        )
        mm.flush(0, HEADER_SIZE)

        handle = cls(view_name, path, cfg, mm, writable=True)
        # 拦同进程多实例 (#6) — 必须在 mmap 成功后做, 这样异常路径不留半截 claim
        try:
            _claim_writer_slot(path, handle)
        except RuntimeError:
            handle.close()
            raise
        return handle

    @staticmethod
    def _check_existing_writer(path: Path, overwrite: bool) -> None:
        """在 _writer_create_lock 内调用。
        放弃磁盘上奇怪状态的"沉默接管"姿态 (#3): magic 不符直接 raise,
        不再让 base_dir 误配损坏其他文件。
        """
        size = path.stat().st_size
        if size < HEADER_SIZE:
            # 可能是上次 writer crash 后留下的 0/部分文件
            if not overwrite:
                raise RuntimeError(
                    f"MMapOnlineStore {path} 存在但大小 {size}B < HEADER_SIZE({HEADER_SIZE}B); "
                    f"疑似 crash 残留, 传 overwrite_writer=True 强制重建"
                )
            logger.warning("MMapOnlineStore: 覆盖未完成 header 的 region %s (size=%d)", path, size)
            return
        with path.open("rb") as f:
            header_bytes = f.read(HEADER_SIZE)
        if header_bytes[:8] != MAGIC:
            if not overwrite:
                raise RuntimeError(
                    f"MMapOnlineStore {path} 存在但 magic 不符 ({header_bytes[:8]!r} != {MAGIC!r}); "
                    f"该文件不是 MMapOnlineStore region, 拒绝接管 (防止误配 base_dir 损坏他人数据); "
                    f"传 overwrite_writer=True 强制覆盖, 或移走该文件"
                )
            logger.warning(
                "MMapOnlineStore: 强制覆盖 magic 不符的 region %s (magic=%r)",
                path,
                header_bytes[:8],
            )
            return
        _magic, _v, _sc, _ss, _ekm, _pm, prev_pid, _ts, _vn, _r = _HEADER_STRUCT.unpack(
            header_bytes
        )
        if prev_pid and prev_pid != os.getpid() and _pid_alive(prev_pid):
            if not overwrite:
                raise RuntimeError(
                    f"MMapOnlineStore {path} 已被 PID={prev_pid} 占用 (single-writer 原则); "
                    f"传 overwrite_writer=True 强制接管 (请确认前任进程已死)"
                )
            logger.warning(
                "MMapOnlineStore: 强制覆盖被 PID=%d 占用的 region %s",
                prev_pid,
                path,
            )

    @staticmethod
    def _decode_header(buf: bytes) -> tuple[_ViewConfig, str]:
        (
            magic,
            version,
            slot_count,
            slot_size,
            entity_key_max,
            payload_max,
            _writer_pid,
            _created_ts_ns,
            view_name_raw,
            _reserved,
        ) = _HEADER_STRUCT.unpack(buf)
        if magic != MAGIC:
            raise ValueError(f"MMapOnlineStore magic mismatch: {magic!r} != {MAGIC!r}")
        if version != VERSION:
            raise ValueError(f"MMapOnlineStore version {version} != 期望 {VERSION}")
        cfg = _ViewConfig(
            slot_count=slot_count,
            slot_size=slot_size,
            entity_key_max=entity_key_max,
            payload_max=payload_max,
        )
        return cfg, _decode_view_name(view_name_raw)

    # ─── 内部: slot 寻址 + 序列化 ─────────────────────────────

    def _slot_offset(self, idx: int) -> int:
        return HEADER_SIZE + idx * self.cfg.slot_size

    def _read_slot_header(self, idx: int) -> tuple[int, int, int, int, int, int]:
        """返回 ``(seq, entity_hash, ts_ns, flags, entity_key_len, payload_len)``。"""
        off = self._slot_offset(idx)
        buf = bytes(self._mm[off : off + SLOT_FIXED_HEADER_SIZE])
        return _SLOT_HDR_STRUCT.unpack(buf)

    def _read_slot_payload(self, idx: int, entity_key_len: int, payload_len: int) -> bytes:
        """读 entity_key_bytes + payload_bytes (按 len 截断)。"""
        off = self._slot_offset(idx) + SLOT_FIXED_HEADER_SIZE
        ek_end = off + entity_key_len
        pl_start = self._slot_offset(idx) + SLOT_FIXED_HEADER_SIZE + self.cfg.entity_key_max
        pl_end = pl_start + payload_len
        return bytes(self._mm[off:ek_end]) + bytes(self._mm[pl_start:pl_end])

    # ─── Writer API ────────────────────────────────────────────

    def put(self, entity_key: tuple[Any, ...], features: dict[str, Any]) -> int:
        """seqlock 写入; 返回最终使用的 slot index。"""
        if not self._writable:
            raise RuntimeError(f"view {self.view_name!r} 是 reader 模式, 不能 put")
        if self._closed:
            raise RuntimeError(f"view {self.view_name!r} 已关闭")

        ek_bytes = _serialize_entity_key(entity_key)
        pl_bytes = _serialize_payload(features)
        if len(ek_bytes) > self.cfg.entity_key_max:
            raise ValueError(
                f"view {self.view_name!r}: entity_key 序列化后 {len(ek_bytes)}B > "
                f"entity_key_max={self.cfg.entity_key_max}B"
            )
        if len(pl_bytes) > self.cfg.payload_max:
            raise ValueError(
                f"view {self.view_name!r}: payload 序列化后 {len(pl_bytes)}B > "
                f"payload_max={self.cfg.payload_max}B"
            )

        ehash = _entity_hash(ek_bytes)
        base = ehash % self.cfg.slot_count
        chosen: int | None = None
        flags = 0

        # 探针: 找空槽或同 entity_hash 的槽
        for probe in range(PROBE_LIMIT):
            idx = (base + probe) % self.cfg.slot_count
            seq, slot_ehash, slot_ts, _flg, _ek_len, _pl_len = self._read_slot_header(idx)
            # 偶数 seq + (空槽 ts=0 / 同 entity) 可占
            if (seq & 1) == 0 and (slot_ts == 0 or slot_ehash == ehash):
                chosen = idx
                break

        if chosen is None:
            chosen = base
            flags |= FLAG_OVERRIDE
            logger.debug(
                "MMapOnlineStore %s: entity_hash=%x 探针 %d 次耗尽, 覆盖主槽 %d",
                self.view_name,
                ehash,
                PROBE_LIMIT,
                base,
            )

        self._write_slot_seqlock(chosen, ehash, ek_bytes, pl_bytes, flags=flags)
        return chosen

    def _write_slot_seqlock(
        self,
        idx: int,
        entity_hash: int,
        ek_bytes: bytes,
        pl_bytes: bytes,
        *,
        flags: int,
    ) -> None:
        """seqlock: seq → odd → 写 payload → seq → even (+2)。"""
        off = self._slot_offset(idx)
        ts_ns = time.time_ns()

        current_seq = self._local_seq.get(idx)
        if current_seq is None:
            # 接管 / 重启: 从 shm 读当前 seq
            current_seq = self._read_slot_header(idx)[0]
            if current_seq & 1:
                current_seq += 1

        # 1. seq → odd (仅改 seq 字段, 8 字节)
        odd_seq = current_seq + 1
        struct.pack_into("<Q", self._mm, off, odd_seq)

        # 2. 写 slot header + entity_key_bytes + payload_bytes
        header_bytes = _SLOT_HDR_STRUCT.pack(
            odd_seq,
            entity_hash,
            ts_ns,
            flags,
            len(ek_bytes),
            len(pl_bytes),
        )
        self._mm[off : off + SLOT_FIXED_HEADER_SIZE] = header_bytes

        ek_off = off + SLOT_FIXED_HEADER_SIZE
        # entity_key 区清零再写, 避免上一次更长的残留干扰按 len 截断
        self._mm[ek_off : ek_off + self.cfg.entity_key_max] = b"\x00" * self.cfg.entity_key_max
        self._mm[ek_off : ek_off + len(ek_bytes)] = ek_bytes

        pl_off = ek_off + self.cfg.entity_key_max
        self._mm[pl_off : pl_off + self.cfg.payload_max] = b"\x00" * self.cfg.payload_max
        self._mm[pl_off : pl_off + len(pl_bytes)] = pl_bytes

        # 3. seq → even
        even_seq = odd_seq + 1
        struct.pack_into("<Q", self._mm, off, even_seq)
        self._local_seq[idx] = even_seq

    # ─── Reader API ────────────────────────────────────────────

    def get(self, entity_key: tuple[Any, ...]) -> dict[str, Any] | None:
        if self._closed:
            raise RuntimeError(f"view {self.view_name!r} 已关闭")
        ek_bytes = _serialize_entity_key(entity_key)
        ehash = _entity_hash(ek_bytes)
        base = ehash % self.cfg.slot_count

        for probe in range(PROBE_LIMIT):
            idx = (base + probe) % self.cfg.slot_count
            result = self._read_slot_seqlock(idx, ehash)
            if result is None:
                continue
            return result
        return None

    def _read_slot_seqlock(self, idx: int, want_hash: int) -> dict[str, Any] | None:
        """seqlock 读: seq_before == seq_after 且偶 → 数据稳定。"""
        off = self._slot_offset(idx)
        for _ in range(SEQLOCK_READ_RETRY):
            seq_before = struct.unpack_from("<Q", self._mm, off)[0]
            if seq_before & 1:
                # writer 写入中
                continue

            # 读完整 header + 变长区
            hdr = self._read_slot_header(idx)
            seq, slot_ehash, slot_ts, _flg, ek_len, pl_len = hdr
            if seq != seq_before:
                continue  # 被打断, 重试

            if slot_ts == 0:
                return None  # 空槽
            if slot_ehash != want_hash:
                return None  # 该 slot 装的是别的 entity (探针继续在外层)

            if ek_len > self.cfg.entity_key_max or pl_len > self.cfg.payload_max:
                logger.warning(
                    "MMapOnlineStore %s: slot %d 长度字段越界 ek=%d pl=%d, 跳过",
                    self.view_name,
                    idx,
                    ek_len,
                    pl_len,
                )
                return None

            pl_off = off + SLOT_FIXED_HEADER_SIZE + self.cfg.entity_key_max
            pl_bytes = bytes(self._mm[pl_off : pl_off + pl_len])

            # 再校验一次 seq (seqlock 收尾)
            seq_after = struct.unpack_from("<Q", self._mm, off)[0]
            if seq_after != seq_before:
                continue

            try:
                return _deserialize_payload(pl_bytes)
            except orjson.JSONDecodeError as e:
                logger.warning(
                    "MMapOnlineStore %s: slot %d payload 解码失败 %s, 跳过",
                    self.view_name,
                    idx,
                    e,
                )
                return None
        return None

    # ─── 维护 ──────────────────────────────────────────────────

    def clear(self) -> None:
        """清空所有 slot (header 保留)。仅 writer 可调。"""
        if not self._writable:
            raise RuntimeError(f"view {self.view_name!r} 是 reader 模式, 不能 clear")
        size = self.cfg.slot_count * self.cfg.slot_size
        self._mm[HEADER_SIZE : HEADER_SIZE + size] = b"\x00" * size
        self._local_seq.clear()
        self._mm.flush()

    def close(self) -> None:
        """关闭 view handle。Round-2 P1-#2 修: flush 抛错时 mm.close 仍必须执行。

        原实现把 flush 和 close 都放 try 内, flush OSError 时 close 跳过 →
        mmap 句柄泄漏 (Windows 上还会让 path.unlink 失败 PermissionError),
        同时 finally 仍设 _closed=True + release_writer_slot 让外部认为关闭成功。
        现在 flush 和 close 各自包 try/except, 互不影响; 异常单独 log 不传播
        (上层 MMapOnlineStore.close 遍历多 handle, 不应被单 handle 故障打断)。
        """
        if self._closed:
            return
        try:
            if self._writable:
                try:
                    self._mm.flush()
                except Exception as e:
                    logger.warning(
                        "MMapOnlineStore %s: mm.flush 失败 (writer 未刷数据可能丢): %s",
                        self.view_name,
                        e,
                    )
            try:
                self._mm.close()
            except Exception as e:
                logger.warning(
                    "MMapOnlineStore %s: mm.close 失败 (句柄可能泄漏): %s",
                    self.view_name,
                    e,
                )
        finally:
            self._closed = True
            if self._writable:
                _release_writer_slot(self.path, self)


# ──────────────────────────────────────────────────────────────────
# MMapOnlineStore — 实现 OnlineStore 接口
# ──────────────────────────────────────────────────────────────────


class MMapOnlineStore(OnlineStore):
    """跨进程 mmap online store。

    用法 (writer)
    -------------
    ::

        store = MMapOnlineStore(base_dir="/dev/shm/hx_feat", mode="rw")
        store.register_view("quote_features", slot_count=8192)
        store.put_batch("quote_features", [
            (("600519.SH",), {"bid": 1900.0, "ask": 1900.5}),
        ])

    用法 (reader, 另一进程)
    ---------------------
    ::

        reader = MMapOnlineStore(base_dir="/dev/shm/hx_feat", mode="r")
        feats = reader.get_many("quote_features", [("600519.SH",)])
        # → [{"bid": 1900.0, "ask": 1900.5}]

    Single Writer 约束
    ------------------
    同一个 view 文件**只能有一个 writer 进程**。多 writer 会破坏 seqlock。
    Reader 数量不限。
    构造时传 ``overwrite_writer=True`` 可强制接管 (用于灾备 / 测试)。
    """

    MODE_READER: Final[str] = "r"
    MODE_WRITER: Final[str] = "rw"

    def __init__(
        self,
        base_dir: str | Path | None = None,
        *,
        mode: str = "rw",
        default_slot_count: int = DEFAULT_SLOT_COUNT,
        default_slot_size: int = DEFAULT_SLOT_SIZE,
        default_entity_key_max: int = DEFAULT_ENTITY_KEY_MAX,
        default_payload_max: int = DEFAULT_PAYLOAD_MAX,
        overwrite_writer: bool = False,
    ) -> None:
        if mode not in (self.MODE_READER, self.MODE_WRITER):
            raise ValueError(f"mode 必须是 'r' 或 'rw', 收到 {mode!r}")
        self._base_dir = Path(base_dir) if base_dir is not None else default_base_dir()
        self._mode = mode
        self._writable = mode == self.MODE_WRITER
        self._defaults = _ViewConfig(
            slot_count=default_slot_count,
            slot_size=default_slot_size,
            entity_key_max=default_entity_key_max,
            payload_max=default_payload_max,
        )
        self._defaults.validate("<default>")
        self._overwrite_writer = overwrite_writer
        self._handles: dict[str, _ViewHandle] = {}

        if self._writable:
            self._base_dir.mkdir(parents=True, exist_ok=True)

    @property
    def base_dir(self) -> Path:
        return self._base_dir

    @property
    def mode(self) -> str:
        return self._mode

    @property
    def registered_views(self) -> tuple[str, ...]:
        return tuple(sorted(self._handles.keys()))

    # ─── 注册 / 懒加载 ──────────────────────────────────────────

    def register_view(
        self,
        view_name: str,
        *,
        slot_count: int | None = None,
        slot_size: int | None = None,
        entity_key_max: int | None = None,
        payload_max: int | None = None,
    ) -> None:
        """显式注册 view。可省略, ``put_batch`` / ``get_many`` 会用 default 自动注册。

        显式注册的好处:
        - writer 启动时一次性创建好所有文件 (失败早暴露)
        - 对不同 view 的容量做差异化配置 (e.g. factor_signal 槽位多)
        """
        _validate_view_name(view_name)
        # 用 ``... is not None`` 区分"传 0"和"未传", 避免把 0 当 falsy 替换为
        # default (#7 配套: register_view 用 `or` 默认填充会把用户传 0 静默吞掉)
        requested = _ViewConfig(
            slot_count=slot_count if slot_count is not None else self._defaults.slot_count,
            slot_size=slot_size if slot_size is not None else self._defaults.slot_size,
            entity_key_max=(
                entity_key_max if entity_key_max is not None else self._defaults.entity_key_max
            ),
            payload_max=payload_max if payload_max is not None else self._defaults.payload_max,
        )

        if view_name in self._handles:
            existing = self._handles[view_name].cfg
            if existing != requested:
                raise ValueError(
                    f"view {view_name!r} 已注册 cfg={existing}, 不能用新 cfg={requested} 二次注册; "
                    f"先 close 再换 cfg, 或第一次 register 时就传对"
                )
            return  # 同 cfg 幂等

        path = self._view_path(view_name)
        self._handles[view_name] = _ViewHandle.open_or_create(
            view_name,
            path,
            requested,
            writable=self._writable,
            overwrite_writer=self._overwrite_writer,
        )
        logger.info(
            "MMapOnlineStore registered view %s @ %s (mode=%s, slots=%d×%dB)",
            view_name,
            path,
            self._mode,
            requested.slot_count,
            requested.slot_size,
        )

    def _ensure_view(self, view_name: str) -> _ViewHandle:
        h = self._handles.get(view_name)
        if h is not None:
            return h
        self.register_view(view_name)
        return self._handles[view_name]

    def _view_path(self, view_name: str) -> Path:
        # view_name 已通过 _validate_view_name, 字符集保证 path-safe
        return self._base_dir / f"{view_name}.shm"

    # ─── OnlineStore 接口 ──────────────────────────────────────

    def put_batch(
        self,
        view_name: str,
        rows: Iterable[tuple[tuple[Any, ...], dict[str, Any]]],
    ) -> None:
        if not self._writable:
            raise RuntimeError("MMapOnlineStore 是 reader 模式, 不能 put_batch")
        h = self._ensure_view(view_name)
        for key, features in rows:
            h.put(key, features)

    def get_many(
        self,
        view_name: str,
        entity_keys: list[tuple[Any, ...]],
    ) -> list[dict[str, Any] | None]:
        """online store miss 一律返 [None]*n, 不向上抛 (#4 修)。

        Round-1 原本只 catch FileNotFoundError, 但 _open_reader 在 magic 不符 /
        view 名不符 / header 不完整(reader-writer race) / corrupted cfg 时
        都抛 ValueError, 这些以前都穿透到推理调用方导致崩溃。Round-2 P1-#4
        把所有"打不开"都视为正常 miss + log 一次 (调用方不必区分 miss 类型)。

        注意只对 reader 模式宽容; writer 模式构造文件失败仍向上抛(配置错)。
        """
        try:
            h = self._ensure_view(view_name)
        except FileNotFoundError as e:
            logger.debug("MMapOnlineStore get_many %r miss (file not found): %s", view_name, e)
            return [None] * len(entity_keys)
        except ValueError as e:
            # magic 不符 / header 不完整 / view 名不符 / 非法 view_name 全部视 miss
            if not self._writable:
                logger.warning(
                    "MMapOnlineStore get_many %r reader miss (header issue): %s",
                    view_name,
                    e,
                )
                return [None] * len(entity_keys)
            raise  # writer 模式: 配置错应早 fail
        return [h.get(k) for k in entity_keys]

    def clear(self) -> None:
        if not self._writable:
            raise RuntimeError("MMapOnlineStore 是 reader 模式, 不能 clear")
        for h in self._handles.values():
            h.clear()

    # ─── 生命周期 ──────────────────────────────────────────────

    def close(self) -> None:
        for h in self._handles.values():
            try:
                h.close()
            except Exception as e:
                logger.warning("MMapOnlineStore: close view %s 异常 %s", h.view_name, e)
        self._handles.clear()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


__all__ = [
    "DEFAULT_ENTITY_KEY_MAX",
    "DEFAULT_PAYLOAD_MAX",
    "DEFAULT_SLOT_COUNT",
    "DEFAULT_SLOT_SIZE",
    "FLAG_OVERRIDE",
    "HEADER_SIZE",
    "MAGIC",
    "VERSION",
    "MMapOnlineStore",
    "default_base_dir",
]
