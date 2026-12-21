"""NUMA node / CPU 集合绑定（可选，仅 Linux 生效）.

.. warning:: CMNC-04 裁决登记（2026-10-02 用户裁决）：本模块的 libnuma
    ``numa_node_to_cpus`` 调用存在 v1（三参裸 ``c_ubyte`` 缓冲）/ v2
    （``bitmask*`` 双参）ABI 不匹配 + ``bitmask_size`` 算式优先级问题
    （``+7//8`` 恒 0，详见缺锚第三波 common-BC 台账 CMNC-04）——
    **该缺陷面仅 Linux 托管形态（华鑫机房）可达；Windows（xtquant 单通道
    发行形态）上 ``apply_numa_binding`` 非 Linux 直接 return，零执行路径，
    不影响 xtquant 通道**。按用户裁决规则（华鑫需要的继续冻结）：
    继续冻结，解冻须用户明确裁决 + Linux 真机验证（修法已留台账：
    ``numa_allocate_cpumask()`` 取合法 bitmask 传 v2 双参 + 算式改
    ``(cpu+7)//8+64``）。

用法
----
在进程启动早期（asyncio.run 之前）调用 :func:`apply_numa_binding` :

    from numa_bind import apply_numa_binding
    apply_numa_binding()

通过环境变量控制：

- ``MT_NUMA_NODE``          绑定到指定 NUMA node（如 ``0``）。
                            同时设置 CPU affinity（该 node 上所有 CPU）+
                            内存分配策略（preferred / membind）。
- ``MT_NUMA_CPU_SET``       直接设置 CPU affinity（如 ``0-3,8-11``）。
                            仅 CPU pin，不涉及 NUMA mempolicy。
- ``MT_NUMA_MEMPOLICY``     内存分配策略：``preferred``（默认）或 ``membind``。

设计
----
- Linux 上优先尝试 ``ctypes`` 调用 ``libnuma.so.1``；失败时退回到
  标准库 ``os.sched_setaffinity``（仅 CPU pin，无 NUMA mempolicy）。
- Windows 上静默跳过（无 NUMA 概念，CPU affinity 由系统自动管理）。
- 所有失败只记 warning，不抛异常 —— 不阻断进程启动。
- 共享服务器上 root 权限不可用，``numa_run_on_node`` 需要
  ``CAP_SYS_NICE`` 才能生效；若权限不足，退回到 CPU affinity.

约束（华鑫共享服务器）
---------------------
- 非 root 用户调用 ``numa_run_on_node``：取决于内核版本和 cgroup 配置.
  cgroup v2 + cpuset 可能已锁定 NUMA 策略 → 调用会被 EPERM 拒绝.
- ``os.sched_setaffinity`` 不需要 root，作为后备方案.
- 共享服务器上无法独占 NUMA node / CPU core；只能做"建议性"绑定.
"""

from __future__ import annotations

import ctypes
import logging
import os
import sys

logger = logging.getLogger(__name__)

_IS_LINUX = sys.platform.startswith("linux")
_LIBNUMA: ctypes.CDLL | None = None


def _load_libnuma() -> ctypes.CDLL | None:
    global _LIBNUMA
    if _LIBNUMA is not None:
        return _LIBNUMA
    if not _IS_LINUX:
        return None
    for name in ("libnuma.so.1", "libnuma.so"):
        try:
            lib = ctypes.CDLL(name)
        except OSError:
            logger.debug("libnuma 候选库加载失败，继续尝试下一候选: %r", name, exc_info=True)
            continue
        # 声明函数签名
        lib.numa_available.restype = ctypes.c_int
        lib.numa_max_node.restype = ctypes.c_int
        lib.numa_run_on_node.restype = ctypes.c_int
        lib.numa_run_on_node.argtypes = (ctypes.c_int,)
        lib.numa_set_preferred.restype = None
        lib.numa_set_preferred.argtypes = (ctypes.c_int,)
        lib.numa_set_membind.restype = ctypes.c_int
        lib.numa_set_membind.argtypes = (ctypes.c_int,)
        lib.numa_node_to_cpus.restype = ctypes.c_int
        lib.numa_node_to_cpus.argtypes = (
            ctypes.c_int,
            ctypes.c_void_p,
            ctypes.c_size_t,
        )
        lib.numa_node_size64.restype = ctypes.c_longlong
        lib.numa_node_size64.argtypes = (ctypes.c_int, ctypes.POINTER(ctypes.c_longlong))
        _LIBNUMA = lib
        return lib
    return None


def _get_numa_node_cpus(node: int, lib: ctypes.CDLL) -> list[int] | None:
    """获取指定 NUMA node 上的 CPU 列表."""
    bitmask_size = (os.cpu_count() or 64) + 7 // 8 + 64
    buf = (ctypes.c_ubyte * bitmask_size)()
    rc = lib.numa_node_to_cpus(node, ctypes.cast(buf, ctypes.c_void_p), bitmask_size)
    if rc < 0:
        return None
    cpus: list[int] = []
    for i in range(os.cpu_count() or 0):
        byte_idx = i // 8
        bit_idx = i % 8
        if byte_idx < bitmask_size and (buf[byte_idx] & (1 << bit_idx)):
            cpus.append(i)
    return cpus if cpus else None


def _parse_cpu_set(spec: str) -> list[int] | None:
    """解析 CPU set 字符串如 '0-3,8-11' 为 CPU 编号列表."""
    cpus: list[int] = []
    for part in spec.split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = part.split("-", 1)
            try:
                cpus.extend(range(int(lo), int(hi) + 1))
            except ValueError:
                return None
        else:
            try:
                cpus.append(int(part))
            except ValueError:
                return None
    return cpus if cpus else None


def apply_numa_binding() -> None:
    """根据环境变量应用 NUMA / CPU 绑定.

    优先级：
    1. ``MT_NUMA_NODE`` — 绑定到指定 NUMA node（CPU + mempolicy）
    2. ``MT_NUMA_CPU_SET`` — 仅设置 CPU affinity
    3. 无配置 — 跳过
    """
    numa_node_str = os.environ.get("MT_NUMA_NODE", "").strip()
    cpu_set_str = os.environ.get("MT_NUMA_CPU_SET", "").strip()
    mempolicy = os.environ.get("MT_NUMA_MEMPOLICY", "preferred").strip().lower()

    if not _IS_LINUX:
        if numa_node_str or cpu_set_str:
            logger.warning(
                "NUMA bind requested but platform is %s; skipping",
                sys.platform,
            )
        return

    try:
        _numa_node = int(numa_node_str) if numa_node_str else None
    except ValueError:
        logger.warning("MT_NUMA_NODE=%r 不为合法整数，忽略", numa_node_str)
        _numa_node = None

    cpu_list: list[int] | None = None

    if _numa_node is not None:
        lib = _load_libnuma()
        if lib is not None:
            try:
                avail = lib.numa_available()
            except Exception:
                avail = -1
            if avail < 0:
                logger.warning(
                    "libnuma 报告 NUMA 不可用 (numa_available=%d)，退回到 CPU affinity",
                    avail,
                )
            else:
                max_node = lib.numa_max_node()
                if _numa_node > max_node:
                    logger.warning(
                        "MT_NUMA_NODE=%d 超出最大 NUMA node=%d，退回到 CPU affinity",
                        _numa_node,
                        max_node,
                    )
                else:
                    cpu_list = _get_numa_node_cpus(_numa_node, lib)
                    # 设置 mempolicy
                    if mempolicy == "membind":
                        rc = lib.numa_set_membind(_numa_node)
                        if rc < 0:
                            logger.warning(
                                "numa_set_membind(%d) 失败: EPERM 或 node 不可用; 尝试 preferred",
                                _numa_node,
                            )
                            lib.numa_set_preferred(_numa_node)
                            logger.info(
                                "NUMA mempolicy: preferred node=%d",
                                _numa_node,
                            )
                        else:
                            logger.info(
                                "NUMA mempolicy: membind node=%d",
                                _numa_node,
                            )
                    else:
                        lib.numa_set_preferred(_numa_node)
                        logger.info(
                            "NUMA mempolicy: preferred node=%d",
                            _numa_node,
                        )
                    # 尝试绑定 CPU
                    rc = lib.numa_run_on_node(_numa_node)
                    if rc < 0:
                        logger.warning(
                            "numa_run_on_node(%d) 失败 (EPERM 或无 CAP_SYS_NICE); "
                            "将使用 sched_setaffinity 作为后备",
                            _numa_node,
                        )
                    else:
                        logger.info(
                            "NUMA CPU run on node=%d (cpus=%s)",
                            _numa_node,
                            cpu_list,
                        )
                        return

    if cpu_set_str:
        cpu_list = _parse_cpu_set(cpu_set_str)
        if cpu_list is None:
            logger.warning(
                "MT_NUMA_CPU_SET=%r 无法解析，忽略",
                cpu_set_str,
            )
            return

    if cpu_list:
        try:
            os.sched_setaffinity(0, cpu_list)  # Linux-only
            logger.info("CPU affinity 已设置: cpus=%s", cpu_list)
        except OSError as e:
            logger.warning("sched_setaffinity(%s) 失败: %s", cpu_list, e)
        except Exception as e:
            logger.warning("sched_setaffinity 异常: %s", e)


def get_numa_node_count() -> int:
    """返回可用的 NUMA node 数量；不可用时返回 0."""
    if not _IS_LINUX:
        return 0
    lib = _load_libnuma()
    if lib is None:
        return 0
    try:
        avail = lib.numa_available()
    except Exception:
        return 0
    if avail < 0:
        return 0
    return lib.numa_max_node() + 1


__all__ = ["apply_numa_binding", "get_numa_node_count"]
