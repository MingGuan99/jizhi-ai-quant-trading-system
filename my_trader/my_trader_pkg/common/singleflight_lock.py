"""单飞（单实例互斥）pid 文件锁共享原语 —— AR-03 收口 (ED-G01, 2026-09-22)。

登记背景 (``.trae/rules/authority_sources.md`` §锁语义选型 / AR-03):
scripts 域此前有 **4 份同域** ``O_EXCL`` pid 锁实现 (``bootstrap_gate_env.FileLock``
/ ``daily_master_gate.acquire_lock`` / ``auction_snapshot_worker._acquire_write_lock``
/ ``rust_mutation_gate.acquire_lock``)，各持判活 + 死残留自愈语义，且容差/宽限
常量已分叉（锁龄容忍、等待宽限、轮询间隔各异）。本模块保留脚本站点的等待策略与
fd 生命周期适配；O_EXCL 创建、身份写入和写失败回收的唯一机械内核在
``common/singleflight.py``。与 ``common/audit.py`` 的 flock 字节锁语义不可互换。

核心骨架
--------
1. ``O_EXCL`` 原子占坑并写入属主（``"{pid} {墙钟秒}"`` 或纯 ``"{pid}"``）；
2. 冲突时按调用方注入的**判活谓词**决定「破锁重试 / 放弃 / 有界等待」；
3. 释放时**属主自证**（LV-B7-03，2026-09-22 A 类 PR 把 bootstrap/daily/auction
   三处实现提为共享）：读回锁内属主 pid 比对，不匹配一律不删 + WARNING ——
   本进程被判死破锁后、新持有者已 O_EXCL 重建锁时，迟到的 release 不得把
   新锁删掉（否则第三进程可进）。

参数化容差/宽限（AR-03 登记的常量分叉收口方式）
----------------------------------------------
``stale_s``（锁龄容忍）/ ``wait_s``（等待宽限）/ ``poll_s``（轮询间隔）/
判活谓词均由调用方注入 —— **各站点保留各自现状参数，收口零行为变化**。
已知的有意分歧（非零行为变化，见各站点注释）：
``rust_mutation_gate.release_lock`` 收编后获得属主自证（旧行为是无条件
unlink，存在误删新持有者锁的 LV-B7-03 同型缺口，按 A 类修复方向统一）。
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from pathlib import Path

from my_trader_pkg.common import singleflight
from my_trader_pkg.common.unknown import Unknown, is_unknown

__all__ = ["SingleFlightPidLock"]


class SingleFlightPidLock:
    """O_EXCL 单飞 pid 文件锁的站点策略适配（机械内核委托 singleflight）。

    Parameters
    ----------
    path:
        锁文件路径（独立锁文件，非被保护数据文件）。
    owner_content:
        属主写入形态 —— ``"pid_ts"`` 写 ``"{pid} {墙钟秒}"``（bootstrap /
        daily / rust 形态）；``"pid"`` 写纯 ``"{pid}"``（auction 形态）。
        两种形态的属主自证都取首个 token 比对，互不敏感。
    open_extra:
        ``os.open`` 附加旗标（``os.O_WRONLY`` / ``os.O_RDWR``），与
        ``O_CREAT | O_EXCL`` 组合 —— 保留各站点原有句柄形态。
    logger:
        属主自证告警落到的 logger（各站点注入 ``logging.getLogger(__name__)``
        保持日志归属不变；缺省用本模块 logger）。
    """

    def __init__(
        self,
        path: str | Path,
        *,
        owner_content: str = "pid_ts",
        open_extra: int = os.O_WRONLY,
        logger: logging.Logger | None = None,
    ) -> None:
        self.path = Path(path)
        self.owner_content = owner_content
        self._open_flags = os.O_CREAT | os.O_EXCL | open_extra
        self._logger = logger or logging.getLogger(__name__)

    # ── 属主写入 / 读回 ────────────────────────────────────────────────

    def _owner_payload(self) -> bytes:
        if self.owner_content == "pid":
            return str(os.getpid()).encode()
        if self.owner_content == "pid_identity":
            created = singleflight.proc_create_time(os.getpid())
            stamp = "unknown" if is_unknown(created) else str(created)
            return f"{os.getpid()} {int(time.time())} {stamp}".encode()
        return f"{os.getpid()} {int(time.time())}".encode()

    def owner_token(self) -> str | Unknown:
        """读回锁内属主 token（首字段）；**读不回**返回 ``Unknown``（自证一律不删）。

        exec-20260926 三态收敛: 旧实现返回 ``None``，「读失败」与「无属主」同形；
        唯一消费点 ``release`` 对两种情况都「不删」，故迁 ``Unknown`` 后显式
        ``is_unknown`` 分派，判向不变（读不回 ⇒ 保守不删，绝不误删他人锁）。
        """
        try:
            return self.path.read_text(encoding="utf-8", errors="replace").split(" ", 1)[0].strip()
        except OSError:
            self._logger.debug("锁属主读回失败: %s", self.path, exc_info=True)
            return Unknown("lock owner unreadable")

    def read_pid_ts(self) -> tuple[int, int]:
        """解析 ``"{pid} {墙钟秒}"`` 锁内容；损坏/畸形返回 ``(-1, 0)``（按过期处理）。"""
        try:
            pid_s, ts_s = self.path.read_text(encoding="utf-8", errors="replace").split()
            return int(pid_s), int(ts_s)
        except (OSError, ValueError):
            return -1, 0

    def mtime_age_s(self) -> float | Unknown:
        """锁龄（秒）；stat 失败返回 ``Unknown``（调用方必须显式分派，禁止折叠）.

        旧实现返回 ``None``，消费点把「读不到锁龄」当成「锁可破」⇒ 误破活锁 ⇒
        双实例并发（见 rust_mutation_gate ``_holder_blocks``）。
        """
        try:
            return time.time() - self.path.stat().st_mtime
        except OSError:
            self._logger.debug("锁龄 stat 失败, 返回 Unknown", exc_info=True)
            return Unknown("lock mtime unreadable")

    # ── 占坑 / 破锁 ────────────────────────────────────────────────────

    def try_claim(self) -> int:
        """O_EXCL 占坑一次并写属主；成功返回 fd（保留/关闭由调用方决定）。

        ``FileExistsError`` 原样上抛给 ``acquire_*`` 编排层判定；
        其他 ``OSError``（权限/盘满等）按编排参数 fail-closed 或传播。
        写失败关闭 fd，保留占位供原有判活策略恢复，避免迟到删除新持有者。
        """
        fd, write_error = singleflight.claim_single_flight(
            self.path,
            payload_writer=lambda claimed_fd: os.write(claimed_fd, self._owner_payload()),
            open_extra=self._open_flags,
        )
        if write_error is not None:
            raise write_error
        assert fd is not None
        return fd

    def break_stale(self) -> bool:
        """破残锁（unlink）；OSError 一律吞掉返回 False（留给上层超时/放弃逻辑）。

        Windows 上 unlink 一个仍被活进程句柄占用的锁文件会抛
        PermissionError（非 FileNotFoundError）—— 破锁失败就别破，
        绝不让一个 unlink 异常把调用方打崩。
        """
        try:
            self.path.unlink()
            return True
        except OSError:
            self._logger.debug("破锁 unlink 失败, 忽略继续", exc_info=True)
            return False

    # ── 释放（LV-B7-03 属主自证） ──────────────────────────────────────

    def release(self, fd: int | None = None) -> None:
        """释放锁：关句柄（若有）→ 属主自证 → 匹配才删。

        本进程被判死破锁后、新持有者已重建锁时，迟到的 release 不得删掉
        新锁。锁属主读不回 / 不匹配一律不删（各站点的过期抢占/龄闸机制
        会兜底清理）。
        """
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                self._logger.debug("锁句柄关闭失败, 忽略继续", exc_info=True)
        owner = self.owner_token()
        if owner is None or is_unknown(owner):
            self._logger.warning("锁属主读回失败, 跳过删除（锁文件可能残留）: %s", self.path)
            return
        if owner != str(os.getpid()):
            self._logger.warning(
                "锁文件已易主(当前属主 pid=%s, 本进程 pid=%s), 跳过删除: %s",
                owner,
                os.getpid(),
                self.path,
            )
            return
        try:
            self.path.unlink()
        except OSError:
            self._logger.warning("锁删除失败, 锁文件可能残留: %s", self.path, exc_info=True)

    # ── 阻塞式获取（bootstrap / auction 形态） ─────────────────────────

    def acquire_blocking(
        self,
        *,
        wait_s: float,
        poll_s: float,
        holder_dead: Callable[[], bool],
        timeout_exc_factory: Callable[[FileExistsError], BaseException] | None = None,
        clock: Callable[[], float] = time.time,
        on_claimed: Callable[[int], None] | None = None,
        retry_immediately_after_break: bool = False,
    ) -> int | None:
        """有界等待获取。

        - ``holder_dead()`` 为 True → 尝试破锁；``retry_immediately_after_break``
          为 True 且破锁成功时立即重试（auction 形态），否则走超时判定 +
          sleep 轮询（bootstrap 形态 —— LV-B7-01：破锁失败也**不得**绕过
          超时检查，否则 stale 不可破时无限忙旋）。
        - 等待超 ``wait_s``：``timeout_exc_factory`` 非空则抛其构造的异常
          （bootstrap 的 GateLockTimeout），否则返回 None（auction 放弃落盘）。
        - ``on_claimed(fd)``：占坑成功后的站点钩子（bootstrap 存 fd + 启动
          mtime 心跳线程）。
        - ``clock``：超时计时钟（bootstrap 用墙钟 ``time.time``，auction 用
          ``time.monotonic``）—— 超窗判定统一用 ``elapsed > wait_s``
          （auction 原为 ``>=``，仅在浮点精确相等边缘差异，实际不可达）。
        """
        start = clock()
        while True:
            try:
                fd = self.try_claim()
            except FileExistsError as e:
                # SIM102 合并（短路次序不变：holder_dead → break_stale → retry 标志，
                # 三者均无副作用外溢；外层无 else，故行为等价）。
                if holder_dead() and self.break_stale() and retry_immediately_after_break:
                    continue
                if clock() - start > wait_s:
                    if timeout_exc_factory is None:
                        return None
                    raise timeout_exc_factory(e) from e
                time.sleep(poll_s)
                continue
            if on_claimed is not None:
                on_claimed(fd)
            return fd

    # ── 非阻塞单飞（daily / rust 形态） ────────────────────────────────

    def acquire_once(
        self,
        holder_blocks_break: Callable[[SingleFlightPidLock], bool],
        *,
        attempts: int = 2,
        fail_closed_on_open_error: bool = False,
    ) -> bool:
        """非阻塞获取：占坑失败时按 ``holder_blocks_break`` 判定。

        - ``holder_blocks_break(self)`` 返回 True（持有者有效/让位）→ False；
        - 返回 False（残锁可抢）→ 破锁后重试，最多 ``attempts`` 轮；
        - ``fail_closed_on_open_error``：占坑遇到非 FileExistsError 的
          OSError 时 True=返回 False（rust 形态：锁不可写拒绝跑），
          False=异常上抛（daily 形态：让编排器看到真实错误）。
        """
        for _ in range(attempts):
            try:
                fd = self.try_claim()
            except FileExistsError:
                if holder_blocks_break(self):
                    return False
                if not self.break_stale():
                    return False
                continue
            except OSError:
                if fail_closed_on_open_error:
                    return False
                raise
            os.close(fd)
            return True
        return False
