"""单飞 O_EXCL pid 锁原语 —— 五调用点共享权威家（RD-001 / 裁决 A-6, 2026-09-22）。

收敛前现状（台账 ``docs/audit-archive/batch-20260930/冗余消除专项_发现台账_20260922.md`` RD-001）：五份同域
自建实现（ebb launcher / momentum_confirm launcher / market_data_sync /
paper_runner_guard / run_xtquant_launcher），各持「O_EXCL 预留 + pid 判活 +
死残留自愈」同语义，且常量已分叉（create_time 容差 1.0 vs 2.0、空锁宽限 60s vs
30s）。本模块是收口后的唯一权威家；调用方一律以薄转发接入（保名 + 保语义），
**禁止**再自建第六份 O_EXCL 循环（权威路由钉
``tests/test_singleflight_convergence_a6_20260922.py::TestAuthorityRouting`` 拦回滚）。

统一语义（各站差异经钩子保留，不做第二份分叉）：

- **O_EXCL 预留即裁决**：并发双拉只有一个赢家；冲突分支做三件事——
  ① 持有者判活（钩子 ``holder_alive``，psutil 双证 / cmdline 身份 / 纯 pid 各站自选）
  → 活则拒；② 空/不可解析 + mtime 新鲜（宽限 ``EMPTY_RESERVE_GRACE_S``）→ 视为
  对手预留中拒（防把「创建与写内容之间的半成品」当死锁误删）；③ 死残留 →
  unlink 后有界重试（``attempts``，或忙等模式由 ``wait_max_s`` deadline 兜底）。
- **判死与清理之间重读身份**（LV-B1-03 泛化）：对手在窗口内抢注并写完新身份的
  活锁不得被误删——重读与判死快照不符即放弃清理回循环。
- **身份写入失败 → 清占位 + 拒**（paper 语义泛化）：不留空锁文件让别人白等宽限窗。
- 非 FileExistsError 的 ``os.open`` 失败**原样上抛**：各调用方自行决定策略
  （paper 收敛为 lock_open_failed / xtquant 放行 / ebb·mds 上抛），本原语不越权。

常量取严值（2026-09-22 裁决 A-6）：

- ``CREATE_TIME_TOL_S = 1.0``（paper 1.0 vs mds 2.0 → 取 1.0：同 pid 判「同一
  进程」的窗口更小，更严）；
- ``EMPTY_RESERVE_GRACE_S = 60.0``（paper 60 vs ebb/mc/mds/xt 30 → 取 60：空/半写
  锁的保护窗更长，宁等勿抢，更严）。确需不同值的调用方**参数化传入**，禁止再分叉。
"""

from __future__ import annotations

import atexit
import contextlib
import secrets
import threading
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger("common.singleflight")

#: pid 号 + 进程 create_time 双证判活的容差（秒）。取严值 1.0（vs 2.0）。
CREATE_TIME_TOL_S = 1.0

#: 空/不可解析锁文件视为「对手预留中」的新鲜度窗口（秒）。取严值 60（vs 30）。
EMPTY_RESERVE_GRACE_S = 60.0

# —— 结果 reason（稳定字符串，调用方据此映射各自的对外语义）——
OK = "ok"
#: 持有者存活（或判活不可得保守按活）→ 拒，不动锁文件。
HOLDER_ALIVE = "holder_alive"
#: 空/不可解析 + mtime 新鲜 → 对手预留中 → 拒，不动锁文件。
RESERVED_FRESH = "reserved_fresh"
#: 清理重试用尽仍冲突 → 拒。
EXHAUSTED = "attempts_exhausted"
#: 忙等模式超时 → 放弃。
WAIT_TIMEOUT = "wait_timeout"
#: 身份写入失败（已清占位）→ 拒。
WRITE_FAILED = "write_failed"

#: 持有者引用 = (pid>0, 附加身份证)。附加证由各站自定（create_time / dict / None），
#: 只用于判活与「清理前重读比对」，本原语不解释其内容。
HolderRef = tuple[int, Any]


@dataclass(frozen=True)
class SingleFlightResult:
    """单飞抢锁结果。``acquired=False`` 时 ``holder_pid`` 为在用实例（排障留痕）。"""

    acquired: bool
    reason: str
    holder_pid: int | None = None
    waited_s: float = 0.0


def proc_create_time(pid: int) -> float | Unknown:
    """进程创建时刻（psutil）；探测不可得 → ``Unknown``（调用方按缺证处理）。

    exec-20260926 三态收敛: 旧实现把 `psutil 缺失` 与 `已退出/权限不足`
    两义都折叠成 ``None`` —— 消费点 ``psutil_holder_alive`` 把 ``None`` 当
    「缺证 → 保守按存活」，故迁 ``Unknown`` 后消费点显式分派同一分支，
    判向不变（缺证 ⇒ 保守按活，不误抢活锁）。
    """
    try:
        import psutil
    except Exception:  # 依赖缺失不是崩溃点, 由判活口径兜底
        return Unknown("psutil unavailable")
    try:
        return float(psutil.Process(pid).create_time())
    except Exception as exc:  # 已退出/权限不足同形, 交给判活侧
        return Unknown(f"create_time probe failed: {type(exc).__name__}")


def psutil_holder_alive(
    pid: int, create_time: float | None | Unknown, *, tol_s: float = CREATE_TIME_TOL_S
) -> bool:
    """psutil pid 号 + create_time 双证判活（paper_runner_guard / market_data_sync 共用口径）。

    只比 pid 号会被 pid 复用骗到（09-14 实测 pid 被 RuntimeBroker.exe 接管——误判
    「持有者存活」会让 runner 全天拒跑，反向误删活锁）。探测不可得（psutil 缺失/
    权限不足）→ **保守按存活**：误抢活锁 = 双实例并发写产物 + 重复下单，比当天
    拒跑更糟（与 ebb launcher B8-W4 fail-closed 同口径）。
    ``create_time`` 为 ``Unknown``（探测不可得）与 ``None`` 同处置 —— 缺证 ⇒ 保守按活。
    """
    if pid is None or pid <= 0:
        return False
    try:
        import psutil
    except Exception:
        logger.warning("单飞判活: psutil 不可用, 保守按「持有者存活」处理 (pid=%s)", pid)
        return True
    try:
        if not psutil.pid_exists(pid):
            return False
        if create_time is None or is_unknown(create_time):
            return True
        return abs(float(psutil.Process(pid).create_time()) - float(create_time)) < tol_s
    except Exception as exc:
        logger.warning("单飞判活: pid %s 探活失败 (%s), 保守按存活处理", pid, exc)
        return True


def reserve_is_fresh(path: Path, *, grace_s: float = EMPTY_RESERVE_GRACE_S) -> bool:
    """空/半写预留是否仍在宽限窗内（mtime 新鲜 = 对手预留中）。

    ``stat`` 失败（mtime 不可知）→ **保守按「仍在预留」返回 True**：调用方在
    「holder is None」时据此决定是否走死残留 unlink 接管；若把「读不到」当
    「不新鲜」⇒ 误删对手刚 O_EXCL 的活预留 ⇒ 双开。
    """
    try:
        return (time.time() - path.stat().st_mtime) < grace_s
    except OSError:
        logger.warning("单飞预留 mtime 不可得 (%s), 保守按「仍在预留」处理", path)
        return True


def claim_single_flight(
    path: Path,
    *,
    payload_writer: Callable[[int], object] | None = None,
    open_extra: int = os.O_WRONLY,
) -> tuple[int | None, BaseException | None]:
    """原子创建并写身份；成功 fd 归调用者，写失败关闭并返回原异常。

    函数接口和 pid 锁适配器共用此机械内核，判活、时钟与重试仍由各接口决定。
    open 异常原样上抛。写失败只关闭 fd，不删磁盘路径：stat 后 unlink 无法
    跨平台原子自证，可能删除已易主的锁。占位恢复沿用调用接口已有策略。
    """
    fd = os.open(path, os.O_CREAT | os.O_EXCL | open_extra)
    try:
        if payload_writer is not None:
            payload_writer(fd)
    except BaseException as exc:
        with contextlib.suppress(OSError):
            os.close(fd)
        return None, exc
    return fd, None


def acquire_single_flight(
    path: Path,
    *,
    read_holder: Callable[[Path], HolderRef | None],
    holder_alive: Callable[[int, Any], bool],
    payload_writer: Callable[[int], None] | None = None,
    on_write_error: str = "fail",
    grace_s: float = EMPTY_RESERVE_GRACE_S,
    attempts: int = 3,
    wait_max_s: float = 0.0,
    poll_interval_s: float = 5.0,
    log: logging.Logger | None = None,
    tag: str = "singleflight",
) -> SingleFlightResult:
    """O_EXCL 原子预留单飞锁 + 死残留自愈。返回 :class:`SingleFlightResult`。

    参数（差异全部走钩子，不再分叉实现）：

    - ``read_holder``: 读锁身份 → ``(pid, 附加证)``；空/不可解析 → ``None``
      （进入宽限判据）。各站格式自持（纯文本 pid / ``pid= started=`` / JSON）。
    - ``holder_alive``: 判活钩子 ``(pid, 附加证) -> bool``（psutil 双证 /
      cmdline 身份 / 各站策略）。
    - ``payload_writer``: 抢到 fd 后写身份（None = 预留**空**文件，内容留给
      引擎/持有者自写——ebb/mc launcher 形态）。写失败 → 清占位 + WRITE_FAILED。
    - ``grace_s``: 空锁预留宽限（默认取严值 60s）。
    - ``attempts``: 非忙等模式的清理重试上限（含首次）。
    - ``wait_max_s`` > 0 → **忙等模式**：对手存活/预留中不立即拒，轮询至
      deadline（attempts 不设限，由 deadline 兜底）；「首次尝试不受 deadline
      限制」（``wait_max_s`` 语义 = 愿意等多久，不是一次都不试——mds F7 口径）。
    - ``poll_interval_s``: 忙等轮询间隔。

    非 FileExistsError 的 ``os.open`` OSError 原样上抛（各站策略不同，见模块
    docstring）；清理 unlink 的失败一律吞掉回循环重试，由下一轮 O_EXCL 给真判决。
    """
    lg = log or logger
    wait_mode = wait_max_s > 0.0
    t0 = time.monotonic()
    deadline = t0 + wait_max_s
    attempted = False
    tries = 0
    while True:
        if wait_mode:
            # 有界等待判据在循环顶部: 任何 continue 路径 (含接管 unlink 失败回圈)
            # 都先过 deadline; 但首次尝试不受限制 (mds LV-B1-02/F7 口径)。
            if attempted and time.monotonic() >= deadline:
                return SingleFlightResult(False, WAIT_TIMEOUT, waited_s=time.monotonic() - t0)
            attempted = True
        else:
            if tries >= max(1, attempts):
                return SingleFlightResult(False, EXHAUSTED, waited_s=time.monotonic() - t0)
            tries += 1
        try:
            fd, write_error = claim_single_flight(path, payload_writer=payload_writer)
        except FileExistsError:
            holder = read_holder(path)
            pid = holder[0] if holder is not None else None
            if holder is not None and holder_alive(holder[0], holder[1]):
                if wait_mode:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return SingleFlightResult(
                            False, WAIT_TIMEOUT, holder_pid=pid, waited_s=time.monotonic() - t0
                        )
                    time.sleep(min(poll_interval_s, remaining))
                    continue
                return SingleFlightResult(
                    False, HOLDER_ALIVE, holder_pid=pid, waited_s=time.monotonic() - t0
                )
            if holder is None and reserve_is_fresh(path, grace_s=grace_s):
                # 空/半写 + 新鲜 = 对手 O_EXCL 后尚未写身份: 不抢 (误删将致双开)
                if wait_mode:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return SingleFlightResult(
                            False, WAIT_TIMEOUT, waited_s=time.monotonic() - t0
                        )
                    time.sleep(min(poll_interval_s, remaining))
                    continue
                return SingleFlightResult(False, RESERVED_FRESH, waited_s=time.monotonic() - t0)
            # 死残留自愈: unlink 前重读 (LV-B1-03 泛化) —— 身份与判死快照不符
            # (对手已改写) 即放弃清理回循环, 由下一轮 O_EXCL 给真判决。
            fresh_ref = read_holder(path)
            if holder is not None and (
                fresh_ref is None or fresh_ref[0] != holder[0] or fresh_ref[1] != holder[1]
            ):
                continue
            lg.warning("[%s] 锁 %s 为死残留 (pid=%s 已不在), 清理后接管", tag, path, pid)
            with contextlib.suppress(OSError):
                path.unlink()
            continue
        # O_EXCL 成功后的 fd 归本接口关闭；类接口则留给持有者维持心跳。
        if fd is not None:
            with contextlib.suppress(OSError):
                os.close(fd)
        if write_error is None:
            return SingleFlightResult(True, OK, waited_s=time.monotonic() - t0)
        if not isinstance(write_error, (OSError, ValueError)):
            raise write_error
        if on_write_error == "acquire":
            # 2026-09-22 24h 审计清偿语义（xt 发行面）: 磁盘满/杀软拦截时写身份失败
            # ⇒ **放行**（闸门故障不得把客户挡在门外）；空锁留给下次启动按
            # 「内容不可读 ⇒ 接管」/空锁宽限自愈。仅 on_write_error="acquire" 站启用。
            lg.warning("[%s] 锁身份写入失败 (%s), 按放行持有（空锁下次启动自愈）", tag, write_error)
            return SingleFlightResult(True, WRITE_FAILED, waited_s=time.monotonic() - t0)
        # 身份写不进去 (磁盘满/权限) → 清掉占位文件再拒启, 不留「空锁文件」给
        # 别人白等宽限窗 (paper 语义, 收敛为全族口径)。
        lg.error("[%s] 锁身份写入失败 (%s), 拒绝持有", tag, write_error)
        # 保留本函数既有清占位策略；类接口没有此策略，不能扩散到共享 claim。
        with contextlib.suppress(OSError):
            path.unlink()
        return SingleFlightResult(False, WRITE_FAILED, waited_s=time.monotonic() - t0)


def release_single_flight(
    path: Path,
    *,
    read_holder: Callable[[Path], HolderRef | None],
    extra_matches: Callable[[Any], bool] | None = None,
) -> bool:
    """释放自己持有的单飞锁；非持有（pid 不符 / 附加证不符）不动。绝不抛。

    只比 pid 不够: pid 复用后同名号可能已属于别人, 删它 = 让第三实例并发入场
    （附加证钩子 ``extra_matches`` 供 create_time 双证站点加固）。调用点常在
    ``finally`` / 异常路径上, 抛会顶掉原异常, 故整体吞 OSError。
    """
    try:
        holder = read_holder(path)
        if holder is None or holder[0] != os.getpid():
            return False
        if extra_matches is not None and not extra_matches(holder[1]):
            return False
        path.unlink()
        return True
    except OSError as exc:
        logger.warning("单飞锁释放失败 (non-fatal): %s", exc)
        return False


__all__ = [
    "CREATE_TIME_TOL_S",
    "EMPTY_RESERVE_GRACE_S",
    "EXHAUSTED",
    "HOLDER_ALIVE",
    "HolderRef",
    "OK",
    "RESERVED_FRESH",
    "SingleFlightResult",
    "WAIT_TIMEOUT",
    "WRITE_FAILED",
    "acquire_single_flight",
    "claim_single_flight",
    "proc_create_time",
    "psutil_holder_alive",
    "release_single_flight",
    "reserve_is_fresh",
]


# Engine 唯一准入权威为稳定文件上的生命周期 OS 锁。PID 文件仅为兼容投影；
# 不删除/替换 owner.lock，避免 POSIX unlink 后另一 inode 被锁成第二个所有者。
ENGINE_START_TOKEN_ENV = "MT_ENGINE_START_TOKEN"  # nosec B105 - 仅环境变量键名；实际随机凭据在下方函数生成
_ENGINE_RESERVATION_PREFIX = "engine-start:"
_engine_owners_lock = threading.RLock()
_engine_owners: dict[Path, tuple[int, contextlib.AbstractContextManager[None]]] = {}


def new_engine_start_token() -> str:
    """父 launcher 给唯一子进程的启动能力；不得当作 Engine PID。"""
    return secrets.token_hex(32)


def _engine_owner_context(path: Path) -> contextlib.AbstractContextManager[None]:
    from my_trader_pkg.common.audit import exclusive_file_lock

    path.parent.mkdir(parents=True, exist_ok=True)
    return exclusive_file_lock(path.with_name(path.name + ".owner.lock"), blocking=False)


def _engine_pid_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None


def reserve_engine_start(
    path: Path,
    *,
    token: str,
    read_holder: Callable[[Path], HolderRef | None],
    holder_alive: Callable[[int, Any], bool],
    log: logging.Logger | None = None,
    tag: str = "engine.reserve",
) -> SingleFlightResult:
    """父预留：OS 锁内复用 O_EXCL；未消费 token 未知态不按时间自动撤销。"""
    path = path.resolve()
    if not token or "\n" in token:
        raise ValueError("引擎预留 token 无效")
    with _engine_owners_lock:
        if path in _engine_owners:
            return SingleFlightResult(False, HOLDER_ALIVE)
        try:
            with _engine_owner_context(path):
                text = _engine_pid_text(path)
                if text is not None and text.startswith(_ENGINE_RESERVATION_PREFIX):
                    return SingleFlightResult(False, RESERVED_FRESH)
                # 读失败/损坏不可被 read_holder(None) 伪装成可回收空锁。
                if text and (not text.isdecimal() or int(text) <= 0):
                    raise RuntimeError("PID 身份不可确认，拒绝预留")
                payload = (_ENGINE_RESERVATION_PREFIX + token).encode("ascii")

                def write_reservation(fd: int) -> None:
                    if os.write(fd, payload) != len(payload):
                        raise OSError("引擎预留身份写入不完整")
                    os.fsync(fd)

                return acquire_single_flight(
                    path,
                    read_holder=read_holder,
                    holder_alive=holder_alive,
                    payload_writer=write_reservation,
                    attempts=2,
                    log=log,
                    tag=tag,
                )
        except BlockingIOError:
            return SingleFlightResult(False, HOLDER_ALIVE)
        except PermissionError:
            # Windows 非阻塞锁忙返回 EACCES；真正 ACL 故障同样拒绝。
            return SingleFlightResult(False, HOLDER_ALIVE)


def cancel_engine_start(path: Path, token: str) -> bool:
    """仅撤销本次已知 Popen 失败的预留；子已接管则不能删 PID。"""
    path = path.resolve()
    with _engine_owners_lock:
        if path in _engine_owners:
            return False
        try:
            with _engine_owner_context(path):
                if _engine_pid_text(path) != _ENGINE_RESERVATION_PREFIX + token:
                    return False
                path.unlink()
                return True
        except OSError:
            return False


def write_engine_pid(
    path: Path,
    *,
    holder_alive: Callable[[int], bool],
    reservation_token: str = "",
) -> None:
    """获取并持有进程生命周期锁；同进程同路径两次装配幂等。"""
    path = path.resolve()
    pid = os.getpid()
    with _engine_owners_lock:
        existing = _engine_owners.get(path)
        if existing is not None:
            if existing[0] != pid:
                raise RuntimeError("继承的 Engine 所有权不能冒认当前进程")
            return
        owner = _engine_owner_context(path)
        try:
            owner.__enter__()
        except OSError as exc:
            raise RuntimeError(f"引擎所有权锁不可获得，拒绝覆盖: {path}") from exc
        try:
            text = _engine_pid_text(path)
            if reservation_token:
                if text != _ENGINE_RESERVATION_PREFIX + reservation_token:
                    raise RuntimeError("引擎预留已撤销/消费或 token 不匹配，拒绝覆盖")
                # 修复（10-08 订阅放大根因）：预留消费**不得**直接 write_text ——
                # 并发引擎在锁竞态下会互相覆盖，多引擎写成功同一 pid 文件。
                # 预留文件（非活 pid）可安全 unlink，落入下方共用 O_EXCL 原子写。
                path.unlink()
                text = None
            if text is not None and not text:
                # 旧版本可能在启动失败/异常退出时留下空 PID 投影。
                # owner.lock 已在本上下文中独占，清理空投影不会覆盖活跃所有者；
                # 随后统一走 O_EXCL 原子写，避免引擎因陈旧文件永久无法启动。
                logger.warning("发现陈旧空 Engine PID 投影，已在独占 owner 锁内清理: %s", path)
                path.unlink()
                text = None
            if text is not None:
                if not text.isdecimal() or int(text) <= 0:
                    raise RuntimeError("PID 空白/未知/预留无凭据，拒绝覆盖")
                old_pid = int(text)
                if old_pid != pid and holder_alive(old_pid):
                    raise RuntimeError(f"PID={old_pid} 仍存活，拒绝覆盖")
                path.unlink()

            def write_identity(fd: int) -> None:
                payload = str(pid).encode("ascii")
                if os.write(fd, payload) != len(payload):
                    raise OSError("引擎 PID 写入不完整")
                os.fsync(fd)

            fd, error = claim_single_flight(path, payload_writer=write_identity)
            if fd is not None:
                os.close(fd)
            if error is not None:
                raise error
            _engine_owners[path] = (pid, owner)
            # 捕获本次锁对象；迟到的旧 atexit 不能释放同进程后一次启动。
            atexit.register(lambda: release_engine_pid(path, expected_owner=owner))
        except BaseException:
            if _engine_owners.get(path) == (pid, owner):
                del _engine_owners[path]
            owner.__exit__(None, None, None)
            raise


def release_engine_pid(
    path: Path,
    *,
    expected_owner: contextlib.AbstractContextManager[None] | None = None,
) -> None:
    """只释放当前进程本次所有权；绝不删除外国 PID 或稳定锁文件。"""
    path = path.resolve()
    with _engine_owners_lock:
        existing = _engine_owners.get(path)
        if existing is None or existing[0] != os.getpid():
            return
        pid, owner = existing
        if expected_owner is not None and owner is not expected_owner:
            return
        try:
            if _engine_pid_text(path) == str(pid):
                path.unlink()
        except OSError as exc:
            logger.warning("Engine PID 投影清理失败: %s", exc)
        finally:
            del _engine_owners[path]
            owner.__exit__(None, None, None)
