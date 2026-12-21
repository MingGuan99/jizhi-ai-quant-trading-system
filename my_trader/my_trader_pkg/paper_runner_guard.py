"""paper runner 单飞闸与日报写侧守卫 (2026-09-14)。

背景 (09-09/09-10 产物与 journal 互相打脸实证):
- 泳道 runner (pf/lt) 各写一个当日日报 ``paper_YYYYMMDD.json``, 但写入口既无
  单实例闸也无覆盖守卫 —— 09-09 生产实例 09:30 起跑并成交 31 笔, 手工第二实例
  ≈13:02 读到被重生成过的空池, 把当日日报覆写成 179 字节 ``no_universe``;
  09-10 生产实例被静默终止, 当日日报根本没落 ("journal 有成交、日报没有")。
- 09-14 09:36-09:48 全部仿真进程被静默终止 (无崩溃栈, pid 文件残留) ——
  单飞闸必须能自愈「持有者已死」的残留, 不能把锁死留给下一次运行。

锁选型 (``.trae/rules/authority_sources.md`` §锁语义选型): **单飞 = ``O_EXCL``
pid 文件**; 包域禁止自写 msvcrt/fcntl 拷贝 (静态钉
``tests/test_shared_flock_ar03_20260827.py`` 拦复活)。本模块只用 ``O_EXCL``
+ 只读探活, 与 ``intel/momentum_confirm/launcher.py`` / ``intel/ebb/launcher.py``
同款纪律 (死 pid 文件 → 清理后接管)。

日报守卫 (同 ``pool_write_retract_guard.md`` 铁律: 数据源故障返回的空集不是
结论): 已落盘的 **已结算** 状态 (``SETTLED_REPORT_STATUSES``, 当前 ``"ok"``)
日报**不得被降级覆写**, 被拒载荷另存
``<name>.rejected-<HHMMSS>.bak`` 留痕; 正常覆写先把旧版另存
``<name>.replaced-<HHMMSS>.bak`` 再原子落盘 (``common.atomic_io``)。
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common import singleflight
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_bool

logger = logging.getLogger("paper.runner_guard")

#: 单飞闸开关 (逃生口): ``PAPER_RUNNER_LOCK=0`` 关闭 (持有者卡死需人工接管时用)
LOCK_ENV = "PAPER_RUNNER_LOCK"

#: 锁文件家 = paper 族状态家 (与 ``run_paper_portfolio.isolate_lane_state_db`` 的
#: ``<repo>/data/paper_state`` 同源): 走 IntelConfig 数据根的兄弟目录, 使
#: ``MT_INTEL_DATA_DIR`` 一个权威同时管住日报/心跳/锁 (测试注入即天然隔离, 不会
#: 把锁写进生产数据目录)。不放主树 ``data/`` 根, 防与实盘状态库混层。
_STATE_DIR_NAME = "paper_state"

#: 空/损坏锁文件的宽限 (A-6 收敛): 唯一权威 = ``common.singleflight``
#: ``EMPTY_RESERVE_GRACE_S`` —— 预留与写内容之间是另一实例的合法窗口 (同
#: launcher「空 pid 文件 mtime 新鲜 = 对手预留中」语义)。本站原值即 60s。
_EMPTY_LOCK_GRACE_S = singleflight.EMPTY_RESERVE_GRACE_S
_ACQUIRE_ATTEMPTS = 3
_SUFFIX = ".bak"

#: 日报「已真实结算」状态词表 (2026-09-29) —— **单一权威家**。
#: 写侧守卫 (本模块 ``write_report_guarded`` 拒降级覆写) 与读侧判据
#: (``run_paper_portfolio._report_settled`` 的恢复前置) 是同一语义的两个消费点:
#: 各写一份字面量即「同语义双实现」(``.trae/rules/authority_sources.md`` 禁则),
#: 未来扩词表 (status 分档) 时必修一处漏一处 ⇒ 只在此定义, 读侧一律从此导入。
SETTLED_REPORT_STATUSES: frozenset[str] = frozenset({"ok"})


def lane_lock_dir() -> Path:
    """锁目录 (惰性解析: 每次读 env, 与 IntelConfig 同款无缓存语义)."""
    from my_trader_pkg.intel.config import IntelConfig

    return IntelConfig.from_env().data_dir.parent / _STATE_DIR_NAME


@dataclass(frozen=True)
class LockResult:
    """单飞闸结果; ``acquired=False`` 时 holder_* 为在用实例 (留痕/排障用)."""

    acquired: bool
    reason: str = ""
    holder_pid: int | None = None
    holder_started: str | None = None


def lane_lock_path(lane_name: str, *, state_dir: Path | None = None) -> Path:
    """泳道锁文件路径 (``state_dir`` 仅供测试注入, 生产走 ``lane_lock_dir()``)."""
    base = state_dir if state_dir is not None else lane_lock_dir()
    return base / f"paper_runner_{lane_name}.lock"


def _read_json(path: Path) -> dict[str, Any]:
    """读 JSON 对象; 缺失/损坏/非对象 → 空 dict (锁与日报守卫共用)."""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _safe_int(value: Any, default: int = 0) -> int:
    """畸形字段安全解析 (合法 JSON 但字段非数字 → 取默认, 不抛).

    锁文件可能被人手改坏; 解析抛出会逃出 ``_main`` 变成未捕获崩溃 (rc=1 +
    traceback), 而不是模块承诺的 fail-closed 拒启 —— 解析必须无异常面。
    """
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _proc_create_time(pid: int) -> float | Unknown:
    """进程创建时刻 (薄转发 → ``singleflight.proc_create_time``)。"""
    return singleflight.proc_create_time(pid)


def _holder_alive(pid: int, create_time: float | None | Unknown) -> bool:
    """pid 号 + 创建时刻双证判活 (薄转发 → ``singleflight.psutil_holder_alive``)。

    只比号会被 pid 复用骗到 (09-14 实测 pid 被 RuntimeBroker.exe / svchost.exe
    接管)。探测不可得 → **保守按存活**: 误抢活锁 = 双实例并发写日报 + 重复下单,
    比当天拒跑更糟; 拒跑路径有 ERROR 日志与 ``PAPER_RUNNER_LOCK=0`` 逃生口
    指明出路 (与 ebb launcher B8-W4 fail-closed 同口径)。
    """
    return singleflight.psutil_holder_alive(pid, create_time)


def _empty_lock_is_fresh(path: Path) -> bool:
    """空/损坏锁是否仍在宽限窗内（薄转发 → ``singleflight.reserve_is_fresh``）。"""
    return singleflight.reserve_is_fresh(path, grace_s=_EMPTY_LOCK_GRACE_S)


def _holder_ref(path: Path) -> tuple[int, Any] | None:
    """锁身份 → (pid, create_time 原始值); 空/不可解析 → None（read_holder 形态）。"""
    holder = _read_json(path)
    pid = _safe_int(holder.get("pid"))
    if pid <= 0:
        return None
    return pid, holder.get("create_time")


def _lock_payload_writer(lane_name: str) -> Callable[[int], None]:
    """构造身份写入闭包（站内 JSON 格式; 经共享原语 payload_writer 钩子）。"""

    def _write(fd: int) -> None:
        from my_trader_pkg.common.tz_utils import now_cn

        created = _proc_create_time(os.getpid())
        payload = {
            "pid": os.getpid(),
            "lane": lane_name,
            # 序列化边界：CreateTime 探测不可得（Unknown）与旧 None 同处置 ——
            # 写 null（判活侧 ``is_unknown``/``None`` 均按缺证保守认活）。
            "create_time": None if is_unknown(created) else created,
            "acquired_at": now_cn().isoformat(timespec="seconds"),
        }
        # allow_nan=False: 锁身份字段带 NaN 即错误数据, 宁炸不写 (棘轮
        # code_debt_json_no_allow_nan 只减不增)
        os.write(fd, json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8"))

    return _write


def acquire_lane_lock(
    lane_name: str, *, state_dir: Path | None = None, enabled: bool | None = None
) -> LockResult:
    """抢泳道单飞锁: 成功 = 锁文件写入本进程身份; 失败 = 另有在用实例。

    死持有者残留 (进程被静默杀死/机器重启) 自愈: 清理后重试抢锁 (有界
    ``_ACQUIRE_ATTEMPTS`` 次, 覆盖「清理与抢占」之间的竞态)。空/损坏锁文件按
    预留语义处理 (宽限窗内不抢)。O_EXCL 循环 / LV-B1-03 清理前重读 / 写失败
    清占位等语义由 ``common.singleflight.acquire_single_flight`` 统一承载
    (RD-001/A-6 换芯; 结果 reason 映射回本站对外口径)。
    """
    if enabled is None:
        enabled = env_bool(LOCK_ENV, True)
    if not enabled:
        logger.warning("单飞闸被 %s=0 显式关闭, 本次不做实例互斥", LOCK_ENV)
        return LockResult(acquired=False, reason="disabled")

    path = lane_lock_path(lane_name, state_dir=state_dir)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        logger.error("单飞闸: 锁目录建不了 (%s), 本次不做实例互斥", exc)
        return LockResult(acquired=False, reason="lock_dir_unavailable")

    try:
        result = singleflight.acquire_single_flight(
            path,
            read_holder=_holder_ref,
            holder_alive=_holder_alive,
            payload_writer=_lock_payload_writer(lane_name),
            grace_s=_EMPTY_LOCK_GRACE_S,
            attempts=_ACQUIRE_ATTEMPTS,
            log=logger,
            tag=f"paper_runner.{lane_name}",
        )
    except OSError as exc:
        # 非 FileExistsError 的 os.open 失败 (本站策略: 收敛为拒启, 不上抛)
        logger.error("单飞闸: 抢锁失败 (%s), 拒绝启动", exc)
        return LockResult(acquired=False, reason="lock_open_failed")

    if result.acquired:
        return LockResult(acquired=True)
    if result.reason == singleflight.HOLDER_ALIVE:
        started = str(_read_json(path).get("acquired_at") or "") or None
        return LockResult(
            acquired=False,
            reason="already_running",
            holder_pid=result.holder_pid,
            holder_started=started,
        )
    if result.reason == singleflight.RESERVED_FRESH:
        # 另一实例刚 O_EXCL 预留、尚未写身份: 不抢 (同 launcher 语义)
        return LockResult(acquired=False, reason="lock_reserved")
    if result.reason == singleflight.WRITE_FAILED:
        # 身份写不进去 (磁盘满/权限) → 共享原语已清占位, 不留「空锁文件」给别人
        # 宽限窗白等
        return LockResult(acquired=False, reason="lock_write_failed")
    return LockResult(acquired=False, reason="lock_contended")


def release_lane_lock(lane_name: str, *, state_dir: Path | None = None) -> None:
    """释放本进程持有的锁 (只删自己的: pid + create_time 双证). 绝不抛.

    只比 pid 不够: pid 复用后同名号可能已属于别人, 删它 = 让第三实例并发入场。
    调用点在 ``finally`` / 异常路径上, 抛会顶掉原异常, 故整体吞异常。
    (RD-001/A-6 换芯: 循环由 ``singleflight.release_single_flight`` 承载,
    create_time 双证经 ``extra_matches`` 钩子保留。)
    """
    path = lane_lock_path(lane_name, state_dir=state_dir)
    mine = _proc_create_time(os.getpid())

    def _extra_matches(recorded: Any) -> bool:
        if mine is None or is_unknown(mine) or recorded is None:
            return True  # 缺证不拦 (原语义: 任一缺 → 直接按 pid 判)
        try:
            return abs(float(recorded) - mine) < singleflight.CREATE_TIME_TOL_S
        except (TypeError, ValueError):
            return False  # 畸形记录 → 不删 (防误删接管者的新锁)

    singleflight.release_single_flight(path, read_holder=_holder_ref, extra_matches=_extra_matches)


def _stamp_now() -> str:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().strftime("%H%M%S")


def _dump(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False)


def write_report_guarded(path: Path, payload: dict[str, Any]) -> Path | None:
    """日报写侧守卫落盘: 拒绝降级覆写 + 覆写先备份 + 原子写。

    返回落盘路径; 被守卫拒绝 (盘上已有 ``status="ok"`` 版, 本次载荷非 ok) 返回
    ``None``, 载荷另存 ``<name>.rejected-<HHMMSS>.bak`` 留痕 (不静默丢弃, 也不
    假绿)。落盘失败 (I/O/不可序列化) 抛出 —— **不变量「当天日报存在」优先于
    「留存旧版」**: 序列化前置 (不可序列化在这里就炸, 盘上文件毫发无损), 写失败
    则把备份还原回主名, 绝不出现「旧版被移走、新版没写成、当天日报消失」形态。

    备份后缀用 ``.bak`` 而非 ``.json``: 日报目录里一切 ``*.json`` 都是消费面
    (``_collect_*`` / 报表扫描 / ``glob("paper_*.json")``), 副产品不得混进去被
    当日报读走。
    """
    incoming = str(payload.get("status") or "")
    text = _dump(payload)
    backup: Path | None = None
    if path.exists():
        prev_status = str(_read_json(path).get("status") or "")
        if prev_status in SETTLED_REPORT_STATUSES and incoming not in SETTLED_REPORT_STATUSES:
            side = path.with_name(f"{path.name}.rejected-{_stamp_now()}{_SUFFIX}")
            try:
                side.write_text(text, encoding="utf-8")
            except OSError as exc:
                logger.error("日报降级载荷留痕失败 (%s): %s", side, exc)
            logger.error(
                "日报降级覆写被拒: 盘上已有 ok 版, 本次 status=%r → 载荷另存 %s (%s)",
                incoming,
                side.name,
                path,
            )
            return None
        # 带 pid: 同一秒内二次覆写不致备份互相顶掉 (只留秒级戳会静默丢前一代)。
        # 备份用**复制**而非移走 (T3 审计 2026-09-15): path.replace(backup) 先把
        # 旧版移离主名, 与新写之间的窗口内崩溃/写失败 = 当天日报主名消失
        # (09-10 事故形态); copy 保住主名连续存在, 「当天日报存在」不变量全程成立。
        backup = path.with_name(f"{path.name}.replaced-{_stamp_now()}-{os.getpid()}{_SUFFIX}")
        try:
            shutil.copy2(path, backup)
        except OSError as exc:
            logger.warning("旧日报备份失败 (%s), 继续覆写: %s", backup, exc)
            backup = None

    # 原子写权威 (common.atomic_io, C-03 单一权威): 裸 write_text 半写会被读侧
    # 当成「没有报告」—— 09-10 日报全缺的事故形态正需要原子替换兜底
    from my_trader_pkg.common.atomic_io import atomic_write_text

    try:
        atomic_write_text(path, text)
    except OSError:
        if backup is not None:
            with contextlib.suppress(OSError):
                backup.replace(path)
        logger.error("日报原子落盘失败, 已还原上一版: %s", path, exc_info=True)
        raise
    return path
