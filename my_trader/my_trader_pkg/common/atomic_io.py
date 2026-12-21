"""原子落盘工具 —— 单一权威 (架构收敛 C-03, SPEC 20260913).

自 ``momentum_confirm.config`` 下沉到 common 层 (2026-08-22 审计曾把散在
config/pool_chain/strategy 三处的同语义实现收敛为彼处一份; 2026-09-13 因其被
7 个域 60+ 调用点当事实公共工具引用而升格为 common 权威 —— 层次归位)。

事故史 (docstring 承袭): 裸 ``write_text`` 半写会被读侧当成「没有报告」——
本实现 tmp + replace 原子替换, pid 后缀防并发互踩。行为必须与下沉前逐字节
等价 (含 UTF-8 编码与 tmp 命名), 改动视为破坏契约。

**产物轮转单源 (2026-09-29, AUD-07)**: :func:`rotate_daily_backups` 是该
common 权威模块的**新增能力**（不改动上面既有函数的行为契约）——状态库备份
(``engine/persistence.py``) 与 intel 库备份 (``intel/db_lifecycle.py``) 共用
「同日只留最新一份 + 保留最近 N 个自然日」轮转, 禁止再各写一份计数切片实现。
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.clock import clock

#: 模块级 logger —— 降级路径必须**留痕**而非 ``pass``。
#: 2026-09-29 门禁归因实测：``except ...: pass`` 会同时计入
#: ``code_debt_silent_swallow`` 与 ``prod_pragma_no_cover`` 两项棘轮；而「吞掉即无痕」
#: 本身也让 fsync 降级无法排障。故改为 debug 留痕 + 用真实分支覆盖取代 pragma。
logger = logging.getLogger(__name__)

#: 异常产物日键前缀（约定）：``day_seq`` 无法定日时返回 ``f"{ATYPICAL_DAY_PREFIX}{name}"``。
#: :func:`rotate_daily_backups` 对这类组**独立配额**（不与真实自然日互相挤占）。
ATYPICAL_DAY_PREFIX = "~"

#: 耐久写登记 (2026-09-29, 生产运行树隔离 SPEC §3/§7.1)。
#:
#: 默认 ``durable=False`` ⇒ 与改动前**逐字节、逐系统调用**一致 (既有 60+ 调用点
#: 零行为变化, 尤其 Windows 文本模式的换行翻译保持不变)。``durable=True`` 才追加
#: ``flush + fsync``, 供发布指针/事务等「进程崩溃后的可见性」要求的落点使用。
#:
#: **能力边界 (不得夸大)**: fsync 只承诺本文件内容已交给存储栈; 目录项本身在
#: Windows 上无法 fsync (``os.open`` 目录必失败), 故目录项为**尽力而为**。机器
#: 断电后的持久性由启动完整性核验与备份恢复处理, 不宣称普通 replace 提供完整
#: 断电事务 (SPEC §7.1 原文口径)。


def _fsync_best_effort(path: Path) -> None:
    """对已落盘文件补 ``fsync`` (需写句柄, 故用 ``r+b`` 重开)。

    只读句柄在 Windows 上 ``FlushFileBuffers`` 会因权限被拒, 因此用 ``r+b``。
    任何 ``OSError`` 都降级为 debug 留痕 —— 耐久性尽力而为, 不因平台差异让写失败。
    """
    try:
        with path.open("r+b") as fh:
            fh.flush()
            os.fsync(fh.fileno())
    except OSError as exc:
        logger.debug("fsync 降级（耐久性尽力而为，不影响写入结果）: %s: %s", path, exc)


#: ``os.replace`` 瞬时占用重试（2026-11-13 门禁实测根因）。
#:
#: Windows 上杀软 / 索引服务 / 宿主进程会在目标文件落位瞬间短暂持有句柄，
#: ``os.replace`` 因此抛 ``PermissionError``（WinError 5 拒绝访问 / WinError 32 共享冲突）。
#: 这类锁**瞬时自愈**，与 ``adapters/backtest_runner`` 既有重试修复同族；
#: 重试只针对 ``PermissionError``，耗尽后原样重抛 —— 不吞异常、不降级成非原子写，
#: 失败语义与重试前一致（仅失败前多耗至多 0.14s）。
_REPLACE_ATTEMPTS = 4
_REPLACE_RETRY_BASE_DELAY_SEC = 0.02


def replace_with_transient_retry(tmp: Path, path: Path) -> None:
    """tmp → path 原子替换；遇瞬时占用按 20/40/80ms 退避重试。

    公开复用入口：自带 tmp+replace 的落盘点（如 kg.store）一律调本函数，
    不得再抄第二份重试逻辑。只重试 PermissionError（WinError 5/32），耗尽后
    原样上抛 —— 不吞异常、不降级成非原子写。
    """
    for attempt in range(_REPLACE_ATTEMPTS):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if attempt == _REPLACE_ATTEMPTS - 1:
                raise
            time.sleep(_REPLACE_RETRY_BASE_DELAY_SEC * (2**attempt))


def replace_with_rename_fallback(tmp: Path, path: Path) -> None:
    """先 ``os.replace``；目标替换被系统策略拒绝时退化为删除后 rename。

    2026-11-20 派发器心跳现场（本机 1.0.40 安装态）：同目录其它文件 ``os.replace``
    正常，仅 ``project_scheduler.json`` 稳定抛 ``PermissionError``（WinError 5）；
    对照实验 ``[System.IO.File]::Replace`` 同样 Access denied，而 ``Move-Item -Force``
    （MoveFileEx + REPLACE_EXISTING）可覆盖成功。补 ``BUILTIN\\Users:(M)`` /
    ``Administrators:(F)`` 后仍复现，已排除 ACL。故只在 ``PermissionError`` 时先删目标
    再 ``os.rename`` —— 目标会短暂缺失，失去严格原子性，但避免心跳长期停更；其它
    ``OSError``（跨卷/磁盘满等）原样上抛，不改变失败语义。仅用于「写失败代价高于
    瞬时缺口」的心跳类落点。
    """
    try:
        os.replace(tmp, path)
    except PermissionError:
        path.unlink(missing_ok=True)
        os.rename(tmp, path)


def _replace_and_sync(tmp: Path, path: Path, *, durable: bool, overwrite: bool = True) -> None:
    """原子落位；缺失目标用hardlink独占建名，耐久模式仍复用原fsync。"""
    if overwrite:
        replace_with_transient_retry(tmp, path)
    else:
        # 完整tmp先写成再原子claim；已有/并发目标均拒，不回退replace。
        os.link(tmp, path)
    if not durable:
        return
    _fsync_best_effort(path)
    try:  # 目录 fsync: POSIX 可用, Windows 直接失败 ⇒ 尽力而为
        dir_fd = os.open(str(path.parent), os.O_RDONLY)
    except OSError as exc:
        logger.debug("目录 fsync 不可用（Windows 常态，尽力而为）: %s: %s", path.parent, exc)
        return
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        logger.debug("目录项 fsync 降级: %s: %s", path.parent, exc)
    finally:
        os.close(dir_fd)


#: Windows MAX_PATH(260) 上限。超限的路径写盘只会得到 ``[Errno 2]``（文件不存在），
#: 不是权限问题；原子写的临时名必须在**同目录**再叠 <name>.tmp.<pid>.<tid>，是最容易
#: 顶破上限的一层。
_MAX_PATH_CHARS = 260


def _tmp_sibling(path: Path) -> Path:
    """同目录临时名：默认沿用历史命名；仅在会顶破 Windows MAX_PATH 时退短令牌。

    2026-11-23 实测：门禁深 TEMP 把发布目录本身推到 220 字符后，发布链
    ``stage-<16hex>.json`` 的原子临时名再叠 46 字符即 266，顶破 MAX_PATH(260)，
    写盘 ``[Errno 2]`` ⇒ 行情发布被记成 BLOCKED（链上断言
    ``publication["status"] == "PASS"`` 才红），表现为「随机批次假红」。
    默认命名是下沉前的既有契约（本模块 docstring），故只在超限时改用同目录短令牌：
    短令牌不承载身份、仍是同目录独占新建 + 原子替换，写成功语义不变。
    """
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    if os.name != "nt" or len(str(tmp)) < _MAX_PATH_CHARS - 1:
        return tmp
    token = f".t{os.getpid():x}.{threading.get_ident():x}.{os.urandom(3).hex()}.tmp"
    return path.with_name(token)


def _mkstemp_prefix(path: Path) -> str:
    """``mkstemp`` 前缀：默认沿用历史命名；超限时退短前缀。"""
    prefix = f"{path.name}.tmp."
    limit = _MAX_PATH_CHARS - 1
    if os.name == "nt" and len(str(path.parent)) + 1 + len(prefix) + 8 >= limit:
        return ".t."
    return prefix


def atomic_write_file(
    path: Path,
    writer: Callable[[Path], object],
    *,
    durable: bool = False,
    overwrite: bool = True,
) -> None:
    """让外部序列化器写独占临时文件，再复用统一原子落位原语。

    ``overwrite=False`` 时已有目标（包括并发抢占）抛 ``FileExistsError``；
    不支持硬链接的文件系统拒绝发布。写入失败只清自己的临时文件。
    """
    if type(overwrite) is not bool:
        raise TypeError("overwrite必须为bool")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=_mkstemp_prefix(path), dir=path.parent)
    tmp = Path(name)
    try:
        os.close(fd)
        writer(tmp)
        if durable:
            _fsync_best_effort(tmp)
        _replace_and_sync(tmp, path, durable=durable, overwrite=overwrite)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError as exc:
            logger.debug("外部序列化临时文件清理失败: %s: %s", tmp, exc)


def atomic_write_json(
    path: Path, payload: Any, *, durable: bool = False, overwrite: bool = True
) -> None:
    """原子 JSON 落盘 (同目录 tmp + replace, pid+线程 id 后缀防并发互踩).

    债-26 (2026-09-14): 旧 pid 后缀同进程多线程写同一 path 共用同名 tmp
    (write 与 replace 交错互踩) → 加 threading.get_ident()。

    ``durable=True`` (2026-09-29 补, SPEC §3「增加可选耐久写能力」): 在 replace
    之前对 tmp 补 fsync、之后尽力 fsync 目录项。缺省 False ⇒ 与改动前一致。

    ``overwrite=False`` 只创建物理缺失目标；同目录完整tmp以hardlink原子claim。
    已有目标抛FileExistsError；平台不支持时拒绝且不覆盖，不回退非原子检查。
    """
    if type(overwrite) is not bool:
        raise TypeError("overwrite必须为bool")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_sibling(path)
    try:
        tmp.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False),
            encoding="utf-8",
        )
        if durable:
            _fsync_best_effort(tmp)
        if overwrite:
            _replace_and_sync(tmp, path, durable=durable)
        else:
            _replace_and_sync(tmp, path, durable=durable, overwrite=False)
    finally:
        if not overwrite:
            try:
                tmp.unlink(missing_ok=True)
            except OSError as exc:
                logger.debug("缺失目标写自身tmp清理失败: %s: %s", tmp, exc)


def atomic_write_text(path: Path, text: str, *, durable: bool = False) -> None:
    """原子文本落盘 (同上, 文本版; 日报 md)。``durable`` 语义同 JSON 版。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_sibling(path)
    tmp.write_text(text, encoding="utf-8")
    if durable:
        _fsync_best_effort(tmp)
    _replace_and_sync(tmp, path, durable=durable)


def atomic_write_parquet(
    path: Path,
    table: Any,
    *,
    durable: bool = False,
    writer: Callable[[Any, Path], None] | None = None,
) -> None:
    """原子 parquet 落盘（湖仓重设计 A3, SPEC §4-①; 权威口径见 §2.2）。

    收敛仓内三处 tmp+replace/直写副本 —— ``research/signal_publisher`` 与
    ``research/factor_signal_publisher`` 的日期 parquet、
    ``scripts/market_recorder`` 的直写目标路径（D-7）—— 原子写只此一家
    （``authority_sources.md``: 禁止再抄第四份原子写; pitfall「原子写截断」:
    ``open(w)`` 打开瞬间即截断, tmp+replace 是唯一防半文件形态）。

    - ``table``: 任何 ``writer`` 可消费对象; 默认 ``pyarrow.parquet.write_table``。
    - ``writer``: 可注入写函数（pandas DataFrame 传
      ``lambda t, p: t.to_parquet(p, index=False)``）, 崩溃注入钉子也走这里。
    - 写失败/中途崩溃: 目标文件不被触碰, tmp 由 ``finally`` 尽力清理
      （存量残骸由 :func:`cleanup_stale_temp_files` 兜底扫描）。
    """
    import contextlib

    from pyarrow import parquet as _pq

    if writer is None:
        writer = _pq.write_table
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = _tmp_sibling(path)
    try:
        writer(table, tmp)
        if durable:
            _fsync_best_effort(tmp)
        _replace_and_sync(tmp, path, durable=durable)
    finally:
        # replace 成功后 tmp 已不存在; 失败/异常路径清残骸, 不留半文件 tmp。
        with contextlib.suppress(OSError):
            if tmp.exists():
                tmp.unlink()


def rotate_daily_backups(
    dest_dir: Path,
    pattern: str,
    *,
    day_seq: Callable[[Path], tuple[str, int]],
    keep_days: int,
    keep_path: Path | None = None,
    log: logging.Logger | None = None,
) -> list[str]:
    """按**自然日**轮转产物目录：同日只留最新一份 + 保留最近 ``keep_days`` 个自然日.

    AUD-07（2026-09-29 存储生命周期独立审计）**唯一权威实现**：状态库备份与
    intel 库备份共用。旧实现只按「份数」按 mtime 切片，不识同日重复 —— 多产者
    （启动备份 + 定时窗 + 重启重跑 + 外部维护任务）会在同一天产多份，把轮转名额
    吃光（生产实证：``data/backups`` 7 份只覆盖 4 个自然日；``data/intel/backups``
    6 份只覆盖 5 个自然日）。

    口径：
    1. 同一自然日最多留 1 份（该日 ``(mtime_ns, seq)`` 最大者），同日旧份删除；
    2. 日组按各自 keeper 的 ``(mtime_ns, seq)`` 降序，只保留最近 ``max(1, keep_days)`` 个自然日；
    3. ``keep_path``（本轮刚发布的产物）**永不参与删除**（跨进程同日竞争亦同）；
    4. 单个 ``unlink`` 失败**不阻断整轮**（逐文件 warning，未删掉的份继续占窗口）；
    5. 目录命中等**非普通文件**跳过（不顶替 keeper、不抛错）；单份**定日失败**亦跳过（永不删）；
    6. **异常产物独立配额**：日键以 :data:`ATYPICAL_DAY_PREFIX`（``~``）开头者（无法定日）
       与真实自然日**各自**按窗口收敛 —— 互不挤占（否则多个 mtime 偏新的异常产物会占满
       日窗把真实备份全删；2026-09-30 自查探针实证 3 个异常产物 ⇒ 真实份丢失 3/3）。
       磁盘上限因此为 ``2N``（N 真实日 + N 异常产物，均为最坏情形）。

    Args:
        dest_dir: 产物目录.
        pattern: 产物 glob（如 ``hx_state_*.db`` / ``intel_*.sqlite``）。
        day_seq: 从产物路径解析 ``(自然日键, 序号)``；序号用于同秒并列的稳定 tie-break
            （名字里的 ts 未零填充，禁止用名字字符串兜底：``"999" > "1000"``）。
        keep_days: 保留的自然日数（内部 ``max(1, …)`` 兜底，防直调传 0 清空目录）。
        keep_path: 本轮新发布的产物（永不删；缺省 None）。
        log: 调用方 logger（缺省本模块 logger，便于调用域保留自己的日志通道）。

    Returns:
        被删除的文件名列表（供日志与钉子观测）。
    """
    log = log or logger
    keep_name = keep_path.name if keep_path is not None else None
    window = max(1, keep_days)

    groups: dict[str, list[tuple[tuple[int, int], Path]]] = {}
    for p in dest_dir.glob(pattern):
        # 单份定日/取 stat 失败 ⇒ **跳过 = 永不删**（宁留不误删；BLE001 在忽略列）
        try:
            if not p.is_file():  # 同名目录等非普通文件：不当候选（不顶替 keeper、不抛错）
                continue
            day, seq = day_seq(p)
            key = (p.stat().st_mtime_ns, seq)
        except Exception as e:
            log.warning("[rotate] 产物无法定日，跳过（不参与删除）: %s (%s)", p.name, e)
            continue
        groups.setdefault(day, []).append((key, p))

    deleted: list[str] = []

    def _drop(path: Path, why: str) -> None:
        if path.name == keep_name:  # 刚发布的份永不删（跨进程同日竞争亦同）
            return
        try:
            path.unlink()
        except OSError as e:  # 单个失败不拖垮整轮（只读/被占用/目录）
            log.warning("[rotate] 清理旧产物失败(跳过继续): %s (%s)", path.name, e)
            return
        deleted.append(path.name)
        log.debug("[rotate] 清理旧产物: %s (%s)", path.name, why)

    kept: dict[str, tuple[tuple[int, int], Path]] = {}
    for day, entries in groups.items():
        entries.sort(key=lambda it: it[0], reverse=True)
        kept[day] = entries[0]
        for _key, same_day_old in entries[1:]:  # 同日旧份：先塌缩，不再吃轮转名额
            _drop(same_day_old, "同日旧份")

    # 异常产物（日键以 ATYPICAL_DAY_PREFIX 开头 = 无法定日）**独立配额**：
    # 既不挤掉真实自然日的份，也不被真实日挤掉 —— 两组各自按窗口收敛（磁盘上限 ≤ 2N）。
    # 若不隔离：多个异常产物（mtime 偏新）会占满日窗把真实备份全删（2026-09-30 自查探针实证：
    # 3 个异常产物 + 3 个真实日、窗口 3 ⇒ 真实份丢失 3/3）。
    regular = {d: v for d, v in kept.items() if not d.startswith(ATYPICAL_DAY_PREFIX)}
    atypical = {d: v for d, v in kept.items() if d.startswith(ATYPICAL_DAY_PREFIX)}

    for day in sorted(regular, key=lambda d: regular[d][0], reverse=True)[window:]:
        _drop(regular[day][1], "超出日窗")
    for day in sorted(atypical, key=lambda d: atypical[d][0], reverse=True)[window:]:
        _drop(atypical[day][1], "异常产物超出独立配额")
    return deleted


#: 陈旧 tmp 判定阈值（秒）—— 实测最长备份约 23 分钟，1 天已足够保守（2026-09-29 起）。
DEFAULT_TMP_MAX_AGE_SEC = 86400.0


def cleanup_stale_temp_files(
    dest_dir: Path,
    patterns: list[str],
    *,
    max_age_sec: float = DEFAULT_TMP_MAX_AGE_SEC,
    log: logging.Logger | None = None,
) -> list[str]:
    """清理**强杀/断电**留下的陈旧 ``*.tmp`` 半成品（唯一权威实现，同目录双域共用）.

    2026-09-30 独立盲审 P3-2：状态库侧早有 ``hx_state_*.db.tmp`` 的 >1 天清扫，而
    intel 侧只在**进程内**失败路径清 tmp —— 崩溃/断电路径的 ``intel_*.sqlite.tmp``
    永不回收（单次量级 ≈ 备份体积，生产实证 154MB/769MB）。
    两域共用本实现，禁止再各写一份 glob。

    口径：只删「mtime 早于 ``max_age_sec``」的 tmp；**不触碰**正式产物与其他文件；
    单个 unlink 失败只 warning 不阻断；**本函数整体不抛**（含 glob/stat 层非常规异常）
    —— intel 侧调用点未包 try，且 ``backup_intel_db`` 的契约是「失败返回 None（不抛）」；
    状态库侧原内联实现亦以 ``except Exception`` 兜底，故此处覆盖面**不得收窄**。

    **边界（2026-09-30 补审 P3-1 更正，勿再夸大）**：本函数只清 ``patterns`` 命中的 tmp
    **本身**；其 sidecar（``*.tmp-journal`` / ``*.tmp-wal`` / ``*.tmp-shm``）**不在**本函数
    职责内 —— 归属契约 §3「未纳入」的 sidecar 孤儿独立小项（规则：仅删主文件已不存在者）。

    Args:
        dest_dir: 产物目录（不存在时静默返回空列表）。
        patterns: tmp 文件名 glob 列表（如 ``["intel_*.sqlite.tmp"]``）。
        max_age_sec: 陈旧阈值（秒），默认 :data:`DEFAULT_TMP_MAX_AGE_SEC`。
        log: 调用方 logger（缺省本模块 logger）。

    Returns:
        被删除的文件名列表。
    """
    log = log or logger
    removed: list[str] = []
    now_ts = clock.wall_sec()  # 系统单一时钟源（与状态库原实现同源）
    for pattern in patterns:
        # 逐 pattern 隔离（2026-09-30 补审 P3）：整体不抛的同时，一个 pattern 的非常规异常
        # 不得吞掉后续 pattern 的清扫（旧内联实现的 glob OSError 也是 per-pattern continue）。
        try:
            for stale in dest_dir.glob(pattern):
                try:
                    if not stale.is_file() or now_ts - stale.stat().st_mtime <= max_age_sec:
                        continue
                    stale.unlink()
                except OSError as e:  # 只读/被占用：跳过继续
                    log.warning("[atomic-io] 清理陈旧 tmp 失败(跳过继续): %s (%s)", stale.name, e)
                    continue
                removed.append(stale.name)
                log.warning("[atomic-io] 清理中断残留的 tmp: %s", stale.name)
        except Exception as e:  # 尽力而为：清扫绝不掀翻备份主流程（覆盖面不得窄于旧内联实现）
            log.debug("[atomic-io] 陈旧 tmp 清扫跳过 (%s): %s", pattern, e)
            continue
    return removed
