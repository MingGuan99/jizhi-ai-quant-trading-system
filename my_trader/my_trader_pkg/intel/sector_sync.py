"""QMT 板块成分日更 (docs/QMT板块成分日更_建设方案_SPEC_20260915.md §3).

真机探针实证 (2026-09-15, 留痕 logs/sector_probe_d1/d2d3_20260915.log):
- ``get_sector_list`` 全量 8,102 板块: GN/GC 概念族 ~1,792、GICS1-4 行业族 251,
  其余为交易所分组/指数/ETF 分类/期货/债券族 —— 均不采 (指数/跨市场族与题材
  归因无关, GICS 族含港股码);
- 单板成分拉取 0.5~1.7s (本地接口), ``download_sector_data`` 20.6s;
- ``real_timetag`` 历史成分返回与当前**完全一致** (GN储能 919=919) ⇒ 本地无历史
  成分版本, PIT 回补不可行 (裁决 D-3: 不立项, 历史自首跑日起逐日积累);
- ``stocklistchange`` 按股逐只、空列形态 ⇒ 日增量替代全量的判据不足,
  维持全量日更 (裁决 D-2: 推荐 A 成立);
- **选择面** = GN/GC 板剥前缀后名 ∈ ``theme_aliases`` (实测 100/1,792,
  09-08 补员 66 板全含) —— 只采能经别名挂到题材的板, 表体不灌死重,
  新题材经提案流程建别名后次日自然纳入。

写侧契约: provider='xtdata_sector'、code **6 位裸码** (与池族/universe 全库口径
一致; 上游 xtdata 返回带 .SH/.SZ/.BJ 后缀码, 落库前剥后缀 —— 2026-09-16 生产
数据正确性审计 F-2: 同表 ths_detail 存量裸码, 双形态并存会令下游成员计数双计)、
relevance='沾边'/is_leader=0 (2026-09-15 裁决 D-1=A)、biz_date=采集日 PIT 快照。
fail-closed (P1-4 同族): 超半数板失败或全空 → 拒写, source_health 红。
当日幂等闸: 已有完整快照直接跳过；已确认部分缺板时，允许完整结果补齐。

调度: 挂 market_data_sync 批 (15:40 主 + 16:05 重试, 复用其 pid 互斥锁与日期闸);
CLI 独立补跑: python -m my_trader_pkg.intel.sector_sync [--date YYYYMMDD].

板块腿时限 (UP-V2-12, 2026-11-28): 生产 SDK 的下载、枚举、解码回退与全部逐板成分
查询都在受监督子进程内执行 (整树期限 + 排空证明), 父进程只做校验、日期复验与落库;
期限取父执行截止与 1800 秒上界较小者, 扣回收宽限与财务续段尾段。排空不明时
停止后续 SDK/财务/发布, 并在锁旁留未排空记录挡住所有共用该单飞锁的入口。
离线替身直接注入时仍在本进程执行 (faulthandler 覆盖整段采集)。
"""

from __future__ import annotations

import argparse
import faulthandler
import hashlib
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Iterator

from my_trader_pkg.common import singleflight
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.intel.sector_quarantine import (
    _quarantine_path,
    quarantine_hold,
    sdk_quarantine_reason,
)
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.sector_sync")

__all__ = ["quarantine_hold", "sdk_quarantine_reason"]

_PROVIDER = "xtdata_sector"
# GN/GC 前缀族 = QMT 概念板块 (GN5G/GNAI应用/GC001...); 剥前缀后的名参与别名匹配。
_PREFIX_RE = re.compile(r"^(GN|GC)(.+)$")
# 概念板块只收 A 股 (GICS 族带 .HK 码已整体排除; 防御性再拦一次异族后缀)。
_A_SUFFIX_RE = re.compile(r"[0-9]{6}\.(SH|SZ|BJ)")
# 阶段硬限 (秒): 100 板 × ~1.7s + download 20.6s 实测余量充足; SDK 纯同步无超时,
# 必须双兜底 (faulthandler + 外层总时长护栏, xtquant_datadir.md 硬性)。
_TIMEOUT_S = 1800
# fail-closed 阈值 (继承 concept_sync P1-4 口径): 失败板占比 > 50% → 拒写。
_MAX_FAIL_RATIO = 0.5
_PARTIAL_SCOPE_RE = re.compile(r"[0-9]+ 板 / 失败 [1-9][0-9]*；板块范围 ([0-9a-f]{64})")
_UNKNOWN_BOARD_SCOPE = "板块枚举范围未知"
_HISTORICAL_DAY_CODE = "historical_day_unsupported"
_LOCK_WAIT_MAX_S = 90.0
_LOCAL_SECTOR_LOCK = threading.RLock()
# 板块子进程整树回收宽限 (秒): 与财务补件子进程同口径, 只用于清理, 不延长业务期限。
_TREE_CLEANUP_S = 5.0
_TIMEOUT_LABEL = "板块 SDK 阶段超时"
_CHILD_ENTRY = (
    "import sys; from my_trader_pkg.intel.sector_sync import _run_sector_collect_request; "
    "_run_sector_collect_request(*sys.argv[1:])"
)

# 异常定性 (2026-11-18 审计 N-2): 旧宽 except 把解码/解析失败也写成「QMT 离线/
# 接口失败」, 掩盖真实根因 (实证: 上游 b'CSRC2\xfa' 触发 UnicodeDecodeError 时,
# QMT 在线且行情下载正常)。只有传输类异常才配「离线」定性。
_QMT_OFFLINE_LABEL = "QMT 离线/接口失败"
_DECODE_FAILURE_LABEL = "上游板块响应解码失败"
_OTHER_FAILURE_LABEL = "非传输类异常"
# xtdata 的传输/离线异常是裸 Exception + 固定中文文案 (xtdata.py:
# '行情服务连接断开' / '无法连接xtquant服务...'), 类型不可判 ⇒ 文案兜底。
_QMT_TRANSPORT_TEXT_HINTS = (
    "行情服务连接断开",
    "服务连接断开",
    "无法连接xtquant",
    "连接xtquant失败",
)


def _is_qmt_transport_error(exc: BaseException) -> bool:
    """是否传输/离线类异常: 内建连接/超时类型、类名含 connect/timeout、xtquant 固定文案."""
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return True
    if any(token in type(exc).__name__.lower() for token in ("connect", "timeout")):
        return True
    text = str(exc)
    return any(hint in text for hint in _QMT_TRANSPORT_TEXT_HINTS)


def _classify_sync_failure(exc: BaseException) -> str:
    """按异常性质给日志/健康 note 定性, 避免把解码失败误标成 QMT 离线."""
    if isinstance(exc, _SectorLegError):
        return exc.label
    if _is_qmt_transport_error(exc):
        return _QMT_OFFLINE_LABEL
    if isinstance(exc, UnicodeDecodeError):
        return _DECODE_FAILURE_LABEL
    return _OTHER_FAILURE_LABEL


class _SectorLegError(Exception):
    """板块子进程失败或超时的父侧表示; 保留子进程内的异常定性与类型名。"""

    def __init__(self, label: str, type_name: str, message: str) -> None:
        super().__init__(message)
        self.label = label
        self.type_name = type_name


def _parse_cli_date(value: str) -> date:
    """解析 CLI 的显式业务日，拒绝截断、非法日和隐式宽松格式。"""
    if not re.fullmatch(r"\d{8}", value or ""):
        raise ValueError("--date 必须是 YYYYMMDD")
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:8]))
    except ValueError as exc:
        raise ValueError(f"--date 不是有效日期: {exc}") from exc


@contextmanager
def _sector_sync_guard(cfg: Any) -> Iterator[bool | None]:
    """复用行情主批单飞锁，覆盖板块快照的查、采、写全段。

    ``run_market_data_sync`` 已持有同一把锁，故检测当前进程持有者后重入；
    CLI/独立补跑则取得该锁，避免两个进程都在「先查不存在、后长时采集」窗口
    中竞争同日快照。锁路径或目录不可用时显式失败；仅 TEST_MODE 保留纯单元测试旁路。
    """
    with _LOCAL_SECTOR_LOCK:
        # 测试进程可能共享 MT_INTEL_DATA_DIR；生产文件锁残留不应污染单测，
        # 同进程竞争仍由本地锁覆盖。
        if env_str("TEST_MODE", "").lower() == "true":
            yield True
            return
        try:
            from my_trader_pkg.intel import market_data_sync as mds

            path = Path(mds._lock_path(cfg))
        except (AttributeError, TypeError, OSError):
            logger.warning("sector_sync 锁路径初始化失败", exc_info=True)
            yield None
            return

        try:
            path.parent.mkdir(parents=True, exist_ok=True)
        except OSError:
            logger.warning("sector_sync 锁目录初始化失败", exc_info=True)
            yield None
            return

        holder = mds._lock_holder_ref(path)
        if holder is not None and holder[0] == os.getpid():
            yield True
            return

        acquired, _waited = mds._acquire_sync_lock(path, wait_max_s=_LOCK_WAIT_MAX_S)
        if not acquired:
            yield False
            return
        try:
            yield True
        finally:
            mds._release_sync_lock(path)


def strip_sector_prefix(name: str) -> str:
    """'GNAI应用'/'GN储能' → 'AI应用'/'储能'; 非 GN/GC 族或剥后无意义返回 ''."""
    m = _PREFIX_RE.match((name or "").strip())
    if not m:
        return ""
    rest = m.group(2)
    # GC001/GC007 等国债逆回购代码族: 剥后为纯数字, 不参与别名匹配
    if re.fullmatch(r"\d+", rest):
        return ""
    return rest


def select_sector_names(sectors: list[str], aliases: set[str]) -> list[tuple[str, str]]:
    """板块选择: GN/GC 族且剥前缀名 ∈ 别名集 → [(full_name, stripped_name)]. 排序稳定."""
    picked: list[tuple[str, str]] = []
    for s in sorted(set(sectors or [])):
        stripped = strip_sector_prefix(s)
        if stripped and stripped in aliases:
            picked.append((s, stripped))
    return picked


def _board_codes(members: object) -> list[str]:
    """按 SDK 返回名册契约提取有效 A 股裸码。"""
    if not isinstance(members, list):
        return []
    codes = [member.strip() for member in members if isinstance(member, str)]
    return list(dict.fromkeys(code[:6] for code in codes if _A_SUFFIX_RE.fullmatch(code)))


def _member_payload(members: object) -> list[str] | None:
    """SDK 名册的可序列化原样: 非列表记 None, 列表只保留字符串; 有效性由父进程判定。"""
    if not isinstance(members, list):
        return None
    return [member for member in members if isinstance(member, str)]


def _probe_alias_sectors(xtdata: Any, aliases: set[str]) -> dict[tuple[str, str], list[str] | None]:
    """整表解码失败时的定点回退: 只对已知别名试 GN/GC 前缀, 不枚举无关板块.

    整表 ``get_sector_list`` 会因任一无关板块名（如证监会行业名）的 SDK 解码错误
    整体失败；题材成员同步只需要能挂到别名的 GN/GC 板，故按别名逐板定点查询，
    单个板块失败不连坐其他板块。
    """
    picked: dict[tuple[str, str], list[str] | None] = {}
    for alias in sorted(a for a in aliases if a.strip()):
        missing = ""
        for prefix in ("GN", "GC"):
            full_name = f"{prefix}{alias}"
            try:
                members = xtdata.get_stock_list_in_sector(full_name)
            except Exception as exc:
                logger.debug("sector_sync: 别名定点查询失败 %s: %s", full_name, exc)
                missing = missing or full_name
                continue
            if _board_codes(members):
                picked[full_name, alias] = _member_payload(members)
                break
            if members:
                missing = missing or full_name
        else:
            if missing:
                picked[missing, alias] = []
    return picked


def _collect_boards(xtdata: Any, load_aliases: Callable[[], set[str]]) -> dict[str, Any]:
    """板块腿全部 SDK 调用: 下载、枚举、整表解码回退与逐板成分查询, 只回传原样结果。

    别名在下载后读取（保持既有次序: 本库读失败不短路下载段的硬限证据）。
    """
    xtdata.download_sector_data()
    decode_fallback = False
    try:
        sectors = list(xtdata.get_sector_list() or [])
    except UnicodeDecodeError as exc:
        # 整表含无关板块的非 UTF-8 名会击穿 SDK 解码；只按已知别名
        # 逐板定点查询，不让一个 CSRC 板块名打断全部题材成员同步。
        decode_fallback = True
        sectors = []
        logger.warning("sector_sync: 板块整表解码失败，降级为别名定点查询: %s", exc)
    aliases = load_aliases()
    if decode_fallback:
        picked = _probe_alias_sectors(xtdata, aliases)
    else:
        picked = {}
        for full_name, stripped in select_sector_names(sectors, aliases):
            try:
                members = _member_payload(xtdata.get_stock_list_in_sector(full_name))
            except Exception as exc:
                logger.debug("sector_sync: 板 %s 拉取失败: %s", full_name, exc)
                members = None
            picked[full_name, stripped] = members
    return {
        "decode_fallback": decode_fallback,
        "sector_count": len(sectors),
        "boards": [[full, stripped, members] for (full, stripped), members in picked.items()],
    }


def _validated_boards(
    collected: object, aliases: set[str]
) -> tuple[bool, int, dict[tuple[str, str], list[str]]]:
    """父进程统一校验采集结果形态与选择面, 再按名册契约提取裸码; 不合格整体拒收。"""
    if not isinstance(collected, dict):
        raise ValueError("板块采集结果不是对象")
    decode_fallback = collected.get("decode_fallback")
    sector_count = collected.get("sector_count")
    boards = collected.get("boards")
    if not isinstance(decode_fallback, bool) or not isinstance(boards, list):
        raise ValueError("板块采集结果缺少回退标记或板块列表")
    if type(sector_count) is not int or sector_count < 0:
        raise ValueError("板块采集结果的整表计数无效")
    picked: dict[tuple[str, str], list[str]] = {}
    for item in boards:
        if not isinstance(item, list) or len(item) != 3:
            raise ValueError("板块采集结果条目形态无效")
        full_name, stripped, members = item
        if (
            not isinstance(full_name, str)
            or stripped not in aliases
            or strip_sector_prefix(full_name) != stripped
            or (full_name, stripped) in picked
        ):
            raise ValueError(f"板块采集结果超出选择面: {full_name!r}")
        picked[full_name, stripped] = _board_codes(members)
    return decode_fallback, sector_count, picked


def _utc_now() -> datetime:
    """板块腿期限钟（UTC 绝对时刻）；测试只可局部替换本函数。"""
    return datetime.now(UTC)


def _financial_tail_s() -> float:
    """财务续段在父截止前应保留的尾段: 采集硬限 + 回收 + 构建段开工下限（沿现财务预算）。"""
    from my_trader_pkg.intel.market_data import supplemental_inputs as supp

    return float(
        supp.SUPPLEMENTAL_TIMEOUT_S + supp._FINANCIAL_TREE_CLEANUP_S + supp.FINANCIAL_BUILD_MIN_S
    )


def _leg_deadline(
    timeout_s: float, execution_deadline: datetime | None, financial_tail: bool
) -> datetime:
    """板块腿截止 = min(本腿上界, 父截止 − 回收宽限 − 财务尾段); 不延长也不重置父截止。"""
    deadline = _utc_now() + timedelta(seconds=timeout_s)
    if execution_deadline is not None and execution_deadline.utcoffset() is not None:
        reserve = _TREE_CLEANUP_S + (_financial_tail_s() if financial_tail else 0.0)
        deadline = min(deadline, execution_deadline - timedelta(seconds=reserve))
    return deadline


def _created_at(pid: int) -> float | None:
    created = singleflight.proc_create_time(pid)
    return created if isinstance(created, float) else None


def _run_sector_collect_request(request_path: str, result_path: str, xtdata: Any = None) -> None:
    """子进程入口: 只采集并回传结果, 不开库、不落库、不写健康 (无发布权)。"""
    request = json.loads(Path(request_path).read_text(encoding="utf-8"))
    aliases = {str(alias) for alias in request["aliases"]}
    try:
        if xtdata is None:
            # 子进程不继承父进程对 xtdatacenter 配置的修补; 中文安装路径下须在本进程再修补。
            from my_trader_pkg.common.xtdata_env import ensure_xtdata_ini

            ensure_xtdata_ini()
            from xtquant import xtdata as _xt

            xtdata = _xt
        result = _collect_boards(xtdata, lambda: aliases)
    except Exception as exc:
        result = {
            "error": {
                "label": _classify_sync_failure(exc),
                "type": type(exc).__name__,
                "message": str(exc)[:200],
            }
        }
    try:
        payload = json.dumps(result, ensure_ascii=False, allow_nan=False)
    except ValueError as exc:
        # NaN/Infinity 不得写成非法 JSON 回传; 显式降级为错误结果, 由父进程按腿失败处理。
        payload = json.dumps(
            {
                "error": {
                    "label": _classify_sync_failure(exc),
                    "type": type(exc).__name__,
                    "message": str(exc)[:200],
                }
            },
            ensure_ascii=False,
            allow_nan=False,
        )
    Path(result_path).write_text(payload, encoding="utf-8")


def _collect_supervised(aliases: set[str], deadline: datetime, workdir: Path) -> dict[str, Any]:
    """在已归属整树内跑板块子进程; 成功或超时后继续都须证实 DRAINED 且 tree_drained。"""
    from my_trader_pkg.common import proc_util

    tree: dict[str, object] = {"status": "NOT_STARTED", "tree_drained": True}
    leg: dict[str, Any] = {
        "status": "NOT_STARTED",
        "deadline": deadline.isoformat(),
        "tree_evidence": tree,
    }
    timeout = (deadline - _utc_now()).total_seconds()
    if timeout <= 0:
        leg["error"] = "板块腿剩余期限不足以安全启动并回收子进程"
        return leg
    leg["timeout_s"] = round(timeout, 3)
    root: dict[str, float | None] = {}
    try:
        workdir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="sector-leg-", dir=workdir, ignore_cleanup_errors=True
        ) as directory:
            request_path = Path(directory) / "request.json"
            result_path = Path(directory) / "result.json"
            request = {"aliases": sorted(aliases), "deadline": deadline.isoformat()}
            request_path.write_text(
                json.dumps(request, ensure_ascii=False, allow_nan=False), encoding="utf-8"
            )
            process = proc_util.run_with_tree_timeout(
                [sys.executable, "-c", _CHILD_ENTRY, str(request_path), str(result_path)],
                timeout=timeout,
                timeout_grace_s=_TREE_CLEANUP_S,
                kill_on_normal_exit=True,
                tree_evidence=tree,
                on_started=lambda proc: root.update(created=_created_at(proc.pid)),
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            if tree.get("status") != "DRAINED" or tree.get("tree_drained") is not True:
                leg.update(status="UNKNOWN", error="板块 SDK 子树未证实退出")
            elif process.returncode != 0:
                leg.update(status="FAILED", error=f"板块子进程退出码 {process.returncode}")
            else:
                leg.update(
                    status="PASS", payload=json.loads(result_path.read_text(encoding="utf-8"))
                )
    except subprocess.TimeoutExpired:
        drained = tree.get("status") == "DRAINED" and tree.get("tree_drained") is True
        leg.update(status="TIMEOUT" if drained else "UNKNOWN", error="板块子进程超时")
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        # 只有可确证从未启动或已证实排空的失败才可继续; 其余一律 UNKNOWN。
        settled = tree.get("status") == "NOT_STARTED" or (
            tree.get("status") == "DRAINED" and tree.get("tree_drained") is True
        )
        leg.update(
            status="FAILED" if settled else "UNKNOWN", error=f"{type(exc).__name__}: {exc}"[:200]
        )
    leg["root_created"] = root.get("created")
    return leg


def _record_quarantine(lock_path: Path | None, bd: date, leg: dict[str, Any]) -> bool:
    """排空不明: 在单飞锁旁留证, 宿主退出后仍挡住下一次 SDK 调用。"""
    if lock_path is None:
        logger.error("sector_sync: 板块 SDK 子树未证实退出且无锁路径，无法留跨入口记录")
        return False
    from my_trader_pkg.common.atomic_io import atomic_write_json

    tree = leg.get("tree_evidence") or {}
    record = {
        "business_day": bd.isoformat(),
        "host_pid": os.getpid(),
        "host_created": _created_at(os.getpid()),
        "root_pid": tree.get("root_pid"),
        "root_created": leg.get("root_created"),
        "evidence": tree,
        "recorded_at": _utc_now().isoformat(),
    }
    try:
        atomic_write_json(_quarantine_path(lock_path), record, durable=True)
    except (OSError, TypeError, ValueError):
        logger.exception("sector_sync: 板块 SDK 未排空记录写入失败")
        recorded = False
    else:
        logger.error("sector_sync: 板块 SDK 子树未证实退出，已留跨入口阻断记录 %s", lock_path.name)
        recorded = True
    return recorded


def _wall_now() -> datetime:
    """板块写入唯一授权钟：真实北京时间；不读 ``MT_TEST_NOW_CN``，测试只可局部替换本函数。"""
    from my_trader_pkg.common.tz_utils import CN_TZ

    return datetime.now(CN_TZ)


def _date_gate(bd: date, wall_now: datetime) -> str:
    """业务日写入授权；返回空串表示允许，否则为拒绝码。交易日判定复用唯一权威日历。"""
    from my_trader_pkg.market.trading_session import is_trading_day

    wall_today = wall_now.date()
    if bd > wall_today:
        return "future_day"
    if not is_trading_day(bd):
        return "non_trading_day"
    if bd < wall_today:
        return _HISTORICAL_DAY_CODE
    if wall_now.time() < datetime.min.time().replace(hour=15):
        return "before_close"
    return ""


def _skipped_result(skip_code: str, started: float) -> dict[str, Any]:
    reason = skip_code
    if skip_code == _HISTORICAL_DAY_CODE:
        reason = f"{skip_code}: 裁决 D-3 不建设板块历史回补，仅接受真实北京时间当日采样"
    return {
        "ok": True,
        "skipped": skip_code,
        "boards": 0,
        "rows": 0,
        "failed_boards": 0,
        "elapsed_s": round(time.perf_counter() - started, 3),
        "reason": reason,
    }


class _DayCrossedError(Exception):
    """采集期间业务日已越过授权窗口；携带拒绝码，调用方不得再写旧日数据。"""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@contextmanager
def _authorized_publication(st: Any, bd: date) -> Iterator[None]:
    """取得 SQLite 写锁后复验授权，再写快照/健康；越日则回滚且不落任何旧日数据。"""
    with st.publication_transaction():
        code = _date_gate(bd, _wall_now())
        if code:
            raise _DayCrossedError(code)
        yield


def _retry_board_scope(st: Any, bd: date) -> str | None:
    """只恢复留下范围证据的半表，保留无法确认原覆盖范围的旧快照。"""
    for row in st.source_health_for(bd):
        if (
            row.get("source_id") != _PROVIDER
            or row.get("run_kind") != "market_data_sync"
            or row.get("ok") != 1
        ):
            continue
        note = row.get("note") or ""
        if note.endswith(f"；{_UNKNOWN_BOARD_SCOPE}"):
            return _UNKNOWN_BOARD_SCOPE
        match = _PARTIAL_SCOPE_RE.fullmatch(note)
        if match:
            return match[1]
    return None


def _run_sector_sync_impl(
    st: Any,
    cfg: Any,
    biz_date: date | None = None,
    *,
    xtdata: Any = None,
    timeout_s: int = _TIMEOUT_S,
    execution_deadline: datetime | None = None,
    financial_tail: bool = False,
    lock_path: Path | None = None,
    leg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """QMT 板块成分全量快照 → concept_members REPLACE (provider=xtdata_sector).

    返回 {"ok", "skipped", "boards", "rows", "failed_boards", "elapsed_s", "reason"}。
    ``xtdata`` 为离线替身注入点; None 即生产 SDK, 全部 SDK 调用在受监督子进程内执行,
    期限见 :func:`_leg_deadline`, 子进程证据写入 ``leg``。
    """
    started = time.perf_counter()
    leg = {} if leg is None else leg
    # 同一次真实墙钟既给无显式日的默认业务日，也给初次授权，避免零点撕裂。
    wall_now = _wall_now()
    bd = business_day(biz_date, now=wall_now)
    # 裁决 D-3: 不建设板块历史回补（本地无历史成分版本，用今天名册写历史日=伪造 PIT）。
    # 授权钟是真实北京时间，不是 MT_TEST_NOW_CN 等可被测试/批次覆盖的业务钟；
    # 未来/休市/历史日/当日未收盘均在导入 SDK 与任何采集之前拒绝。
    skip_code = _date_gate(bd, wall_now)
    if skip_code:
        return _skipped_result(skip_code, started)
    day = bd.isoformat()
    snapshot_exists = False
    try:
        snapshot_exists = st.concept_members_snapshot_exists(day, _PROVIDER)
        retry_scope = _retry_board_scope(st, bd) if snapshot_exists else None
        if snapshot_exists and retry_scope is None:
            return {
                "ok": True,
                "skipped": True,
                "boards": 0,
                "rows": 0,
                "failed_boards": 0,
                "elapsed_s": round(time.perf_counter() - started, 3),
                "reason": f"当日 {_PROVIDER} 快照已存在 (幂等闸)",
            }
        alias_cache: list[set[str]] = []

        def load_aliases() -> set[str]:
            # 归档是终态；休眠题材仍可被事件唤醒，继续同步其成员。只读本库，结果缓存复用。
            if not alias_cache:
                archived = {
                    str(theme["theme_id"])
                    for theme in st.get_themes()
                    if theme.get("status") == "archived"
                }
                alias_cache.append(
                    {
                        str(alias.get("alias") or "").strip()
                        for alias in st.list_aliases()
                        if str(alias.get("theme_id") or "") not in archived
                    }
                )
            return alias_cache[0]

        t0 = time.perf_counter()
        if xtdata is not None:
            # 离线替身: 本进程执行, 硬限走 market_data_sync 权威实现 (2026-09-18 B1 同族:
            # 无头批 stderr 无 fileno 时须显式转储文件), 覆盖整段采集含逐板查询。
            from my_trader_pkg.intel.market_data_sync import _arm_faulthandler

            _arm_faulthandler(timeout_s)
            try:
                collected: object = _collect_boards(xtdata, load_aliases)
            finally:
                faulthandler.cancel_dump_traceback_later()
        else:
            workdir = lock_path.parent if lock_path is not None else Path(cfg.data_dir)
            deadline = _leg_deadline(timeout_s, execution_deadline, financial_tail)
            # 子进程无库访问: 别名先于 SDK 读出随请求下发。
            leg.update(_collect_supervised(load_aliases(), deadline, workdir))
            collected = leg.pop("payload", None)
            if leg["status"] == "UNKNOWN":
                # 排空不明: 不写快照/健康, 留跨入口阻断记录, 调用方停止后续 SDK 与财务。
                leg["quarantine_recorded"] = _record_quarantine(lock_path, bd, leg)
                elapsed = round(time.perf_counter() - started, 3)
                unknown = _empty_result("sector_sdk_tree_unknown")
                return {**unknown, "elapsed_s": elapsed, "sdk_tree_undrained": True}
            if leg["status"] == "NOT_STARTED":
                elapsed = round(time.perf_counter() - started, 3)
                return {**_empty_result("sector_window_not_started"), "elapsed_s": elapsed}
            if leg["status"] == "TIMEOUT":
                raise _SectorLegError(
                    _TIMEOUT_LABEL,
                    "TimeoutExpired",
                    f"板块腿超过期限 {leg['deadline']}，子树已排空",
                )
            if leg["status"] != "PASS":
                raise _SectorLegError(_OTHER_FAILURE_LABEL, "SectorLegFailed", leg.get("error", ""))
        error = collected.get("error") if isinstance(collected, dict) else None
        if isinstance(error, dict):
            raise _SectorLegError(
                str(error.get("label") or _OTHER_FAILURE_LABEL),
                str(error.get("type") or "Exception"),
                str(error.get("message") or ""),
            )
        aliases = load_aliases()
        decode_fallback, sector_count, picked = _validated_boards(collected, aliases)
        if not picked:
            logger.warning(
                "sector_sync: 板块选择为空 (%d 板 / %d 别名), 拒写", sector_count, len(aliases)
            )
            return {
                "ok": False,
                "skipped": False,
                "boards": 0,
                "rows": 0,
                "failed_boards": 0,
                "elapsed_s": round(time.perf_counter() - started, 3),
                "reason": "selection_empty",
            }
        rows: list[dict[str, Any]] = []
        missing_boards: list[str] = []
        for (full_name, stripped), codes in picked.items():
            if not codes:
                missing_boards.append(full_name)
                continue
            for code in codes:
                rows.append(
                    {
                        "concept_code": full_name,
                        "concept_name": stripped,
                        "code": code,
                        "relevance": "沾边",  # 裁决 D-1=A: 受益分级归 theme_members 权威
                        "is_leader": 0,
                    }
                )
        failed = len(missing_boards)
        if missing_boards:
            logger.warning(
                "sector_sync: %d/%d 板缺少有效成分 (%s)", failed, len(picked), missing_boards
            )
        board_names = sorted(full_name for full_name, _ in picked)
        board_scope = hashlib.sha256(
            json.dumps(board_names, allow_nan=False).encode("ascii")
        ).hexdigest()
        if retry_scope == _UNKNOWN_BOARD_SCOPE:
            old_boards = {
                row["concept_code"] for row in st.concept_members_rows(day, provider=_PROVIDER)
            }
            scope_changed = not old_boards.issubset(board_names)
        else:
            scope_changed = retry_scope is not None and retry_scope != board_scope
        if retry_scope is not None and (failed or decode_fallback or scope_changed):
            reason = "retry_board_scope_changed" if scope_changed else "partial_retry_preserved"
            logger.warning("sector_sync: %s %s，保留原快照和健康记录", day, reason)
            return {
                "ok": False,
                "skipped": False,
                "boards": len(picked),
                "rows": 0,
                "failed_boards": failed,
                "missing_boards": missing_boards,
                "elapsed_s": round(time.perf_counter() - started, 3),
                "reason": reason,
            }
        if failed / len(picked) > _MAX_FAIL_RATIO or not rows:
            with _authorized_publication(st, bd):
                st.record_source_health(
                    "xtdata_sector",
                    "market_data_sync",
                    bd,
                    False,
                    latency_ms=int((time.perf_counter() - t0) * 1000),
                    n_rows=0,
                    watermark="",
                    note=f"fail-closed: {failed}/{len(picked)} 板失败或全空, 拒写快照",
                )
            logger.warning("sector_sync fail-closed: %d/%d 板失败, 拒写快照", failed, len(picked))
            return {
                "ok": False,
                "skipped": False,
                "boards": len(picked),
                "rows": 0,
                "failed_boards": failed,
                "missing_boards": missing_boards,
                "elapsed_s": round(time.perf_counter() - started, 3),
                "reason": "too_many_failed",
            }
        if decode_fallback:
            note = f"{len(picked)} 板 / 缺少有效成分 {failed}；{_UNKNOWN_BOARD_SCOPE}"
        elif failed:
            note = f"{len(picked)} 板 / 失败 {failed}；板块范围 {board_scope}"
        else:
            note = f"{len(picked)} 板 / 失败 0"
        # 与快照共用替换事务，避免进程在两次提交之间退出，留下无法重试的半表。
        with _authorized_publication(st, bd):
            st.record_source_health(
                "xtdata_sector",
                "market_data_sync",
                bd,
                True,
                latency_ms=int((time.perf_counter() - t0) * 1000),
                n_rows=len(rows),
                watermark=day if not failed and not decode_fallback else "",
                note=note,
                commit=False,
            )
            n = st.concept_members_replace(day, _PROVIDER, rows)
        logger.info(
            "sector_sync: %d 板 → %d 行 (失败 %d, %.1fs)",
            len(picked),
            n,
            failed,
            time.perf_counter() - started,
        )
        return {
            "ok": True,
            "skipped": False,
            "boards": len(picked),
            "rows": n,
            "failed_boards": failed,
            "missing_boards": missing_boards,
            "elapsed_s": round(time.perf_counter() - started, 3),
            "reason": "board_list_unknown" if decode_fallback else "",
        }
    except _DayCrossedError as crossed:
        # 采集期间越日/越授权: 旧日快照与旧日健康行均不触碰。
        logger.warning("sector_sync: 采集后业务日授权失效 (%s)，不写 %s", crossed.code, day)
        return _skipped_result(crossed.code, started)
    except Exception as e:
        # 日志与健康 note 都带异常类型: 只有传输类异常写「QMT 离线/接口失败」,
        # 解码/解析失败显式定性, 避免排障被误导 (保留 ok=False 与主异常不吞语义)。
        label = _classify_sync_failure(e)
        kind = e.type_name if isinstance(e, _SectorLegError) else type(e).__name__
        logger.warning("sector_sync 异常 (%s): %s: %s", label, kind, e)
        if not snapshot_exists:
            try:
                with _authorized_publication(st, bd):
                    st.record_source_health(
                        "xtdata_sector",
                        "market_data_sync",
                        bd,
                        False,
                        latency_ms=int((time.perf_counter() - started) * 1000),
                        n_rows=0,
                        note=f"{label}: {kind}: {str(e)[:120]}",
                    )
            except _DayCrossedError:
                logger.warning("sector_sync 异常后业务日授权失效，不写 %s 健康行", day)
            except Exception:  # 健康记账自身失败不掩盖主异常
                logger.debug("sector_sync 健康记账失败 (非致命)", exc_info=True)
        return {
            "ok": False,
            "skipped": False,
            "boards": 0,
            "rows": 0,
            "failed_boards": 0,
            "elapsed_s": round(time.perf_counter() - started, 3),
            "reason": str(e)[:200],
        }


def _guard_lock_path(cfg: Any, lock_path: Path | None) -> Path | None:
    if lock_path is not None:
        return lock_path
    try:
        from my_trader_pkg.intel import market_data_sync as mds

        resolved = Path(mds._lock_path(cfg))
    except (AttributeError, TypeError, OSError):
        resolved = None
    return resolved


def _empty_result(reason: str, skipped: bool | str = False, ok: bool = False) -> dict[str, Any]:
    return {
        "ok": ok,
        "skipped": skipped,
        "boards": 0,
        "rows": 0,
        "failed_boards": 0,
        "elapsed_s": 0.0,
        "reason": reason,
    }


def run_sector_sync(
    st: Any,
    cfg: Any,
    biz_date: date | None = None,
    *,
    xtdata: Any = None,
    timeout_s: int = _TIMEOUT_S,
    execution_deadline: datetime | None = None,
    financial_tail: bool = False,
    lock_path: Path | None = None,
) -> dict[str, Any]:
    """在行情主批单飞锁内执行板块同步，独立 CLI 与主批共用同一互斥边界。"""
    with _sector_sync_guard(cfg) as acquired:
        if acquired is None:
            return _empty_result("lock_setup_failed")
        if not acquired:
            return _empty_result("另一实例运行中 (行情同步锁)", skipped="busy_lock", ok=True)
        path = _guard_lock_path(cfg, lock_path)
        if path is not None and (held := sdk_quarantine_reason(path)):
            logger.error("sector_sync 拒绝启动 SDK: %s", held)
            return {**_empty_result("sdk_quarantine"), "sdk_quarantine": held}
        leg: dict[str, Any] = {}
        result = _run_sector_sync_impl(
            st,
            cfg,
            biz_date,
            xtdata=xtdata,
            timeout_s=timeout_s,
            execution_deadline=execution_deadline,
            financial_tail=financial_tail,
            lock_path=path,
            leg=leg,
        )
        if leg:
            result["sdk_leg"] = leg
        return result


def run_sector_leg(
    result: dict[str, Any],
    cfg: Any,
    bd: date,
    *,
    xtdata: Any,
    lock_path: Path,
    execution_deadline: datetime | None,
    financial_tail: bool,
) -> bool:
    """行情主批的板块阶段：失败只降级；返回后续 SDK/财务是否可继续（排空不明为 False）。"""
    try:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(cfg.db_path)
        try:
            sr = run_sector_sync(
                st,
                cfg,
                bd,
                xtdata=xtdata,
                execution_deadline=execution_deadline,
                financial_tail=financial_tail,
                lock_path=lock_path,
            )
        finally:
            st.close()
    except Exception as e:  # 阶段级兜底: 连 store 开库都失败也不反噬主批
        logger.warning("sector_sync 阶段异常 (不反噬主批): %s", e)
        sr = {"ok": False, "skipped": False, "reason": str(e)[:200]}
    result["stats"]["sector_sync"] = sr
    if not sr.get("ok") and not sr.get("skipped"):
        result["degraded"] = True
        result["message"] += f"; sector_sync 失败: {sr.get('reason')}"
    elif sr.get("rows"):
        result["message"] += f"; sector_sync: {sr.get('boards')} 板 {sr.get('rows')} 行"
    if sr.get("sdk_tree_undrained") is not True and sr.get("reason") != "sdk_quarantine":
        return True
    if financial_tail:
        result["stats"]["market_input_financial"] = {
            "status": "UNKNOWN",
            "error": "板块 SDK 子树未证实退出，财务续段未启动",
        }
    return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel QMT 板块成分日更")
    parser.add_argument("--date", default="", help="业务日 YYYYMMDD (默认最近交易日)")
    args = parser.parse_args(argv)

    from my_trader_pkg.common.logging_setup import ensure_basic_logging

    ensure_basic_logging()
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    st = IntelStore(cfg.db_path)
    try:
        try:
            bd = _parse_cli_date(args.date) if args.date else business_day()
        except ValueError as exc:
            parser.error(str(exc))
        r = run_sector_sync(st, cfg, bd)
    finally:
        st.close()
    logger.info("sector_sync: %s", r)
    return 0 if r.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "quarantine_hold",
    "run_sector_leg",
    "run_sector_sync",
    "sdk_quarantine_reason",
    "select_sector_names",
    "strip_sector_prefix",
    "_parse_cli_date",
]
