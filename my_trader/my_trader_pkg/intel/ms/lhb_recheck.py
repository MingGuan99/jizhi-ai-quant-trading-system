"""MS-06b 龙虎榜晚到的「当日 / 次日」有界重评 (扫描批 Flow 维恢复).

背景 (MS-06): ``ms_scan`` 16:25 读当日龙虎榜时, 东财 D 榜常未发布 ⇒ 该批产物
``lhb_status='not_collected'``, Flow 维按缺测处理 (不记 0、不参与加权/确认)。
17:20 ``lhb_refresh`` 落库后没有任何通道回头重评这批 ⇒ 质量恢复只能人工重跑。

本模块是**窄入口**, 不新造采集链、不新造发布路径、不改池成员与阈值:

当日模式 (``run_lhb_recheck``, 17:35–23:00):
- 读当日已发布产物; 无产物 ⇒ ``no_batch``; 已 ``collected`` ⇒ ``already_collected``
  (幂等, **不重跑、产物字节不变**);
- 尚未采集 ⇒ **一次**有界补采 (复用既有窄入口 ``intel.backfill.run_backfill``),
  补采后重读库; 拿到榜单才重跑当日 ``ms.pools.run_ms_scan`` (同一发布事务
  ``ms_publish_generation``, 新代 envelope + canonical 投影; 不另造发布路径);
- 仍缺 ⇒ ``still_missing`` (不重跑、不记 0、不置 collected);
- 窗口外 (23:00 后/17:35 前) ⇒ ``window_closed``, 不发起任何爬取、不写心跳
  (窗口外不是一次尝试, 不得覆盖当晚的真实尝试轨迹);
- 每业务日重评上限 ``MAX_ATTEMPTS`` (=8) 次, 超限 ⇒ ``attempt_cap_reached``。

次日模式 (``run_lhb_recheck_nextday``, 交易日 08:50/09:20):
- 目标 = 上一交易日 ``D`` 的 MS 批产物;
- 该批已 ``collected`` ⇒ ``already_collected`` (幂等, 不写任何收据);
- 产物不存在 ⇒ ``no_batch``; 榜单仍缺 ⇒ ``still_missing`` (不重跑、不记 0);
- 榜单已落库 ⇒ **只写旁路收据** ``<artifact>.lhb_recheck.json`` 并校验历史产物
  字节/摘要未变, 心跳记 ``nextday_recheck=sidecar``。

为什么次日不重发历史批 (裁决留痕): 历史日重跑会 (a) 要求上一交易日的
``MarketInputPack`` (``business_day`` 必须等于目标日) 仍可解析, 次日通常已过期;
(b) 重写 ``ms_env_D`` 与 canonical 投影; (c) 触发 ``_ms_board_rerun_retract``
按新 ``scan_id`` 撤回旧 admitted 行 —— 属于「跨日改写已封存的发布件」, 与
``pool_contract`` C1「任何批不得改写早于自己的快照」冲突。故按用户授权走
**只读旁路收据 + 心跳**, 不硬改历史发布。

状态词表 (心跳 ``result``):
``executed`` / ``already_collected`` / ``still_missing`` / ``no_batch`` /
``window_closed`` / ``attempt_cap_reached`` / ``non_trading_day`` /
``sidecar`` / ``error`` (仅 ``error`` 为 rc=1, 其余 rc=0)。

记账复用既有心跳面 ``<intel_data_dir>/heartbeat/<key>.json`` (``intel.heartbeat``
唯一写口), 不新增第二套状态库; ``attempt_n``/``attempt_ts``/``attempts_used``
跨轮累积在同一文件, 供复盘「当晚第几次才拿到榜」。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import logging
import time as _time
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import as_cn, now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.backfill_lhb import record_backfill_health, upsert_raw_seats
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.ms.lhb_late import LHB_BACKFILL_SOURCE, lhb_day_collected
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.ms.lhb_recheck")

#: 任务/心跳键 (与 scheduled_tasks.toml 任务名一一对应; 不另立状态库)。
TASK_SAME_DAY = "ms_lhb_recheck"
TASK_NEXT_DAY = "ms_lhb_recheck_nextday"

#: 当日重评窗口 [17:35, 23:00): 首轮在 lhb_refresh 17:20 之后, 每 30 分钟一轮;
#: 23:00 后一律不再尝试 (跨日不补), 当日补采窗口由 ``lhb_late`` 单独定义。
SAME_DAY_WINDOW_START = _dt.time(17, 35)
SAME_DAY_WINDOW_END = _dt.time(23, 0)
#: 当日重评总尝试上限 (含补采与重跑; 幂等跳过不消耗额度)。
MAX_ATTEMPTS = 8

#: 次日模式触发窗 [08:50, 09:21): 08:50 / 09:20 两个槽位; 每个目标日最多 2 次。
NEXT_DAY_WINDOW_START = _dt.time(8, 50)
NEXT_DAY_WINDOW_END = _dt.time(9, 21)
NEXT_DAY_MAX_ATTEMPTS = 2
#: 只回看 1 个交易日, 不做多日回溯。
NEXT_DAY_LOOKBACK_TRADING_DAYS = 1

RESULT_EXECUTED = "executed"
RESULT_ALREADY_COLLECTED = "already_collected"
RESULT_STILL_MISSING = "still_missing"
RESULT_NO_BATCH = "no_batch"
RESULT_WINDOW_CLOSED = "window_closed"
RESULT_ATTEMPT_CAP = "attempt_cap_reached"
RESULT_NON_TRADING_DAY = "non_trading_day"
RESULT_SIDECAR = "sidecar"
RESULT_UPGRADE_PENDING = "upgrade_pending"
RESULT_ERROR = "error"

LHB_STATUS_COLLECTED = "collected"

#: LHB-SRC-02 备源标识 (逐字对齐 ``fetchers_lhb_backup.BACKUP_SOURCE_ID``): 备源行
#: 只在主源不可得时写入; 其净买额/机构买卖/席位恒缺并带 ``degraded_fields``。
#: 本模块据此把「备源 collected」与「主源 collected」分开: 前者可升级, 后者幂等跳过。
BACKUP_SOURCE_ID = "lhb_backup"
#: 主源/历史行的口径 (无 ``source_used`` 标记 ⇒ 主源权威)。
PRIMARY_SOURCE_ID = "lhb_primary"

#: 旁路收据相对产物文件名的后缀 (与产物同目录; 不进入发布代际)。
SIDECAR_SUFFIX = ".lhb_recheck.json"


class LhbRecheckError(RuntimeError):
    """重评入口的显式失败 (读产物/发布校验); 由调用方收敛为 ``error`` 结果。"""


# ---------------------------------------------------------------------------
# 读面 (产物 / 心跳 / 榜单证据)
# ---------------------------------------------------------------------------


def _artifact_path(cfg: Any, day: _dt.date) -> Path:
    """当日 ``ms.scan`` 产物路径 (唯一 helper = ``ms.pools.ms_pool_file_path``)."""
    from my_trader_pkg.intel.ms.pools import ms_pool_file_path

    return ms_pool_file_path(cfg, "ms.scan", day)


def _read_artifact(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    """读产物并返回 (payload, sha256); 文件不存在 ⇒ (None, None), 坏文件 ⇒ 显式异常。"""
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None, None
    except OSError as exc:
        raise LhbRecheckError(f"ms 产物不可读: {path} ({exc})") from exc
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise LhbRecheckError(f"ms 产物不是合法 JSON: {path} ({exc})") from exc
    if not isinstance(payload, dict):
        raise LhbRecheckError(f"ms 产物根不是对象: {path}")
    return payload, hashlib.sha256(raw).hexdigest()


def _heartbeat_file(cfg: Any, key: str) -> Path:
    from my_trader_pkg.intel.heartbeat import heartbeat_dir

    return heartbeat_dir(Path(cfg.data_dir)) / f"{key}.json"


def _read_prior(cfg: Any, key: str, *, mode: str, day: _dt.date) -> dict[str, Any] | Unknown:
    """读同一业务日/同一模式的上一次心跳。

    无记录 / 日期或模式不符 ⇒ 空字典 (首次尝试); 文件不可读/损坏 ⇒ ``Unknown``
    —— 后者无法证明本业务日已尝试几次, 调用方必须 fail-closed 停止本轮, 不得把
    「读炸了」折叠成「第一次、预算还满」。
    """
    try:
        payload = json.loads(_heartbeat_file(cfg, key).read_text(encoding="utf-8"))
    except FileNotFoundError:
        # 显式「无上一轮」标记 (非空字典): 与「读取失败」区分, 不做 fail-open 空值折叠。
        return {"absent": True}
    except (OSError, ValueError) as exc:
        logger.warning("lhb 重评心跳不可读 (%s): %s", key, exc)
        return Unknown(f"prior heartbeat unreadable: {exc}")
    if not isinstance(payload, dict):
        return Unknown("prior heartbeat is not an object")
    if payload.get("mode") != mode:
        return {}
    if mode == "next-day":
        if payload.get("target_day") != day.isoformat():
            return {}
    elif payload.get("business_day") != day.isoformat():
        return {}
    return payload


def _lhb_evidence(st: Any, day: _dt.date) -> dict[str, Any]:
    """榜单落库证据 (行数 + 来源口径); 读取异常 ⇒ 显式 unknown, 不冒充 0 行/主源。"""
    reader = getattr(st, "lhb_rows", None)
    if not callable(reader):
        return {
            "rows_n": None,
            "source_used": "unknown",
            "degraded_fields": [],
            "note": "store 无 lhb_rows 读面",
        }
    try:
        rows = reader(day)
    except Exception as exc:  # 读面异常显式降级, 不吞成 0
        return {
            "rows_n": None,
            "source_used": "unknown",
            "degraded_fields": [],
            "note": f"lhb_rows 读取异常: {str(exc)[:120]}",
        }
    if not isinstance(rows, (list, tuple)):
        return {
            "rows_n": None,
            "source_used": "unknown",
            "degraded_fields": [],
            "note": "lhb_rows 形态不可判",
        }
    sources = {str(row.get("source_used") or "") for row in rows if isinstance(row, dict)}
    degraded = sorted(
        {
            str(field)
            for row in rows
            if isinstance(row, dict)
            for field in (row.get("degraded_fields") or [])
        }
    )
    # 混合日 (备源 + 主源并存) 仍按「备源」处理: 只要有任何降级行就还没升到位。
    source = BACKUP_SOURCE_ID if BACKUP_SOURCE_ID in sources else PRIMARY_SOURCE_ID
    return {"rows_n": len(rows), "source_used": source, "degraded_fields": degraded}


def _needs_primary_upgrade(evidence: dict[str, Any]) -> bool:
    """备源 collected 或字段降级 ⇒ 需要尝试主源升级; 纯主源/历史行 ⇒ 否。"""
    return evidence.get("source_used") == BACKUP_SOURCE_ID or bool(evidence.get("degraded_fields"))


def _emit(
    cfg: Any,
    key: str,
    *,
    mode: str,
    day: _dt.date,
    current: _dt.datetime,
    attempt_n: int,
    attempts_used: int,
    result: str,
    rc: int = 0,
    **extra: Any,
) -> dict[str, Any]:
    """写既有心跳面 (唯一写口 ``intel.heartbeat.write_heartbeat``) 并返回结果。

    ``ts`` 不在此处传: 由写口在**写入现场**自取当前时刻 (XP-019 —— 传入口时刻会让
    心跳一写下即「出生已超阈」, 真停滞与慢轮不可区分)。``attempt_ts`` 才是本次尝试的
    事件时刻, 与心跳落盘时刻分属两个语义。
    """
    payload: dict[str, Any] = {
        "task": key,
        "mode": mode,
        "business_day": day.isoformat(),
        "attempt_n": attempt_n,
        "attempt_ts": current.isoformat(),
        "attempts_used": attempts_used,
        "result": result,
        "rc": rc,
        **extra,
    }
    try:
        # ts 省略: 写入时刻由写口自取 (XP-019), 不能用入口时刻冒充
        write_heartbeat(
            key,
            data_dir=Path(cfg.data_dir),
            date=as_cn(current).date(),
            **payload,
        )
    except OSError as exc:  # 心跳写失败不得吞: 结果里显式留痕, 由调用方决定退出码
        logger.error("lhb 重评心跳写入失败 (%s): %s", key, exc)
        payload["heartbeat_error"] = str(exc)
        payload["rc"] = max(rc, 1)
    return payload


def _skip_result(
    *,
    key: str,
    mode: str,
    day: _dt.date,
    current: _dt.datetime,
    attempt_n: int,
    result: str,
    reason: str,
) -> dict[str, Any]:
    """窗口外/非交易日: 不写心跳、不产生副作用, 只返回判定。"""
    return {
        "task": key,
        "mode": mode,
        "business_day": day.isoformat(),
        "attempt_n": attempt_n,
        "attempt_ts": current.isoformat(),
        "result": result,
        "reason": reason,
        "rc": 0,
    }


# ---------------------------------------------------------------------------
# 当日重评 (17:35–23:00)
# ---------------------------------------------------------------------------


def _same_day_window_open(current: _dt.datetime, day: _dt.date) -> bool:
    return current.date() == day and (SAME_DAY_WINDOW_START <= current.time() < SAME_DAY_WINDOW_END)


def _default_backfill_runner(
    cfg: Any, source: str, since: _dt.date, until: _dt.date, store: Any
) -> Any:
    """既有单源窄入口 (与 17:20 ``lhb_refresh`` 同一实现, 不新造采集链)."""
    from my_trader_pkg.intel.backfill import run_backfill

    return run_backfill(cfg, source, since, until, store=store)


def _resolve_ms_pack(day: _dt.date) -> Any:
    """按调度同一发布收据解析当日 ``ms_scan`` 行情包 (与 16:25 首跑同包)."""
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.intel.market_data.caller import resolve_scheduled_input
    from my_trader_pkg.intel.market_data.pack import MarketInputPack

    state_dir = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
    resolved = resolve_scheduled_input(
        "ms_scan",
        state_dir=state_dir,
        business_day=day.isoformat(),
        cutoff_id="afterclose",
        bind_invocation=False,
    )
    return MarketInputPack.read(
        resolved["target_path"],
        expected_sha256=resolved["pack_sha256"],
        verify_references=True,
    )


def _default_scan_runner(cfg: Any, day: _dt.date, store: Any) -> dict[str, Any]:
    """重跑当日 ``ms_scan`` —— 复用 ``ms.pools`` 入口与其发布事务/幂等键。"""
    from my_trader_pkg.intel.ms.pools import run_ms_scan

    pack = _resolve_ms_pack(day)
    return run_ms_scan(
        cfg,
        today=day,
        store=store,
        market_input_pack=pack,
        require_market_input_pack=True,
    )


def _default_primary_fetcher(day: _dt.date) -> list[dict[str, Any]]:
    """主源单日补采 (``fetch_zt_lhb`` 候选链: 主源成功时备源一次都不调用)."""
    from my_trader_pkg.intel.fetchers_phase2 import fetch_zt_lhb

    return list(fetch_zt_lhb(since=day, day=day, source_id="lhb") or [])


def _primary_day_raws(raws: Any, day: _dt.date) -> list[dict[str, Any]]:
    """只留目标日 lhb **主源**行 (排除备源行/兄弟日/其它 doc_type)."""
    ds = day.isoformat()
    out: list[dict[str, Any]] = []
    if not isinstance(raws, (list, tuple)):
        return out
    for raw in raws:
        if not isinstance(raw, dict):
            continue
        extra = raw.get("extra")
        if not isinstance(extra, dict) or str(extra.get("doc_type") or "") != "lhb":
            continue
        if str(raw.get("publish_date") or "") != ds:
            continue
        if str(extra.get("source_used") or "") == BACKUP_SOURCE_ID:
            continue
        out.append(raw)
    return out


def _upgrade_primary(
    cfg: Any, st: Any, day: _dt.date, primary_fetcher: Callable[[_dt.date], Any]
) -> dict[str, Any]:
    """用主源补采结果替换当日备源行 (只在该日确为备源时调用).

    返回升级收据; **任何失败都不改产物、不删行** (``upgrade_pending``)。成功判据 =
    替换后 ``lhb_rows`` 来源变回主源且行数 > 0。落库原语复用生产回补同一套
    (``backfill._to_rec`` / ``insert_document`` / ``upsert_raw_seats`` / 健康记账)。
    """
    started = _time.perf_counter()
    try:
        raws = primary_fetcher(day)
    except Exception as exc:  # 主源补采异常 ⇒ 本轮 pending, 不动备源行
        return {
            "upgrade_result": RESULT_UPGRADE_PENDING,
            "upgrade_error": f"主源补采异常: {type(exc).__name__}: {exc}"[:200],
        }
    primary = _primary_day_raws(raws, day)
    if not primary:
        return {
            "upgrade_result": RESULT_UPGRADE_PENDING,
            "upgrade_error": "主源仍空/未证实覆盖",
        }
    replace = getattr(st, "replace_lhb_backup_day", None)
    if not callable(replace):
        return {
            "upgrade_result": RESULT_UPGRADE_PENDING,
            "upgrade_error": "store 无备源替换读面 (replace_lhb_backup_day)",
        }
    from my_trader_pkg.intel.backfill import _to_rec
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, raw_to_document

    recs: list[dict[str, Any]] = []
    build_errors = 0
    for raw in primary:
        try:
            recs.append(_to_rec(raw_to_document(SOURCE_RESEARCH, raw), LHB_BACKFILL_SOURCE))
        except Exception as exc:  # 单行坏主源行隔离
            build_errors += 1
            logger.warning("主源升级记录构造失败: %s: %s", type(exc).__name__, str(exc)[:200])
    if not recs:
        return {
            "upgrade_result": RESULT_UPGRADE_PENDING,
            "upgrade_error": f"主源行无法构造落库记录 ({build_errors} 行失败)",
        }
    try:
        replaced = replace(day, recs)
    except Exception as exc:  # 替换失败不改产物 (事务已回滚)
        return {
            "upgrade_result": RESULT_UPGRADE_PENDING,
            "upgrade_error": f"备源替换失败: {type(exc).__name__}: {exc}"[:200],
        }
    seat_errors = 0
    for raw in primary:
        try:
            if upsert_raw_seats(st, raw, day) is None:
                seat_errors += 1
        except Exception:
            seat_errors += 1
    evidence_after = _lhb_evidence(st, day)
    upgraded = (
        evidence_after.get("source_used") == PRIMARY_SOURCE_ID
        and int(evidence_after.get("rows_n") or 0) > 0
    )
    latency_ms = int((_time.perf_counter() - started) * 1000)
    try:
        record_backfill_health(
            st,
            LHB_BACKFILL_SOURCE,
            day,
            bool(upgraded),
            latency_ms=latency_ms,
            n_rows=int(evidence_after.get("rows_n") or 0),
            note=("recheck 主源升级: 备源行已替换" if upgraded else "recheck 主源升级未完成"),
        )
    except Exception:
        logger.warning("主源升级 source_health 记账失败", exc_info=True)
    out: dict[str, Any] = {
        "upgrade_result": "upgraded_primary" if upgraded else RESULT_UPGRADE_PENDING,
        "source_after": evidence_after.get("source_used"),
        "upgrade": {
            **replaced,
            "seat_errors": seat_errors,
            "build_errors": build_errors,
        },
        "lhb_evidence_after": evidence_after,
    }
    if not upgraded:
        out["upgrade_error"] = "替换后读回仍非纯主源"
    return out


def run_lhb_recheck(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    now: _dt.datetime | None = None,
    store: Any = None,
    scan_runner: Callable[[Any, _dt.date, Any], dict[str, Any]] | None = None,
    backfill_runner: Callable[..., Any] | None = None,
    primary_fetcher: Callable[[_dt.date], Any] | None = None,
) -> dict[str, Any]:
    """当日 17:35–23:00 的有界重评 (幂等; 见模块 docstring).

    ``scan_runner``/``backfill_runner``/``primary_fetcher`` 为测试注入点; 缺省分别走
    ``ms.pools.run_ms_scan`` / ``intel.backfill.run_backfill`` /
    ``intel.fetchers_phase2.fetch_zt_lhb`` (同一生产入口)。
    """
    current = as_cn(now or now_cn())
    day = business_day(today, now=current)

    if not _same_day_window_open(current, day):
        return _skip_result(
            key=TASK_SAME_DAY,
            mode="same-day",
            day=day,
            current=current,
            attempt_n=1,
            result=RESULT_WINDOW_CLOSED,
            reason="当日重评窗口为 17:35–23:00 (23:00 后不跨日补)",
        )

    prior = _read_prior(cfg, TASK_SAME_DAY, mode="same-day", day=day)
    if is_unknown(prior):
        return _emit(
            cfg,
            TASK_SAME_DAY,
            mode="same-day",
            day=day,
            current=current,
            attempt_n=1,
            attempts_used=0,
            result=RESULT_ERROR,
            rc=1,
            degraded=True,
            message=f"上一轮心跳不可读, 拒绝在未知尝试预算下重跑: {prior}",
        )
    prior_record = prior if isinstance(prior, dict) else {}
    attempt_n = int(prior_record.get("attempt_n") or 0) + 1
    attempts_used = int(prior_record.get("attempts_used") or 0)

    artifact_path = _artifact_path(cfg, day)
    try:
        artifact, digest = _read_artifact(artifact_path)
    except LhbRecheckError as exc:
        return _emit(
            cfg,
            TASK_SAME_DAY,
            mode="same-day",
            day=day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_ERROR,
            rc=1,
            degraded=True,
            message=str(exc),
            artifact_path=str(artifact_path),
        )

    base: dict[str, Any] = {
        "artifact_path": str(artifact_path),
        "artifact_sha256": digest,
    }
    if artifact is None:
        return _emit(
            cfg,
            TASK_SAME_DAY,
            mode="same-day",
            day=day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_NO_BATCH,
            message="当日无已发布 MS 批产物",
            **base,
        )

    status = str(artifact.get("lhb_status") or "")
    base["lhb_status"] = status
    if status == LHB_STATUS_COLLECTED:
        # 「已采集」不再一概跳过 (2026-11-29 LHB-SRC-02 交互): 备源 collected 只代表
        # 有行, 净买额/机构买卖/席位仍缺 ⇒ 必须先尝试主源升级; 纯主源才幂等跳过。
        own_store = store is None
        st = store
        if st is None:
            from my_trader_pkg.intel.store import IntelStore

            st = IntelStore(cfg.db_path)
        try:
            evidence_before = _lhb_evidence(st, day)
            source_before = str(evidence_before.get("source_used") or "unknown")
            if not _needs_primary_upgrade(evidence_before):
                return _emit(
                    cfg,
                    TASK_SAME_DAY,
                    mode="same-day",
                    day=day,
                    current=current,
                    attempt_n=attempt_n,
                    attempts_used=attempts_used,
                    result=RESULT_ALREADY_COLLECTED,
                    upgrade_result="not_needed",
                    source_before=source_before,
                    source_after=source_before,
                    lhb_evidence=evidence_before,
                    message="当日批已 collected (主源), 幂等跳过",
                    **base,
                )
            if source_before == "unknown":
                # 读面不可判来源时不得猜「备源」去重跑: 显式留痕并跳过本轮。
                return _emit(
                    cfg,
                    TASK_SAME_DAY,
                    mode="same-day",
                    day=day,
                    current=current,
                    attempt_n=attempt_n,
                    attempts_used=attempts_used,
                    result=RESULT_ALREADY_COLLECTED,
                    upgrade_result="unknown_source",
                    source_before=source_before,
                    source_after=source_before,
                    lhb_evidence=evidence_before,
                    message="当日批已 collected 但来源不可判 (lhb_rows 读面异常), 不盲目重跑",
                    **base,
                )
            if attempts_used >= MAX_ATTEMPTS:
                return _emit(
                    cfg,
                    TASK_SAME_DAY,
                    mode="same-day",
                    day=day,
                    current=current,
                    attempt_n=attempt_n,
                    attempts_used=attempts_used,
                    result=RESULT_ATTEMPT_CAP,
                    upgrade_result="attempt_cap_reached",
                    source_before=source_before,
                    source_after=source_before,
                    lhb_evidence=evidence_before,
                    message=f"当日重评尝试已达上限 {MAX_ATTEMPTS} 次 (备源仍待升级)",
                    **base,
                )
            attempts_used += 1
            upgraded = _upgrade_primary(cfg, st, day, primary_fetcher or _default_primary_fetcher)
            source_after = str(upgraded.get("source_after") or source_before)
            upgrade_fields: dict[str, Any] = {
                "upgrade_result": upgraded.get("upgrade_result"),
                "source_before": source_before,
                "source_after": source_after,
                "lhb_evidence": evidence_before,
                "lhb_evidence_after": upgraded.get("lhb_evidence_after"),
                "upgrade": upgraded.get("upgrade"),
            }
            if upgraded.get("upgrade_result") != "upgraded_primary":
                # 主源仍空/替换失败: 原产物与备源行一律不动 (不降级、不覆盖、不写 0)。
                return _emit(
                    cfg,
                    TASK_SAME_DAY,
                    mode="same-day",
                    day=day,
                    current=current,
                    attempt_n=attempt_n,
                    attempts_used=attempts_used,
                    result=RESULT_UPGRADE_PENDING,
                    artifact_bytes_unchanged=True,
                    message=(
                        "备源 collected, 主源升级未完成 (产物与备源行均未改): "
                        f"{upgraded.get('upgrade_error', '')}"
                    ),
                    upgrade_error=str(upgraded.get("upgrade_error") or "")[:200],
                    **upgrade_fields,
                    **base,
                )
            try:
                scan_out = (scan_runner or _default_scan_runner)(cfg, day, st)
            except Exception as exc:
                return _emit(
                    cfg,
                    TASK_SAME_DAY,
                    mode="same-day",
                    day=day,
                    current=current,
                    attempt_n=attempt_n,
                    attempts_used=attempts_used,
                    result=RESULT_ERROR,
                    rc=1,
                    degraded=True,
                    message=f"主源已升级但重跑 ms_scan 失败: {type(exc).__name__}: {exc}",
                    **upgrade_fields,
                    **base,
                )
            try:
                updated, updated_digest = _read_artifact(artifact_path)
            except LhbRecheckError as exc:
                return _emit(
                    cfg,
                    TASK_SAME_DAY,
                    mode="same-day",
                    day=day,
                    current=current,
                    attempt_n=attempt_n,
                    attempts_used=attempts_used,
                    result=RESULT_ERROR,
                    rc=1,
                    degraded=True,
                    message=f"主源升级后读产物失败: {exc}",
                    **upgrade_fields,
                    **base,
                )
            updated_status = "" if updated is None else str(updated.get("lhb_status") or "")
            if updated_status != LHB_STATUS_COLLECTED:
                return _emit(
                    cfg,
                    TASK_SAME_DAY,
                    mode="same-day",
                    day=day,
                    current=current,
                    attempt_n=attempt_n,
                    attempts_used=attempts_used,
                    result=RESULT_ERROR,
                    rc=1,
                    degraded=True,
                    message=f"主源升级后产物仍非 collected (lhb_status={updated_status!r})",
                    lhb_status_after=updated_status,
                    artifact_sha256_after=updated_digest,
                    scan_ok=bool((scan_out or {}).get("ok")),
                    scan_message=str((scan_out or {}).get("message") or "")[:200],
                    **upgrade_fields,
                    **base,
                )
            return _emit(
                cfg,
                TASK_SAME_DAY,
                mode="same-day",
                day=day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_EXECUTED,
                recheck="upgraded_primary",
                artifact_bytes_unchanged=False,
                lhb_status_after=updated_status,
                artifact_sha256_after=updated_digest,
                scan_ok=bool((scan_out or {}).get("ok")),
                scan_message=str((scan_out or {}).get("message") or "")[:200],
                message="备源批次已升级为主源并重评当日 MS 批 (lhb_status=collected)",
                **upgrade_fields,
                **base,
            )
        finally:
            if own_store:
                close = getattr(st, "close", None)
                if callable(close):
                    close()
    if attempts_used >= MAX_ATTEMPTS:
        return _emit(
            cfg,
            TASK_SAME_DAY,
            mode="same-day",
            day=day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_ATTEMPT_CAP,
            upgrade_result="attempt_cap_reached",
            message=f"当日重评尝试已达上限 {MAX_ATTEMPTS} 次",
            **base,
        )

    own_store = store is None
    st = store
    if st is None:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(cfg.db_path)
    attempts_used += 1
    try:
        evidence_before = _lhb_evidence(st, day)
        source_before = str(evidence_before.get("source_used") or "unknown")
        collected = lhb_day_collected(st, day)
        backfill_note = ""
        if collected is not True:
            # 单次有界补采: 复用 17:20 同一窄入口, 只爬一次, 不 sleep 轮询。
            runner = backfill_runner or _default_backfill_runner
            try:
                outcome = runner(cfg, LHB_BACKFILL_SOURCE, day, day, st)
                backfill_note = str(getattr(outcome, "message", "") or "")[:200]
            except Exception as exc:  # 补采异常按「本轮未拿到」记账
                backfill_note = f"补采异常: {type(exc).__name__}: {exc}"[:200]
                logger.warning("lhb 当日补采异常 (%s): %s", day, backfill_note)
            collected = lhb_day_collected(st, day)
        if collected is not True:
            return _emit(
                cfg,
                TASK_SAME_DAY,
                mode="same-day",
                day=day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_STILL_MISSING,
                upgrade_result="still_missing",
                source_before=source_before,
                source_after=source_before,
                lhb_evidence=evidence_before,
                message="补采后仍未取得当日龙虎榜 (不重跑、不记 0)",
                lhb_backfill_message=backfill_note,
                **base,
            )
        try:
            scan_out = (scan_runner or _default_scan_runner)(cfg, day, st)
        except Exception as exc:
            return _emit(
                cfg,
                TASK_SAME_DAY,
                mode="same-day",
                day=day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_ERROR,
                rc=1,
                degraded=True,
                message=f"榜单已落库但重跑 ms_scan 失败: {type(exc).__name__}: {exc}",
                source_before=source_before,
                lhb_evidence=evidence_before,
                lhb_backfill_message=backfill_note,
                **base,
            )
        # 以产物实际读回为准: 只有新产物 lhb_status=collected 才算恢复。
        try:
            updated, updated_digest = _read_artifact(artifact_path)
        except LhbRecheckError as exc:
            return _emit(
                cfg,
                TASK_SAME_DAY,
                mode="same-day",
                day=day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_ERROR,
                rc=1,
                degraded=True,
                message=f"重跑后读产物失败: {exc}",
                source_before=source_before,
                lhb_evidence=evidence_before,
                **base,
            )
        updated_status = "" if updated is None else str(updated.get("lhb_status") or "")
        if updated_status != LHB_STATUS_COLLECTED:
            return _emit(
                cfg,
                TASK_SAME_DAY,
                mode="same-day",
                day=day,
                current=current,
                attempt_n=attempt_n,
                attempts_used=attempts_used,
                result=RESULT_ERROR,
                rc=1,
                degraded=True,
                message=f"重跑后产物仍非 collected (lhb_status={updated_status!r})",
                scan_ok=bool((scan_out or {}).get("ok")),
                scan_message=str((scan_out or {}).get("message") or "")[:200],
                artifact_sha256_after=updated_digest,
                source_before=source_before,
                lhb_evidence=evidence_before,
                **base,
            )
        evidence_after = _lhb_evidence(st, day)
        source_after = str(evidence_after.get("source_used") or "unknown")
        return _emit(
            cfg,
            TASK_SAME_DAY,
            mode="same-day",
            day=day,
            current=current,
            attempt_n=attempt_n,
            attempts_used=attempts_used,
            result=RESULT_EXECUTED,
            recheck="executed",
            upgrade_result=(
                "pending_next_slot" if _needs_primary_upgrade(evidence_after) else "not_needed"
            ),
            source_before=source_before,
            source_after=source_after,
            lhb_evidence=evidence_before,
            lhb_evidence_after=evidence_after,
            message="龙虎榜落库后已重评当日 MS 批 (lhb_status=collected)",
            lhb_status_after=updated_status,
            artifact_sha256_after=updated_digest,
            artifact_bytes_unchanged=False,
            scan_ok=bool((scan_out or {}).get("ok")),
            scan_message=str((scan_out or {}).get("message") or "")[:200],
            lhb_backfill_message=backfill_note,
            **base,
        )
    finally:
        if own_store:
            close = getattr(st, "close", None)
            if callable(close):
                close()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="MS 龙虎榜晚到重评 (当日 17:35–23:00 / 次日 08:50–09:20)"
    )
    p.add_argument("--mode", choices=("same-day", "next-day"), default="same-day")
    p.add_argument("--date", default="", help="YYYYMMDD (缺省按北京当日)")
    p.add_argument("--data-dir", default="", help="覆盖 IntelConfig.data_dir (诊断/回放)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    import dataclasses

    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    if args.data_dir:
        cfg = dataclasses.replace(cfg, data_dir=Path(args.data_dir))
    cfg.ensure_dirs()
    day = _dt.date.fromisoformat(args.date) if args.date else None
    if args.mode == "next-day":
        from my_trader_pkg.intel.ms.lhb_recheck_nextday import run_lhb_recheck_nextday

        out = run_lhb_recheck_nextday(cfg, day)
    else:
        out = run_lhb_recheck(cfg, day)
    print(json.dumps(out, ensure_ascii=False, default=str, allow_nan=False))
    return int(out.get("rc") or 0)


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "BACKUP_SOURCE_ID",
    "LhbRecheckError",
    "MAX_ATTEMPTS",
    "NEXT_DAY_MAX_ATTEMPTS",
    "PRIMARY_SOURCE_ID",
    "RESULT_ALREADY_COLLECTED",
    "RESULT_ATTEMPT_CAP",
    "RESULT_ERROR",
    "RESULT_EXECUTED",
    "RESULT_NO_BATCH",
    "RESULT_NON_TRADING_DAY",
    "RESULT_SIDECAR",
    "RESULT_STILL_MISSING",
    "RESULT_UPGRADE_PENDING",
    "RESULT_WINDOW_CLOSED",
    "TASK_NEXT_DAY",
    "TASK_SAME_DAY",
    "run_lhb_recheck",
]
