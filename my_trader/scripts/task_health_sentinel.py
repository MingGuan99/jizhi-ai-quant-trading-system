"""任务级健康哨兵 —— 全部计划任务退出码/错过运行/当日未运行即时发现 + 分级自动重跑.

背景 (2026-08-27 用户拍板): 38 个 schtasks 任务此前只有心跳探停滞
(intel_batch_watchdog) 一层监控, 且它自己崩溃时无人发现; 任务 LastTaskResult
(如 08-26 preauction 0xC000026B / auction 0x40010004) 没有任何消费者 ——
异常退出只能靠人手动查 schtasks。本哨兵每 5 分钟跑一次, 闭环三条:
(分级表与 configs/scheduled_tasks.toml 双向相等由 R11 一致性钉子机械强制)

1. **即时发现**: 对全部 mynautilustrader_* / MyTrader-* 任务查 LastTaskResult /
   NumberOfMissedRuns / LastRunTime/State, 四类异常 (非零退出 / 错过运行 /
   当日未运行 / 持续运行超时-疑似挂死) 一律告警;
2. **分级自动重跑** (2026-08-27 用户裁决): A 类幂等数据采集批自动重跑
   (日上限 2 次, 冷却 10 分钟, 时段守卫 —— 第三闸 2026-09-14 补齐:
   只在「该批当日应跑 + 触发时刻已到」之后重跑, 见 ``_in_rerun_window``);
   B 类交易相关任务 (mc 五户引擎链 /
   paper_portfolio / ebb 链) 仅重跑 1 次/日, 且任务自身内置幂等闸 (launcher
   pid 预写守卫 / paper .env 互斥闸 / 链段短命) 兜底防双跑; C 类门禁任务
   只告警不重跑; 挂死实例收尸 (End + 孤儿补杀) 限 A 类 + **B 档「只回收、不重跑」
   白名单** (_RECOVER_ONLY_TASKS, 2026-09-25 mc_pipeline 裁决: 挂死实例会持有
   xtdata 连接并让 watchdog 的有界补跑与它双跑) —— 白名单之外的 B/C 类
   (交易/门禁/真连探测) 绝不自动杀进程, 只告警由人裁决;
3. **告警双轨**: 统一走 scripts/l3_alert.py (本地 .gate-master/CI_ALERTS.log
   + 飞书 webhook, best-effort), 与 L3 门禁同一出口。

挂死形态 (2026-09-07 实证): State=Running 永不退 + 心跳为上一实例所写
仍在龄内 —— 退出码/错过运行/心跳 watchdog 三层全探不到; 且任务
MultipleInstancesPolicy=IgnoreNew + PT72H 时限下, 挂死实例会静默挡掉后续
计划触发与 schtasks /Run 重跑 (0907 afterclose 挂死 7.7h, 险失当日 15:45
THS 备源首战)。故: Running 持续超该任务上限 → 告警 + A 类自动收尸重跑。

哨兵自身被盯: 每轮写 data/intel/heartbeat/sentinel.json 心跳, 已登记进
intel_batch_watchdog 的 _BATCHES (age 0.2h) —— 哨兵停滞 12 分钟即被心跳
watchdog 告警; 哨兵同时反盯 intel_batch_watchdog 的日志新鲜度 (其崩溃形态
= 退出码 1 与「有告警」同码, 只能靠日志 mtime 判别), 崩溃即重跑之。

退出码语义 (Get-ScheduledTaskInfo.LastTaskResult):
- 0 成功; 267009 (0x41301) 任务仍在运行 (非失败); 267011 (0x41303) 从未运行;
- 2147946720 (0x800710E0) 触发被拒 (IgnoreNew 下已有实例在跑) —— State=Running
  时属正常非失败, 判定收窄在 ``exit_code_defect`` (见 _RESULT_REFUSED 注释);
- 其余非零 = 失败, 但两个 watchdog 有专属语义: mc_watchdog 2 = 已告警并
  自愈动作 (正常态); intel_watchdog 1 = 有告警 (其告警现自行接 l3_alert,
  哨兵不再重复转发, 崩溃判别靠日志新鲜度)。

产出哨兵挂载 (2026-09-17):
- 本哨兵只看得见 schtasks 层 (退出码/错过运行/当日未运行/挂死), 且**告警经
  去重过滤 —— 存量失败项在通知流里只出现过一次, 之后再看不到**;
- 故每轮末段调用 ``scripts/batch_output_sentinel.run_once`` (三源交叉:
  scheduled_tasks.toml 注册常量 + 本模块**同一份** schtasks 快照 + 产出 mtime),
  把**全量存量红项**落 ``data/intel/batch_output_sentinel.json``。
  宿主同一 schtasks 入口 = 不新建计划任务 (免四处门禁接线); 其异常被吞,
  绝不拖垮任务级巡检。
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import sqlite3
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
# 安装态直接执行 ``resources/app/scripts/*.py`` 时，Python 只把 scripts
# 放入 sys.path；将同级 app 根前置，确保隔离解释器可解析唯一包根。
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir  # noqa: E402
from my_trader_pkg.intel.heartbeat import heartbeat_dir  # noqa: E402
from my_trader_pkg.common import dispatcher_selfheal  # noqa: E402
from my_trader_pkg.common.next_session import weekly_fallback_due  # noqa: E402
from my_trader_pkg.common.unknown import is_unknown  # noqa: E402

# 拉起动作的唯一实现在共享模块；此处绑定为模块级名字，供 ``_dispatcher_selfheal`` 注入。
from my_trader_pkg.common.dispatcher_selfheal import (  # noqa: E402
    start_dispatcher_task as _start_dispatcher_task,
)

_HB_DIR = heartbeat_dir()
# 与自身心跳共用 ``MT_INTEL_DATA_DIR``；运行态固定 bootstrap 注入 STATE/data/intel，
# 开发态仍回到 ``<my_trader>/data/intel``。不能直接锚代码根，否则哨兵的退避/重跑
# 台账会在生产模式写入只读发布目录。
_STATE_FILE = _HB_DIR.parent / "sentinel_state.json"

# A-3 业务产物新鲜度: 按池最大业务日距今天数告警; ST/MS 日更, LT/MT 周更。
# 查询 SQL 以**字面量**与表名同表登记（表名只来自本常量, 不做运行时插值）：
# 既消除 SQL 拼接面, 也避免为「常量表名插值」新增 SAST 基线条目
# （2026-11-19 L3：957d32f3bd 引入 f-string 版触发 B608 + A6 基线外发现）。
_POOL_FRESHNESS = (
    ("ST", "st_scores", 3, "SELECT MAX(biz_date) FROM st_scores"),
    ("MS", "ms_scores", 4, "SELECT MAX(biz_date) FROM ms_scores"),
    ("LT", "lt_scores", 14, "SELECT MAX(biz_date) FROM lt_scores"),
    # MT 走发布指针协议，最大业务日不再由旧表独占：query 为 None 时改走
    # ``_POOL_LATEST_DATE_READERS`` 登记的权威读侧入口（SCH-N31）。
    ("MT", "mt_scores", 14, None),
)


def _mt_latest_biz_date(con: sqlite3.Connection) -> tuple[str] | None:
    """MT 最大业务日：复用读侧 ``mt_score_dates`` 权威实现（发布指针 + 旧表合并）。

    ``mt_score_dates`` 内含「旧日期仅在首个 active 代之前可读」与 pending-only 剔除规则，
    哨兵不再自写第二份口径；连接保持调用方的只读 URI 打开。
    """
    from my_trader_pkg.intel.store_pool_mt import StorePoolMtMixin

    class _ReadOnlyMtView(StorePoolMtMixin):
        def __init__(self, conn: sqlite3.Connection) -> None:
            self._conn = conn

        def query_rows(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
            return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    previous = con.row_factory
    con.row_factory = sqlite3.Row
    try:
        days = _ReadOnlyMtView(con).mt_score_dates(limit=1)
    finally:
        con.row_factory = previous
    return (days[-1].isoformat(),) if days else None


_POOL_LATEST_DATE_READERS = {"MT": _mt_latest_biz_date}


# 派发器控制器自愈 (审计 §2.1/§6.4): 11-20/21/22 三次派发器停摆 (心跳冻结/
# 任务被禁用), 哨兵此前只告警不拉起。现将派发器任务 (mynautilustrader_project_scheduler)
# 纳入监控: 检测 Disabled 与心跳超时, 触发后 Start-ScheduledTask 拉起并留痕/告警。
# 拉起、次数上限 (当日 6 次)、冷却 (10 分钟) 与记账统一在 common/dispatcher_selfheal,
# 与 Web「拉起派发器」共用同一份计数。
_DISPATCHER_TASK = dispatcher_selfheal.DISPATCHER_TASK
_DISPATCHER_HEARTBEAT_STALE_S = dispatcher_selfheal.HEARTBEAT_STALE_S
#: 派发停摆累计拍数达到此值、且宿主心跳仍陈旧时，哨兵才允许绕过 guarded_start 主动
#: 接管（schtasks 每 5 分钟一拍 ⇒ 3 拍约 15 分钟）。新增判据只决定「何时允许接管」，
#: 不改任何既有告警阈值与任务级判据；接管内部仍按 SCH-N26 四项核验 fail-closed。
_DISPATCHER_TAKEOVER_STALL_ROUNDS = 3


def _dispatcher_state_root() -> Path:
    """派发器注册/心跳所在的状态根 (心跳目录上三级: data/intel/heartbeat → 状态根)."""
    return _HB_DIR.parent.parent.parent


def _dispatcher_registered() -> bool:
    """派发器是否已注册 (project_scheduler_registration.json 存在)."""
    return (_dispatcher_state_root() / "project_scheduler_registration.json").is_file()


def _dispatcher_heartbeat_alerts(now: datetime) -> list[str]:
    """A-2: 派发器自身心跳停更告警, 与哨兵独立调度配套。"""
    if not _dispatcher_registered():
        return []
    root = _dispatcher_state_root()
    age_s = dispatcher_selfheal.heartbeat_age_s(root, now)
    if age_s is None:
        return [f"项目派发器心跳缺失（{root / dispatcher_selfheal.HEARTBEAT}）"]
    if is_unknown(age_s):
        # 在盘读不回 = 判活证据不可得：按停摆信号告警，不得折叠成"心跳正常"。
        return [f"项目派发器心跳不可读（{age_s.reason}）：{root / dispatcher_selfheal.HEARTBEAT}"]
    if age_s <= _DISPATCHER_HEARTBEAT_STALE_S:
        return []
    return [
        f"项目派发器心跳已 {int(age_s // 60)} 分钟未更新"
        f"（阈值 {_DISPATCHER_HEARTBEAT_STALE_S // 60} 分钟）"
    ]


def _dispatcher_dispatch_stalled_since(root: Path) -> str | None:
    """心跳里派发器自报的 ``dispatch_stalled_since``（非空即其自判派发未恢复）。"""
    try:
        body = json.loads((root / dispatcher_selfheal.HEARTBEAT).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(body, dict):
        return None
    value = body.get("dispatch_stalled_since")
    return value if isinstance(value, str) and value else None


def _dispatcher_stall_signal(
    root: Path, now: datetime, *, disabled: bool
) -> tuple[str | None, dict[str, Any]]:
    """当前「派发停摆」的稳定信号 token 与读数；同一取值跨轮不变才累计拍数。

    信号优先级：心跳陈旧（token 取心跳写入时刻，冻结时稳定）→ 派发器自报
    ``dispatch_stalled_since``（宿主仍写心跳时也可观察）→ 心跳缺失 / 不可读。
    ``None`` = 未观察到停摆。Disabled 是显式停用意图，不在此期间接管。
    """
    detail: dict[str, Any] = {"disabled": disabled}
    if disabled:
        return None, detail
    age_s = dispatcher_selfheal.heartbeat_age_s(root, now)
    sample = dispatcher_selfheal.read_host_heartbeat_sample(root)
    if is_unknown(age_s):
        detail["heartbeat_age_s"] = age_s.reason
    elif age_s is not None:
        detail["heartbeat_age_s"] = round(age_s, 1)
    if is_unknown(sample):
        detail["host_heartbeat"] = sample.reason
    else:
        detail["host_heartbeat_ts"] = sample.written_at.isoformat()
        detail["host_pid"] = sample.pid
    stalled_since = _dispatcher_dispatch_stalled_since(root)
    detail["dispatch_stalled_since"] = stalled_since
    stale = (
        isinstance(age_s, (int, float))
        and not isinstance(age_s, bool)
        and age_s > _DISPATCHER_HEARTBEAT_STALE_S
    )
    if is_unknown(age_s):
        return f"heartbeat_unreadable:{age_s.reason}", detail
    if stale:
        token = (
            f"stale:{sample.written_at.isoformat()}"
            if not is_unknown(sample)
            else "stale_unverifiable"
        )
        return token, detail
    if stalled_since:
        return f"stalled_since:{stalled_since}", detail
    if age_s is None:
        return "heartbeat_missing", detail
    return None, detail


def _track_dispatcher_stall(state: dict, now: datetime, signal: str | None) -> int:
    """按同一停摆信号累计连续拍数；信号变化即重起计，恢复时清零。"""
    record = state.get("_dispatcher_stall")
    if signal is None:
        state.pop("_dispatcher_stall", None)
        return 0
    if not isinstance(record, dict) or record.get("signal") != signal:
        record = {"signal": signal, "since": now.isoformat(), "rounds": 0}
        state["_dispatcher_stall"] = record
    record["rounds"] = int(record.get("rounds") or 0) + 1
    record["last_seen"] = now.isoformat()
    return int(record["rounds"])


def _dispatcher_disabled(dispatcher: dict) -> bool:
    """派发器任务是否处于 Disabled 状态 (State=Disabled 或 Settings.Enabled=False)."""
    return str(dispatcher.get("state") or "") == "Disabled" or dispatcher.get("enabled") is False


#: 人工停用到期告警只回看这段历史；裁剪窗（7 天）远大于它，永久去重键不会被裁后重报。
_OPERATOR_HOLD_EXPIRY_LOOKBACK = timedelta(days=1)
#: 登记读取的全部失败形态；任何一种都不得中断整轮巡检。
_OPERATOR_HOLD_READ_ERRORS = (OSError, ValueError, TypeError, RecursionError)


def _operator_pause_reminder(hold, state: dict, now: datetime) -> list[str]:
    """派发器人工暂停中且心跳正常：按 2h 窗口去重提醒（心跳停更时改走原自愈与告警）。"""
    if not _alert_dedup_ok(f"dispatcher_operator_pause|{hold.hold_id}", state, now):
        return []
    who = hold.operator + (f" / Web {hold.web_user}" if hold.web_user else "")
    return [
        f"项目派发器人工暂停中：登记 {hold.hold_id}，范围 {hold.pause_range}，操作人 {who}，"
        f"原因 {hold.reason}，到期 {hold.expires_at.isoformat()}；派发器心跳正常，停更时哨兵照常自愈"
    ]


def _operator_hold_alerts(now: datetime, state: dict) -> list[str]:
    """人工停用登记的两类告警：到期并恢复（每条只报一次）与登记不可读（2h 去重）。

    到期条目先经 ``collect_expired`` 结转进历史，再从近一日历史推导告警并用永久去重键：
    告警送出失败时去重键不提交（F-07a），下一轮仍会从历史补报，不因结转而丢失。
    """
    if not _dispatcher_registered():
        return []
    from my_trader_pkg.common.operator_hold import (
        ActiveHolds,
        HoldRegistryUnreadableError,
        active_holds,
        collect_expired,
        read_history,
    )

    now = _project_as_cn(now)
    root = _dispatcher_state_root()
    alerts: list[str] = []
    try:
        collect_expired(root, now)
    except HoldRegistryUnreadableError:
        logging.getLogger(__name__).debug("人工停用登记不可读，到期结转推迟", exc_info=True)
    except _OPERATOR_HOLD_READ_ERRORS:
        logging.getLogger(__name__).warning("人工停用登记到期结转失败，下轮重试", exc_info=True)
    try:
        history = read_history(root, limit=200)
    except _OPERATOR_HOLD_READ_ERRORS as exc:
        logging.getLogger(__name__).warning("人工停用登记历史不可读", exc_info=True)
        history = []
        if _alert_dedup_ok("operator_hold_history_unreadable", state, now):
            alerts.append(
                f"人工停用登记历史不可读（{type(exc).__name__}: {exc}），"
                "「人工停用已到期并恢复」告警暂缓，恢复读取后补发"
            )
    for record in history:
        if record.get("event") != "expired":
            continue
        try:
            at = _project_as_cn(datetime.fromisoformat(str(record.get("at"))))
        except ValueError:
            logging.getLogger(__name__).debug("人工停用历史时刻不可解析: %r", record)
            continue
        if at < now - _OPERATOR_HOLD_EXPIRY_LOOKBACK:
            continue
        hold_id = record.get("hold_id")
        if not _alert_dedup_ok(f"operator_hold_expired|{hold_id}", state, now, forever=True):
            continue
        target = (
            "派发器暂停"
            if record.get("scope") == "dispatcher"
            else f"任务 {record.get('task')} 停用"
        )
        alerts.append(
            f"人工停用已到期并恢复：{target}（登记 {hold_id}，操作人 {record.get('operator')}，"
            f"原因 {record.get('reason')}，到期 {record.get('expires_at')}）；需继续停用请重新提交"
        )
    try:
        holds = active_holds(root, now)
    except _OPERATOR_HOLD_READ_ERRORS as exc:
        logging.getLogger(__name__).warning("人工停用登记读取异常，按不可读告警", exc_info=True)
        holds = ActiveHolds(unreadable=True, error=f"{type(exc).__name__}: {exc}")
    if holds.unreadable and _alert_dedup_ok("operator_hold_unreadable", state, now):
        alerts.append(
            f"人工停用登记不可读，派发器按全范围暂停处理、派发已停止：{holds.error}；"
            "须人工核对 data/project_schedule_operator_holds.json 后修复或删除"
        )
    return alerts


def _dispatcher_waiting_for_lock(root: Path) -> bool:
    from my_trader_pkg.common.project_schedule_control import SUBMISSION_LOCK_WAIT

    try:
        heartbeat = json.loads((root / "data/project_scheduler.json").read_bytes())
        receipt = json.loads((root / "project_scheduler_registration.json").read_bytes())
        if not isinstance(heartbeat, dict) or not isinstance(receipt, dict):
            return False
        registration_id = receipt.get("registration_id")
        outcomes = heartbeat.get("outcomes")
        return bool(
            registration_id
            and heartbeat.get("registration_id") == registration_id
            and isinstance(outcomes, dict)
            and str(outcomes.get("__control__", "")).startswith(SUBMISSION_LOCK_WAIT)
        )
    except (OSError, ValueError):
        logging.getLogger(__name__).debug("未取到同次登记的提交锁等待心跳", exc_info=True)
        return False


def _dispatcher_registration_fence(root: Path) -> str | None:
    """注册事务未 committed 时，哨兵不得通过 Enable/Start 拉起派发器（SCH-V2-03）。

    注册失败后留下的 ``partial_failed_stopped`` 是运维/注册流程的明确意图：先恢复注册，
    再恢复派发。哨兵只读收据判断，不改写、不清除任何注册状态。
    """
    path = root / "project_scheduler_registration.json"
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return "注册收据不可读，无法确认登记已提交"
    if not isinstance(receipt, dict):
        return "注册收据结构不可核，无法确认登记已提交"
    state = receipt.get("registration_state")
    if state == "committed":
        return None
    return f"注册事务未提交（registration_state={state or '缺失'}），等待注册恢复后再拉起"


def _dispatcher_fence_alert(root: Path, state: dict, now: datetime, reason: str) -> list[str]:
    from my_trader_pkg.common.project_schedule_control import registration_owner

    try:
        owner = registration_owner(root)
    except OSError:
        logging.getLogger(__name__).debug("提交锁身份不可读", exc_info=True)
        owner = None
    identity = list(owner) if owner else []
    record = state.get("_dispatcher_block")
    if not isinstance(record, dict) or record.get("identity") != identity:
        record = {
            "identity": identity,
            "owner_pid": owner[0] if owner else None,
            "since": now.isoformat(),
            "rounds": 0,
        }
        state["_dispatcher_block"] = record
    record["rounds"] += 1
    record["reason"] = reason
    elapsed = max(0, int((now - datetime.fromisoformat(record["since"])).total_seconds()))
    record["elapsed_s"] = elapsed
    rounds = record["rounds"]
    level = "阻断升级" if rounds >= 2 else "等待"
    key = f"dispatcher_fence|{record['since']}|{level}"
    if _alert_dedup_ok(key, state, now):
        return [
            f"项目派发器{level}：{reason}；保持围栏，提交锁 PID={record['owner_pid']}，"
            f"连续 {rounds} 轮、{elapsed} 秒"
        ]
    return []


def _dispatcher_sentinel_takeover(
    root: Path,
    now: datetime,
    state: dict,
    alerts: list[str],
    *,
    stall_rounds: int,
) -> tuple[list[str], list[str]]:
    """停摆达拍且心跳陈旧：走 SCH-N26 四项核验的接管窄入口；未完成一律只告警。

    与「新实例自愈」的区分：本路径由哨兵主动终止楔死宿主并拉起，告警/审计都带
    ``triggered_by=sentinel``；不直接在持锁状态下派发，仍等锁真实释放后交回任务计划。
    """
    from my_trader_pkg.common.project_schedule import SubmissionUnavailable

    reruns: list[str] = []
    outcome: dispatcher_selfheal.SentinelTakeoverOutcome | None
    try:
        outcome = dispatcher_selfheal.takeover_via_sentinel(
            root, now, start=_start_dispatcher_task, legacy_file=_STATE_FILE
        )
    except (OSError, SubmissionUnavailable) as exc:
        outcome = None
        status = "refused"
        reason = f"宿主 / 提交事务未移交：{exc}"
    else:
        status = outcome.status
        reason = outcome.reason
    state["_dispatcher_takeover"] = {
        "at": now.isoformat(),
        "attempted": True,
        "status": status,
        "reason": reason,
        "stall_rounds": stall_rounds,
    }
    if outcome is not None and outcome.completed:
        old_pid = outcome.evidence.get("old_pid")
        state.pop("_dispatcher_block", None)
        _track_dispatcher_stall(state, now, None)
        text = (
            f"哨兵主动接管：已终止楔死宿主 pid={old_pid} 并拉起派发器"
            f"（停摆 {stall_rounds} 拍、宿主心跳停滞；区别于新实例自愈路径）"
        )
        if _alert_dedup_ok(text, state, now):
            alerts.append(text)
        reruns.append(
            f"{_DISPATCHER_TASK} 已由哨兵主动接管拉起 (Start-ScheduledTask, triggered_by=sentinel)"
        )
        return alerts, reruns
    tail = "无双主" if status == "lock_not_released" else "未终止宿主 / 未拉起派发器"
    text = f"哨兵主动接管未完成（{status}）：{reason}；保持围栏，{tail}"
    if _alert_dedup_ok(text, state, now):
        alerts.append(text)
    return alerts, reruns


#: 启动链缺件告警的去重键前缀（后接缺件集合摘要）；启动链完整或改走动作不一致时整组清除。
_CHAIN_ALERT_KEY = f"{_DISPATCHER_TASK}|启动链缺件"
_ACTION_MISMATCH_KEY = f"{_DISPATCHER_TASK}|收据与任务动作不一致"


def _clear_chain_alert_keys(state: dict) -> None:
    alerts = state.get("_alerts")
    if isinstance(alerts, dict):
        for key in [key for key in alerts if str(key).startswith(_CHAIN_ALERT_KEY)]:
            del alerts[key]


def _registered_dispatcher_arguments(receipt: dict) -> str | None:
    """收据登记的派发器任务动作参数（``"<vbs>" "<bat>"``，与注册器同形）；缺键返回 None。"""
    vbs, bat = receipt.get("vbs"), receipt.get("bat")
    if not isinstance(vbs, str) or not isinstance(bat, str) or not vbs or not bat:
        return None
    return f'"{vbs}" "{bat}"'


def _dispatcher_launch_chain_check(
    root: Path, dispatcher: dict | None, state: dict, now: datetime
) -> tuple[list[str], bool]:
    """派发器已死（任务非 Running）时只读核启动链（A-04 步骤 2 的派发器外补段）。

    返回 ``(告警, 本轮是否不拉起)``。派发器自己的等待态自检只在进程存活时跑；进程已死而
    收据登记的 vbs / bat / 解释器 / 入口脚本缺件时，计划任务拉不起派发器，拉起只会空耗当日
    次数并误记「已拉起」：此时发明确故障告警（去重键带缺件集合摘要，启动链完整即清除）且
    本轮不拉起。任务实际动作参数与收据登记不一致时，收据上的启动链不代表真实动作：照常
    拉起并告警「收据与任务动作不一致」。任务仍 Running（宿主楔死另走接管判据）、收据不可读
    （注册围栏另行处理）或启动链齐全时不告警、照原逻辑拉起。只读，不改登记、不猜新根。
    """
    if dispatcher is not None and str(dispatcher.get("state") or "") == "Running":
        return [], False
    receipt: Any = None
    try:
        receipt = json.loads((root / dispatcher_selfheal.REGISTRATION).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logging.getLogger(__name__).warning("注册收据不可读，启动链判定交注册围栏", exc_info=True)
    if not isinstance(receipt, dict):
        return [], False
    actual = str((dispatcher or {}).get("action_arguments") or "").strip()
    expected = _registered_dispatcher_arguments(receipt)
    if actual and expected is not None and actual.casefold() != expected.casefold():
        _clear_chain_alert_keys(state)
        if not _alert_dedup_ok(_ACTION_MISMATCH_KEY, state, now):
            return [], False
        return [
            f"派发器收据与任务动作不一致（任务动作参数 {actual}；收据登记 {expected}），"
            "启动链按收据不可判，哨兵照常拉起；请核对后在现行安装根下重新登记计划任务"
        ], False
    problems = dispatcher_selfheal.launch_chain_problems(receipt)
    if not problems:
        _clear_chain_alert_keys(state)
        return [], False
    digest = hashlib.sha256("\n".join(sorted(problems)).encode("utf-8")).hexdigest()[:12]
    if not _alert_dedup_ok(f"{_CHAIN_ALERT_KEY}|{digest}", state, now):
        return [], True
    return [
        "派发器未运行且启动链缺件，计划任务拉不起派发器（哨兵本轮不拉起）: "
        + "；".join(problems)
        + "。请在现行安装根下重新登记计划任务（register_customer_tasks.py，不带 --if-needed）；"
        "哨兵不改登记、不猜新根"
    ], True


def _dispatcher_selfheal(
    dispatcher: dict | None,
    now: datetime,
    state: dict,
) -> tuple[list[str], list[str]]:
    """派发器控制器自愈 (审计 §2.1/§6.4): Disabled 或心跳超时 → Start-ScheduledTask 拉起.

    返回 (alerts, reruns), 由 check_and_repair 并入统一告警/重跑投递, 故
    告警走既有 l3_alert 出口、拉起动作用 sentinel_state 留痕 (幂等)。要点:
    - 未注册时不拉起, 只保留既有 A-2 心跳停更告警面 (该面本身也要求注册存在);
    - Disabled 与心跳停更措辞分开 (禁用自然无心跳, 不再重复报心跳);
    - 告警按 2h 窗口去重, 拉起动作用当日上限 + 冷却记账。
    """
    alerts: list[str] = []
    reruns: list[str] = []
    if not _dispatcher_registered():
        state.pop("_dispatcher_block", None)
        state.pop("_dispatcher_stall", None)
        return alerts, reruns
    now = _project_as_cn(now)
    root = _dispatcher_state_root()
    from my_trader_pkg.common.operator_hold import active_holds

    try:
        pause = active_holds(root, now).dispatcher
    except _OPERATOR_HOLD_READ_ERRORS:
        # 读不出登记 = 没有可确认的有效暂停：照常保活（派发器自身已按不可读全范围暂停）。
        logging.getLogger(__name__).warning("人工停用登记读取异常，按无有效暂停保活", exc_info=True)
        pause = None
    disabled = dispatcher is not None and _dispatcher_disabled(dispatcher)
    heartbeat_alerts = _dispatcher_heartbeat_alerts(now)
    signal, stall_detail = _dispatcher_stall_signal(root, now, disabled=disabled)
    stall_rounds = _track_dispatcher_stall(state, now, signal)
    logging.getLogger(__name__).debug(
        "派发停摆信号=%s 连续 %s 拍 读数=%s", signal, stall_rounds, stall_detail
    )
    if not heartbeat_alerts and _dispatcher_waiting_for_lock(root):
        return _dispatcher_fence_alert(root, state, now, "现有宿主等待提交锁"), []
    if pause is not None:
        # 2026-11-28 用户裁决：人工暂停期间派发器进程仍应运行并写心跳，哨兵照常检查心跳。
        # 心跳新鲜 → 只定期提醒暂停中；心跳缺失或停更 → 照常自愈拉起并告警（次数与冷却不变）。
        # 登记不可读不在此分支：没有可确认的有效暂停，哨兵按原逻辑保活并另报不可读。
        if not heartbeat_alerts:
            state.pop("_dispatcher_block", None)
            return _operator_pause_reminder(pause, state, now), reruns
        heartbeat_alerts = [
            f"人工暂停期间派发器停更（登记 {pause.hold_id}）：{text}" for text in heartbeat_alerts
        ]
    if not disabled and not heartbeat_alerts:
        state.pop("_dispatcher_block", None)
        if signal is not None and stall_rounds >= _DISPATCHER_TAKEOVER_STALL_ROUNDS:
            text = (
                f"派发器停摆已连续 {stall_rounds} 拍（{signal}），但宿主心跳新鲜 / beat 推进中："
                "不满足「宿主心跳陈旧」，哨兵不终止、不接管"
            )
            if _alert_dedup_ok(text, state, now):
                alerts.append(text)
        return alerts, reruns
    registration_fence = _dispatcher_registration_fence(root)
    if registration_fence is not None:
        return _dispatcher_fence_alert(root, state, now, registration_fence), reruns
    if disabled:
        if _alert_dedup_ok(f"{_DISPATCHER_TASK}|已禁用", state, now):
            alerts.append(f"{_DISPATCHER_TASK} 已禁用 (schtasks State=Disabled)")
    else:
        for text in heartbeat_alerts:
            if _alert_dedup_ok(text, state, now):
                alerts.append(text)
    chain_alerts, chain_blocked = _dispatcher_launch_chain_check(root, dispatcher, state, now)
    alerts.extend(chain_alerts)
    if chain_blocked:
        return alerts, reruns
    if (
        not disabled
        and pause is None
        and heartbeat_alerts
        and stall_rounds >= _DISPATCHER_TAKEOVER_STALL_ROUNDS
    ):
        # 用户裁决 2026-11-30：停摆持续 N 拍 + 宿主心跳陈旧时允许绕过 guarded_start；
        # 接管内部仍按 SCH-N26 四项核验 fail-closed，任一项不过只告警。
        alerts, reruns = _dispatcher_sentinel_takeover(
            root, now, state, alerts, stall_rounds=stall_rounds
        )
        takeover = state.get("_dispatcher_takeover")
        if isinstance(takeover, dict) and takeover.get("status") == "completed":
            return alerts, reruns
        # 未接管：继续走原围栏拉起（宿主锁若已自然释放仍可恢复，不因新判据削弱既有自愈）。
    from my_trader_pkg.common.project_schedule import SubmissionUnavailable

    try:
        # 围栏顺序、次数上限、冷却与记账都在共享函数内完成（与 Web 拉起同一实现）。
        outcome = dispatcher_selfheal.guarded_start(
            root, now, source="sentinel", start=_start_dispatcher_task, legacy_file=_STATE_FILE
        )
        state.pop("_dispatcher_block", None)
        if outcome.started:
            _track_dispatcher_stall(state, now, None)
            reruns.append(f"{_DISPATCHER_TASK} 已拉起 (Start-ScheduledTask)")
            if disabled and alerts:
                alerts[0] += ", 哨兵拉起"
    except (OSError, SubmissionUnavailable) as exc:
        alerts.extend(_dispatcher_fence_alert(root, state, now, f"宿主或提交事务未移交：{exc}"))
    return alerts, reruns


def _pool_freshness_alerts(now: datetime) -> list[str]:
    """A-3: 按 intel.sqlite 各池最大业务日判定业务产物新鲜度, 只读打开。"""
    db = _HB_DIR.parent / "intel.sqlite"
    if not db.is_file():
        return []
    alerts: list[str] = []
    try:
        con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True, timeout=5)
    except sqlite3.Error as exc:
        logging.getLogger(__name__).warning("哨兵读取池新鲜度失败（只读打开 %s）: %s", db, exc)
        return []
    try:
        for label, table, max_lag, query in _POOL_FRESHNESS:
            try:
                reader = _POOL_LATEST_DATE_READERS.get(label) if query is None else None
                row = reader(con) if reader is not None else con.execute(str(query)).fetchone()
            except sqlite3.Error as exc:
                logging.getLogger(__name__).warning("哨兵读取 %s 最大业务日失败: %s", table, exc)
                continue
            last = row[0] if row else None
            if not last:
                alerts.append(f"{label} 池产物为空（{table} 无业务日）")
                continue
            try:
                lag = (now.date() - date.fromisoformat(str(last)[:10])).days
            except ValueError:
                alerts.append(f"{label} 池业务日不可解析（{last}）")
                continue
            if lag > max_lag:
                alerts.append(
                    f"{label} 池业务产物已 {lag} 天未更新（最新 {last}，阈值 {max_lag} 天）"
                )
    finally:
        con.close()
    return alerts


def _publication_summary() -> str:
    """行情发布收据的状态与业务日 (SCH-08 根因链: 上游缺收据是池链 missed 的头号成因)."""
    root = _dispatcher_state_root()
    try:
        receipt = json.loads(
            (root / "project_scheduler_registration.json").read_text(encoding="utf-8")
        )
        state_dir = (receipt.get("runtime_env") or {}).get("MT_LAKEHOUSE_DAILY_STATE_DIR")
        if not state_dir:
            return "不可核 (注册收据缺 MT_LAKEHOUSE_DAILY_STATE_DIR)"
        from my_trader_pkg.intel.market_data.caller import PUBLICATION_RECEIPT

        publication = json.loads(
            (Path(state_dir) / PUBLICATION_RECEIPT).read_text(encoding="utf-8")
        )
    except (OSError, ValueError, AttributeError, ImportError) as exc:
        return f"不可读 ({type(exc).__name__}: {exc})"[:200]
    if not isinstance(publication, dict):
        return "不可读 (收据不是对象)"
    return f"status={publication.get('status')} business_day={publication.get('business_day')}"


def _physical_states(tasks: list[dict]) -> dict[str, str]:
    """哨兵本轮 schtasks 快照 → 逻辑名: 物理启用态 (根因链只读展示)."""
    states: dict[str, str] = {}
    for task in tasks:
        name = task.get("name")
        if not isinstance(name, str):
            continue
        physical = task.get("physical_task_name")
        suffix = f"[{physical}]" if physical else ""
        if task.get("binding_missing") is True:
            states[name] = f"物理缺失{suffix}"
        elif str(task.get("state") or "") == "Disabled" or task.get("enabled") is False:
            states[name] = ("配置停用" if task.get("config_disabled") else "物理禁用") + suffix
        else:
            states[name] = f"启用{suffix}"
    return states


def _pool_deadline_alerts(now: datetime, tasks: list[dict], state: dict) -> list[str]:
    """SCH-08: 每池 (业务日 D, 最低行数, 截止时刻) 端到端判据; 到点未满足出 P0, 每池每日一次.

    E-06: 降级产出与深度研究批未达标推 P1 (带原因), 档位由 ``pool_deadline.severity`` 决定.

    只读打开 intel.sqlite 与调度账本; 判定纯逻辑在 ``my_trader_pkg.intel.pool_deadline``。
    """
    db = _HB_DIR.parent / "intel.sqlite"
    if not db.is_file():
        return []
    log = logging.getLogger(__name__)
    try:
        from my_trader_pkg.common.project_schedule import SlotLedger
        from my_trader_pkg.intel import pool_deadline
        from my_trader_pkg.market import trading_session
        from scripts.register_common import load_task_manifest

        manifest = load_task_manifest()["tasks"]
        con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True, timeout=5)
    except (OSError, ValueError, ImportError, sqlite3.Error) as exc:
        log.warning("池按时生成判据不可用: %s", exc)
        if not _alert_dedup_ok("pool_deadline|unavailable", state, now):
            return []
        return [f"[P0] 池按时生成判据不可用 ({type(exc).__name__}: {exc}), 本轮未判"]
    ledger = _dispatcher_state_root() / "data" / "project_schedule.sqlite"
    # SCH-N12: 判据跟随注册窗口与当日槽位账本 (合法迟启在途 / 有效空回执); 账本读不到则按严格口径判。
    producers = tuple(
        name
        for task in (
            *(spec.task for spec in pool_deadline.POOL_DEADLINES),
            pool_deadline.BC_RESEARCH_TASK,
        )
        for name in pool_deadline.producer_tasks(task, manifest)
    )
    try:
        slot_rows = SlotLedger.day_rows_read_only(ledger, producers, now.date())
    except (OSError, sqlite3.Error) as exc:
        log.warning("池判据读调度账本失败, 按严格口径判: %s", exc)
        slot_rows = ()
    try:
        verdicts = pool_deadline.evaluate_pools(
            con,
            now,
            manifest,
            is_trading_day=trading_session.is_trading_day_strict,
            next_trading_day=trading_session.next_trading_day,
            slot_rows=slot_rows,
        )
    finally:
        con.close()
    # E-06 研究批判据：当日研究报告存在且不是失败收据（截止取研究重试槽业务截止 + 宽限）。
    report, report_error, failure = pool_deadline.load_bc_research_evidence(
        _HB_DIR.parent, now.date()
    )
    research = pool_deadline.evaluate_bc_research(
        now,
        manifest,
        is_trading_day=trading_session.is_trading_day_strict,
        report=report,
        report_error=report_error,
        failure=failure,
        slot_rows=slot_rows,
    )
    verdicts.extend([research] if research else [])
    alerts: list[str] = []
    physical = _physical_states(tasks)
    publication: str | None = None
    for spec, verdict in verdicts:
        if verdict.ok or verdict.deferred:
            continue
        if not _alert_dedup_ok(pool_deadline.alert_key(spec, verdict), state, now, forever=True):
            continue
        chain = pool_deadline.upstream_chain(spec.task, manifest)
        try:
            rows = SlotLedger.day_rows_read_only(ledger, tuple(chain), now.date())
        except (OSError, sqlite3.Error) as exc:
            log.warning("池根因链读调度账本失败: %s", exc)
            rows = ()
        if publication is None:
            publication = _publication_summary()
        # 档位与首段文本单源于 pool_deadline.headline（降级相 / 研究批推 P1，其余 P0）。
        alerts.append(
            pool_deadline.headline(spec, verdict)
            + "; "
            + pool_deadline.root_cause_chain(
                chain, rows, physical=physical, publication=publication
            )
        )
    return alerts


# 最近一次 schtasks 查询的失败原因 (2026-09-29 P0 早退告警的「原因摘要」来源)。
# 纯诊断口径: 不参与任何判定, 只被 main 的早退分支读进告警正文。
_LAST_FETCH_ERROR = ""

# 最近一次注册收据读取失败原因 (审计 #10883 F4)。**必须与 _LAST_FETCH_ERROR 分开**:
# 「收据读不动」既不是「schtasks 查询失败」, 也不是「没有登记任务」。旧实现只特判
# FileNotFoundError, PermissionError 会冒到 _fetch_tasks 外层 except 把整张任务表
# 清成 [] ⇒ 68 个任务的判定一次都不跑, 只剩一条可能与实情不符的「查询失败」。
# 空串 = 收据读取成功或文件不存在 (后者是合法的「未登记」旧语义)。
_LAST_RECEIPT_ERROR = ""

# 最近一次调度账本诊断失败原因 (审计 #10883 F4)。诊断层把「账本打不开」折叠成
# ``{"ledger": {"state": "unreadable"}}`` 而不抛, 旧实现直接当「零异常」放行。
_LAST_LEDGER_ERROR = ""

# 「读不动」告警/心跳的稳定来源标签 (键同时用作独立去重键的成因段)。
_UNREADABLE_LABELS = {"receipt": "注册收据", "ledger": "调度账本诊断"}
# 输入不可读告警的稳定文本锚点 (告警正文与测试共用)。
_UNREADABLE_ALERT_MARK = "哨兵输入不可读"

# 本哨兵的宿主是 pythonw（无控制台，见桌面任务注册）。起 powershell/schtasks 这类
# 控制台程序时 Windows 会给子进程**分配新控制台**，而 Win11 默认终端是 Windows
# Terminal ⇒ 每调一次弹一个窗口（每 5 分钟一次，2026-09-13 实机定位）。
# CREATE_NO_WINDOW 抑制分配；非 Windows 上该常量为 0，等价不传。
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

# ---------------------------------------------------------------------------
# 分级表 (2026-08-27 用户裁决): A 幂等采集自动重跑 / B 交易相关限重跑 1 次 /
# C 只告警。任务名以注册脚本 register_intel_scheduled_tasks.py 与
# dsh/register_midpool_review_task.py 的实际注册名为准。
# ---------------------------------------------------------------------------
_TIER_A = frozenset(
    {
        # 数据采集 / 快照 / 池链 (幂等, 重跑无副作用)
        "mynautilustrader_intel_preopen",
        "mynautilustrader_intel_gate0910",
        "mynautilustrader_intel_auction",
        "mynautilustrader_intel_preauction",
        "mynautilustrader_auction_full",
        "mynautilustrader_intel_auction_pipeline",
        # 集合竞价三级池 (SPEC 20260907 P2 调度集成): 09:25 并行触发, 幂等
        "mynautilustrader_intel_call_auction",
        # st 开盘建议 (S9, 2026-12-10): 09:26 读竞价快照产 gap 建议 sidecar,
        # 幂等重跑安全; 断档只影响「高开不追」提示, 不阻塞开盘, 归 A 档。
        "mynautilustrader_intel_st_gap_advice",
        "mynautilustrader_intel_live",
        # 题材雷达 (2026-12-09): 分钟级多源新题材; 停跑即退回日批延迟。
        "mynautilustrader_intel_theme_radar",
        # 行情延迟探针 (工作日 09:30, register_quote_latency_task.py):
        # 顺手清偿 —— toml 已登记但哨兵漏登, 一致性钉子 master 存量红
        "mynautilustrader_intel_quote_latency",
        "mynautilustrader_intel_reconcile",
        "mynautilustrader_intel_afterclose",
        # 龙虎榜 15:45 过早的后置补采 (WO-31, 2026-11-20, 工作日 17:20): 走既有
        # 单源窄入口 run_batch --backfill-source lhb --backfill-day today-cn。回补按
        # 生产幂等键落库 (insert_document)、不推进 watermark ⇒ 重跑安全, 归 A 档。
        # 断档即「当日龙虎榜永久缺失」重现 (15:45 首采失败 5/5 的现场), 必须告警;
        # 观测面 = schtasks 退出码 + heartbeat/backfill_lhb.json + source_health
        # run_kind=backfill 行 (与 15:45 的 run_kind=afterclose 行不同主键, 互不覆写)。
        "mynautilustrader_intel_lhb_refresh",
        # 涨停池独立补采 (冰川池审计 B-02, 2026-12-03): 同型单源窄入口, 断档即当日
        # 涨停池永久缺失重现; 观测面 heartbeat/backfill_zt_pool.json + run_kind=backfill 行。
        "mynautilustrader_intel_zt_pool_refresh",
        # 人气榜独立快批 (冰川池审计 B-02 步骤 3, 2026-12-04): 截面源不可回补, 断档即当日
        # 人气榜永久缺失; 观测面 heartbeat/snapshot_hot_rank.json + run_kind=hot_rank_refresh 行。
        "mynautilustrader_intel_hot_rank_refresh",
        "mynautilustrader_intel_intensity",
        "mynautilustrader_intel_irm_full",
        "mynautilustrader_intel_universe",
        "mynautilustrader_intel_thermometer",
        # 中短线研究日/周批：注册器有任务即须被本表监控，防退出/挂死静默漏报。
        "mynautilustrader_intel_ms_scan",
        "mynautilustrader_intel_ms_trend",
        "mynautilustrader_intel_ms_review",
        "mynautilustrader_intel_ms_validate",
        # MS-06b 龙虎榜晚到重评 (2026-11-29, MS-06 补齐): 当日 17:35–23:00 每 30
        # 分钟 / 次日交易日 08:50、09:20。幂等 (任一轮成功后 already_collected 跳过、
        # 历史产物零改写), 补采/重评复用既有窄入口与同一发布事务 ⇒ 重跑安全归 A 档。
        # 断档即「Flow 维永久缺测、只能人工重跑」重现, 必须由本表盯退出码/当日未运行。
        "mynautilustrader_intel_ms_lhb_recheck",
        "mynautilustrader_intel_ms_lhb_recheck_nextday",
        "mynautilustrader_intel_thermo_intra",
        # 政务官网巡检独立批 (2026-09-12 拆自 live 轮内): 30 分钟节拍 ——
        # 注册器有任务即须被本表监控 (断档零告警盲区防护, 同 st B05 教训)
        "mynautilustrader_intel_gov_watch",
        "mynautilustrader_intel_pool_series",
        "mynautilustrader_intel_st_scan",
        # 短线池四批补齐 (st 审计 B05, SPEC 20260910 §11 G2): 注册器已含三批,
        # 此前 TOML/哨兵/实机三处同缺 —— 注册后若无哨兵覆盖即「断档零告警」盲区。
        "mynautilustrader_intel_st_review",
        "mynautilustrader_intel_st_core",
        "mynautilustrader_intel_st_validate",
        # 盘前股票池刷新 (PR-2, 2026-12-09): 幂等重跑 lane scan（归档 + 新 generation），
        # 断档即盘前池不刷新 ⇒ 归 A 档盯退出码/当日未运行。
        "mynautilustrader_intel_preopen_pool_refresh",
        # 爱在冰川池三批 (SPEC 20260912 §7): 注册器日批 bc_scan 16:35 /
        # bc_review 08:20 + 周批 bc_validate 17:10 —— 注册即须被本表监控,
        # 否则任务停跑/挂死零告警 (与 2026-08-20 首跑事故同型)。
        "mynautilustrader_intel_bc_scan",
        # bc_scan 20:45 上游就绪重试 (2026-09-15 补): 与主 bat 同心跳, 主批被
        # 上游闸拒产时由本槽救回 (见 scheduled_tasks.toml 同条注释) ——
        # 与 market_data_sync/_retry 同款双触发点登记, 断档须告警。
        "mynautilustrader_intel_bc_scan_retry",
        "mynautilustrader_intel_bc_validate",
        "mynautilustrader_intel_bc_review",
        # 爱在冰川深度研究观察批 (SPEC 20261130 §8.8): 17:40 主批 + 19:10 重试
        # 共用同一 bat/心跳键, 注册即须被监控 (漏登 = 任务停跑零告警)。
        "mynautilustrader_intel_bc_research",
        "mynautilustrader_intel_bc_research_retry",
        # 21:30 研究晚槽 (冰川池审计 A-08, 2026-12-03): 同 bat/心跳键, 注册即须被监控。
        "mynautilustrader_intel_bc_research_late",
        # 打板泳道初筛日批 (SPEC 20261218 §8, 16:55): 重跑幂等 (板位表整日替换、结算按键
        # 覆盖、日文件 payload_hash 只覆盖业务载荷) ⇒ A 档盯退出码/当日未运行。
        "mynautilustrader_intel_lu_scan",
        # 长线 lt / 中线 mt 股票池九批 (SPEC 20260908 §7.3/§10.1): 实机与注册器
        # 早已注册, 哨兵此前漏登 —— 任务停跑/错过运行/退出码异常零告警
        # (2026-09-11 补齐; 月批/季批的「当日未运行」判定见下方
        # _MONTHLY_TASKS/_QUARTERLY_TASKS, 否则每月 1 日的批会被当日更天天误报)。
        "mynautilustrader_intel_lt_scan",
        "mynautilustrader_intel_lt_validate",
        "mynautilustrader_intel_lt_review",
        "mynautilustrader_intel_lt_sector",
        "mynautilustrader_intel_lt_core",
        # 长线池月度晋级批 (SPEC §8.1, 2026-09-14 补登): 每月 1 日 19:05 注册,
        # 幂等 (同日留痕去重 + 池条目 upsert), 与 lt_review 同档 A
        "mynautilustrader_intel_lt_promote",
        # 三泳道月度晋级评审批 (pool_contract C14, 2026-09-14): 只读报告批,
        # 幂等 (同月同文件原子替换), 与 lt_promote 同档 A
        "mynautilustrader_intel_st_monthly_review",
        "mynautilustrader_intel_bc_monthly_review",
        "mynautilustrader_intel_ms_monthly_review",
        "mynautilustrader_intel_mt_catalyst",
        "mynautilustrader_intel_mt_scan",
        "mynautilustrader_intel_mt_validate",
        "mynautilustrader_intel_mt_review",
        "mynautilustrader_intel_mt_core",
        # 市场状态中枢日频批 (MSAS SPEC §12 M1, 16:45): 顺手清偿 —— toml 已登记
        # 但哨兵漏登 (#5007 只做「改 TOML→同步哨兵→钉子→生成器」五步中第一步),
        # 一致性钉子 master 存量红 (与上一行 quote_latency 同型)
        "mynautilustrader_intel_market_state",
        # 盘后行情增量同步 (C-B01-1, 15:40 主 + 16:05 重试): intel 数据面共享
        # 基础设施; 覆盖率不足 → degraded 由 watchdog 终态检查告警, 哨兵盯退出码
        "mynautilustrader_intel_market_data_sync",
        "mynautilustrader_intel_market_data_sync_retry",
        # 同日财务组件续办 (20261118, 17:35): 只补财务、复用原主批授权链;
        # 断档/未运行会让 V2 缺失，ms/st/lt/mt 只能吃旧包，归 A 档盯退出码。
        "mynautilustrader_intel_market_data_financial_resume",
        # 归因对账+缺口探测+事件研究+黄金源周报 (信息源扩容 SPEC
        # §8.3/§8.4/§9.5): 分析批 (写 source_health/标定/复核队列,
        # 补跑需幂等), 16:40 触发
        "mynautilustrader_intel_attribution_reconcile",
        # 漏采与时效校准日报 (SPEC 20261015, 每日 17:20): 只读报表批 —— gap_probe
        # --calib-daily 一次跑齐三份 md (黄金源对账/应采清单/漏采时效校准),
        # 不取数、不入库、同日产物为同一文件 (原子替换) ⇒ 幂等重跑安全, 归 A 档。
        # 断档即「三份日报不再成日均」(本任务存在的唯一理由) 必须告警;
        # 无心跳文件: 观测面 = schtasks 退出码 + 三份产物 mtime + 本表「当日未运行」。
        "mynautilustrader_intel_calib_report",
        "mynautilustrader_intel_promotion_feed",
        "mynautilustrader_intel_census",
        "mynautilustrader_intel_weekly_validate",
        # 集合竞价池 P3 周度回测 (SPEC v1.2 §11.3, 周五 17:05): 幂等重跑
        "mynautilustrader_intel_call_auction_p3a",
        "mynautilustrader_intel_cohort",
        "mynautilustrader_intel_layer_validate",
        "mynautilustrader_intel_consistency",
        "mynautilustrader_agent_judge_weekly",
        "mynautilustrader_dsh_midpool_review",
        # 探停滞 watchdog 自身 (崩溃时哨兵重跑之; 其「有告警」语义见 docstring)
        "mynautilustrader_intel_watchdog",
        # 哨兵自身 (每 5 分钟注册任务; 停滞靠 sentinel.json 心跳 + 本表双发现)
        "mynautilustrader_task_sentinel",
        # 资金链路健康 watchdog (ED-A09, 2026-09-22 登记): 9100 五族资金/对账
        # 指标增量检测的唯一活消费者, 此前脚本存在而计划任务三处全缺 =
        # 消费者休眠 (SPEC 20260916 §11.4 D-1)。幂等 (state 文件增量基线,
        # 重跑不重复告警), 只读 metrics + 发告警, 与 intel_watchdog 同档 A。
        "mynautilustrader_fund_health_watchdog",
        # MC 证据留档 (RD-005 接线补齐, 2026-09-23): 工作日 09:36 只读扫描 MC
        # 五户日志 + 复制归档 (不修改任何生产文件), --alert-on-fail 判定未过即推
        # critical。重跑无副作用 (另起一个归档目录) 且「窗口刚过就补留档」正是
        # 其设计意图 (P0-A 证据被下一轮覆盖, 2026-09-17 实证) ⇒ 与 fund_health
        # 同档 A (幂等, 允许自动重跑)。
        "mynautilustrader_mc_evidence_snapshot",
        # RAG 知识库摄取 (2026-10-15 Windows 侧接线): 幂等采集族 —— 写路径
        # strict=True (qdrant 不可用即 rc=2, 不静默退化) 且去重水位只在**持久后端**
        # 推进 (R3-11), 故重跑不会重复入库；「断档 = RAG 检索静默读不到新内容」正是
        # 本表要发现的盲区 (Windows 侧此前三处同缺)。归 A 档 (允许自动重跑)。
        # 注: 该任务 `enabled=false` (登记但未激活)，故哨兵在激活前不会实例化它；
        # 本表与 TOML 的**双向相等**由一致性钉子强制 (登记了就必须有监控面)。
        "mynautilustrader_knowledge_ingest",
    }
)
_TIER_B = frozenset(
    {
        # 交易相关: 重跑 1 次/日 + 任务自身幂等闸 (launcher pid 守卫 / paper
        # .env 互斥闸 / 链段短命) 兜底; mc_watchdog 死户拉起能力独立存在
        "mynautilustrader_mc_pipeline",
        "mynautilustrader_mc_launch",
        "mynautilustrader_mc_series",
        "mynautilustrader_mc_report",
        # MC 五户收盘回收 (2026-09-29 登记, 用户裁决「收盘关机 → 次晨拉起恢复」):
        # 工作日 15:05 `launcher --stop` 回收 5 户。入口无实例时 no-op 幂等
        # (stop_accounts 对无 pid/已死户只清理 pid 文件, 不重复杀), 且回收属
        # 「当日窗口已过」的收尾动作 ⇒ 归 B 档 (重跑 1 次/日安全); 与 mc_pipeline
        # 的「只回收不重跑」通道 (_RECOVER_ONLY_TASKS) 无重叠 —— 本任务不在其中
        # (该白名单由 tests/test_mc_hang_threshold_20260925.py 钉为最小集)。
        "mynautilustrader_mc_collect",
        "mynautilustrader_paper_portfolio",
        # 长线池 paper 泳道 (REQ-L-018, 2026-09-11): 同 runner 的 lt_core 批准源,
        # 与 pf 泳道隔离 (独立 journal/状态库), 重跑幂等闸同款
        "mynautilustrader_paper_lt",
        # paper EOD 带外恢复 (2026-09-15 A-2③ 登记): 四条件闸 (日报缺 ∧ 锁无活持有
        # ∧ 心跳非新鲜 running ∧ journal 当日有成交) 保证重跑幂等空转, 重跑安全
        "mynautilustrader_paper_eod_recover",
        "mynautilustrader_paper_eod_recover_lt",
        "mynautilustrader_paper_watchdog",
        # 日终券商对账 (R8-B-1, 2026-09-21 登记): 交易侧资金安全对账 (柜台成交/
        # 持仓/资产/盈亏三对口), 只读 + 幂等 (重跑重算报告与 drift 状态), 但属
        # 「交易相关」类 ⇒ 归 B 档: 重跑 1 次/日 + 绝不自动杀进程 (挂死由人裁决)。
        # 此前 TOML/哨兵/注册脚本三处同缺 —— 注册后若不登记本表即「断档零告警」
        # 盲区 (与 lt/mt 九批 2026-09-11 同型)。
        "mynautilustrader_eod_reconcile",
        # repo 主库外置每日维护 (R-SL-06 A, 2026-09-28 裁决): run_scheduled
        # backup→purge→vacuum→integrity, 幂等 (重跑 purge/vacuum 幂等, 备份多产
        # 一份被轮转收敛), 断档 = 主库备份链再度静默失守 (09-22~09-28 实证 6 天)。
        "mynautilustrader_state_db_maintenance",
        "mynautilustrader_ebb_pipeline",
        "mynautilustrader_ebb_minute_loop",
        "mynautilustrader_ebb_reconcile",
        "mynautilustrader_ebb_stop",
        "mynautilustrader_mc_watchdog",
    }
)
_TIER_C = frozenset(
    {
        # 简报有严格出刊窗口：只告警，不由哨兵重跑。
        "mynautilustrader_intel_preopen_brief",
        # 退潮早盘分时点初级池 (2026-12-17): 九个时点按墙钟到点抓快照, 错过即 missed
        # 不补算 ⇒ 事后重跑只会产出全 missed, 只告警不重跑。
        "mynautilustrader_ebb_early_scan",
        # 门禁体系 (已有 l3_alert 出口, 哨兵只补「未运行」发现, 绝不重跑)
        "MyTrader-L3-DailyMasterGate",
        # slow 周门 (P1-10 2026-10-24 登记退出码告警面): LastTaskResult ∈
        # {3, 124, 1} 即告警 —— 3=YIELD 让位(共锁被占) / 124=预算到点被杀 /
        # 1=FAIL。本任务不在任何放行集(_OK_RESULT_OVERRIDES /
        # _DEGRADED_COMPLETED_TASKS) ⇒ exit_code_defect 对三者照报, 其余非零码
        # 由通用分支兜住; Tier C 只告警不重跑 (连续轮次的升级判定归
        # slow_weekly_gate._yield_streak, 本表是「单轮发生了什么」的第二观测面,
        # 不重复其逻辑)。条目本体 2026-10-18(P1-09) 已在表, 本登记只补码语义。
        "MyTrader-Slow-WeeklyGate",
        # 变异周治理门禁：只告警，绝不由哨兵自动重跑/收尸。
        "MyTrader-Mutmut-WeeklyGate",
        # 开发治理周批只观察，不由哨兵自动重跑。
        "MyTrader-E2E-WeeklyGate",
        "mynautilustrader_randomly_weekly",
        # 手动 L3 兜底门禁 (2026-08-27 审计补登记): 触发器为 08-18 已过一次性
        # 边界 (NextRun 空), 监控价值 = 人工运行退出码 2/3/4/5 异常终止即时发现;
        # 调度类检查按 _MANUAL_ONLY 豁免
        "MyTrader-L3-Manual-Run",
        # xtquant 真连三班 (R10 挂三件套 2026-08-27): 只告警不重跑 —— session
        # 档含真实下单探测, 自动重跑 = 重复报单风险; 心跳侧由 intel_batch_watchdog
        # xt_* 键兜「跑了没/当日结果」, 哨兵兜「退出码异常/错过运行/当日未运行」
        "MyTrader-XtquantLive-Login",
        "MyTrader-XtquantLive-Session",
        "MyTrader-XtquantLive-Eod",
        # 测试体系机制收尾 (2026-09-22): S3-D1 慢批间隔 --strict 日检 21:30 ——
        # 退出码即告警面 (slow 批 overdue 越界), 只告警不重跑。
        "mynautilustrader_slow_interval_check_daily",
        # SAST 基线漂移核对值守 (Y2, 2026-10-15): 工作日 18:10 跑归因入口
        # sast_drift_triage（dev 治理值守脚本, 客户机不随包）—— 退出码即告警面
        # (0=无基线外发现 / 1=有 / 2=环境错误), 与上一条同型只告警不重跑。
        # 它**不是第二个判定源**(判定面仍是 run_sast.py drift / --fast / L3),
        # 本表只补「未运行/非零退出」发现 —— 否则就是注册表头部 2026-09-23/09-22
        # 两条同型的「从不运行且零告警」盲区。
        # 注: 本行刻意不写 `scripts/<名>.py` 形式 —— 计划任务基座引用闭包扫描
        # (stage_windows_release_tree._SCRIPT_PATH_REF_RE) 会把注释里的该形态当
        # 「已入包脚本的引用」并要求随包或显式豁免; 本表只是监控, 不执行该脚本。
        "mynautilustrader_sast_drift_triage",
        # MiniQMT 主机时区守卫 (2026-11-19): 换日巡检 (北京 13:00) 与盘前巡检
        # (北京 09:00) 只告警，绝不自动重跑/重启 —— 现场已证伪「重启自愈」
        # (换日状态不修正)，自动重跑只会掩盖根因并放大告警噪声。
        "mynautilustrader_miniqmt_tz_guard_daychange",
        "mynautilustrader_miniqmt_tz_guard_preopen",
        # M6 自动协调：治理家只告警，不由任务级哨兵自动重跑；每 30 分钟
        # 的下一槽会自然重试，避免候选协调与哨兵形成双跑。
    }
)

# Sentinel-only observation surfaces are deliberately excluded from the
# scheduled-task tiers.  They have no TOML task, no timeout/grace contract and
# no auto-rerun authority.  Keep the metadata explicit so static receipts can
# explain the exemption instead of treating it as an unregistered task.
_SENTINEL_ONLY_TASKS = {
    "mynautilustrader_runtime_reconcile": {
        "sentinel_only": True,
        "owner": "M6 governance",
        "reason": "default-disabled reconciliation observation surface",
        "activation_rule": "explicit governance decision plus approved TOML budget",
        "budget_policy": "NOT_APPLICABLE",
        "no_auto_rerun": True,
    }
}

# `retry_kind=no_auto_retry` 的任务负责保持会话、下单或执行有界动作，入口异常必须
# 留给人工/受控恢复。哨兵不得再发 /Run，否则会把同一分钟的 schtasks 触发与哨兵
# 补跑叠成双跑，违反 configs/scheduled_tasks.toml 的合同。
_NO_AUTO_RERUN_TASKS = frozenset(
    {
        "mynautilustrader_intel_auction_pipeline",
        "mynautilustrader_intel_live",
        "mynautilustrader_intel_theme_radar",
        "mynautilustrader_ebb_pipeline",
        # 早盘分时点 (2026-12-17): TOML retry_kind=no_auto_retry —— 时点按墙钟绑定, 重跑无意义。
        "mynautilustrader_ebb_early_scan",
        "mynautilustrader_mc_launch",
        "mynautilustrader_paper_portfolio",
        "MyTrader-XtquantLive-Login",
        "MyTrader-XtquantLive-Session",
        "MyTrader-XtquantLive-Eod",
        # TOML runtime.retry_kind="no_auto_retry"（GOVERNANCE_NO_SOURCE 的实机常驻
        # 治理任务，2026-11-13 登记）：哨兵必须与 configs/scheduled_tasks.toml 同集，
        # 否则会把它漂移进自动 /Run（#10425 退役仓库编排链后任务本体仍保留在实机）。
        "MyTrader-E2E-WeeklyGate",
    }
)

# 分钟级任务: 名字 → (间隔分钟, 停滞阈值分钟)。LastRun 超过阈值未再跑 = 停滞。
_MINUTE_TASKS = {
    "mynautilustrader_intel_live": (1, 6),
    "mynautilustrader_intel_theme_radar": (1, 6),
    "mynautilustrader_mc_watchdog": (5, 20),
    # paper 泳道存活性 watchdog (2026-09-16): 与 mc_watchdog 同节拍 5 分钟。
    # 停滞阈值 20 分钟 = 连停 4 轮, 与 mc 侧同口径 (窗口内判死要快, 但单轮
    # 被机器资源挤掉不算故障)。
    "mynautilustrader_paper_watchdog": (5, 20),
    # 资金链路健康 watchdog (ED-A09, 2026-09-22): 每 5 分钟单次检测
    # (--once + state 增量基线); 停滞 20 分钟 = 连停 4 轮, 与 paper/mc/
    # stack watchdog 同口径。
    "mynautilustrader_fund_health_watchdog": (5, 20),
    "mynautilustrader_intel_watchdog": (30, 90),
    # 哨兵自身也入表: 停滞由心跳 watchdog 反盯 (sentinel.json age 0.2h),
    # 本行是 schtasks 层「哨兵任务没在跑」的第二道发现
    "mynautilustrader_task_sentinel": (5, 15),
    # M6 reconcile 默认关闭；启用后只检查 30 分钟槽位是否运行，绝不自动重跑。
}

# 仅在交易时段运行的分钟任务：窗口同时约束停滞告警和自动重跑。
# 当前冻结 release 没有窗口专属登记；保留空表以维持通用窗口判定接口。
_ACTIVE_WINDOWS: dict[str, tuple[str, str]] = {}

# 月度/季度批 (schtasks MONTHLY 语义): 权威源 = 注册器
# register_intel_scheduled_tasks.py 的 _MONTHLY_BATCHES (每月 1 日) /
# _QUARTERLY_BATCHES (1/4/7/10 月 2 日)。CIM 触发器对象对这两类只暴露基类属性
# (2026-09-11 实机探得 DaysOfWeek/DaysOfMonth/MonthsOfYear 全空), 「当日未运行」
# 便只能靠本表 —— 不登记会被掩码 0 当**日更**任务, 每月除 1 日外天天误报。
# 三池月批 (lt_review/lt_promote/mt_review/mt_core/ms_monthly_review) 2026-12-12 起、
# st/bc_monthly_review 2026-12-20 (J-11) 起改为周五触发 (批内锚定闸), 走周掩码判定,
# 不再登记于此; 本表暂空、判据保留。
_MONTHLY_TASKS: frozenset[str] = frozenset()
# lt_sector / lt_core 2026-12-12 起改周五触发 (批内「三大一小」锚定闸), 走周掩码; 本表暂空。
_QUARTERLY_TASKS: frozenset[str] = frozenset()
_MONTHLY_DAY = 1  # 注册器 /sc monthly /d 1
_QUARTERLY_DAY = 2  # 注册器 /sc monthly /m JAN,APR,JUL,OCT /d 2
_QUARTERLY_MONTHS = frozenset({1, 4, 7, 10})

# 非零退出码但属正常语义的覆盖表 (任务名 → 放行集合)。
# mc_watchdog 2 = 已告警并自愈动作 (return 2 if alerted else 0);
# intel_watchdog 1 = 有告警 (watchdog 自行接 l3_alert, 崩溃靠日志新鲜度判别);
# task_sentinel 1 = 有告警/有重跑 (崩溃靠 sentinel.json 心跳停滞判别);
# L3-DailyMasterGate 1 = 有失败记录的记录语义 (daily_master_gate 自身已
# 经 l3_alert 上报红项, 哨兵重复报 = 噪音; 哨兵对 C 类只补「未运行」发现)。
_OK_RESULT_OVERRIDES = {
    "mynautilustrader_mc_watchdog": {2},
    "mynautilustrader_intel_watchdog": {1},
    "mynautilustrader_task_sentinel": {1},
    # market_state (MSAS 日频批, 16:45): run_batch 尾统一 degraded→exit 1
    # (见 run_batch.main 末行), 影子期数据面本就在降级区间 → 属设计语义非故障;
    # 降级可见性由 intel_batch_watchdog 的批次态告警承担 (该批已登记),
    # 哨兵不重复报 (2026-09-11 首日实测退出码 1 刷屏)
    "mynautilustrader_intel_market_state": {1},
    # bc_validate 的任务级 rc=1 通用豁免已去除 (BC-07 残留 / C-12, 2026-12-03):
    # schtasks 层 rc=1 是歧义码 (缺包/崩溃也归一成 1), 改由 _DEGRADED_EVIDENCE_HEARTBEATS
    # 消费同业务日心跳终态, 只有本次运行留下的降级完成心跳才放行。
    # L3 日更轮: 1 = 有失败记录 (自身已 l3_alert, 不重报); 2 = ABORT 环境红主导
    # (机器过载/进程级退出码 → 非代码终审, 错峰重跑即可, daily_master_gate
    # 自身已留痕); 3 = 锁占用 (已有一轮在跑, 本轮退出 —— 错峰重发语义);
    # 6 = RESOURCE_SKIP (资源预检拒跑, 显式「错峰重发才是正解」)。三者皆脚本
    # 显式声明的**非代码故障**跳过形态, 哨兵再报 = 噪音 (同 exit 1 先例);
    # 4 (GIT_ERROR) / 5 (worktree 初始化失败) 是真故障, 仍须告警。
    #
    # ★ 0xC000013A (3221225786) = STATUS_CONTROL_C_EXIT: **裁决「视为真红」,
    #   不收进放行集** (2026-09-17 裁决项二)。取证与理由:
    #   - 语义: 进程被"控制台事件"终止 (Ctrl+C/Break 或宿主控制台关闭), 与
    #     正常退出 / 预算到点被 watcher kill 的码都不同, **码本身不能区分成因**;
    #   - 现场: 2026-09-16 18:00 那轮 rc=0xC000013A, 而两处 history.jsonl
    #     (主树 gate_junit/ 与 gate worktree) **都没有该轮记录** ⇒ 该轮被外杀、
    #     未产出任何台账; 同轮另有两处 `timeout_s`/`timed_out` 结构性超时
    #     (见 docs/进程与产物回收纪律_横向专项_SPEC_20260917.md §1.1.1
    #     「pytest-e2e-heavy 在结构上不可能跑完」);
    #   - 判断: 「5h 预算 (daily_master_gate.py --max-seconds 默认 18000) 顶破 /
    #     全量轮跑不完 / 轮次无台账」是**真实运维问题**, 不是可放行的环境噪声 ——
    #     放行等于把「全量兜底门禁每轮都跑不完」这件事静默掉;
    #   - 若成因是人工 Ctrl+C 误触, 代价是偶发一条告警 (可接受); 反之若放行,
    #     代价是结构性失效长期不可见 (不可接受)。故取保守侧。
    #   钉住: tests/test_batch_output_sentinel_20260917.py
    #   ::test_l3_control_c_exit_stays_red (断言它**不在**任何放行集)。
    "MyTrader-L3-DailyMasterGate": {1, 2, 3, 6},
    # 手动 L3 与日更同源 (同一 run_daily_master_gate.cmd): 1 = 有失败记录,
    # daily_master_gate 自身已 l3_alert 上报, 哨兵不重报; 2 (TIMEOUT/STALE/
    # 异常终止) 与 3/4/5 不在放行集 → 人工跑完异常退出会被哨兵发现
    "MyTrader-L3-Manual-Run": {1},
}

# 手动任务豁免集 (2026-08-27 审计补登记): 触发器为已过一次性边界 (NextRun 空)
# 的任务, DaysOfWeek 掩码 0 会被「当日未运行」误判为日更触发器而每天误报,
# 错过运行计数同样不可能再变化。只豁免调度类检查, 退出码检查保留 ——
# 人工运行异常终止正是手动任务的监控价值所在。
_MANUAL_ONLY = frozenset({"MyTrader-L3-Manual-Run"})

# 哨兵重跑上限与冷却 (A 类日上限 2 次, B 类 1 次; 冷却统一 10 分钟)
_RERUN_LIMITS = {"A": 2, "B": 1}
_RERUN_COOLDOWN_MIN = 10

# 同任务退出码告警最小间隔 (分钟): 分钟级任务每次失败运行换新 last_run,
# 退出码 forever 去重键随之换新, 无此闸会每 5 分钟一条刷屏 (2026-08-27 审计 F1);
# 窗口与其余告警类 2h 去重一致, 日更任务不受影响 (每次失败运行仍只报一条)
_EXIT_ALERT_MIN_INTERVAL_MIN = 120

# 状态文件裁剪窗 (天): _alerts 键随失败运行与告警文本累积, 过期即垃圾
# (见 _prune_state), 删除防 sentinel_state.json 无界增长 (审计 F1 第二半)
_STATE_PRUNE_DAYS = 7

# 当日未运行判定的宽限: 触发时刻 + 该分钟数之后仍未跑 → 告警
_NOT_RUN_GRACE_MIN = 60

# 任务持续运行判据: LastTaskResult == 267009 (SCHED_S_TASK_RUNNING)
_RESULT_RUNNING = 267009
_RESULT_NEVER_RUN = 267011

# 2147946720 (0x800710E0) = ERROR_REQUEST_REFUSED: MultipleInstances=IgnoreNew
# 策略下, 触发时刻已有同任务实例在跑 ⇒ **本次触发被调度器拒跑**, 被拒的
# HRESULT 写进 LastTaskResult。此时 State=Running 且上一实例仍在跑, 属**正常
# 语义非失败** (2026-09-05 首证: 六任务 17:34:30 同秒触发回报 0x800710E0,
# 与「17:32 已有实例在跑」一致; 2026-09-17 实测 12 条退出码告警里 7 条是它
# —— 5 分钟节拍的 watchdog/sentinel 每轮必撞, 噪音把真告警淹掉)。
# 判定收窄在 ``exit_code_defect``: **只有 State=Running 才放行** ——
# 「被拒跑 + 当前没人跑」是真灾难 (静默断档), 必须报。
_RESULT_REFUSED = 2147946720

# ---------------------------------------------------------------------------
# rc=1 的「降级完成」放行集 (2026-09-17 裁决项一)
# ---------------------------------------------------------------------------
# 案由: run_batch.py 的退出码契约是 **0=ok / 1=源降级但完成 / 2=致命**
# (my_trader_pkg/intel/run_batch.py:19-20 原文, :4474-4476 实现)。故对以
# `run_batch.py --batch X` 为入口的任务, **rc=1 按契约就是降级完成, 不是失败** ——
# 报成「退出码失败」会让值守去追一批声明过的降级 (2026-09-17 实测: 12 条退出码
# 告警里 7 条是这个, 加上 rc=1 全族则 11 条里 6 条)。
#
# 但**不能**笼统地把「run_batch 族」塞进 _OK_RESULT_OVERRIDES, 两条实证理由:
# 1. **schtasks 层的 rc 在本仓是歧义码**: 注册器把 bat 的判定写成
#    `if not "%errorlevel%"=="0"` (scripts/register_intel_scheduled_tasks.py:216),
#    **任何非零都被归一为 1** ⇒ rc=1 既可能是「降级完成」也可能是「python 崩溃」。
#    2026-09-17 实证反例: `afterclose` 与 `ms_scan` 当日 rc=1, 而心跳 date 停在
#    09-16 (崩在写心跳之前) —— 一律放行即把「当日未运行」静默掉。
# 2. **降级/失败已由 intel_batch_watchdog 的心跳通道更精确地覆盖**
#    (ok=false→批次失败 / degraded=true→批次降级 / date≠今日→当日未运行 /
#    age 超限→心跳停滞)。「一现象一通道」: 降级归心跳通道, 退出码通道只报
#    心跳通道之外的东西。
#
# ⇒ 放行条件 = 该任务是 run_batch 入口 **且** 其批次已被 intel_batch_watchdog
#   的**终态检查**覆盖 (`in_terminal_state_scope`)。
#   「终态覆盖」是放行的**前提而非附带**: 覆盖不到 ⟹ 放行即失明 (09-10
#   st/ms「degraded 零告警」正是这么被列为缺陷的)。故本集合**必须**是
#   「run_batch 契约面 ∩ 终态覆盖面」, 由测试钉子双向对账
#   (tests/test_batch_output_sentinel_20260917.py::test_degraded_release_parity),
#   任一侧漂移即红。
#
# 显式列举 (与 _TIER_A 同款: 显式 + 钉子对账, 不在运行期导入重型 run_batch)。
# 派生口径 (钉子里逐字执行):
#   scheduled_tasks.toml 的 entry `→ intel_tasks/intel_<batch>.bat` 取 <batch>
#   ∩ run_batch.py 的 _BATCHES (AST 取字面量)
#   ∩ intel_batch_watchdog.in_terminal_state_scope(<batch>)
_DEGRADED_COMPLETED_TASKS = frozenset(
    {
        # 长线 lt
        "mynautilustrader_intel_lt_scan",
        "mynautilustrader_intel_lt_sector",
        "mynautilustrader_intel_lt_review",
        "mynautilustrader_intel_lt_core",
        "mynautilustrader_intel_lt_validate",
        "mynautilustrader_intel_lt_promote",
        # 中线 mt
        "mynautilustrader_intel_mt_scan",
        "mynautilustrader_intel_mt_catalyst",
        "mynautilustrader_intel_mt_review",
        "mynautilustrader_intel_mt_core",
        "mynautilustrader_intel_mt_validate",
        # 短线 st
        "mynautilustrader_intel_st_scan",
        "mynautilustrader_intel_st_review",
        "mynautilustrader_intel_st_core",
        "mynautilustrader_intel_st_validate",
        "mynautilustrader_intel_st_monthly_review",
        # 中短线 ms
        "mynautilustrader_intel_ms_scan",
        "mynautilustrader_intel_ms_trend",
        "mynautilustrader_intel_ms_review",
        "mynautilustrader_intel_ms_validate",
        "mynautilustrader_intel_ms_monthly_review",
        # 爱在冰川 bc (bc_scan_retry 与主批同 bat 同心跳键)
        "mynautilustrader_intel_bc_scan",
        "mynautilustrader_intel_bc_scan_retry",
        # 放行另需本次运行的降级完成心跳 (见 _DEGRADED_EVIDENCE_HEARTBEATS)
        "mynautilustrader_intel_bc_validate",
        "mynautilustrader_intel_bc_review",
        "mynautilustrader_intel_bc_monthly_review",
        # 深度研究观察批 (主/晚双触发点共用 bc_research 心跳键)
        "mynautilustrader_intel_bc_research",
        "mynautilustrader_intel_bc_research_retry",
        "mynautilustrader_intel_bc_research_late",
        # 打板 lu (SPEC 20261218 P1 初筛日批)
        "mynautilustrader_intel_lu_scan",
        # 非前缀族但已在终态覆盖面内 (market_data_sync_retry 与主批同 bat)
        "mynautilustrader_intel_market_data_sync",
        "mynautilustrader_intel_market_data_sync_retry",
        "mynautilustrader_intel_pool_series",
        "mynautilustrader_intel_thermometer",
        # 2026-09-29 补登 (终态面同步扩 universe/reconcile, 见
        # intel_batch_watchdog._TERMINAL_STATE_BATCHES 同日注释): 覆盖到位 ⇒
        # rc=1「源降级但完成」不再由退出码通道重复报, 由心跳终态通道报.
        "mynautilustrader_intel_universe",
        "mynautilustrader_intel_reconcile",
        # 2026-09-29 补登 (P1-5 上游就绪闸的可见性闭环): intensity 同日新增
        # 「当日 THS 板块行就绪」前置闸并 fail-closed (ok=false/blocked), 其终态面
        # 已由 intel_batch_watchdog._TERMINAL_STATE_BATCHES 收编 ⇒ 按双向对账纪律
        # 在此同步放行, 免退出码通道与心跳终态通道重复报同一事件。
        "mynautilustrader_intel_intensity",
        # 盘前池刷新 (PR-2, 2026-12-09): 终态面已由 intel_batch_watchdog._TERMINAL_STATE_BATCHES
        # 收编 ⇒ 按双向对账纪律在此同步放行（rc=1 降级完成由心跳终态通道报，不重复报退出码）。
        "mynautilustrader_intel_preopen_pool_refresh",
    }
)

# 同族但**暂不放行**的批 (rc=1 仍报): 终态覆盖缺口。此处只**点名当日实况命中的
# 样本** (2026-09-17 的 rc=1 里 afterclose 属此列; intensity 已于 2026-09-29 补齐、
# 移出本点名), 作为台账锚点;
# **完整补缺清单不在此硬编码** —— 由钉子从
# 「TOML entry ∩ run_batch._BATCHES − 终态覆盖面」现场派生并打印
# (见 tests/...::test_degraded_release_parity 的断言消息), 免两份清单漂移。
# 补齐动作 = 把该批加入 intel_batch_watchdog 的 _TERMINAL_STATE_BATCHES
# (需先确认其 degraded 语义不会刷屏, 属裁决项)。
_DEGRADED_COMPLETED_PENDING_SAMPLES = frozenset(
    {
        "mynautilustrader_intel_afterclose",
        # mynautilustrader_intel_intensity 已于 2026-09-29 补齐终态覆盖并移入
        # _DEGRADED_COMPLETED_TASKS —— 本集合与放行集互斥, 双向对账钉子
        # tests/test_batch_output_sentinel_20260917.py::test_degraded_pending_samples_are_real_gaps
        # 会在「已覆盖却仍留在本点名」时报红 (本批实测正是如此)。
    }
)

# 挂死判定上限 (分钟): State=Running 且 LastRun 距今超上限 = 疑似挂死
# (形态与实证见模块 docstring)。上限取各任务正常时长的宽松倍数, 未列出的
# 走 _HANG_DEFAULT_MAX_RUN_MIN。
_HANG_DEFAULT_MAX_RUN_MIN = 120
_HANG_MAX_RUN_MIN = {
    "mynautilustrader_intel_live": 10,  # 1 分钟循环, 正常秒级
    "mynautilustrader_intel_theme_radar": 10,  # 1 分钟循环, 正常秒级
    "mynautilustrader_task_sentinel": 15,  # 5 分钟一轮 (自身豁免自动收尸)
    "mynautilustrader_mc_watchdog": 30,  # 5 分钟一轮
    # MC 池链 (2026-09-25 登记): 正常 2~3.5min 跑完 (09-23/09-24 池链阶段日志),
    # 但 2026-09-24 挂死实例持续约 71min 而哨兵**零「疑似挂死」告警** —— 未登记
    # ⇒ 走 120min 默认线, 远高于真实时长 ⇒ 结构性失明 (当日只报了下游 launcher
    # 的退出码)。登记 30min = 正常 ~3min 的 10x 余量; 实测最慢一次 24.5min
    # (09-24 11:14 冷盘+IO 拥塞下的补跑, 11:14:08→11:38:36 三级池落盘 rc=0)
    # 仍在阈内 ⇒ 不误伤。⚠ 该值同时是「只回收不重跑」的触发线, 与
    # _RECOVER_ONLY_TASKS 由 tests/test_mc_hang_threshold_20260925.py 双向对账。
    "mynautilustrader_mc_pipeline": 30,
    "mynautilustrader_ebb_minute_loop": 30,  # 链段短命 (B 类, 只告警)
    # 早盘分时点: 09:29 起常驻到 09:33 末时点后退出, 正常约 5min; 15min = 3x 余量。
    "mynautilustrader_ebb_early_scan": 15,
    "mynautilustrader_intel_watchdog": 45,  # 30 分钟一轮
    "mynautilustrader_intel_afterclose": 90,  # LLM 开启实测 ~20min
    # 互动易全量 (2026-09-15): 全市场逐股拉取实测 ~3.7h (172 批 × 中位 24s,
    # 2026-09-15 日志实证), 却因未登记走 120min 默认线 ⇒ 连续 8 个交易日
    # (09-08~09-15) 被判定挂死收尸, **零完成行、心跳停 09-07**。阈值须覆盖
    # 真实时长 (留 2x 余量); 同期已加逐批进度心跳 (run_batch._irm_full_progress),
    # 故「长跑」与「真挂死」由推进是否停滞区分, 不再靠砍时长。
    "mynautilustrader_intel_irm_full": 480,
    # 池序列重建 (2026-09-17 补登记): 批内 subprocess 预算为 47.5min
    # (run_batch._POOL_SERIES_TIMEOUT_S = 2850s, 当日由 1800s 重设而来), 此前
    # 未登记走 120min 默认线 ⇒ 阈值与真实预算脱钩。登记值 = 批内预算 + 收尸余量
    # (留 7.5min 让批的 TimeoutExpired 分支先行返回并留下可归因的 message,
    # 再触发收尸)。**不变式**: 挂死线 > 批内预算 (否则超时前就被收尸, 丢归因),
    # 由 tests/test_pool_series_batch_20260827.py 的
    # test_hang_limit_stays_above_subprocess_budget 钉死, 改任一侧须同步。
    "mynautilustrader_intel_pool_series": 55,
    "MyTrader-L3-DailyMasterGate": 390,  # max-seconds 18000s (5h) + 缓冲
    "MyTrader-Slow-WeeklyGate": 600,  # 周全量轮, 阈值放宽 (C 类只告警)
    # 变异周门禁：正式单轮预算 + 宿主收口余量。
    "MyTrader-Mutmut-WeeklyGate": 900,
}


def _task_hang_limit_min(name: str) -> int | None:
    if name != "mynautilustrader_intel_market_state":
        return _HANG_MAX_RUN_MIN.get(name, _HANG_DEFAULT_MAX_RUN_MIN)
    from scripts.register_common import load_task_manifest

    try:
        runtime = load_task_manifest()["tasks"][name]["runtime"]
        timeout, grace = runtime["timeout_s"], runtime.get("grace_s", 0)
        if not math.isfinite(timeout) or not math.isfinite(grace) or timeout <= 0 or grace < 0:
            return None
        return math.ceil((timeout + grace) / 60)
    except (OSError, KeyError, TypeError, ValueError, OverflowError):
        return None


# 挂死收尸日上限: 每任务每日最多 1 次 —— 收尸后再挂说明批本身有系统性
# 故障, 反复杀跑无意义, 超限只告警由人裁决
_HANG_RECOVER_DAILY_LIMIT = 1

# 「只回收、不重跑」通道 (2026-09-25 MC P1 裁决): 任务名 → 孤儿进程命令行必须
# 命中的**模块标记**。白名单成员即便非 A 档也允许收尸, 但**绝不自动重跑**。
#
# 案由 (2026-09-24 实证): mc_pipeline (09:20 `pool_chain chain`) 启动后静默中止,
# 挂死实例持续 ~71min —— 哨兵当日**只报了下游 launcher 的退出码**, 从未出现
# 「疑似挂死」(阈值未登记, 见 _HANG_MAX_RUN_MIN)。而登记阈值后仅靠告警不够:
# 挂死实例会 ① 持有 xtdata 连接与池链状态; ② 在 MultipleInstances=IgnoreNew 下
# **静默挡掉** /Run 重跑; ③ 使 watchdog 的 T-04 有界补跑
# (_run_pool_chain, 直接 subprocess 绕过 IgnoreNew, _POOL_RERUN_MAX_PER_DAY=3 +
# 20min 冷却) 与它**同链双跑**。⇒ 必须允许回收。
#
# 但**不重跑** (与 A 档的关键差异), 两条独立理由:
# 1. 补跑已被 momentum_confirm/watchdog 的 T-04 **独占** —— 哨兵再 /Run 一次
#    就是同链双跑; 「一现象一通道」与降级可见性归心跳通道同款分工。
# 2. 09:20 起 30min 后早已过 09:28 拉起窗 —— 当日交易窗口已失, 补跑对当日交易
#    无意义; 而**回收本身几乎无代价** (窗口已失, 杀了也不亏), 这正是不必为
#    误判提心吊胆的原因。
#
# 匹配面必须按**模块路径**而非既有 `--batch <slug>`: pipeline 的入口是
# `pythonw -X faulthandler -m my_trader_pkg.intel.momentum_confirm.pool_chain chain`
# (register_momentum_confirm_tasks._BATS["pipeline"]), **不含** `run_batch` /
# `--batch` ⇒ 既有 _orphan_kill_ps_command 对它恒 0 命中 (孤儿永不补杀)。
#
# 不变式 (由 tests/test_mc_hang_threshold_20260925.py 钉死): 本表每个键都必须是
# _HANG_MAX_RUN_MIN 的键 (否则「允许回收」但「判不出挂死」= 死配置) 且必须是
# _TIER_B 成员 (防止把 A 档塞进来造成两条通道语义重叠)。
_RECOVER_ONLY_TASKS: dict[str, str] = {
    "mynautilustrader_mc_pipeline": "intel.momentum_confirm.pool_chain",
}

# 哨兵自身绝不自动收尸 (杀自己 = 中断本轮检查; 停滞由 sentinel.json 心跳
# 被 intel_batch_watchdog 反盯发现)
_SELF_TASK = "mynautilustrader_task_sentinel"

# intel watchdog 日志新鲜度阈值 (分钟): 超过 = 崩溃形态 (exit 1 但日志停更)
_WATCHDOG_LOG_STALE_MIN = 90


def _project_windows_bindings(tasks: list[dict], names: dict[str, str]) -> list[dict]:
    if not names:
        return tasks
    from my_trader_pkg.common.project_schedule_rpc import windows_task_name_key

    by_physical = {windows_task_name_key(name): task for task, name in names.items()}
    old_names = {windows_task_name_key(task) for task in names}
    projected = []
    found = set()
    for task in tasks:
        name = task["name"]
        key = windows_task_name_key(name)
        if key in by_physical:
            logical = by_physical[key]
            found.add(logical)
            projected.append({**task, "name": logical, "physical_task_name": name})
        elif key not in old_names:
            projected.append(task)
    projected.extend(
        {"name": logical, "physical_task_name": names[logical], "binding_missing": True}
        for logical in sorted(names.keys() - found)
    )
    return projected


def _fetch_tasks() -> list[dict]:
    """读全部任务状态 (schtasks 经 PowerShell, 单次调用).

    返回 [{"name", "state", "last_run", "result", "missed", "trigger_hhmm",
    "trigger_days"}]。last_run 为 ISO 串或 "" (从未运行); trigger_hhmm 取
    首个时间触发的 HH:MM; trigger_days 为周位掩码 (62=工作日, 32=周五,
    1=周日, 0=一次性/无)。

    失败原因写入模块级 ``_LAST_FETCH_ERROR`` (早退告警的原因摘要; 成功即清空)
    —— 返回 ``[]`` 的三种形态 (调用失败/超时/输出空) 靠它区分。

    注册收据单独记在 ``_LAST_RECEIPT_ERROR`` (审计 #10883 F4): 收据不可读
    (PermissionError 等) **不再**把整张任务表清空 —— 已解析的 schtasks 快照原样
    返回继续判定, 失败原因交给 main 的心跳/独立去重键告警; 此时任务带
    ``registration_unknown`` 标记, 禁走原生 ``/Run`` 回退 (登记身份未知)。
    """
    global _LAST_FETCH_ERROR, _LAST_RECEIPT_ERROR
    _LAST_RECEIPT_ERROR = ""  # 每轮重置: 收据未读到就失败时不得串上一轮原因
    ps = (
        "Get-ScheduledTask | Where-Object { $_.TaskName -like 'mynautilustrader*' "
        "-or $_.TaskName -like 'MyTrader*' } | ForEach-Object { "
        "$i = $_ | Get-ScheduledTaskInfo; "
        "$t = $_.Triggers | Where-Object { $_.StartBoundary } | Select-Object -First 1; "
        "$a = @($_.Actions); "
        "[PSCustomObject]@{ "
        "Name = $_.TaskName; "
        "State = [string]$_.State; "
        "Enabled = $_.Settings.Enabled; "
        "LastRun = if ($i.LastRunTime.Year -gt 2000) { $i.LastRunTime.ToString('o') } else { '' }; "
        "Result = $i.LastTaskResult; "
        "Missed = $i.NumberOfMissedRuns; "
        "ActionPath = if ($a.Count -eq 1 -and $a[0].Execute) { [string]$a[0].Execute } else { '' }; "
        "ActionArguments = if ($a.Count -eq 1 -and $a[0].Execute) { [string]$a[0].Arguments } else { '' }; "
        "TrigHHMM = if ($t) { ([DateTime]$t.StartBoundary).ToString('HH:mm') } else { '' }; "
        "TrigDays = if ($t -and $t.DaysOfWeek) { [int]$t.DaysOfWeek } else { 0 } "
        "} } | ConvertTo-Json -Compress"
    )
    try:
        out = subprocess.run(  # nosec B607 —— powershell/schtasks 为 Windows 系统命令, 查询路径固定
            ["powershell", "-NoProfile", "-Command", ps],
            capture_output=True,
            timeout=90,
            check=False,
            creationflags=_NO_WINDOW,
        )
        raw = out.stdout.decode("utf-8", errors="replace").strip()
        if not raw:
            _LAST_FETCH_ERROR = f"schtasks/powershell 查询返回空输出 (rc={out.returncode})"
            return []
        parsed = json.loads(raw)
        if isinstance(parsed, dict):  # 单任务时 ConvertTo-Json 退化为对象
            parsed = [parsed]
        _LAST_FETCH_ERROR = ""  # 查询成功: 清掉上一轮原因, 免告警正文带陈旧信息
        # PowerShell 输出 PascalCase 键 → 归一到 _classify 消费口径
        _KEY_MAP = {
            "name": "name",
            "state": "state",
            "enabled": "enabled",
            "lastrun": "last_run",
            "result": "result",
            "missed": "missed",
            "trighhmm": "trigger_hhmm",
            "trigdays": "trigger_days",
            "actionpath": "action_path",
            "actionarguments": "action_arguments",
        }
        tasks = [
            {_KEY_MAP.get(str(k).lower(), str(k).lower()): v for k, v in t.items()} for t in parsed
        ]
        from my_trader_pkg.common.project_schedule_rpc import windows_task_name_key
        from scripts.project_scheduler import RECEIPT_NAME, registered_windows_names
        from scripts.register_common import load_task_manifest, log_root

        manifest = load_task_manifest()["tasks"]
        try:
            receipt = json.loads((log_root() / RECEIPT_NAME).read_text(encoding="utf-8"))
        except FileNotFoundError:
            receipt = {}  # 未登记 (旧语义: 空收据, 等价「没有已登记任务」)
        except OSError as exc:
            # 审计 #10883 F4: 收据读不动 (PermissionError/账本目录拒绝访问等)
            # 不得静默降级成「零任务」—— 留空收据但**保留已解析的 schtasks 快照**,
            # 原因结构化带出 (main 心跳 + 独立去重键告警)。ValueError (坏 JSON)
            # 仍走外层原分类, 不在此吞掉, 保持 fetch_bad_json 口径。
            _LAST_RECEIPT_ERROR = f"{type(exc).__name__}: {exc}"
            receipt = {}
        tasks = _project_windows_bindings(tasks, registered_windows_names(receipt))
        registered = {windows_task_name_key(name) for name in receipt.get("tasks", ())}
        for task in tasks:
            if windows_task_name_key(task["name"]) in registered:
                task["project_registered"] = True
            elif _LAST_RECEIPT_ERROR:
                # 收据不可读 ⇒ 登记身份未知: 禁止退回原生 /Run (见 _rerun_with_policy)
                task["registration_unknown"] = True
        days = {
            day: 1 << ((i + 1) % 7)
            for i, day in enumerate(("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"))
        }
        for task in tasks:
            if task.get("last_run"):
                task["last_run"] = _project_as_cn(
                    datetime.fromisoformat(task["last_run"])
                ).isoformat()
            spec = manifest.get(task["name"])
            if spec is None:
                continue
            # 业务排程从北京时间清单读取，动作任务不再携带 OS 日历触发器。
            task["trigger_hhmm"] = spec.get("at", "")
            task["trigger_days"] = sum(
                days[day] for day in spec.get("days", "").split(",") if day in days
            )
            # LM-N10：声明了同周最后交易日回退的周任务，其「当日应跑」不得
            # 只看固定声明日掩码，否则休市周五会误报未运行并允许假日重跑。
            task["weekly_fallback"] = spec.get("weekly_fallback")
            task["weekly_days"] = spec.get("days", "")
            task["enabled"] = task.get("enabled", True) and spec.get("enabled", True)
            # SCH-06：区分「配置意图禁用」与「配置要求启用但物理任务被禁用」。
            task["config_disabled"] = not spec.get("enabled", True)
        return tasks
    except (OSError, subprocess.TimeoutExpired, ValueError) as exc:
        _LAST_FETCH_ERROR = f"{type(exc).__name__}: {exc}"
        return []


def _task_table() -> dict[str, dict]:
    """任务名 → 分级元数据 (哨兵唯一权威表; 与 scheduled_tasks.toml 双向对账,
    漂移由 test_scheduled_tasks_consistency_20260827 钉子拦, 计数不在此
    重复维护防再漂移 —— 原硬编码计数曾落后实态 9 任务)."""
    table: dict[str, dict] = {}
    for name in _TIER_A | _TIER_B | _TIER_C:
        table[name] = {"tier": "A" if name in _TIER_A else "B" if name in _TIER_B else "C"}
        if name in _MINUTE_TASKS:
            interval, stale = _MINUTE_TASKS[name]
            table[name]["minute"] = {"interval": interval, "stale_min": stale}
        if name in _ACTIVE_WINDOWS:
            start, end = _ACTIVE_WINDOWS[name]
            table[name]["active_window"] = {"start": start, "end": end}
    for name, metadata in _SENTINEL_ONLY_TASKS.items():
        table[name] = dict(metadata)
    return table


def _load_state() -> dict:
    try:
        return json.loads(_STATE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def _save_state(state: dict) -> None:
    _STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    _STATE_FILE.write_text(
        json.dumps(state, ensure_ascii=False, indent=1, allow_nan=False), encoding="utf-8"
    )


def _watchdog_log_stale_min() -> float:
    """intel_batch_watchdog 日志最后写入距今分钟数 (无文件按 +inf)."""
    p = runtime_log_dir(root=_ROOT) / "intel_watchdog.log"
    try:
        return (time.time() - p.stat().st_mtime) / 60.0
    except OSError:
        return float("inf")


# intel watchdog 空窗独立告警线 (分钟): 其日志/心跳由 watchdog 自己写, 它静默时
# 自报通道一并失声; 此处由哨兵 (独立 schtasks 驱动) 凭 Windows 任务最后运行时刻
# 判定, 比 _MINUTE_TASKS 的通用 90 分钟停滞线更早 (30 分钟一轮, 容 1 轮抖动)。
_WATCHDOG_GAP_ALARM_MIN = 45
_WATCHDOG_GAP_MARK = "看门狗静默"
_WATCHDOG_TASK = "mynautilustrader_intel_watchdog"


def watchdog_gap_alert(task: dict, now: datetime) -> str | None:
    """watchdog 距上次运行超 45 分钟 -> 告警文本; 在节拍内 -> None.

    运行证据缺失 (last_run 为空/不可解析) 按故障报, 不当作健康 (fail-closed)。
    """
    name = task["name"]
    raw = task.get("last_run")
    if not raw:
        return f"{name} {_WATCHDOG_GAP_MARK}: 无最后运行时刻证据, 无法确认看门狗在运行"
    try:
        last = _project_as_cn(datetime.fromisoformat(str(raw)))
    except ValueError:
        return f"{name} {_WATCHDOG_GAP_MARK}: 最后运行时刻不可解析 ({raw!r}), 无法确认看门狗在运行"
    age_min = (_project_as_cn(now) - last).total_seconds() / 60.0
    if age_min > _WATCHDOG_GAP_ALARM_MIN:
        return (
            f"{name} {_WATCHDOG_GAP_MARK}: 距上次运行已 {age_min:.0f} 分钟 "
            f"(> {_WATCHDOG_GAP_ALARM_MIN} 分钟, 上次 {last:%m-%d %H:%M}); "
            "看门狗自报通道同时失声, 须查调度派发"
        )
    return None


# ---------------------------------------------------------------------------
# 判定层 (纯函数, 供单测)
# ---------------------------------------------------------------------------


# 降级完成告警文本的标记串: `_classify` 产出它, `check_and_repair` 据此
# **跳过通知但保留重跑触发** (两处必须同源, 故提为常量; 漂移由钉子拦)。
_DEGRADED_ALERT_MARK = "源降级完成"

# 降级放行须有本次运行终态证据的任务 → 心跳键 (C-12 / BC-07 残留, 2026-12-03)。
# rc=1 只在同业务日心跳写于本次运行之后且 ok=true、degraded=true (rc 字段=1) 时放行,
# 与 #11650 账本「降级完成」档同口径 (rc=1 必须带 degraded 标记); 缺包/失败
# (ok=false / rc=2 被 bat 归一成 1) 与旧日心跳一律按退出码异常报。
_DEGRADED_EVIDENCE_HEARTBEATS = {"mynautilustrader_intel_bc_validate": "bc_validate"}


def _degraded_evidence_gap(task: dict) -> str | None:
    """None = 有本次运行的降级完成证据 (或该任务无需证据); 否则返回缺口说明。"""
    key = _DEGRADED_EVIDENCE_HEARTBEATS.get(str(task.get("name") or ""))
    if key is None:
        return None
    try:
        hb = json.loads((_HB_DIR / f"{key}.json").read_text(encoding="utf-8"))
        if not isinstance(hb, dict):
            raise TypeError("心跳不是 JSON 对象")
        run_at = _project_as_cn(datetime.fromisoformat(str(task.get("last_run") or "")))
        hb_at = _project_as_cn(datetime.fromisoformat(str(hb.get("ts") or "")))
    except (OSError, ValueError, TypeError) as exc:
        return f"缺本次运行终态证据 ({type(exc).__name__}: {exc})"
    if str(hb.get("date") or "") != run_at.date().isoformat() or hb_at < run_at:
        return f"心跳非本次运行 (业务日 {hb.get('date')}, 写于 {str(hb.get('ts'))[:16]})"
    if hb.get("ok") is not True or hb.get("degraded") is not True or hb.get("rc", 1) != 1:
        return (
            f"心跳终态非降级完成 (ok={hb.get('ok')}, degraded={hb.get('degraded')}, "
            f"rc={hb.get('rc')}, {str(hb.get('message') or '')[:80]})"
        )
    return None


def degraded_completed(task: dict) -> bool:
    """rc=1 且属「降级完成」放行集 = run_batch 契约里的「源降级但完成」。

    语义区分 (供产出哨兵落 INFO 档, 不丢信息):
    - ``True``  ⟹ 降级现象**已由** intel_batch_watchdog 的 degraded/ok 终态通道报,
                   本通道不再重复报失败;
    - ``False`` ⟹ 走 ``exit_code_defect`` 常规判定 (真失败/歧义码照报)。
    """
    if str(task.get("name") or "") not in _DEGRADED_COMPLETED_TASKS:
        return False
    try:
        if int(task.get("result") or 0) != 1:
            return False
    except (TypeError, ValueError):
        return False
    return _degraded_evidence_gap(task) is None


def exit_code_defect(task: dict) -> str | None:
    """退出码异常判定 —— **语义唯一权威** (返回告警文本, None = 正常)。

    2026-09-17 从 ``_classify`` 抽出的单源函数: 产出哨兵
    (``batch_output_sentinel``) 也要消费同一份判据, 抽函数防「同语义、双实现」
    (规则库 authority_sources 禁令)。新增放行语义一律改本函数, 消费方无需知悉。
    """
    name = str(task.get("name") or "")
    try:
        result = int(task.get("result") or 0)
    except (TypeError, ValueError):
        return None
    if result in (0, _RESULT_RUNNING, _RESULT_NEVER_RUN):
        return None
    if result in _OK_RESULT_OVERRIDES.get(name, set()):
        return None
    # 被拒跑 (IgnoreNew) 且当前确有实例在跑 = 正常; 被拒跑且没人跑 = 真异常,
    # 落到下面的通用分支报出来 (见 _RESULT_REFUSED 常量注释)
    if result == _RESULT_REFUSED and str(task.get("state") or "") == "Running":
        return None
    # run_batch 契约的「1=源降级但完成」: 降级可见性归心跳通道 (见
    # _DEGRADED_COMPLETED_TASKS 注释), 退出码通道不重复报失败
    if degraded_completed(task):
        return None
    # ``str(...)`` 归一: 任务快照字段类型来自 schtasks JSON（mypy 下为 ``Any | None``），
    # 直接切片会被判 ``[index]``（"Any | None" 不可索引）；非字符串读值也一并挡住。
    raw_run = task.get("last_run")
    run_at = str(raw_run)[:16] if raw_run else "?"
    gap = (
        _degraded_evidence_gap(task) if name in _DEGRADED_COMPLETED_TASKS and result == 1 else None
    )
    return f"{name} 退出码 {result} (0x{result & 0xFFFFFFFF:08X}, 运行 {run_at})" + (
        f"; {gap}" if gap else ""
    )


def _classify(task: dict, now: datetime) -> list[str]:
    """对单个任务产出告警文本列表 (空 = 健康)."""
    now = _project_as_cn(now)
    name, tier = task["name"], task["tier"]
    alerts: list[str] = []

    # 1. 退出码: 语义与放行表见 exit_code_defect (单源; 产出哨兵复用同一份)
    defect = exit_code_defect(task)
    if defect:
        alerts.append(defect)
    elif degraded_completed(task):
        # run_batch 契约「1=源降级但完成」: **不是失败**, 但**必须留一条可识别文本** ——
        # 自动重跑分支挂在下面的 ``for text in task_alerts`` 循环里, 若这里返回空列表,
        # 放行 rc=1 会**顺手把 A/B 档的自动重跑一起砍掉** (2026-09-17 实测:
        # test_monitor_rerun_window_20260914 两条立刻红)。故本条只做两件事:
        #   ① 作为**重跑触发**参与循环 (降级正是重跑要救的形态);
        #   ② 通知层按「源降级完成」标记跳过 (check_and_repair), 降级可见性归
        #      intel_batch_watchdog 的心跳通道 —— 一现象一通道。
        alerts.append(
            f"{name} {_DEGRADED_ALERT_MARK} (退出码 1, 按 run_batch 契约 "
            "0=ok/1=降级/2=致命; 降级可见性归心跳通道)"
        )

    # 2. 错过运行 (Task Scheduler 计数); 手动任务 (死触发器) 豁免
    if name not in _MANUAL_ONLY and int(task.get("missed") or 0) > 0:
        alerts.append(f"{name} 错过运行 {task['missed']} 次")

    # 3. 分钟级任务停滞
    if tier.get("minute"):
        m = tier["minute"]
        lr = task.get("last_run")
        if lr and _active_window_open(task, now):
            last = _project_as_cn(datetime.fromisoformat(lr))
            age_min = (now - last).total_seconds() / 60.0
            if age_min > m["stale_min"]:
                alerts.append(f"{name} 停滞 {age_min / 60:.1f}h (间隔 {m['interval']}min)")

    # 4. 当日未运行 (日更/周更任务): 今天在触发日掩码内 + 触发时刻+宽限已过
    #    + 今天尚未跑过 → 未运行。分钟级任务不适用 (由停滞检测覆盖)。
    #    手动任务 (死一次性触发器, 掩码 0) 豁免 —— 没有「今日应跑」的语义。
    #    Windows DaysOfWeek 掩码: Sunday=1, Monday=2, ... Saturday=64,
    #    即 bit = (weekday+1) % 7 (Python Sunday=6 → 位 0); 掩码 0 = 日更
    #    触发器 (无星期约束, 如 L3 DailyMasterGate) → 每天检查。
    #    月度/季度批 (掩码同样为 0) 走 _MONTHLY_TASKS/_QUARTERLY_TASKS 显式
    #    登记: 只在注册日 (每月 1 日 / 季首月 2 日) 检查, 其余日子不算「应跑」。
    if name not in _MANUAL_ONLY and not tier.get("minute") and task.get("trigger_hhmm"):
        days = int(task.get("trigger_days") or 0)
        if name in _QUARTERLY_TASKS:
            is_today = now.day == _QUARTERLY_DAY and now.month in _QUARTERLY_MONTHS
        elif name in _MONTHLY_TASKS:
            is_today = now.day == _MONTHLY_DAY
        else:
            fallback = task.get("weekly_fallback")
            if fallback == "last_trading_day" and task.get("weekly_days"):
                is_today = weekly_fallback_due(str(task["weekly_days"]), now.date())
            else:
                is_today = days == 0 or bool(days & (1 << ((now.weekday() + 1) % 7)))
        if is_today and f"{now.hour:02d}:{now.minute:02d}" >= _hhmm_add(
            task["trigger_hhmm"], _NOT_RUN_GRACE_MIN
        ):
            lr = task.get("last_run")
            # ``str(lr)`` 归一（同 ``exit_code_defect`` 的 ``run_at``）：``lr`` 在
            # schtasks JSON 下是 ``Any | None``，直喂 ``fromisoformat`` 报 ``[arg-type]``。
            ran_today = (
                bool(lr) and _project_as_cn(datetime.fromisoformat(str(lr))).date() == now.date()
            )
            if not ran_today:
                alerts.append(f"{name} 当日未运行 (触发 {task['trigger_hhmm']})")

    # 5. intel watchdog 专属: 日志停更 = 崩溃形态 (exit 1 与「有告警」同码,
    #    只能靠日志新鲜度判别 08-27 实证)
    if (
        name == "mynautilustrader_intel_watchdog"
        and _watchdog_log_stale_min() > _WATCHDOG_LOG_STALE_MIN
    ):
        alerts.append("mynautilustrader_intel_watchdog 日志停更 (崩溃形态, 探停滞链失明)")

    # 5b. watchdog 空窗独立告警 (E-11): 自报通道随其静默失声, 由哨兵独立判定
    if name == _WATCHDOG_TASK:
        gap = watchdog_gap_alert(task, now)
        if gap:
            alerts.append(gap)

    # 6. 持续运行超时 = 疑似挂死 (2026-09-07 实证): State=Running 且 LastRun
    #    距今超该任务上限。挂死时心跳为上一实例所写仍在龄内, 上述 1-5 全探不到;
    #    IgnoreNew 下挂死实例还会静默挡掉后续触发与 /Run 重跑。Running 态
    #    LastRunTime 即当前实例启动时刻, 年内未跑过 (last_run 空) 不判。
    if task.get("state") == "Running" and task.get("last_run"):
        try:
            run_age_min = (
                now - _project_as_cn(datetime.fromisoformat(task["last_run"]))
            ).total_seconds() / 60.0
        except ValueError:
            run_age_min = 0.0
        hang_limit = _task_hang_limit_min(name)
        if hang_limit is None:
            alerts.append(f"{name} 挂死回收预算不可核")
        elif run_age_min > hang_limit:
            alerts.append(
                f"{name} 持续运行 {run_age_min / 60:.1f}h 超上限 {hang_limit}min (疑似挂死, "
                "心跳为上一实例所写)"
            )
    return alerts


def _hhmm_add(hhmm: str, minutes: int) -> str:
    h, m = map(int, hhmm.split(":"))
    total = h * 60 + m + minutes
    return f"{total // 60 % 24:02d}:{total % 60:02d}"


def _active_window_open(task: dict, now: datetime) -> bool:
    """返回任务是否处于其声明的运行窗口（无窗口声明视为全天）。"""
    window = (task.get("tier") or {}).get("active_window") or {}
    start = str(window.get("start") or "")
    end = str(window.get("end") or "")
    if not start or not end:
        return True
    current = f"{now.hour:02d}:{now.minute:02d}"
    if start <= end:
        return start <= current <= end
    return current >= start or current <= end


# ---------------------------------------------------------------------------
# 修复层 (自动重跑, 分级)
# ---------------------------------------------------------------------------


def _in_rerun_window(task: dict, now: datetime) -> bool:
    """时段守卫: 只在「该批当日应跑 + 触发时刻已到」时才允许自动重跑.

    2026-09-14 实证 (缺失本闸的代价): 盘后批的失败若在午夜被重跑, 目标交易日
    尚未收盘 → 批自身 fail-closed (「目标交易日尚未收盘, 禁止生成盘后信号」),
    而重跑额度记录**跨零点即重置** ⇒ 00:0x 起两轮 (冷却 10min) 把当日 A 类额度
    跑到 2/2 且全部失败; 失败又让退出码保持非零, 次日午夜再来一轮 —— 自持循环
    (st_scan/ms_validate/reconcile/irm_full 连续两日实证; sentinel_state.json
    里这三个任务 ``reruns=2`` 全在 00:11 之前形成)。真后果是**当日真失败**
    (如 16:30 st_scan 因行情未就绪空池) 已无自动重跑额度, 只剩告警。

    判据复用 ``_classify`` 的「当日应跑」档位 (周掩码 / _MONTHLY_TASKS /
    _QUARTERLY_TASKS), 不建第二份排期实现。月/季批与分钟级任务在 CIM 触发器上
    不暴露 StartBoundary (``trigger_hhmm`` 为空) → 只判日, 不判时刻。
    """
    name = str(task.get("name") or "")
    if not _active_window_open(task, now):
        return False
    if name in _QUARTERLY_TASKS:
        if not (now.day == _QUARTERLY_DAY and now.month in _QUARTERLY_MONTHS):
            return False
    elif name in _MONTHLY_TASKS:
        if now.day != _MONTHLY_DAY:
            return False
    else:
        fallback = task.get("weekly_fallback")
        if fallback == "last_trading_day" and task.get("weekly_days"):
            if not weekly_fallback_due(str(task["weekly_days"]), now.date()):
                return False
        else:
            days = int(task.get("trigger_days") or 0)
            if days and not (days & (1 << ((now.weekday() + 1) % 7))):
                return False
    hhmm = str(task.get("trigger_hhmm") or "")
    if not hhmm:
        return True
    return f"{now.hour:02d}:{now.minute:02d}" >= hhmm


def _rerun_decision(task: dict, tier: str, state: dict, now: datetime) -> bool:
    """是否允许此刻重跑该任务 (时段守卫/冷却/日上限 三重闸)."""
    if str(task.get("name") or "") in _NO_AUTO_RERUN_TASKS:
        return False
    if not _in_rerun_window(task, now):
        return False
    name = str(task.get("name") or "")
    limit = _RERUN_LIMITS[tier]
    rec = state.get(name, {})
    today = now.date().isoformat()
    if rec.get("date") != today:
        rec = {"date": today, "reruns": 0, "last_rerun": ""}
        state[name] = rec
    if rec["reruns"] >= limit:
        return False
    if rec.get("last_rerun"):
        try:
            since = (now - datetime.fromisoformat(rec["last_rerun"])).total_seconds() / 60.0
            if since < _RERUN_COOLDOWN_MIN:
                return False
        except ValueError:
            logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
            pass
    return True


def _rerun_task(name: str) -> bool:
    """schtasks /Run 立即启动任务 (不经触发器)."""
    try:
        r = subprocess.run(  # nosec B607 —— schtasks 为 Windows 系统命令, 任务名来自本文件白名单
            ["schtasks", "/Run", "/TN", name],
            capture_output=True,
            timeout=60,
            check=False,
            creationflags=_NO_WINDOW,
        )
        return r.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _rerun_authorized_until(task: dict, now: datetime) -> datetime:
    """把本轮已通过的既有时段政策传给共同恢复闸，不另造补跑窗口。"""
    day_end = now.replace(hour=23, minute=59, second=59, microsecond=999999)
    window = (task.get("tier") or {}).get("active_window") or {}
    start = str(window.get("start") or "")
    end = str(window.get("end") or "")
    if not start or not end:
        return day_end
    hour, minute = map(int, end.split(":"))
    window_end = now.replace(hour=hour, minute=minute, second=59, microsecond=999999)
    if start > end and f"{now.hour:02d}:{now.minute:02d}" >= start:
        window_end += timedelta(days=1)
    # 原额度和应跑条件均按当日重置，不授权越过北京自然日边界。
    return min(day_end, window_end)


def _rerun_with_policy(task: dict, tier: str, now: datetime) -> bool:
    """原政策通过后请求共同 CAS 恢复；拒绝/未知不能降级成直接启动。"""
    try:
        from scripts.project_scheduler import request_recovery

        result = request_recovery(
            task["name"],
            now,
            retry_limit=_RERUN_LIMITS[tier],
            cooldown_s=_RERUN_COOLDOWN_MIN * 60,
            authorized_until=_rerun_authorized_until(task, now),
            observed_action={
                "path": str(task.get("action_path") or ""),
                "arguments": str(task.get("action_arguments") or ""),
                **(
                    {"physical_task_name": task["physical_task_name"]}
                    if "physical_task_name" in task
                    else {}
                ),
            },
            launch=_rerun_task,
        )
        if result.get("status") == "not_wrapped" and not (
            task.get("project_registered")
            or "physical_task_name" in task
            # 注册收据不可读 ⇒ 登记身份未知, fail-closed 不退回原生 /Run
            # (审计 #10883 F4: 旧实现此处根本走不到, 因为整表已被清空)
            or task.get("registration_unknown")
        ):
            return _rerun_task(task["name"])
        if result.get("status") == "submitted":
            return True
        logging.getLogger(__name__).warning("项目任务恢复未提交 %s: %s", task["name"], result)
    except Exception:
        logging.getLogger(__name__).warning(
            "项目任务恢复异常，拒绝直接启动 %s", task["name"], exc_info=True
        )
    return False


def _hang_recover(name: str, *, cmdline_marker: str | None = None) -> bool:
    """挂死实例收尸 (A 类幂等采集批 = 为随后 /Run 重跑清路;
    ``cmdline_marker`` 非空 = _RECOVER_ONLY_TASKS 的「只回收、不重跑」通道).

    1. ``schtasks /End`` 结束任务实例 —— 释放调度器 Running 态, 否则 IgnoreNew
       策略下后续计划触发与 /Run 重跑均为静默 no-op (2026-09-07 实证);
    2. 按 ``--batch <slug>`` + 启动超挂死上限 补杀孤儿 pythonw —— /End 只杀
       外层壳 (vbs/cmd), pythonw 成孤儿继续持有句柄 (2026-09-07 实证); 匹配
       不到 (非 run_batch 入口的任务) 则仅靠 /End;
    3. 收尾 sleep 一拍, 防 /Run 撞上状态翻转窗口。

    返回 True = End 已发出且补杀命令执行成功 (退出码 0)。补杀命令失败
    (语法错误/权限/超时) 一律返回 False 不放行 /Run —— 旧版命令花括号
    不配对从未执行过且退出码被 check=False 吞掉仍报「已收尸」, 孤儿
    存活 + /Run 新实例 = 同批双跑 (2026-09-07 午间审计 F1)。

    ``cmdline_marker`` 模式 (只回收通道, 2026-09-25) 另有一条**更强**的返回判据:
    旧实现只看 PowerShell 退出码, 于是「0 命中 (实例已自行退出)」与「真杀了」
    同为 rc=0 ⇒ 都会记「已收尸」。本通道**没有重跑兜底**, 记错即污染台账并凭空
    消耗当日收尸额度; 故本通道的补杀命令末行回写**命中数**, 命中 0 或解析失败
    一律返回 False (不记为已收尸, 留待下一轮重新判定)。

    幂等, 失败不抛 (返回 False 时调用方不再重跑)。
    """
    log = logging.getLogger(__name__)
    hang_limit = _task_hang_limit_min(name)
    if hang_limit is None:
        return False
    try:
        r_end = subprocess.run(  # nosec B607 —— schtasks 为 Windows 系统命令, 任务名来自本文件白名单
            ["schtasks", "/End", "/TN", name],
            capture_output=True,
            timeout=60,
            check=False,
            creationflags=_NO_WINDOW,
        )
        if r_end.returncode != 0:
            # 不据此失败: 实例可能恰在快照与 /End 之间自行退出 (rc!=0 正常),
            # 真孤儿由下一步补杀兜底; 留痕供值守归因
            log.warning("schtasks /End 返回码 %s (%s): 实例可能已自行退出", r_end.returncode, name)
    except (OSError, subprocess.TimeoutExpired):
        return False
    if cmdline_marker is None:
        slug = name.removeprefix("mynautilustrader_intel_").removeprefix("mynautilustrader_")
        ps = _orphan_kill_ps_command(slug, hang_limit)
    else:
        # 只回收通道: 匹配面 = 命令行**模块标记** (既有 `--batch <slug>` 对
        # mc_pipeline 恒 0 命中, 见 _RECOVER_ONLY_TASKS 说明), 且命令末行
        # 回写命中数供下方判定。
        ps = _recover_only_kill_ps_command(cmdline_marker, hang_limit)
    try:
        r_ps = subprocess.run(  # nosec B607 —— powershell 为 Windows 系统命令, 过滤条件为固定模式
            ["powershell", "-NoProfile", "-Command", ps],
            capture_output=True,
            timeout=60,
            check=False,
            creationflags=_NO_WINDOW,
        )
    except (OSError, subprocess.TimeoutExpired):
        log.warning("孤儿补杀 PowerShell 执行异常 (%s), 不放行重跑", name, exc_info=True)
        return False
    if r_ps.returncode != 0:
        log.warning(
            "孤儿补杀 PowerShell 失败 rc=%s (%s), 不放行重跑: %s",
            r_ps.returncode,
            name,
            r_ps.stderr.decode("utf-8", errors="replace")[:200],
        )
        return False
    if cmdline_marker is not None:
        killed = _parse_kill_count(r_ps.stdout)
        if killed is None:
            log.warning(
                "只回收通道: 孤儿补杀命中数解析失败 (%s), 不记为已收尸: %r",
                name,
                (r_ps.stdout or b"")[:200],
            )
            return False
        if killed <= 0:
            log.info("只回收通道: 未匹配到孤儿进程 (%s), 实例可能已自行退出", name)
            return False
        log.info("只回收通道: 已强杀 %d 个挂死实例进程 (%s)", killed, name)
    time.sleep(2)
    return True


def _orphan_kill_ps_command(slug: str, min_age_min: int) -> str:
    """孤儿补杀 PowerShell 命令 (独立函数供测试锚定花括号配平与年龄过滤).

    只杀「启动超过挂死判定上限」的实例: 挂死判定基于数秒前的任务快照,
    过滤不带 CreationDate 年龄会把快照之后刚被计划触发拉起的新健康实例
    一并 -Force 强杀 (2026-09-07 午间审计 F4)。
    """
    return (
        "Get-CimInstance Win32_Process | Where-Object { $_.Name -match 'python' "
        f"-and $_.CommandLine -like '*run_batch*' -and $_.CommandLine -like '*--batch {slug}*' "
        f"-and $_.CreationDate -lt (Get-Date).AddMinutes(-{min_age_min}) }} | "
        "ForEach-Object { Stop-Process -Id $_.ProcessId -Force }"
    )


def _recover_only_kill_ps_command(marker: str, min_age_min: int) -> str:
    """「只回收、不重跑」通道的孤儿补杀命令 (独立函数供测试锚定).

    与 ``_orphan_kill_ps_command`` 的**两处刻意差异** (故不合并, 勿顺手统一):
    1. 匹配面 = 命令行**模块标记** (如 ``intel.momentum_confirm.pool_chain``) 而非
       ``--batch <slug>`` —— 后者的入口假设对 mc_pipeline 不成立 (其入口是
       ``-m <module> chain``, 无 ``run_batch``/``--batch``), 用它等于孤儿永不补杀。
    2. **末行回写命中数** (``Write-Output $t.Count``): 只回退出码无法区分「真杀了」
       与「0 命中, 实例已自行退出」, 而本通道没有重跑兜底 ⇒ 必须区分 (见
       ``_hang_recover`` docstring)。

    年龄过滤保留 (同 ``_orphan_kill_ps_command`` 的 F4 案由): 挂死判定基于数秒前的
    任务快照, 无年龄过滤会连带强杀快照之后刚拉起的健康实例。
    """
    return (
        "$t = @(Get-CimInstance Win32_Process | Where-Object { $_.Name -match 'python' "
        f"-and $_.CommandLine -like '*{marker}*' "
        f"-and $_.CreationDate -lt (Get-Date).AddMinutes(-{min_age_min}) }}); "
        "foreach ($p in $t) { Stop-Process -Id $p.ProcessId -Force }; "
        "Write-Output $t.Count"
    )


def _parse_kill_count(stdout: bytes | None) -> int | None:
    """取 PowerShell 输出里**末个纯整数行**为命中数; 无则 None (供 fail-closed).

    行级逆序扫描而非取最后一行: PowerShell 可能先吐 CLIXML/警告再吐计数。
    返回 None = 解析不出 ⇒ 调用方按「未收尸」处理 (宁可下一轮重判, 不可虚记)。
    """
    for raw in reversed((stdout or b"").decode("utf-8", errors="replace").splitlines()):
        token = raw.strip()
        if token.isdigit():
            return int(token)
    return None


def _hang_recover_budget_ok(name: str, state: dict, now: datetime) -> bool:
    """挂死收尸日上限 (每任务每日 _HANG_RECOVER_DAILY_LIMIT 次).

    与重跑额度 (_rerun_decision) 独立记账: 收尸后再挂 = 批自身系统性故障,
    反复杀跑无意义, 超限只告警由人裁决。
    """
    rec = state.get(name, {})
    if rec.get("date") != now.date().isoformat():
        return True
    return int(rec.get("hang_recovers") or 0) < _HANG_RECOVER_DAILY_LIMIT


def _record_hang_recover(name: str, state: dict, now: datetime) -> None:
    """收尸记账: 先把记录锚定到今日再累加.

    旧版 ``state.setdefault`` 在跨日旧记录在场时原样返回旧记录, ``hang_recovers``
    累加落在旧日期上, 同轮稍后被 ``_rerun_decision`` 的跨日重置整体抹零 →
    「每任务每日 1 次」失效为 2 次/日, 系统性故障批被反复杀跑
    (2026-09-07 午间审计 F2)。
    """
    today = now.date().isoformat()
    rec = state.get(name)
    if not isinstance(rec, dict) or rec.get("date") != today:
        rec = {"date": today, "reruns": 0, "last_rerun": ""}
        state[name] = rec
    rec["hang_recovers"] = int(rec.get("hang_recovers") or 0) + 1


def _recover_only_recovered_today(name: str, state: dict, now: datetime) -> bool:
    """B 档「只回收、不重跑」的**跨轮**闸 (2026-10-01 G11 审计清偿).

    当轮收尸后 schtasks ``LastTaskResult`` 残留强杀码 (典型 ``0xC000013A``) ⇒
    下一轮 ``exit_code_defect`` 照样报缺陷 ⇒ 若只看**当轮**标志
    (``recover_only_done``), 下轮会经 B 档常规重跑通道 ``/Run`` —— 与
    「补跑归 watchdog T-04 有界通道独占」的 2026-09-25 裁决直接冲突 (同链双跑;
    G11 审计两轮模拟实证)。本闸以 ``hang_recovers`` **当日记账**为准:
    当日已由本通道收尸 ⇒ 当日整段不再 ``/Run`` (退出码告警保留, 可见性不丢)。
    """
    if name not in _RECOVER_ONLY_TASKS:
        return False
    rec = state.get(name)
    if not isinstance(rec, dict) or rec.get("date") != now.date().isoformat():
        return False
    return int(rec.get("hang_recovers") or 0) >= 1


# ---------------------------------------------------------------------------
# 告警层
# ---------------------------------------------------------------------------


def _notify(text: str) -> bool:
    """经 l3_alert.notify 双轨告警 (本地 + 飞书 best-effort); 失败不抛.

    返回本次告警是否完整送达。``l3_alert.notify`` 的历史返回值只表示本地
    台账写成，因此这里同时读取其 ContextVar 送达判定：webhook 已配置时必须
    本地落盘与外部受理都成功；未配置 webhook 时本地落盘即算送达。F-07a
    (2026-09-28 告警送达专项批二): main 据此决定是否提交本轮告警去重键 ——
    返回 False 或抛异常都算送出失败，调用方不得把该轮告警记为已发。
    """
    try:
        sys.path.insert(0, str(_ROOT / "scripts"))
        import l3_alert

        l3_alert.reset_delivery_verdict()
        local_ok = bool(l3_alert.notify(f"[task-sentinel] {text}"))
        verdict = l3_alert.last_delivery_ok()
        return local_ok if verdict is None else verdict
    except Exception:  # noqa: BLE001 —— 告警路径绝不抛
        print(f"[task-sentinel] notify 失败(告警已丢失): {text}", file=sys.stderr)
        return False


def _deliver(texts: list[str]) -> tuple[bool, int]:
    """逐条投递告警, 返回 ``(是否有送出失败, 送出失败条数)``。

    显式判 ``is False`` 是**有意**的: 生产签名恒返回 bool, 而旧桩/旧调用可能返回
    ``None`` —— 把 ``None`` 当失败会让「桩形态」误伤去重键提交 (既有钉子
    ``test_early_exit_alert_reach_l3_ledger`` 系同口径)。
    """
    failed = 0
    for text in texts:
        if _notify(text) is False:
            failed += 1
    return failed > 0, failed


def _blocked_reason(send_failed: bool, n_undelivered: int, n_expected: int) -> str:
    """``blocked_reason`` 文案 (空串 = 无阻塞)。

    2026-09-29 盲审 A1-3 立此字段的动因: 告警出口 (l3_alert) 长期不可用时, 哨兵每
    5 分钟静默重试, 而心跳仍是 ``{ok:false, n_alerts:0, ts 新鲜}`` —— 读方看到的是
    「哨兵在跑、没告警」, 与实情「哨兵在跑、告警全送不出去」**正相反**。故本字段把
    「告警面阻塞」显式写进心跳, 使该形态可被盯盘/人判读。
    """
    if not send_failed:
        return ""
    return (
        f"告警送出失败: 本次 {n_undelivered}/{n_expected} 条未投递"
        "(去重键未提交, 下轮同事件将重报; 出口不可用期间此字段持续非空)"
    )


def _early_exit_failure_summary() -> str:
    """早退原因摘要 (含**成因类别** —— 去重键的稳定性来源, 见 ``_early_exit_key``)。

    ``_LAST_FETCH_ERROR`` 里含进程 id / 耗时等逐轮变化的数字, 直接进去重键会每轮换新
    ⇒ 2h 窗口形同虚设 (每 5 分钟一条刷屏)。故键只取**类别**, 文案照旧保留细节。
    """
    err = str(_LAST_FETCH_ERROR or "").strip()
    if not err:
        # 审计 #10883 F4: schtasks 查询成功但注册收据读不动 ⇒ 零任务不是
        # 「没有已登记任务」, 必须有自己的成因类别 (独立去重键), 不得并入 no_tasks。
        if str(_LAST_RECEIPT_ERROR or "").strip():
            return "receipt_unreadable"
        return "no_tasks"
    if "TimeoutExpired" in err:
        return "fetch_timeout"
    if "JSONDecodeError" in err:
        return "fetch_bad_json"
    if "OSError" in err:
        return "fetch_os_error"
    if "SubprocessError" in err:
        return "fetch_subprocess_error"
    return f"fetch_error:{err.split(':', 1)[0].strip() or 'unknown'}"


def _early_exit_key() -> str:
    """早退告警去重键（**键内带成因类别**）。

    2026-09-29 盲审 A1-6 立此函数: 旧键是常量 ``"early_exit_no_tasks"``，与告警文本
    无关 ⇒ 2h 窗口内**不同成因互相压制**（先「powershell 查询超时」再「无已登记任务」
    = 后一条被前一条的键吞掉，真形态在通知流里从未出现）。
    """
    return f"early_exit|{_early_exit_failure_summary()}"


def _unreadable_inputs() -> dict[str, str]:
    """本轮读取失败的结构化输入表 ``{source: reason}``；空表 = 输入齐备。

    审计 #10883 F4: 「读不动」必须能与「没有任务 / 零异常」分辨。source 只有
    ``receipt`` (注册收据) 与 ``ledger`` (调度账本诊断) 两个稳定键 —— 键本身
    就是告警的独立去重键成因段, reason 只进正文。
    """
    out: dict[str, str] = {}
    if _LAST_RECEIPT_ERROR:
        out["receipt"] = _LAST_RECEIPT_ERROR
    if _LAST_LEDGER_ERROR:
        out["ledger"] = _LAST_LEDGER_ERROR
    return out


def _unreadable_alert_text(source: str, reason: str) -> str:
    """「读不动」告警正文 (不含可变路径以外的隐私面; 与「无任务」措辞正相反)。"""
    label = _UNREADABLE_LABELS.get(source, source)
    return (
        f"{_UNREADABLE_ALERT_MARK}: {label}读取失败 ({reason}) — "
        "本轮未完整判定, 不得读成「没有任务/零异常」"
    )


def _incomplete_reason(unreadable: dict[str, str]) -> str:
    """心跳 ``incomplete_reason`` 文案 (空串 = 本轮完整判定)。"""
    if not unreadable:
        return ""
    parts = "；".join(
        f"{_UNREADABLE_LABELS.get(source, source)}读取失败 ({reason})"
        for source, reason in sorted(unreadable.items())
    )
    return f"本轮未完整判定: {parts}"


# ---------------------------------------------------------------------------
# 项目调度账本 (只读显现面)
# ---------------------------------------------------------------------------

# 无执行证据 completed 的告警标记串 (测试与通知层共用的稳定文本锚点)。
_PROJECT_CONTROL_ALERT_MARK = "项目调度账本 completed 无执行证据"


def _project_control_diagnostics() -> dict | None:
    """只读读取调度账本诊断；未注册状态根或读取失败返回 None (绝不写账本)。

    审计 #10883 F4: **读取失败不得等价于「零异常」**。失败原因写入模块级
    ``_LAST_LEDGER_ERROR``，由 main 落心跳 ``ledger_unreadable`` /
    ``incomplete_reason`` 并另发一条独立去重键的告警。返回 ``None`` 仍是兼容
    契约（main 直接交给 ``check_and_repair``），调用方据该模块变量分辨。
    """
    global _LAST_LEDGER_ERROR
    _LAST_LEDGER_ERROR = ""
    try:
        from my_trader_pkg.common.project_schedule import (
            REGISTRATION_RECEIPT,
            requires_runner,
        )
        from my_trader_pkg.common.project_schedule_control import diagnose_project_control
        from scripts.register_common import load_task_manifest, log_root

        state = log_root()
        if not (state / REGISTRATION_RECEIPT).is_file():
            return None
        manifest = load_task_manifest()["tasks"]
        diagnostics = diagnose_project_control(
            state,
            # 清单缺失的任务不猜「无 runner」，保守按需要执行凭据处理。
            runner_required=lambda name: name not in manifest or requires_runner(manifest[name]),
        )
    except (ImportError, OSError, KeyError, TypeError, ValueError) as exc:
        # 增补观测面：清单/状态根/账本不可读时只留痕，绝不拖垮任务级巡检。
        _LAST_LEDGER_ERROR = f"{type(exc).__name__}: {exc}"
        logging.getLogger(__name__).warning("项目调度账本诊断读取失败", exc_info=True)
        return None
    ledger = diagnostics.get("ledger")
    if isinstance(ledger, dict) and ledger.get("state") == "unreadable":
        # diagnose_project_control 内部把 PermissionError/sqlite 打不开折叠成
        # 该形态而**不抛**; 旧实现读到这里当「零异常」放行 (F4 第二处缺口)。
        # 但要区分「账本还没产生」：全新/轮换状态根（派发器尚未首跑，正是 F4
        # 现场形态）同样是「打不开」，若一律报读取失败就是每天一条误报。
        ledger_path = state / "data" / "project_schedule.sqlite"
        if ledger_path.is_file() or ledger_path.exists():
            _LAST_LEDGER_ERROR = "ledger state=unreadable (diagnose_project_control 只读打开失败)"
        else:
            ledger["state"] = "absent"
    return diagnostics


def _project_control_alerts(
    diagnostics: dict | None, state: dict, now: datetime
) -> tuple[list[str], dict[str, int]]:
    """只读诊断 → 去重告警与心跳计数；历史六键形状按 forever 去重只报一次。"""
    counts = {"completed_unproven": 0, "accepted_unverified": 0}
    if not isinstance(diagnostics, dict):
        return [], counts
    accepted = diagnostics.get("accepted_unverified")
    counts["accepted_unverified"] = len(accepted) if isinstance(accepted, list) else 0
    unproven = diagnostics.get("completed_unproven")
    if not isinstance(unproven, list):
        return [], counts
    counts["completed_unproven"] = len(unproven)
    alerts: list[str] = []
    if unproven:
        by_state: dict[str, int] = {}
        by_task: dict[str, int] = {}
        for item in unproven:
            if not isinstance(item, dict):
                continue
            state_name = str(item.get("state") or "absent")
            by_state[state_name] = by_state.get(state_name, 0) + 1
            task = str(item.get("task") or "")
            if task:
                by_task[task] = by_task.get(task, 0) + 1
        # 生产账本可能有上千条 legacy 行；逐条外发会形成告警风暴，也会被飞书限流。
        # 心跳已给全量计数，这里只发一条固定键的汇总，且永不重报。
        summary = "、".join(f"{k}={v}" for k, v in sorted(by_state.items())) or "unknown"
        top_tasks = (
            "、".join(
                f"{k}({v})" for k, v in sorted(by_task.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
            )
            or "unknown"
        )
        text = (
            f"{_PROJECT_CONTROL_ALERT_MARK}: 账本有 {len(unproven)} 条 completed 无执行证据"
            f"（{summary}；任务前五：{top_tasks}）— 只读保留，不得当产出证明"
        )
        if _alert_dedup_ok("project_completed_unproven|summary", state, now, forever=True):
            alerts.append(text)
    return alerts, counts


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------


def check_and_repair(
    tasks: list[dict],
    now: datetime | None = None,
    *,
    defer_alert_dedup: bool = False,
    project_diagnostics: dict | None = None,
    unreadable_inputs: dict[str, str] | None = None,
    dispatcher_task: dict | None = None,
    registration_window: bool = False,
) -> dict:
    """核心编排 (纯逻辑, 单测注入 tasks/now): 判定 + 分级重跑 + 去重告警.

    ``registration_window`` (SCH-06): 注册事务进行中 (围栏会瞬时禁用全部叶子),
    「配置启用但物理禁用」判定暂停且不起算持续时长。

    返回 {alerts: [str], reruns: [str], alert_dedup_adds: dict, host_takeover: dict}。
    ``host_takeover`` 只记本拍哨兵是否调用了主动接管窄入口及其结论（供心跳留痕）。
    告警去重两层:
    1. 退出码类按「每次失败运行」只报一次 (键含 last_run, 防日更任务失败退出码
       滞留整天每 2h 重报), 且同任务 2h 内最多一条 (防分钟级任务每失败运行
       换新键刷屏);
    2. 其余按同文本 2h 窗口。
    状态落盘前按 _STATE_PRUNE_DAYS 裁剪过期去重记录 (防状态文件无界增长)。

    ``project_diagnostics`` 是只读调度账本诊断 (None = 不读)：其
    ``completed_unproven`` 聚合成一条摘要告警，计数随返回值的
    ``project_control`` 字段交给心跳落盘；本函数不回写账本。

    ``unreadable_inputs`` (审计 #10883 F4) 是 main 从 ``_LAST_RECEIPT_ERROR`` /
    ``_LAST_LEDGER_ERROR`` 结构化出来的 ``{source: reason}``：非空即「本轮输入
    读不动、判定不完整」，按 ``input_unreadable|<source>`` 独立去重键各发一条
    告警 —— 与「无任务」「查询失败」的正文明暗分开，互不吞并。

    ``defer_alert_dedup`` (F-07a, 2026-09-28 告警送达专项批二): True 时本轮
    **新增/更新**的告警去重键 (``_alerts`` + ``_exit_alert_ts``) 不随本函数
    落盘, 改随返回值 ``alert_dedup_adds`` 暂存 —— 由 ``main`` 在 ``_notify``
    全部成功后经 ``_commit_alert_dedup`` 提交; 送出失败即不提交 ⇒ 下轮同事件
    重报 (宁可重复, 不可静默丢失)。默认 False = 原行为 (键当场落盘), 直接
    调用方 (单测/旧调用) 语义不变。重跑/收尸记账不受该开关影响 —— 重跑是
    已实际执行的动作, 记账必须即时 (否则突破日上限重复重跑)。
    """
    now = _project_now_cn() if now is None else _project_as_cn(now)
    state = _load_state()
    # F-07a: 处理前快照两个告警去重桶, 尾部 diff 出本轮新增/更新的键
    pre_alerts = dict(state.get("_alerts") or {})
    pre_exit_ts = dict(state.get("_exit_alert_ts") or {})
    alerts_out: list[str] = []
    reruns_out: list[str] = []
    for task in tasks:
        name = task["name"]
        if task.get("binding_missing") is True:
            physical = task["physical_task_name"]
            alert = f"{name} 已登记物理任务缺失 ({physical})"
            if _alert_dedup_ok(alert, state, now):
                alerts_out.append(alert)
            continue
        if task.get("enabled") is False:
            if task.get("config_disabled") is False:
                # SCH-06：配置要求启用、物理任务却被禁用 —— 这不是用户裁决停用，
                # 而是当日批次会被 skipped 的故障。旧实现与配置停用同走 forever
                # 去重，额度被注册围栏的瞬时禁用用掉，intensity 只在 11-19 报过一次。
                disabled_alert = _unexpected_disabled_alert(task, state, now, registration_window)
                if disabled_alert is not None:
                    alerts_out.append(disabled_alert)
                continue
            # 配置意图禁用 (scheduled_tasks.toml enabled=false / 用户裁决停用) 跳过
            # 全部检查: 否则「错过运行/停滞/退出码滞留」三类会每轮刷屏 (2026-09-11
            # mc_watchdog 用户裁决停用实证: 每 5 分钟一条, 淹没真告警)。只在首次留一条痕
            # (forever 去重), 重新启用后自动回到监视, 无需改任何表。
            key = f"{name}|已禁用"
            if _alert_dedup_ok(key, state, now, forever=True):
                if task.get("config_disabled") is True:
                    # D-12 / R12（已由用户采纳）：清单 enabled=false = 未排程，旧心跳不是现行状态。
                    alerts_out.append(
                        f"{name} 未排程 (清单 enabled=false), 旧心跳不代表现行状态, 跳过监视"
                    )
                else:
                    alerts_out.append(f"{name} 已禁用 (schtasks State=Disabled), 跳过监视")
            continue
        _disabled_since_clear(name, state)
        meta = task["tier"]
        tier = meta["tier"]  # 分级字母 (A/B/C)
        task_alerts = _classify(task, now)
        # 挂死收尸: A 类幂等采集 + 非哨兵自身 (End 释放调度器 Running 态 + 补杀
        # 孤儿后, 下面的 /Run 重跑才可能真正生效); 另加 _RECOVER_ONLY_TASKS 白名单
        # 的 B 档「只回收、不重跑」通道 (2026-09-25 mc_pipeline 裁决)。其余 B/C 类
        # (交易/门禁/真连探测) 绝不自动杀进程 —— 杀交易任务 = 中断真实下单链。
        recover_marker = _RECOVER_ONLY_TASKS.get(name)
        recoverable = "physical_task_name" not in task and (
            (tier == "A" and name != _SELF_TASK) or recover_marker is not None
        )
        hang_recovered = False
        recover_only_done = False
        if (
            recoverable
            and any("疑似挂死" in text for text in task_alerts)
            and _hang_recover_budget_ok(name, state, now)
        ):
            # A 档保持无参调用 (签名与既有调用姿势/测试替身完全兼容);
            # 只回收通道显式传匹配标记 (见 _RECOVER_ONLY_TASKS 说明)
            hang_recovered = (
                _hang_recover(name)
                if recover_marker is None
                else _hang_recover(name, cmdline_marker=recover_marker)
            )
            if hang_recovered:
                _record_hang_recover(name, state, now)
                if recover_marker is None:
                    reruns_out.append(f"{name} 挂死实例已收尸 (End+孤儿补杀)")
                else:
                    recover_only_done = True
                    reruns_out.append(
                        f"{name} 挂死实例已回收 (End+孤儿补杀; 只回收不重跑, "
                        "补跑归 watchdog T-04 有界通道)"
                    )
        for text in task_alerts:
            # 告警去重: 退出码类按「每次失败运行」只报一次 (键含 last_run,
            # 防日更任务失败码滞留整天每 2h 重报); 其余按 2h 窗口。
            # 同任务退出码 2h 限频: 分钟级任务每失败运行换新键, 先过名字级闸。
            # 限频/去重只压通知, 绝不压重跑 —— 重跑按冷却/日上限独立判断。
            once_per_run = text.startswith(name) and "退出码" in text
            # 降级完成 (run_batch 契约 rc=1): **不通知** (降级可见性归心跳通道),
            # 但**继续参与下面的重跑分支** —— 降级正是自动重跑要救的形态。
            is_degraded = _DEGRADED_ALERT_MARK in text
            interval_ok = not once_per_run or _exit_interval_ok(name, state, now)
            dedup_key = f"{name}|{text}" + (f"|run={task.get('last_run')}" if once_per_run else "")
            if _WATCHDOG_GAP_MARK in text:
                # 文本含逐轮增长的分钟数: 按「同一次空窗」(last_run) 去重, 2h 后复报
                dedup_key = f"{name}|{_WATCHDOG_GAP_MARK}|run={task.get('last_run')}"
            if (
                not is_degraded
                and interval_ok
                and _alert_dedup_ok(dedup_key, state, now, forever=once_per_run)
            ):
                alerts_out.append(text)
                if once_per_run:
                    state.setdefault("_exit_alert_ts", {})[name] = now.isoformat()
            # C 类 (门禁) 只告警; A/B 类尝试自动重跑。任务快照为 Running 且
            # 未经挂死收尸时跳过: IgnoreNew 下 /Run 是静默 no-op, 照记「已
            # 自动重跑」既烧日上限又是假动作 (2026-09-07 连带缺陷)
            if (
                tier != "C"
                # 只回收通道 (2026-09-25): 补跑归 watchdog T-04 有界通道, 哨兵再
                # /Run = 同链双跑 (见 _RECOVER_ONLY_TASKS 说明); 且此刻早已过拉起
                # 窗, 补跑对当日交易无意义。
                # 跨轮闸 (2026-10-01 G11 审计): 当轮收尸后 LastTaskResult 残留
                # 强杀码 ⇒ 次轮 exit_code_defect 照报, 只看当轮标志不够 —— 以
                # 「当日已收尸」记账为准, 当日整段不重跑 (告警保留)。
                and not recover_only_done
                and not _recover_only_recovered_today(name, state, now)
                and (hang_recovered or task.get("state") != "Running")
                and _rerun_decision(task, tier, state, now)
            ):
                if _rerun_with_policy(task, tier, now):
                    rec = state.setdefault(name, {"date": now.date().isoformat(), "reruns": 0})
                    rec["reruns"] = rec.get("reruns", 0) + 1
                    rec["last_rerun"] = now.isoformat()
                    reruns_out.append(
                        f"{name} 已提交自动重跑 ({rec['reruns']}/{_RERUN_LIMITS[tier]})"
                    )
    # 项目调度账本只读显现面: completed 无执行证据 / 无 runner 长期 submitted。
    # 历史六键形状不可补证, 只报一次 (forever); 其余残缺按 2h 窗口重报。
    control_alerts, control_counts = _project_control_alerts(project_diagnostics, state, now)
    alerts_out.extend(control_alerts)

    # A-2/A-3: 独立于任务退出码的全局观测面 —— 派发器自愈 (Disabled/心跳停更拉起)
    # 与业务产物新鲜度。
    alerts_out.extend(_operator_hold_alerts(now, state))
    dispatcher_alerts, dispatcher_reruns = _dispatcher_selfheal(dispatcher_task, now, state)
    alerts_out.extend(dispatcher_alerts)
    reruns_out.extend(dispatcher_reruns)
    # 哨兵主动接管的留痕（仅本拍发生的记为 attempt；旧轮结果不得冒充本拍）。
    takeover = state.get("_dispatcher_takeover")
    takeover_report: dict[str, Any] = {"attempted": False, "status": "", "reason": ""}
    if isinstance(takeover, dict) and takeover.get("at") == now.isoformat():
        takeover_report = {
            "attempted": True,
            "status": str(takeover.get("status") or ""),
            "reason": str(takeover.get("reason") or ""),
            "stall_rounds": int(takeover.get("stall_rounds") or 0),
        }
    for text in _pool_freshness_alerts(now):
        if _alert_dedup_ok(text, state, now):
            alerts_out.append(text)
    # SCH-08: 池按时生成端到端判据 (每池每日一次 P0, 正文带根因链)。
    alerts_out.extend(_pool_deadline_alerts(now, tasks, state))
    # 审计 #10883 F4: 输入读不动 → 可分辨原因的独立告警 (每来源一个去重键;
    # 2h 窗口外重报, 持续不可读持续可见; 与早退分支的成因键互不压制)。
    for source, reason in sorted((unreadable_inputs or {}).items()):
        if _alert_dedup_ok(f"input_unreadable|{source}", state, now):
            alerts_out.append(_unreadable_alert_text(source, reason))
    # F-07a: diff 出本轮新增/更新的告警去重键; defer 模式下从落盘 state 摘出,
    # 交由 main 在 _notify 全部成功后提交 (send-fail/崩溃 ⇒ 键不在盘 ⇒ 下轮重报)。
    adds: dict[str, dict[str, str]] = {"_alerts": {}, "_exit_alert_ts": {}}
    for bucket, pre in (("_alerts", pre_alerts), ("_exit_alert_ts", pre_exit_ts)):
        for key, val in (state.get(bucket) or {}).items():
            if pre.get(key) != val:
                adds[bucket][key] = val
        if defer_alert_dedup:
            for key in adds[bucket]:
                state.setdefault(bucket, {}).pop(key, None)
    _prune_state(state, now)
    _save_state(state)
    return {
        "alerts": alerts_out,
        "reruns": reruns_out,
        "alert_dedup_adds": adds,
        "project_control": control_counts,
        "host_takeover": takeover_report,
    }


def _commit_alert_dedup(adds: dict) -> None:
    """把 ``check_and_repair(defer_alert_dedup=True)`` 暂存的告警去重键提交落盘.

    F-07a (2026-09-28): 只在 _notify 全部成功后调用。重新读盘合并 (而非闭包
    旧 state 整写), 防覆盖提交窗口内他进程对状态文件的更新。空 adds 直接返回。
    """
    if not (adds.get("_alerts") or adds.get("_exit_alert_ts")):
        return
    state = _load_state()
    for bucket in ("_alerts", "_exit_alert_ts"):
        for key, val in (adds.get(bucket) or {}).items():
            state.setdefault(bucket, {})[key] = val
    _save_state(state)


#: SCH-06：配置要求启用的任务被物理禁用持续满该时长才告警（排除瞬时禁用），之后按天重报。
_UNEXPECTED_DISABLED_ALERT_AFTER_MIN = 30
#: 注册日志 ``project_scheduler_update.json`` 停在 pausing 的最长可信时长；超过视为
#: 崩溃残留，不再当作注册窗口（否则一次崩溃会永久暂停禁用判定）。
_REGISTRATION_WINDOW_MAX_S = 30 * 60


def _disabled_since_clear(name: str, state: dict) -> None:
    """任务恢复启用：清掉持续禁用起点，下次禁用重新计时。"""
    since = state.get("_disabled_since")
    if isinstance(since, dict):
        since.pop(name, None)


def _unexpected_disabled_alert(
    task: dict, state: dict, now: datetime, registration_window: bool
) -> str | None:
    """配置启用但物理禁用：持续满阈值后告警，按北京日重报；注册窗口期暂停判定。"""
    name = task["name"]
    if registration_window:
        return None
    bucket = state.get("_disabled_since")
    if not isinstance(bucket, dict):
        bucket = {}
        state["_disabled_since"] = bucket
    raw = bucket.get(name)
    since = None
    if isinstance(raw, str):
        try:
            since = _project_as_cn(datetime.fromisoformat(raw))
        except ValueError:
            since = None
    if since is None or since > now:
        bucket[name] = now.isoformat()
        since = now
    elapsed_min = (now - since).total_seconds() / 60.0
    if elapsed_min < _UNEXPECTED_DISABLED_ALERT_AFTER_MIN:
        return None
    if not _alert_dedup_ok(f"{name}|已禁用|{now.date().isoformat()}", state, now, forever=True):
        return None
    physical = task.get("physical_task_name") or name
    hours = elapsed_min / 60.0
    return (
        f"{name} 配置要求启用但物理任务已持续禁用 {hours:.1f} 小时 (自 {since.isoformat()}, "
        f"物理任务 {physical}): 当日槽位将被 skipped task_disabled, 需运维按物理名启用"
    )


def _registration_window_active(now: datetime) -> bool:
    """注册事务是否进行中：收据 preparing，或注册日志停在 pausing 且足够新。"""
    root = _dispatcher_state_root()
    try:
        receipt = json.loads(
            (root / "project_scheduler_registration.json").read_text(encoding="utf-8")
        )
        if isinstance(receipt, dict) and receipt.get("registration_state") == "preparing":
            return True
    except (OSError, ValueError):
        logging.getLogger(__name__).debug("注册窗口判定读收据失败", exc_info=True)
    journal = root / "project_scheduler_update.json"
    try:
        phase = json.loads(journal.read_text(encoding="utf-8")).get("phase")
        age_s = now.timestamp() - journal.stat().st_mtime
    except (OSError, ValueError, AttributeError):
        return False
    # 允许 1 分钟时钟/写入先后偏差；超过上限视为崩溃残留。
    return phase == "pausing" and -60 <= age_s <= _REGISTRATION_WINDOW_MAX_S


def _alert_dedup_ok(key: str, state: dict, now: datetime, forever: bool = False) -> bool:
    """同键去重 (返回值 True = 应发)。forever=True 键存在即永不再发
    (退出码类: 每次失败运行只报一次); 否则 2h 窗口后允许重发。"""
    rec = state.get("_alerts", {}).get(key)
    if rec:
        if forever:
            return False
        try:
            if (now - datetime.fromisoformat(rec)).total_seconds() < 7200:
                return False
        except ValueError:
            logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
            pass
    state.setdefault("_alerts", {})[key] = now.isoformat()
    return True


def _exit_interval_ok(name: str, state: dict, now: datetime) -> bool:
    """同任务退出码告警 2h 内最多一条 (2026-08-27 审计 F1).

    分钟级任务每失败运行换新 last_run → forever 去重键必然换新, 单靠
    _alert_dedup_ok 会每 5 分钟一条刷屏; 名字级时间闸兜住, 日更任务
    (运行间隔 ≥24h) 不受影响。
    """
    last = state.get("_exit_alert_ts", {}).get(name)
    if not last:
        return True
    try:
        since = (now - datetime.fromisoformat(last)).total_seconds() / 60.0
        return since >= _EXIT_ALERT_MIN_INTERVAL_MIN
    except ValueError:
        return True


def _prune_state(state: dict, now: datetime) -> None:
    """裁剪过期告警去重记录 (防 sentinel_state.json 无界增长, 审计 F1).

    退出码类 forever 键按「每次失败运行」唯一 (键含 last_run), 该运行被下一次
    运行覆盖后旧键永不复发 —— 过期即垃圾可安全删除; 唯一副作用 = 任务停留在
    同一失败运行超过裁剪窗时重报一条 (可接受的提醒语义)。错序/损坏条目一并清除。
    """
    cutoff = now - timedelta(days=_STATE_PRUNE_DAYS)
    for bucket in ("_alerts", "_exit_alert_ts"):
        for key in list(state.get(bucket, {})):
            if bucket == "_alerts" and key.startswith("project_completed_unproven|"):
                # 汇总键只报一次；7 天裁剪不得让它重报。
                continue
            try:
                if datetime.fromisoformat(state[bucket][key]) < cutoff:
                    del state[bucket][key]
            except (TypeError, ValueError):
                del state[bucket][key]


def _write_heartbeat(
    ok: bool,
    n_alerts: int,
    n_reruns: int,
    n_tasks: int,
    *,
    alert_send_failed: bool = False,
    n_undelivered: int = 0,
    blocked_reason: str = "",
    n_completed_unproven: int = 0,
    n_accepted_unverified: int = 0,
    receipt_unreadable: bool = False,
    ledger_unreadable: bool = False,
    incomplete_reason: str = "",
    host_takeover_attempt: bool = False,
    host_takeover_result: str = "",
) -> None:
    """落心跳（**告警面可观测性**是 2026-09-29 盲审 A1-3 补的面）。

    新增三字段（只增不删，既有字段语义一字不动）：

    - ``alert_send_failed`` —— 本轮是否有告警送出失败；
    - ``n_undelivered`` —— 送出失败条数（含重跑通知）；
    - ``blocked_reason`` —— 非空即「告警面阻塞」的人读原因。

    动因：告警出口 (``l3_alert``) 长期不可用时，哨兵每 5 分钟静默重试，旧心跳仍写
    ``{ok:false, n_alerts:0, ts 新鲜}`` —— 而 ``n_alerts`` 是**送去重后的新发条数**，
    告警全送不出去时它自然为 0，读方会读成「哨兵在跑、没告警」，与实情正相反。

    2026-11-19 补（审计 #10883 F4，只增不删）：``receipt_unreadable`` /
    ``ledger_unreadable`` / ``incomplete_reason`` 三个输入可读性字段。任一输入
    读不动 ⇒ 调用方传 ``ok=False`` 且 ``incomplete_reason`` 显式写「本轮未完整
    判定」；``n_tasks``/``n_alerts`` 仍是本轮真实检查/新发计数，不得清零冒充
    「没有任务」。``blocked_reason`` 语义不变（只讲告警送出阻塞）。
    """
    now = _project_now_cn()
    _HB_DIR.mkdir(parents=True, exist_ok=True)
    (_HB_DIR / "sentinel.json").write_text(
        json.dumps(
            {
                "ts": now.isoformat(timespec="seconds"),
                "date": now.date().isoformat(),
                "ok": ok,
                "n_tasks": n_tasks,
                "n_alerts": n_alerts,
                "n_reruns": n_reruns,
                "alert_send_failed": alert_send_failed,
                "n_undelivered": n_undelivered,
                "blocked_reason": blocked_reason,
                # 项目调度账本只读显现面 (只增不删): 无执行证据 completed 与
                # 无 runner 长期 submitted 的存量计数, 供值守/心跳消费方判读。
                "n_completed_unproven": n_completed_unproven,
                "n_accepted_unverified": n_accepted_unverified,
                # 输入可读性 (审计 #10883 F4, 只增不删): 「读不动」不得与
                # 「没有登记任务 / 零异常」混为一谈; incomplete_reason 非空
                # 即「本轮未完整判定」, 此时 ok 恒 false, 读方不得当健康。
                "receipt_unreadable": receipt_unreadable,
                "ledger_unreadable": ledger_unreadable,
                "incomplete_reason": incomplete_reason,
                # SCH-N26b②：哨兵主动接管留痕（只增不删）。attempted 只在真正调用接管
                # 窄入口的拍为真；result 是 completed/rejected/refused/... 及原因。
                "host_takeover_attempt": host_takeover_attempt,
                "host_takeover_result": host_takeover_result,
            },
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )


def main(argv: list[str] | None = None) -> int:
    now = _project_now_cn()
    tasks_raw = _fetch_tasks()
    table = _task_table()
    tasks = [{**t, "tier": table[t["name"]]} for t in tasks_raw if t.get("name") in table]
    dispatcher = next((t for t in tasks_raw if t.get("name") == _DISPATCHER_TASK), None)
    if not tasks:
        # 早退分支只走到 schtasks+收据这一步, 账本诊断未读 ⇒ 只回执收据成因;
        # 不用 _unreadable_inputs() 以免把上一轮残留的账本原因带进来。
        unreadable = {"receipt": _LAST_RECEIPT_ERROR} if _LAST_RECEIPT_ERROR else {}
        # 查询失败/无任务: 心跳标 false (心跳 watchdog 会告警停滞), 退出 1。
        # ★ 2026-09-29 P0 修复 —— 本早退分支此前**只写心跳、不发任何告警**:
        # 实机 sentinel.json 07:44/07:51 = {ok:false, n_tasks:0, n_alerts:0,
        # n_reruns:0}, 而 ts 新鲜 ⇒ 心跳 watchdog 的 age 判据通过、视为健康,
        # 于是「批次 ok=false / 对账 degraded 全跳过 / 退出码 rc=1」(同窗口
        # mynautilustrader_eod_reconcile rc=0x1, 报告写入 PermissionError)
        # 整条通道集体失明。故本路径必须发出**可投递**告警 —— 复用本文件唯一
        # 告警出口 _notify (→ l3_alert 双轨), 不新造通道; 正文含失败原因摘要。
        # 心跳字段语义不变 (ok=False 保留)。
        # 审计 #10883 F4: 收据读不动 ≠ 没有登记任务 —— 抬头、成因键、心跳
        # 三处都必须与「查询失败/无任务」分开, 否则读方会把「读不动」读成空表。
        head = (
            "schtasks 已返回空任务表且注册收据不可读"
            if unreadable.get("receipt") and not _LAST_FETCH_ERROR
            else "schtasks 任务查询失败/无已登记任务"
        )
        reason = (
            head
            + f" (分级表 {len(table)} 项, 查询原始 {len(tasks_raw)} 条"
            + (f", 原因 {_LAST_FETCH_ERROR}" if _LAST_FETCH_ERROR else "")
            + (
                f", {_UNREADABLE_LABELS['receipt']}不可读 {unreadable['receipt']}"
                if unreadable.get("receipt")
                else ""
            )
            + "); 本轮零检查/零重跑/零告警"
        )
        # 告警先于心跳落盘 (与主流程同序: 主流程也是 notify 之后才 _write_heartbeat)
        # —— 心跳写盘失败也不至于把唯一的告警吞掉。
        send_failed = False
        n_undelivered = 0
        try:
            state = _load_state()
            # 去重键**带成因类别**（A1-6）: 5 分钟节拍下同一成因不得刷屏, 但不同成因
            # （超时 / 无任务 / 坏 JSON …）不得互相压制, 且窗口外必须重报。
            if _alert_dedup_ok(_early_exit_key(), state, now):
                # F-07a 同款纪律: 送出成功才提交去重键 (失败 ⇒ 下轮同事件重报)
                sent = _notify(f"哨兵早退(零检查): {reason}") is not False
                send_failed = not sent
                n_undelivered = 1 if send_failed else 0
                if sent:
                    _save_state(state)
        except OSError:
            logging.getLogger(__name__).warning("早退告警/去重落盘失败", exc_info=True)
        _write_heartbeat(
            ok=False,
            n_alerts=0,
            n_reruns=0,
            n_tasks=0,
            alert_send_failed=send_failed,
            n_undelivered=n_undelivered,
            blocked_reason=_blocked_reason(send_failed, n_undelivered, 1),
            receipt_unreadable="receipt" in unreadable,
            incomplete_reason=_incomplete_reason(unreadable),
        )
        return 1
    diagnostics = _project_control_diagnostics()
    unreadable = _unreadable_inputs()
    incomplete_reason = _incomplete_reason(unreadable)
    result = check_and_repair(
        tasks,
        now,
        defer_alert_dedup=True,
        project_diagnostics=diagnostics,
        unreadable_inputs=unreadable,
        dispatcher_task=dispatcher,
        registration_window=_registration_window_active(now),
    )
    # F-07a (2026-09-28 告警送达专项批二): 告警去重键的提交推迟到送出之后 ——
    # 任一告警送出失败 (notify 返回 False/抛异常) 即不提交, 下轮同事件重报
    # (宁可重复, 不可静默丢失); 全部成功才落盘 ⇒ 防风暴语义保持。
    # reruns 是**动作记录**: 送达失败同样计数留痕（A1-3), 但其失败不阻塞去重键提交。
    alerts_failed, n_alerts_undelivered = _deliver(result["alerts"])
    reruns_failed, n_reruns_undelivered = _deliver(result["reruns"])
    send_failed = alerts_failed or reruns_failed
    n_undelivered = n_alerts_undelivered + n_reruns_undelivered
    if not alerts_failed:
        _commit_alert_dedup(result["alert_dedup_adds"])
    # 产出哨兵 (2026-09-17): 复用**本轮同一份 schtasks 快照**与同一个 now ——
    # 三源交叉印证的价值正来自同快门照 (各取各的会读到不同时刻的 LastResult)。
    # 不新建计划任务, 理由见 batch_output_sentinel 模块 docstring「宿主与调度」。
    # 异常一律吞掉: 产出哨兵是增补观测面, 绝不拖垮任务级巡检。
    n_output_reds = 0
    try:
        sys.path.insert(0, str(_ROOT / "scripts"))
        import batch_output_sentinel

        n_output_reds = len(batch_output_sentinel.run_once(now, tasks_raw=tasks_raw))
    except Exception:  # noqa: BLE001 —— 增补观测面, 失败不得影响主哨兵
        logging.getLogger(__name__).warning("产出哨兵执行失败", exc_info=True)
    control_counts = result["project_control"]
    takeover_report = result.get("host_takeover") or {}
    _write_heartbeat(
        # 审计 #10883 F4: 输入读不动 ⇒ 本轮判定不完整, 不得写 ok=true 冒充健康。
        # 任务级计数 (n_tasks/n_alerts/n_reruns) 仍按真实扫描结果落盘。
        ok=not incomplete_reason,
        n_alerts=len(result["alerts"]),
        n_reruns=len(result["reruns"]),
        n_tasks=len(tasks),
        alert_send_failed=send_failed,
        n_undelivered=n_undelivered,
        blocked_reason=_blocked_reason(
            send_failed, n_undelivered, len(result["alerts"]) + len(result["reruns"])
        ),
        n_completed_unproven=control_counts["completed_unproven"],
        n_accepted_unverified=control_counts["accepted_unverified"],
        receipt_unreadable="receipt" in unreadable,
        ledger_unreadable="ledger" in unreadable,
        incomplete_reason=incomplete_reason,
        host_takeover_attempt=bool(takeover_report.get("attempted")),
        host_takeover_result=(
            f"{takeover_report.get('status')}: {takeover_report.get('reason')}"
            if takeover_report.get("attempted")
            else ""
        )[:300],
    )
    # 有告警/有重跑/有**现存产出红项** → 退出 1 (交 schtasks 外部观察)。
    # 注: result["alerts"] 经去重过滤 (只含本轮新发), 而产出红项是**存量**口径
    # —— 故本退出码在存量未清时恒为 1, 与 intel_watchdog.check 的状态型口径一致
    # (task_sentinel 自身 rc=1 已在 _OK_RESULT_OVERRIDES 放行)。
    return 1 if (result["alerts"] or result["reruns"] or n_output_reds) else 0


if __name__ == "__main__":
    sys.exit(main())
