"""门禁健康只读路由 (CI SPEC R17/AR-04, 2026-08-27)。

只读聚合 .gate-master/* 与 gate_junit/latest.json 供 Web 门禁健康页消费:
- `gate_junit/latest.json` 由此从「写而不读孤儿」(AR-04②) 转正;
- 兜底红/心跳/周频/真连三班结果从「人跑 --status」升级为页面可见。

全部 GET 只读; 任何文件缺失/损坏返回 exists=false 或空列表, **绝不抛**
(Web 无引擎/无门禁产物时页面仍渲染 degraded, 不炸服务)。
"""

from __future__ import annotations

import json
import logging
import os
import re
from pathlib import Path
from typing import Any

from fastapi import APIRouter
from fastapi import HTTPException

from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.common.unknown import is_unknown

gate_health_router = APIRouter(tags=["gate"])

logger = logging.getLogger("web.gate_health")

_MY = Path(__file__).resolve().parents[2]  # my_trader

#: l3_alert 的真实写入面（各 scripts/*.py 的 ``notify("<来源> ...")`` 标签）。
#: 查询值只接受这里登记的值，任意文本一律 422（GP-13，2026-12-09）——
#: 筛选器不是自由文本检索，未登记的值只会筛出空结果，不猜配。
_ALERT_SOURCES = frozenset(
    {
        "task-sentinel",  # task_health_sentinel._notify
        "intel-watchdog",  # intel_watchdog_alerting / intel_batch_watchdog
        "batch-output-sentinel",  # batch_output_sentinel._notify
        "slow周频",  # slow_weekly_gate
        "project-scheduler",  # project_scheduler._notify_l3
        "L3兜底",  # daily_master_gate 告警桥
    }
)

#: 真实写入的级别（``daily_master_gate._send_heartbeat_push(level=...)``）。
_ALERT_LEVELS = frozenset({"critical", "info"})

#: l3_alert 行格式：``[ISO 时间戳] [标签] 正文``；首个方括号恒为时间戳。
_ALERT_TAG_RE = re.compile(r"^\[[^\]]*\]\s*\[([^\]]+)\]")


def _gate_home() -> Path | None:
    """门禁产物根；本机不是门禁机器时返回 ``None``。

    R11-A-1（2026-09-23 第十一波复核）: 本模块被无条件注册进 Web
    （``web_monitor/app.py``），但 ``scripts/bootstrap_gate_env`` **不随发行包**
    （``scripts/stage_windows_release_tree.py`` 的 ``TASK_SCRIPTS_EXCLUDED``，
    理由=门禁隔离 venv 自举与客户运行期无关）。旧实现是**裸 import** ⇒ 客户机
    打开「门禁健康」页即 500（ModuleNotFoundError），且前端把 500 渲染成
    「Web 未连引擎或后端未就绪」——一句与真实原因无关的话。

    现改为**路由级降级**：拿不到权威根就返回 ``None``，端点回
    ``available=False``（200 + 完整空骨架，见 ``gate_summary``），页面如实说明。
    规范根只走 ``canonical_root()`` 唯一权威实现（path_home_authority.md）,
    与 daily_master_gate / xtquant_live_gate 同源 —— 不复制算法。
    """
    try:
        from scripts.bootstrap_gate_env import canonical_root
    except ImportError:
        logger.debug("bootstrap_gate_env 不在本环境（非门禁机器），门禁页降级渲染")
        return None

    return canonical_root() / ".gate-master"


def _read_json(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        logger.debug("门禁产物缺失/损坏 (degraded 渲染): %s", path)
        return None


def _read_jsonl_tail(path: Path, limit: int) -> list[dict] | Unknown:
    """jsonl 尾部 N 行 (逐行容错, 只读尾部 chunk 不整读大文件).

    T3 审计修正 (2026-09-15): 旧实现 ``f.readlines()`` 整读全文件, 与 docstring
    「不整读」承诺相悖; history.jsonl 逐日追加, Web 进程每请求全量入内存。
    现改为从文件尾 seek 一个 chunk (64KB 或 limit×8KB 取大) 解析尾部行;
    截断落在行中时丢弃首段残行 (除非 chunk 已覆盖文件头)。

    exec-20260926: 文件不存在 = 确定空（``FileNotFoundError``）→ ``[]``；
    文件**存在但不可读**（其余 OSError）→ ``Unknown``（调用方以
    ``*_available=False`` 占位，区别于「无历史」）。
    """
    try:
        with path.open("rb") as f:
            size = f.seek(0, os.SEEK_END)
            chunk = min(size, max(64 * 1024, limit * 8192))
            f.seek(max(0, size - chunk))
            data = f.read(chunk)
    except FileNotFoundError:
        logger.debug("门禁历史尚未创建 (确定无历史): %s", path)
        return []
    except OSError:
        logger.warning("门禁历史不可读 (读值未知): %s", path)
        return Unknown("gate history unreadable")
    text = data.decode("utf-8", errors="replace")
    lines = text.splitlines()
    if size > chunk and lines:
        lines = lines[1:]  # 首行可能是截断残行
    out: list[dict] = []
    for line in lines[-limit:]:
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            logger.debug("门禁历史行损坏已跳过: %s", path)
            continue
    return out


def _alert_tag(line: str) -> str | None:
    """取 l3_alert 写入的第二个方括号标签；无结构行返回 ``None``。"""
    match = _ALERT_TAG_RE.match(line)
    return match.group(1) if match else None


def _keep_alert_line(line: str, source: str | None, level: str | None) -> bool:
    """按来源/级别保留告警行；无结构行保守保留（不猜来源、不猜级别）。

    标签命中来源集合但非所选来源 → 丢弃；标签命中级别集合但非所选级别 → 丢弃。
    其它情况（时间戳外无标签、``[webhook:…]`` 标记行、正文续行、未知标签）一律保留，
    避免把「无法判定」误当「不匹配」。
    """
    tag = _alert_tag(line)
    if source is not None and tag in _ALERT_SOURCES and tag != source:
        return False
    return not (level is not None and tag in _ALERT_LEVELS and tag != level)


def _read_text_tail(
    path: Path,
    limit: int,
    *,
    source: str | None = None,
    level: str | None = None,
) -> list[str]:
    """纯文本日志尾部 N 行 (与 _read_jsonl_tail 同款 chunk 策略, 行不做 json 解析).

    AW-4（告警接线审计 2026-09-16）：CI_ALERTS.log 此前「写而不读」——
    intel watchdog / task sentinel / daily gate / slow gate 四路告警全部
    汇入 l3_alert 这个单点, 本地轨却没有任何机器消费者。此处转正为
    Web 门禁健康页可见。

    GP-13（2026-12-09）：来源/级别筛选必须**先作用于已读日志，再取尾 N 行**；
    否则窗口外的目标来源会被 20 行截断丢掉。此处从文件尾向前分块累积，直到
    命中 ``limit`` 行或覆盖文件头，无结构行保守保留（见 ``_keep_alert_line``）。
    """
    try:
        with path.open("rb") as f:
            size = f.seek(0, os.SEEK_END)
            chunk = max(64 * 1024, limit * 8192)
            end = size
            data = b""
            while True:
                start = max(0, end - chunk)
                f.seek(start)
                data = f.read(end - start) + data
                lines = data.decode("utf-8", errors="replace").splitlines()
                if start > 0 and lines:
                    lines = lines[1:]  # 首行可能是截断残行
                kept = [ln for ln in lines if ln.strip() and _keep_alert_line(ln, source, level)]
                if len(kept) >= limit or start == 0:
                    return kept[-limit:]
                end = start
    except OSError:
        logger.debug("告警日志缺失 (degraded 渲染): %s", path)
    return []


def _customer_alerts_tail(
    limit: int, *, source: str | None = None, level: str | None = None
) -> list[str]:
    """无门禁环境时读 ``CI_ALERTS.log`` 尾部；落点唯一权威是 ``l3_alert.alerts_log_path``。"""
    try:
        from scripts.l3_alert import alerts_log_path
    except ImportError:
        logger.warning("l3_alert 不可导入，门禁页降级态无法读取告警流水", exc_info=True)
        lines: list[str] = []
    else:
        lines = _read_text_tail(alerts_log_path(), limit, source=source, level=level)
    return lines


def _reject_unknown_alert_filters(source: str | None, level: str | None) -> None:
    """查询值只接受写入面登记的来源/级别；其余一律 422（GP-13）。"""
    if source is not None and source not in _ALERT_SOURCES:
        raise HTTPException(status_code=422, detail="source 只接受写入面登记的告警来源")
    if level is not None and level not in _ALERT_LEVELS:
        raise HTTPException(status_code=422, detail="level 只接受写入面登记的告警级别")


@gate_health_router.get("/api/gate/summary", response_model=dict[str, Any])
def gate_summary(source: str | None = None, level: str | None = None) -> dict[str, Any]:
    _reject_unknown_alert_filters(source, level)
    home = _gate_home()
    if home is None:
        # 降级载荷**保持与正常态同构**（各键齐备、数组为空），而不是只回两三个键：
        # 前端按 `summary.history_tail.length` 直接取值，缺键会在渲染期抛
        # TypeError（门禁机器上永远看不到，客户机才炸）——降级路径同样要能渲染。
        return {
            "available": False,
            "reason": "gate_home_unavailable",
            "detail": "本机无门禁环境（门禁页仅开发/值守机可用）",
            "daily_latest": None,
            "daily_heartbeat": None,
            "gate_junit": None,
            "history_tail": [],
            "history_tail_available": False,
            "slow_history_tail": [],
            "slow_history_tail_available": False,
            "xtquant_live_tail": [],
            "xtquant_live_tail_available": False,
            # 客户态无门禁环境，但哨兵 / intel watchdog 的告警仍经 l3_alert 落在 STATE 根：
            # 降级态照样透出尾部（2026-11-25：27 个任务被物理禁用，告警只落盘、界面无处可看）。
            "ci_alerts_tail": _customer_alerts_tail(20, source=source, level=level),
        }
    # 三条 jsonl 尾读：文件不可读时置 ``[]`` 占位 + ``*_available=False``
    # （保持数组契约供前端 ``.length`` 渲染，同时把「无历史」与「目录故障」分开）
    history_tail = _read_jsonl_tail(home / "history.jsonl", 5)
    slow_history_tail = _read_jsonl_tail(home / "slow_history.jsonl", 3)
    xtquant_live_tail = _read_jsonl_tail(home / "xtquant_live_history.jsonl", 3)
    return {
        "available": True,
        "reason": "",
        "detail": "",
        # L3 每日兜底: 最近一轮裁决 + 最近一次成功心跳 (豁免健康度依据)
        "daily_latest": _read_json(home / "latest.json"),
        "daily_heartbeat": _read_json(home / "last_success.json"),
        # 增量门禁 junit 汇总 (AR-04② 消费方)
        "gate_junit": _read_json(_MY / "gate_junit" / "latest.json"),
        # 三线历史尾部 (人读分诊材料)
        "history_tail": [] if is_unknown(history_tail) else history_tail,
        "history_tail_available": not is_unknown(history_tail),
        "slow_history_tail": [] if is_unknown(slow_history_tail) else slow_history_tail,
        "slow_history_tail_available": not is_unknown(slow_history_tail),
        "xtquant_live_tail": [] if is_unknown(xtquant_live_tail) else xtquant_live_tail,
        "xtquant_live_tail_available": not is_unknown(xtquant_live_tail),
        # l3_alert 本地轨尾部 (AW-4: CI_ALERTS.log 从写而不读转正)
        "ci_alerts_tail": _read_text_tail(home / "CI_ALERTS.log", 20, source=source, level=level),
    }
