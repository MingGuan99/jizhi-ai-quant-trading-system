"""paper 泳道存活性 watchdog —— runner 静默死亡后的窗口内自救与告警.

背景 (2026-09-15/16 排查, 见 docs/ 与台账): ``PAPER-PF-001`` 的 runner 在 09-14
与 09-15 各静默死亡两次, 当日日报缺失、策略整个下午不再交易。死亡形态三条互证:

- 进程内无 Python traceback (``logs/paper_portfolio_error.log`` 不存在 ——
  ``__main__`` 的兜底 except 没被触发);
- Windows 事件日志里该进程无崩溃记录 (09-14 两次死亡当天零 WER 记录;
  09-15 的两条 ``component.pyd`` / ``c0000409`` 崩溃与死亡时刻对不上);
- 退出路径 (各处 ``sys.exit(2)`` / 空池 ``return``) 都会写 ``refused`` /
  ``skipped`` 心跳, 与现场残留的 ``running`` 心跳不符。

即带外硬杀 (taskkill 族 / 外部会话清理), **进程内无解**。EOD 带外恢复
(``run_paper_portfolio --recover-eod``, 2026-09-16 已合) 保证日报不缺失, 但
**不恢复交易**: 窗口内死亡到 15:20 恢复之间, 泳道静默罢工数小时且无人知晓。

本模块补这一环: 交易窗口内周期探活, 命中所定义的「异常死亡」时按**已注册的
计划任务**重启 (有界), 并发告警。判活/重启口径与 mc 泳道 watchdog
(``intel.momentum_confirm.watchdog``) 同款; 但纸面泳道的重启入口唯一权威是
计划任务本身 —— 不在此重写 pythonw 命令行与实盘门控 env 头
(``register_intel_scheduled_tasks._paper_live_gate_bat_extra`` 的三条 ``set …=0``),
避免出现第二条会漂移的启动路径 (权威源唯一)。

不编造: 窗口外 / 非交易日 / 当日日报已出 / 心跳新鲜 running / 当日终态
(``skipped``/``refused``/``stopped``) 一律不动作; 触到重启上限后只告警不再重启,
等人工裁决 —— 不把「反复崩溃」粉饰成「一直在跑」。

用法::

    python -m my_trader_pkg.paper_watchdog              # pf 泳道 (默认)
    python -m my_trader_pkg.paper_watchdog --lane lt    # 长线池泳道
    python -m my_trader_pkg.paper_watchdog --dry-run    # 只判不重启
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import subprocess
import sys
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_bool, env_str
from my_trader_pkg.paper_runner_guard import acquire_lane_lock, release_lane_lock
from my_trader_pkg.run_paper_portfolio import (
    PaperLane,
    _heartbeat_running_fresh,
    lane_heartbeat_path,
    lane_report_dir,
    resolve_lane,
)

logger = logging.getLogger("intel.paper_watchdog")

# 守卫窗: 09:30/09:32 两条泳道各自拉起, 09:35 起才判活 (避开发起竞态);
# 15:05 = runner 内部自停时刻, 之后由 --recover-eod 接管, watchdog 不再动作。
_GUARD_AFTER = _dt.time(9, 35)
_GUARD_BEFORE = _dt.time(15, 5)

# 单日重启上限: 达到即停手只告警。设 2 是因为「重启一次就活到收盘」是正常修复,
# 而连续两次仍死说明根因未除, 继续重启只会反复制造冷启动持仓缺口。
MAX_RELAUNCH_PER_DAY = 2

# 泳道 → 计划任务名 (重启入口唯一权威: 复用注册器写下的命令行与门控 env 头)。
TASK_BY_LANE: dict[str, str] = {
    "pf": "mynautilustrader_paper_portfolio",
    "lt": "mynautilustrader_paper_lt",
}

# 心跳终态: runner 主动收工 (空池/拒启/自停) —— 属于设计内停机, 不得重启。
_TERMINAL_STATUS = frozenset({"skipped", "refused", "stopped"})

_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)
_SUBPROC_TIMEOUT = 20.0


def _now() -> _dt.datetime:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn()


def in_guard_window(now: _dt.datetime) -> bool:
    """是否处于探活窗口 (含端点, 与 runner 内部自停时刻对齐)."""
    return _GUARD_AFTER <= now.time() <= _GUARD_BEFORE


def is_trading_day_today(now: _dt.datetime) -> bool:
    """给定时刻所在日是否 A 股交易日 (``is_trading_day`` 吃 datetime, 非 date)."""
    from my_trader_pkg.market.trading_session import is_trading_day

    return bool(is_trading_day(now))


def report_path(lane: PaperLane, today: _dt.date) -> Path:
    return lane_report_dir(lane) / f"paper_{today.strftime('%Y%m%d')}.json"


def state_path(lane: PaperLane) -> Path:
    """watchdog 自身状态 (当日重启计数), 与 runner 心跳分开防互覆."""
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    return cfg.heartbeat_dir / f"paper_watchdog_{lane.name}.json"


def _read_json_object(path: Path, *, what: str) -> dict[str, Any] | Unknown:
    """读 JSON 对象文件的三态结果 (heartbeat / watchdog 状态共用).

    - 文件不在 → ``{}`` (确定「无此文件」语义, 由调用方解释);
    - 存在但读不动/不是 JSON 对象 → ``Unknown`` (状态不可知, **禁止折叠成空值**);
    - 正常 → 对象本身。

    ``exists()`` 与读取之间的删除竞态落进 OSError 分支 → 当轮按 Unknown 处理
    (只告警不动作), 下一轮文件仍缺即正常走「无文件」路径, 自愈一个周期 ——
    换来的是**没有任何 except 处理器返回确定空值** (棘轮 ``fail_open_returns``)。
    """
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        # 三态纪律 (common/unknown.py 权威): 把「读不出来」折叠成「无数据」会让
        # watchdog 拿读不准的信号去杀/拉活实例 —— guard 类消费点禁止的 fail-open。
        return Unknown(f"{what} 读取失败: {type(exc).__name__}: {exc}")
    if not isinstance(payload, dict):
        return Unknown(f"{what} 非 JSON 对象: {type(payload).__name__}")
    return payload


def _load_heartbeat(lane: PaperLane) -> dict[str, Any] | Unknown:
    """读 runner 心跳 (缺失视为「无心跳」, 读不动视为「不可知」)."""
    return _read_json_object(lane_heartbeat_path(lane), what="心跳")


def _read_state(lane: PaperLane) -> dict[str, Any] | Unknown:
    """读 watchdog 自身状态 (当日重启计数)."""
    return _read_json_object(state_path(lane), what="watchdog 状态")


def _write_state(lane: PaperLane, payload: dict[str, Any]) -> None:
    """watchdog 状态兼自身心跳落盘 (ts/date + 业务字段, 排障四查同款三件套).

    **不写 runner 的心跳文件** —— 那是本模块判活的输入, 自写会把自己的
    观测对象覆盖掉 (判活恒「新鲜 running」= 永久失明)。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json

    try:
        atomic_write_json(state_path(lane), payload)
    except Exception as exc:  # 状态落盘失败不得阻断探活/告警
        logger.warning("watchdog 状态落盘失败 (non-fatal): %s", exc)


def classify(lane: PaperLane, today: _dt.date) -> str:
    """判活四态 —— 消费侧唯一判据, 避免各处各写一套 if.

    - ``done``: 当日日报已落盘 (runner 已收工, 无论死活都不动);
    - ``alive``: 心跳 ``running`` 且新鲜 (10 分钟内有更新);
    - ``terminal``: 心跳日期为当日且状态属主动收工集 (设计内停机);
    - ``unknown``: 心跳存在但读不动 —— **不判死也不重启** (guard 类 fail-closed:
      状态不可知时动手重启等于拿一个读不准的信号去杀/拉活实例), 只告警待人判;
    - ``dead``: 其余 (心跳缺失/陈旧/日期非当日) = 异常死亡, 需要自救。
    """
    if report_path(lane, today).exists():
        return "done"
    if _heartbeat_running_fresh(lane):
        return "alive"
    hb = _load_heartbeat(lane)
    if is_unknown(hb):
        return "unknown"
    same_day = str(hb.get("date") or "").replace("-", "") == today.strftime("%Y%m%d")
    if same_day and str(hb.get("status") or "") in _TERMINAL_STATUS:
        return "terminal"
    return "dead"


def _alert(title: str, message: str, *, level: str = "warning") -> None:
    """告警经 alert_notifier 单源投递; 未配渠道时静默跳过 (不阻断探活)."""
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(title=title, message=message, level=level, category="paper_lane")
    except Exception as exc:  # 告警失败不得让 watchdog 自身崩
        logger.warning("告警发送失败 (non-fatal): %s", exc)


def _relaunch(task_name: str) -> tuple[bool, str]:
    """按计划任务重启泳道 (复用注册器写下的 bat/env 头, 不另起启动路径)."""
    try:
        r = subprocess.run(  # nosec B607 —— schtasks 为 Windows 系统命令, 任务名为本模块常量
            ["schtasks", "/run", "/tn", task_name],
            capture_output=True,
            check=False,
            text=True,
            encoding="gbk",
            errors="replace",
            timeout=_SUBPROC_TIMEOUT,
            creationflags=_NO_WINDOW,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        return False, f"schtasks 调用失败: {type(exc).__name__}: {exc}"
    if r.returncode != 0:
        return False, (r.stderr or r.stdout or "").strip() or f"rc={r.returncode}"
    return True, "ok"


def check_and_heal(
    lane: PaperLane | str | None = None,
    *,
    now: _dt.datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """单轮探活 + 自救 (计划任务 stdout 与测试共用同一入口); 结果兼作自身心跳."""
    active = resolve_lane(lane)
    row = _heal_once(active, now=now, dry_run=dry_run)
    _write_state(
        active,
        {
            "ts": row.get("ts"),
            "date": row.get("date"),
            "status": "running",
            "lane": active.name,
            "state": row.get("state"),
            "action": row.get("action"),
            "relaunch_n": row.get("relaunch_n"),
            "reason": row.get("reason"),
        },
    )
    return row


def _heal_once(
    active: PaperLane,
    *,
    now: _dt.datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    # 守卫窗与「当日」必须以 Asia/Shanghai 民用日历为准：``astimezone()`` 无参
    # 会转到机器本地时区，海外/UTC 机器上 10:00(+08) 会落到窗口外甚至前一天，
    # 使整条探活判定失明（2026-11-12 L3 门禁实证）。
    from my_trader_pkg.common.tz_utils import CN_TZ

    raw = now or _now()
    stamp = raw.replace(tzinfo=CN_TZ) if raw.tzinfo is None else raw.astimezone(CN_TZ)
    today = stamp.date()
    date_str = today.isoformat()
    row: dict[str, Any] = {
        "ts": stamp.isoformat(),
        "lane": active.name,
        "date": date_str,
        "state": None,
        "action": "none",
        "relaunch_n": 0,
        "reason": "",
    }

    if env_bool("PAPER_WATCHDOG_DISABLED"):
        row["reason"] = "watchdog_disabled"
        return row
    if not is_trading_day_today(stamp):
        row["reason"] = "non_trading_day"
        return row
    if not in_guard_window(stamp):
        row["reason"] = "outside_guard_window"
        return row

    state = classify(active, today)
    row["state"] = state
    if state in {"done", "alive", "terminal"}:
        row["reason"] = state
        return row
    if state == "unknown":
        # guard 类 fail-closed: 心跳读不动时既不判死也不重启, 只把「看不清」喊出来
        row["action"] = "alert_only"
        row["reason"] = "heartbeat_unreadable"
        _alert(
            f"paper 泳道 {active.name} runner 状态不可读 (watchdog 不动作)",
            f"{active.account_id} 心跳文件存在但读不动, 无法判定存活; "
            "本模块按三态纪律不判死也不重启 (防拿读不准的信号杀/拉活实例)。"
            "请人工核查心跳文件与磁盘健康。",
            level="critical",
        )
        return row

    # state == "dead": 当日仍未收工而进程已不在 —— 先留痕 (状态文件按日归零)
    prior = _read_state(active)
    if is_unknown(prior):
        # 读不出当日重启计数 ⇒ 无法保证「有界重启」⇒ 不动手 (否则可能无限重启)
        row["action"] = "alert_only"
        row["reason"] = "state_unreadable"
        _alert(
            f"paper 泳道 {active.name} runner 判死但重启计数不可读 (watchdog 不动作)",
            f"{active.account_id} 心跳判定为异常死亡, 但 watchdog 状态文件读不动"
            f" ({prior}) —— 无法保证单日重启上限, 按纪律不重启。请人工核查后手动拉起。",
            level="critical",
        )
        return row
    prior_date = str(prior.get("date") or "")
    relaunch_n = int(prior.get("relaunch_n") or 0) if prior_date == date_str else 0
    row["relaunch_n"] = relaunch_n

    hb = _load_heartbeat(active)
    if is_unknown(hb):
        hb_desc = f"心跳不可读 ({hb})"
    elif hb:
        hb_desc = f"心跳 ts={hb.get('ts')} status={hb.get('status')} date={hb.get('date')}"
    else:
        hb_desc = "无心跳文件"

    if relaunch_n >= MAX_RELAUNCH_PER_DAY:
        row["action"] = "alert_only"
        row["reason"] = "relaunch_cap_reached"
        _alert(
            f"paper 泳道 {active.name} runner 反复死亡 (已达重启上限)",
            f"{active.account_id} 当日第 {relaunch_n} 次重启后仍死亡, 停止自动重启。"
            f"{hb_desc}。日报由 15:20 EOD 恢复兜底, 但当日不再交易 —— 需人工排障。",
            level="critical",
        )
        return row

    if dry_run:
        row["action"] = "would_relaunch"
        row["reason"] = "dry_run"
        return row

    # 单飞锁二次确认: 心跳可能恰好处于写盘间隙, 锁能挡住「活实例被判死」的误重启。
    lock = acquire_lane_lock(active.name)
    if not lock.acquired and lock.reason != "disabled":
        row["action"] = "skip"
        row["reason"] = f"lock_held({lock.reason})"
        return row
    try:
        # 抢到锁后再判一次: 抢锁期间原实例可能已恢复心跳 (避免自己把它杀掉)
        if classify(active, today) != "dead":
            row["action"] = "skip"
            row["reason"] = "recovered_after_lock"
            return row
        task_name = TASK_BY_LANE.get(active.name, "")
        if not task_name:
            row["action"] = "alert_only"
            row["reason"] = "no_registered_task"
            _alert(
                f"paper 泳道 {active.name} runner 死亡且无注册任务可重启",
                f"{hb_desc}。TASK_BY_LANE 缺 {active.name} 映射, 需人工拉起。",
                level="critical",
            )
            return row
        ok, detail = _relaunch(task_name)
        row["action"] = "relaunch" if ok else "relaunch_failed"
        row["reason"] = detail
        row["relaunch_n"] = relaunch_n + 1 if ok else relaunch_n
        if ok:
            logger.warning(
                "paper 泳道 %s runner 已判死 (%s), 已重启计划任务 %s (当日第 %d 次)",
                active.name,
                hb_desc,
                task_name,
                row["relaunch_n"],
            )
            _alert(
                f"paper 泳道 {active.name} runner 静默死亡, 已自动重启",
                f"{active.account_id} 在窗口内被判定死亡 ({hb_desc}), "
                f"已触发计划任务 {task_name} (当日第 {row['relaunch_n']} 次)。"
                "注意: Sandbox 不持久, 重启会按 journal 留痕冷启动持仓缺口。",
                level="warning",
            )
        else:
            logger.error("paper 泳道 %s runner 重启失败: %s", active.name, detail)
            _alert(
                f"paper 泳道 {active.name} runner 重启失败",
                f"{hb_desc}; 计划任务 {task_name} 触发失败: {detail}",
                level="critical",
            )
        return row
    finally:
        if lock.acquired:
            release_lane_lock(active.name)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="paper 泳道存活性 watchdog")
    parser.add_argument("--lane", default="", help="pf | lt (缺省 pf; 也读 PAPER_POOL_SOURCE)")
    parser.add_argument("--dry-run", action="store_true", help="只判定不重启")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    )
    lane_arg = args.lane.strip() or env_str("PAPER_POOL_SOURCE", "").strip() or None
    try:
        active = resolve_lane(lane_arg)
    except ValueError as exc:
        logger.error("泳道解析失败 (fail-closed): %s", exc)
        return 2
    row = check_and_heal(active, dry_run=bool(args.dry_run))
    logger.info(
        "paper watchdog lane=%s state=%s action=%s relaunch_n=%s %s",
        row["lane"],
        row["state"],
        row["action"],
        row["relaunch_n"],
        row["reason"],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
