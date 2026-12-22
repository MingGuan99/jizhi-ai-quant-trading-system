"""授权到期提醒（R11-C-2，2026-09-23 第十一波缺口复核）。

缺口
====
到期后的行为是好的（fail-closed，引擎拒绝启动）；**缺的是「到期前零提醒」** ——
全仓没有任何 ``days_left`` 类告警，客户在授权过期的当天才会发现引擎起不来，
而那天往往就是交易日开盘。本模块补这一环：剩余 ≤30 天 warning、≤7 天 critical，
在 **web 启动时** 与 **每日 08:00** 各查一次，走既有 ``send_alert`` 渠道。

设计约束
========
1. **不重复刷屏**：同一「日期 + 档位」只发一次（状态落 ``<state_root>/data/``）。
   进程重启不会重发；档位从 warning 升到 critical 会再发一次（升级必须可见）。
2. **不影响启动**：整条链任何异常都只记日志 —— 提醒是增值功能，
   绝不能让 Web Monitor 起不来（对齐 ``inspect_license_file`` 的「不抛」原则）。
3. **不判定真假授权**：剩余天数只在签名可信时才有值（``days_left is None``
   一律不提醒），已过期也不在此处刷 —— 已过期由 fail-closed 自己承担，
   不是「提醒」的职责（且此时代理已被拒绝启动）。

调用点
======
``web_monitor/app.py`` 的 ``lifespan``：``start_license_watch()`` / ``stop_license_watch()``。
"""

from __future__ import annotations

import contextlib
import json
import logging
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.license import expiry_alert_level
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("web.license_watch")

#: 每日例行检查时刻（本地时间，开盘前）。
DAILY_CHECK_HOUR = 8

#: 到期提醒状态文件名（落 ``<state_root>/data/``，抗重启去重）。
_ALERT_STATE_FILENAME = "license_expiry_alert_state.json"

_stop_event: threading.Event | None = None
_watch_thread: threading.Thread | None = None


def _state_root() -> Path:
    """用户可写状态根（与 ``data_admin`` 同源：runtime_paths 唯一权威）。"""
    try:
        from my_trader_pkg.common.runtime_paths import terminal_state_root

        return terminal_state_root()
    except Exception:
        logger.debug("runtime_paths 不可用，回落用户主目录", exc_info=True)
        return Path.home() / "jizhi-ai-quant-public"


def _alert_state_path() -> Path:
    return _state_root() / "data" / _ALERT_STATE_FILENAME


def _read_alert_state() -> dict[str, Any]:
    """读去重状态；文件缺失/损坏都当作「没发过」，不抛。"""
    path = _alert_state_path()
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        logger.warning("到期提醒状态文件损坏，按未发送处理: %s", path)
        return {}
    return raw if isinstance(raw, dict) else {}


def _write_alert_state(state: dict[str, Any]) -> None:
    """写去重状态；失败只记日志（写入失败退化为「可能重发」而非「不发」）。"""
    path = _alert_state_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            # allow_nan=False：去重状态里出现 NaN 只可能是上游数据坏，宁可写失败
            # （下方 except 已兜住，退化为「可能重发」）也不留一份读不回的状态文件。
            json.dumps(state, ensure_ascii=False, allow_nan=False),
            encoding="utf-8",
        )
    except Exception:
        logger.warning("到期提醒状态写入失败（本次去重失效）: %s", path, exc_info=True)


def current_license_status() -> dict[str, Any]:
    """取当前授权状态块 —— 复用 ``/api/license`` 的同一实现，不另立判据。

    惰性 import 规避 ``web_monitor.routers.*`` 的加载期副作用（路由模块导入
    时会建 router 对象；本模块在 lifespan 里被调用，此时载入是安全的）。
    """
    from .routers.data_admin import _license_status

    return _license_status()


def evaluate_expiry_alert(
    status: dict[str, Any],
    *,
    today: str,
    last: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """纯函数：给定授权状态与去重状态，决定「此刻该不该发、发什么」。

    返回 ``None`` = 不提醒；否则返回 ``{level, title, message, dedupe}``。

    去重键是 ``(today, level)``：同日同档只发一次；档位升级（warning→critical）
    会再发一次 —— 升级正是最该被看见的时刻。
    """
    level = expiry_alert_level(status.get("days_left"))
    if level is None:
        return None
    prev = last or {}
    if prev.get("last_date") == today and prev.get("last_level") == level:
        return None
    days_left = int(status["days_left"])
    expires_at = str(status.get("expires_at") or "未知")
    if level == "critical":
        title = f"授权即将到期：剩余 {days_left} 天"
    else:
        title = f"授权到期提醒：剩余 {days_left} 天"
    return {
        "level": level,
        "title": title,
        "message": (
            f"本机授权将于 {expires_at} 到期（剩余 {days_left} 天）。"
            "到期后引擎按 fail-closed 拒绝启动，终端将无法交易。"
            "请在「设置 → 关于 / 数据管理」录入续期后的授权码，或联系支持续费。"
        ),
        "dedupe": {"last_date": today, "last_level": level, "days_left": days_left},
    }


def check_license_expiry(
    *,
    now: datetime | None = None,
    sender: Callable[..., Any] | None = None,
    status: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """执行一次到期检查；返回 ``{checked, alerted, level, days_left}`` 供测试断言。

    参数都可注入（``now`` / ``status`` / ``sender``），便于在单测里造
    「剩余 -3 / -20 / -60 天」——即验收钉子要求的三档。

    ``days_left`` 为负（已过期）时 ``expiry_alert_level`` 返回 ``None``，
    本函数不告警：过期由 fail-closed 自身可见，重复报只会稀释告警信道。
    """
    ts = now if now is not None else datetime.now(CN_TZ)
    try:
        cur = status if status is not None else current_license_status()
    except Exception:
        logger.exception("授权状态读取失败，跳过本次到期检查")
        return {"checked": False, "alerted": False, "reason": "status_error"}
    decision = evaluate_expiry_alert(cur, today=ts.strftime("%Y%m%d"), last=_read_alert_state())
    if decision is None:
        return {
            "checked": True,
            "alerted": False,
            "level": None,
            "days_left": cur.get("days_left"),
        }
    if sender is None:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        sender = send_alert
    try:
        send_result = sender(
            decision["title"],
            decision["message"],
            level=decision["level"],
            category="license",
        )
    except Exception:
        # 渠道失败不改去重状态：下次仍会尝试，避免「静默丢掉唯一一次提醒」。
        logger.exception("到期告警发送失败（将不写去重状态，下次重试）")
        return {
            "checked": True,
            "alerted": False,
            "level": decision["level"],
            "days_left": cur.get("days_left"),
            "reason": "send_failed",
        }
    # 渠道级失败**不抛异常**（notifier 内部吞掉后按渠道返回 False）—— 须按
    # 返回值判送达：全渠道 False 视为未送达，不写去重（次日重试），防「唯一的
    # 到期提醒被吞、去重状态照写 ⇒ 该档提醒彻底丢失」（2026-10-01 G11 审计清偿；
    # 与上方 except 分支同向：发送面任何失败都不消耗当日唯一一次提醒）。
    # 24h 审计 2026-10-01（同日复审）：notifier 还会返回**哨兵形态**——
    # ``{"_silent": True}``（非 critical 且非交易时段静默）/``{"_deduped": True}``
    # （去重窗内抑制）——这些键不代表本次真实送达。license 日检固定 08:00
    # （开盘前），warning 档每次都拿到 _silent；若按 any(values()) 判为已送达
    # 并写去重，整档提醒在日检路径上结构性零送达。判送达必须排除 ``_`` 前缀
    # 哨兵键，只认真实渠道键。
    delivered = isinstance(send_result, dict) and any(
        v for k, v in send_result.items() if not k.startswith("_")
    )
    if not delivered:
        if isinstance(send_result, dict) and any(k.startswith("_") for k in send_result):
            reason = "send_suppressed"
            logger.warning(
                "到期告警被静默/去重哨兵抑制（%s），不写去重状态，下次检查重试", send_result
            )
        else:
            reason = "send_all_channels_failed"
            logger.warning("到期告警全部渠道送达失败（%s），不写去重状态，次日重试", send_result)
        return {
            "checked": True,
            "alerted": False,
            "level": decision["level"],
            "days_left": cur.get("days_left"),
            "reason": reason,
        }
    _write_alert_state(decision["dedupe"])
    logger.warning(
        "授权到期告警已发送: level=%s days_left=%s", decision["level"], cur.get("days_left")
    )
    return {
        "checked": True,
        "alerted": True,
        "level": decision["level"],
        "days_left": cur.get("days_left"),
    }


def seconds_until_next_daily_check(now: datetime) -> float:
    """距下一个「每日 08:00」还有多少秒（今天 08:00 已过则算到明天）。"""
    target = now.replace(hour=DAILY_CHECK_HOUR, minute=0, second=0, microsecond=0)
    if target <= now:
        target = target + timedelta(days=1)
    return (target - now).total_seconds()


def _watch_loop(stop: threading.Event) -> None:
    """后台循环：先查一次（= web 启动检查），此后每日 08:00 查一次。"""
    while not stop.is_set():
        with contextlib.suppress(Exception):
            check_license_expiry()
        if stop.wait(seconds_until_next_daily_check(datetime.now(CN_TZ))):
            return


def start_license_watch() -> bool:
    """启动后台到期检查线程；已在跑则返回 False。任何失败都不抛（不阻断启动）。"""
    global _stop_event, _watch_thread
    if _watch_thread is not None and _watch_thread.is_alive():
        return False
    try:
        _stop_event = threading.Event()
        _watch_thread = threading.Thread(
            target=_watch_loop, args=(_stop_event,), name="license-expiry-watch", daemon=True
        )
        _watch_thread.start()
        logger.info("授权到期检查已启动（启动时查一次，此后每日 %02d:00 一次）", DAILY_CHECK_HOUR)
        return True
    except Exception:
        logger.exception("授权到期检查线程启动失败（non-fatal）")
        return False


def stop_license_watch() -> None:
    """停止后台线程（lifespan 收尾；不等待长睡线程结束）。"""
    global _stop_event
    if _stop_event is not None:
        _stop_event.set()
    _stop_event = None
