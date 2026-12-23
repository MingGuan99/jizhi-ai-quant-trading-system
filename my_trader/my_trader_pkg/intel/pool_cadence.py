"""股票池月批交易日历锚定与漏跑补跑 (2026-12-12 用户批准的三池节奏改造 P0)。

问题: ms/mt/lt 的月批原按自然日「每月 1 日」排程 (schtasks ``/sc monthly /d 1``)。
2027 年 1/1、5/1、8/1、10/1 都不是交易日, 当天没有新行情, 而 mt/ms 月批又没有补跑槽,
漏跑就要等下个月。

现行口径:

- **锚定日** = 每月最后一个交易周的周五, 即该自然月最后一个周五 (``last_friday``);
  该周五不是交易日时**顺延**到其后首个交易日 (``month_anchor``)。交易日判定只走仓库唯一
  权威 ``market/trading_session`` (``authority_sources.md`` 交易日判定条), 不自写节假日表。
- **计划任务层**只能按自然日或星期触发, 故这些月批改为**每周五**触发, 批内用
  :func:`slot_decision` 判断「今天是否某月的锚定日」, 不是则空跑留痕 (心跳照写, watchdog 按
  周五批检查)。
- **补跑**: 锚定日顺延到非周五 (例如周一) 时没有计划槽; 锚定周五漏跑或失败时也要补。
  宿主日批 (mt 用 ``mt_catalyst``, lt 用周五 ``lt_scan``, ms/st/bc 各用 ``ms_scan`` /
  ``st_scan`` / ``bc_scan``) 在当日成功后调用
  :func:`run_month_catchup`: 若「最近一个锚定日已到、该月尚无成功记录」就用既有批函数补跑。
  锚定周五当天不补 —— 正点槽在晚间自会运行 (与 ``lt.core_catchup`` 同口径)。
- **台账** 落 ``<intel_data_dir>/cadence/<batch>.json``, 每月一条 ``status``:
  ``ok`` / ``degraded`` 记为该月已执行 (降级批照常写库, 与旧排程「每月跑一次」同口径,
  不再每日重跑; 降级经心跳 ``month_catchup`` 与 watchdog 可见); ``failed`` 记失败次数,
  达 :data:`CATCHUP_MAX_ATTEMPTS` 后停止补跑并由 watchdog 告警。
- **告警**: 宿主心跳透传 ``month_catchup`` (``run_batch``), watchdog 对补跑失败 / 降级 /
  未补跑 (前序失败、台账坏、次数耗尽) 告警; 另判「锚定日已过
  :data:`CATCHUP_OVERDUE_TRADING_DAYS` 个交易日仍无执行记录」(:func:`overdue_state`)。
- **任务开关**: 补跑尊重计划任务清单 ``configs/scheduled_tasks.toml`` 的 ``enabled``
  (:func:`task_enabled`): 该批任务停用时补跑不执行 (留痕 ``disabled``, 不告警, 不阻断后续批);
  清单读不到按未完成留痕告警, 不盲跑。st/ms/bc_monthly_review 现停用, 启用 (J-13 PR-6)
  后自动接上。
- **切换点**: 锚定日早于 :data:`CADENCE_CUTOVER` 的月份视为已由旧排程 (每月 1 日) 覆盖,
  不补跑, 防上线首日把 11 月整月重评重跑一遍。

手工 ``--date`` 运行是操作者的明确意图 (回放/补数), 不经锚定闸, 也不写台账。

P1 (同日用户批准) 把同一套闸推广到多种锚定口径 (:data:`BATCH_KINDS`):
lt 季度批 lt_sector / lt_core 改「三大一小」(5/9/11 月首个完整交易周的周五大复评, 2 月首个
周五小复评); mt 月批叠加财报季复评 (4/30、8/31、10/31 之后首个交易周五)。台账键为周期标签
(``YYYY-MM`` / ``YYYY-LQ05`` / ``YYYY-ME04`` 等)。lt_core 的补跑仍走既有产物判据
``lt.core_catchup`` (锚点改为本口径), lt_sector 随 lt_scan 经本模块补跑。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json

logger = logging.getLogger("intel.pool_cadence")

#: 改造上线点: 锚定日早于此日的月份不补跑 (旧排程 12-01 已跑过 11 月的月批)。
CADENCE_CUTOVER = _dt.date(2026, 12, 1)

#: 改为「每周五触发 + 批内锚定闸」的月批 (ms/mt/lt 三池; 2026-12-20 J-11 起含 st/bc 月评)。
MONTH_ANCHOR_BATCHES = (
    "lt_review",
    "mt_review",
    "mt_core",
    "lt_promote",
    "ms_monthly_review",
    "st_monthly_review",
    "bc_monthly_review",
)

#: P1 (2026-12-12) 起全部经锚定闸的批 (含 lt 季度三大一小与 mt 财报季复评)。
ANCHORED_BATCHES = (*MONTH_ANCHOR_BATCHES, "lt_sector", "lt_core")

#: 跑补跑的宿主日批 (心跳透传 ``month_catchup`` 与 watchdog 告警共用本表)。
CATCHUP_HOST_BATCHES = ("mt_catalyst", "lt_scan", "ms_scan", "st_scan", "bc_scan")

#: 台账保留的月份数 (只用来判本月是否完成, 不做历史档案)。
_LEDGER_KEEP_MONTHS = 48  # 台账键为周期标签 (月/季/财报季), 48 条覆盖约三年
#: 同一周期补跑失败次数上限 (达到后停补, watchdog 告警交人工)。
CATCHUP_MAX_ATTEMPTS = 3
#: 锚定日后超过这么多个交易日仍无执行记录即判超期 (watchdog 告警)。
CATCHUP_OVERDUE_TRADING_DAYS = 3
#: 台账里视为「该周期已执行」的状态。
_DONE_STATUSES = frozenset({"ok", "degraded"})


def last_friday(year: int, month: int) -> _dt.date:
    """该自然月最后一个周五。"""
    nxt = _dt.date(year + 1, 1, 1) if month == 12 else _dt.date(year, month + 1, 1)
    last = nxt - _dt.timedelta(days=1)
    return last - _dt.timedelta(days=(last.weekday() - 4) % 7)


def month_anchor(year: int, month: int) -> _dt.date:
    """该月月批锚定日: 最后一个周五; 非交易日顺延到其后首个交易日。"""
    from my_trader_pkg.market.trading_session import is_trading_day, next_trading_day

    friday = last_friday(year, month)
    return friday if is_trading_day(friday) else next_trading_day(friday)


def _prev_month(year: int, month: int) -> tuple[int, int]:
    return (year - 1, 12) if month == 1 else (year, month - 1)


def _trading(day: _dt.date) -> bool:
    from my_trader_pkg.market.trading_session import is_trading_day

    return bool(is_trading_day(day))


def _roll(day: _dt.date) -> _dt.date:
    """非交易日顺延到其后首个交易日。"""
    from my_trader_pkg.market.trading_session import next_trading_day

    return day if _trading(day) else next_trading_day(day)


def first_friday_anchor(year: int, month: int) -> _dt.date:
    """当月首个周五; 非交易日顺延到下一个交易周五 (lt 2 月小复评)。

    顺延到周五而非次一交易日: lt 复评槽只在周五注册, 落到周一的锚点永远撞不上正点槽
    (2027-02-05 春节休市即此例)。
    """
    first = _dt.date(year, month, 1)
    friday = first + _dt.timedelta(days=(4 - first.weekday()) % 7)
    return friday if _trading(friday) else first_trading_friday_after(friday)


def first_full_week_friday(year: int, month: int) -> _dt.date:
    """当月首个完整交易周 (周一至周五都在当月且都是交易日) 的周五。

    极端情况下整月找不到完整交易周 (理论不可达), 退回当月首个周五顺延, 不抛错。
    """
    first = _dt.date(year, month, 1)
    monday = first + _dt.timedelta(days=(7 - first.weekday()) % 7)
    while monday.month == month:
        week = [monday + _dt.timedelta(days=i) for i in range(5)]
        if week[-1].month == month and all(_trading(d) for d in week):
            return week[-1]
        monday += _dt.timedelta(days=7)
    return first_friday_anchor(year, month)


def first_trading_friday_after(day: _dt.date) -> _dt.date:
    """``day`` 之后 (不含) 首个是交易日的周五 (mt 财报季复评)。"""
    friday = day + _dt.timedelta(days=(4 - day.weekday()) % 7 or 7)
    for _ in range(8):
        if _trading(friday):
            return friday
        friday += _dt.timedelta(days=7)
    return _roll(friday)


#: 锚定口径 → 每年的锚定点 ``(日期, 周期标签, 复评类别)``。
#: - month: 每月最后一个交易周的周五 (P0, 2026-12-12)
#: - lt_quarter: 「三大一小」(P1, 2026-12-12) —— 5/9/11 月首个完整交易周的周五各一次大复评
#:   (对应年报+一季报 4/30、中报 8/31、三季报 10/31 披露截止), 2 月首个周五一次小复评
#:   (对应 1/31 年报业绩预告与快报)
#: - mt_earnings: 4/30、8/31、10/31 之后首个交易周五加跑 mt_review + mt_core (P1)
def _kind_anchors(kind: str, year: int) -> list[tuple[_dt.date, str, str]]:
    if kind == "month":
        return [(month_anchor(year, m), f"{year:04d}-{m:02d}", "monthly") for m in range(1, 13)]
    if kind == "lt_quarter":
        return [
            (first_friday_anchor(year, 2), f"{year:04d}-LQ02", "minor"),
            (first_full_week_friday(year, 5), f"{year:04d}-LQ05", "major"),
            (first_full_week_friday(year, 9), f"{year:04d}-LQ09", "major"),
            (first_full_week_friday(year, 11), f"{year:04d}-LQ11", "major"),
        ]
    if kind == "mt_earnings":
        return [
            (first_trading_friday_after(_dt.date(year, m, d)), f"{year:04d}-ME{m:02d}", "earnings")
            for m, d in ((4, 30), (8, 31), (10, 31))
        ]
    raise ValueError(f"未登记锚定口径: {kind}")


#: 批 → 锚定口径。mt 月批在月锚之外叠加财报季复评。
BATCH_KINDS: dict[str, tuple[str, ...]] = {
    "lt_review": ("month",),
    "lt_promote": ("month",),
    "ms_monthly_review": ("month",),
    "st_monthly_review": ("month",),
    "bc_monthly_review": ("month",),
    "mt_review": ("month", "mt_earnings"),
    "mt_core": ("month", "mt_earnings"),
    "lt_sector": ("lt_quarter",),
    "lt_core": ("lt_quarter",),
}


def latest_kind_anchor(kind: str, day: _dt.date) -> tuple[_dt.date, str, str]:
    """``≤ day`` 的最近一个 ``kind`` 锚定点 ``(日期, 标签, 复评类别)``。"""
    cands = [a for y in (day.year - 1, day.year) for a in _kind_anchors(kind, y) if a[0] <= day]
    if not cands:  # 理论不可达: 上一年的锚定点恒早于 day
        raise ValueError(f"找不到 {day} 之前的 {kind} 锚定日")
    return max(cands)


def next_kind_anchor(kind: str, day: _dt.date) -> _dt.date | None:
    """``> day`` 的下一个 ``kind`` 锚定日; 只是展示用的预告, 算不出返回 ``None``。

    先在当年找, 当年已无才算次年 (#11960 F7: 原实现每次都算次年全年锚点, 日历库只覆盖到
    当年末时每个非锚定周五都会打一条日历越界 ERROR)。次年越出日历覆盖期时只记提示、
    返回 ``None`` —— 越界本身由日历权威与 2027 年内升级日历库的后续事项负责。
    """
    from my_trader_pkg.market.trading_session import calendar_degraded_for

    this_year = [a[0] for a in _kind_anchors(kind, day.year) if a[0] > day]
    if this_year:
        return min(this_year)
    if calendar_degraded_for(_dt.date(day.year + 1, 1, 1)):
        logger.info("%s 下次锚定日超出交易日历覆盖期 (%s 年), 不预告", kind, day.year + 1)
        return None
    return min(a[0] for a in _kind_anchors(kind, day.year + 1))


def latest_anchor(day: _dt.date) -> tuple[_dt.date, str]:
    """``≤ day`` 的最近一个月批锚定日及其所属月份 ``YYYY-MM``。

    顺延可能把上月锚定日推到本月初; 跨年时同样取不晚于 ``day`` 的较晚者。
    """
    anchor, label, _ = latest_kind_anchor("month", day)
    return anchor, label


def _kinds_of(batch: str | None) -> tuple[str, ...]:
    return BATCH_KINDS.get(batch or "", ("month",))


def slot_decision(day: _dt.date, batch: str | None = None) -> dict[str, Any]:
    """周五计划槽的锚定闸: ``{"run", "anchor", "month", "periods", "reason", ...}``。

    ``periods`` 列出今天命中的全部锚定点 (mt 月锚与财报季锚可能同日)。``anchor`` /
    ``month`` 取首个命中点 (未命中取首个口径的最近锚定点), 保持月批既有字段形状。
    """
    periods: list[dict[str, str]] = []
    first: tuple[_dt.date, str, str] | None = None
    for kind in _kinds_of(batch):
        anchor, label, review = latest_kind_anchor(kind, day)
        first = first or (anchor, label, review)
        if anchor == day:
            periods.append(
                {"kind": kind, "label": label, "anchor": anchor.isoformat(), "review": review}
            )
    if first is None:  # BATCH_KINDS 每项至少一个口径, 理论不可达
        raise ValueError(f"{batch} 未登记锚定口径")
    if periods:
        return {
            "run": True,
            "anchor": periods[0]["anchor"],
            "month": periods[0]["label"],
            "periods": periods,
            "reason": "锚定日 (" + ", ".join(f"{p['label']} {p['review']}" for p in periods) + ")",
        }
    nexts = [a for a in (next_kind_anchor(kind, day) for kind in _kinds_of(batch)) if a]
    upcoming = min(nexts).isoformat() if nexts else "超出日历覆盖期"
    return {
        "run": False,
        "anchor": first[0].isoformat(),
        "month": first[1],
        "periods": [],
        "next_anchor": upcoming,
        "reason": f"非锚定日 (本期锚定 {first[0].isoformat()}, 下次 {upcoming})",
    }


def ledger_path(cfg: Any, batch: str) -> Path:
    return Path(cfg.data_dir) / "cadence" / f"{batch}.json"


def _read_ledger(cfg: Any, batch: str) -> dict[str, Any]:
    """台账不存在 = 从未记录 (空); 存在但坏掉原样抛 ``OSError/ValueError`` 由调用方判失败。"""
    path = ledger_path(cfg, batch)
    if not path.exists():
        return {"batch": batch, "months": {}}
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("months"), dict):
        raise ValueError(f"月批台账结构非法: {path}")
    return payload


def _month_entry(cfg: Any, batch: str, month: str) -> dict[str, Any]:
    entry = _read_ledger(cfg, batch)["months"].get(month)
    return entry if isinstance(entry, dict) else {}


def month_done(cfg: Any, batch: str, month: str) -> bool:
    """该月已执行 (``ok`` 或 ``degraded``)。"""
    return _month_entry(cfg, batch, month).get("status") in _DONE_STATUSES


def result_status(result: Any) -> str:
    """批结果 → 台账状态: ``ok`` / ``degraded`` / ``failed`` (dict 与 BatchResult 通用)。

    降级但**零写库** (``stats.db_written is False``, 如 mt_core 行情覆盖 <50% 整批不改库、
    结论无效) 记 ``failed`` 计次并继续补跑 (独审 N1): 否则日扫描留下的退出待执行标记要拖到
    下一个锚定日。降级仍写库 (如 lt_promote) 照旧记 ``degraded`` = 已执行。
    """
    get = result.get if isinstance(result, dict) else lambda k: getattr(result, k, None)
    if not get("ok"):
        return "failed"
    if not get("degraded"):
        return "ok"
    stats = get("stats")
    return "failed" if isinstance(stats, dict) and stats.get("db_written") is False else "degraded"


def record_month_result(
    cfg: Any,
    batch: str,
    *,
    month: str,
    anchor: str,
    ran_on: _dt.date,
    mode: str,
    status: str,
) -> None:
    """记一次月批执行结果; ``mode`` = ``slot`` / ``catchup``, ``status`` 见 :func:`result_status`。

    ``failed`` 累计 ``attempts``; 已执行 (ok/degraded) 后不再被后来的失败覆盖。
    """
    if status not in ("ok", "degraded", "failed"):
        raise ValueError(f"未知月批台账状态: {status}")
    ledger = _read_ledger(cfg, batch)
    months: dict[str, Any] = dict(ledger["months"])
    raw_prev = months.get(month)
    prev: dict[str, Any] = raw_prev if isinstance(raw_prev, dict) else {}
    if status == "failed" and prev.get("status") in _DONE_STATUSES:
        return
    attempts = int(prev.get("attempts") or 0) + (1 if status == "failed" else 0)
    months[month] = {
        "status": status,
        "anchor": anchor,
        "ran_on": ran_on.isoformat(),
        "mode": mode,
        "attempts": attempts,
    }
    kept = dict(sorted(months.items())[-_LEDGER_KEEP_MONTHS:])
    path = ledger_path(cfg, batch)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, {"batch": batch, "months": kept})


def catchup_due(cfg: Any, batch: str, day: _dt.date) -> dict[str, Any]:
    """``day`` 是否需要补跑 ``batch``: ``{"due", "anchor", "month", "periods", "reason"}``。

    逐个锚定口径判: 锚定日早于切换点不补; 台账已记完成不补。``periods`` = 到期待补的
    全部周期, 成功后逐一记账。今天是该批任一口径的锚定周五时整批不补: 晚间正点槽会把
    待补周期并进同一次运行一起记账 (:func:`pending_periods`), 同日只跑一次 (独审
    #11960 RV-3: 4/30 月锚失败后 5/7 财报季周五补跑与正点槽各跑一次)。
    """
    if day.weekday() == 4 and any(
        latest_kind_anchor(kind, day)[0] == day for kind in _kinds_of(batch)
    ):
        anchor, label = latest_batch_anchor(batch, day)
        return {
            "batch": batch,
            "anchor": anchor.isoformat(),
            "month": label,
            "periods": [],
            "due": False,
            "attempts": 0,
            "reason": "今日为锚定周五, 待补周期并入晚间正点槽同次运行",
        }
    due: list[dict[str, str]] = []
    reasons: list[str] = []
    exhausted: list[str] = []
    attempts = 0
    first: tuple[_dt.date, str] | None = None
    for kind in _kinds_of(batch):
        anchor, label, review = latest_kind_anchor(kind, day)
        first = first or (anchor, label)
        if anchor < CADENCE_CUTOVER:
            reasons.append(f"{label} 锚定日早于节奏切换点, 由旧排程覆盖")
            continue
        entry = _month_entry(cfg, batch, label)
        if entry.get("status") in _DONE_STATUSES:
            reasons.append(f"{label} 已执行 ({entry['status']})")
            continue
        tried = int(entry.get("attempts") or 0)
        if tried >= CATCHUP_MAX_ATTEMPTS:
            exhausted.append(label)
            reasons.append(f"{label} 补跑已失败 {tried} 次, 停补待人工")
            continue
        attempts = max(attempts, tried)
        due.append({"kind": kind, "label": label, "anchor": anchor.isoformat(), "review": review})
    if first is None:  # 同上
        raise ValueError(f"{batch} 未登记锚定口径")
    head = due[0] if due else {"anchor": first[0].isoformat(), "label": first[1]}
    state: dict[str, Any] = {
        "batch": batch,
        "anchor": head["anchor"],
        "month": head["label"],
        "periods": due,
        "due": bool(due),
        "attempts": attempts,
        "reason": "锚定日已过且本期无执行记录" if due else "; ".join(reasons),
    }
    if exhausted and not due:
        state["exhausted"] = True
    return state


def pending_periods(cfg: Any, batch: str, day: _dt.date) -> list[dict[str, str]]:
    """``day`` 之前已过锚定、切换点后且台账未完成的周期 (正点槽并入同次运行记账)。

    含补跑次数已耗尽的周期: 正点槽本就要跑, 成功即视为该周期已执行。
    """
    out: list[dict[str, str]] = []
    for kind in _kinds_of(batch):
        anchor, label, review = latest_kind_anchor(kind, day)
        if anchor < CADENCE_CUTOVER or anchor >= day:
            continue
        if _month_entry(cfg, batch, label).get("status") in _DONE_STATUSES:
            continue
        out.append({"kind": kind, "label": label, "anchor": anchor.isoformat(), "review": review})
    return out


def latest_batch_anchor(batch: str, day: _dt.date) -> tuple[_dt.date, str]:
    """``batch`` 全部锚定口径里 ``≤ day`` 的最近锚定点 ``(日期, 周期标签)``。"""
    best = max(latest_kind_anchor(kind, day) for kind in _kinds_of(batch))
    return best[0], best[1]


#: 补跑宿主是周五周批 (lt_scan) 的锚定批: 锚定日顺延到非周五时, 补跑要到其后首个周五。
_WEEKLY_HOST_BATCHES = frozenset({"lt_review", "lt_promote", "lt_sector"})


def overdue_deadline(batch: str, anchor: _dt.date) -> _dt.date:
    """超期判定的最后宽限日 (含): 锚定日后 N 个交易日; 周批宿主的批不早于锚定日后首个周五。

    独审 R2-2: lt 宿主 lt_scan 只在周五跑, 锚定顺延到周一时按 N 个交易日会在补跑前一天
    误报超期。
    """
    from my_trader_pkg.market.trading_session import add_trading_days

    deadline = add_trading_days(anchor, CATCHUP_OVERDUE_TRADING_DAYS)
    if batch in _WEEKLY_HOST_BATCHES:
        deadline = max(deadline, anchor + _dt.timedelta(days=(4 - anchor.weekday()) % 7))
    return deadline


def overdue_state(cfg: Any, batch: str, day: _dt.date) -> dict[str, Any] | None:
    """锚定日后过了 :func:`overdue_deadline` 仍无执行记录 → 超期详情。

    逐个锚定口径判, 返回首个超期周期; 切换点前的锚定不判; 台账坏按超期报 (读不到即
    不能证明已执行)。
    """
    for kind in _kinds_of(batch):
        anchor, label, _review = latest_kind_anchor(kind, day)
        if anchor < CADENCE_CUTOVER or overdue_deadline(batch, anchor) >= day:
            continue
        base = {"batch": batch, "month": label, "anchor": anchor.isoformat()}
        try:
            entry = _month_entry(cfg, batch, label)
        except (OSError, ValueError) as exc:
            return {**base, "error": str(exc)}
        if entry.get("status") not in _DONE_STATUSES:
            return {**base, "attempts": int(entry.get("attempts") or 0)}
    return None


def _record_periods(
    cfg: Any,
    batch: str,
    periods: list[dict[str, str]],
    *,
    ran_on: _dt.date,
    mode: str,
    status: str,
) -> None:
    for p in periods:
        record_month_result(
            cfg,
            batch,
            month=p["label"],
            anchor=p["anchor"],
            ran_on=ran_on,
            mode=mode,
            status=status,
        )


_TASK_MANIFEST = Path(__file__).resolve().parents[2] / "configs" / "scheduled_tasks.toml"


def task_enabled(batch: str) -> bool:
    """计划任务清单里 ``mynautilustrader_intel_<batch>`` 是否启用。

    清单缺该任务视为启用 (补跑口径不比正点槽更严); 只认 ``enabled`` 字段, 与注册器同源。
    清单不可读原样抛 ``OSError/KeyError/TypeError/ValueError``, 由调用方按未完成留痕。
    """
    import tomllib

    with _TASK_MANIFEST.open("rb") as handle:
        tasks = tomllib.load(handle)["tasks"]
    spec = tasks.get(f"mynautilustrader_intel_{batch}")
    return bool(spec.get("enabled", True)) if isinstance(spec, dict) else True


def run_month_catchup(
    cfg: Any,
    day: _dt.date,
    runners: list[tuple[str, Callable[[], dict[str, Any]]]],
) -> list[dict[str, Any]]:
    """宿主日批成功后按顺序补跑到期月批; 每批 ``runner()`` 返回既有批的 dict 结果。

    前一批补跑**失败** (异常 / ok=False / 台账坏 / 次数耗尽) 时后续批不跑 (例如 mt_review
    失败, mt_core 不用旧复核硬跑); 前一批**降级**不阻断 —— 与正点槽两批互不依赖同口径。
    前一批**补跑失败或次数耗尽**只阻断与其共享锚定口径的后续批 (mt_review → mt_core 同为月锚照旧
    阻断): lt_sector (三大一小) 失败或耗尽不得把 lt_review / lt_promote (月锚) 的补跑连堵数个
    周五 (独审 #11960 RV-5 / R2-4)。任务开关或台账不可读仍阻断全部后续批 (判不出, 保守)。
    补跑结果只进返回值, 不改宿主批终态; 可见性由心跳 ``month_catchup`` + watchdog 承担。
    """
    out: list[dict[str, Any]] = []
    blocked_by: str | None = None
    exhausted_kinds: dict[str, set[str]] = {}  # 失败 / 耗尽批 → 其锚定口径 (同口径后序不跑)
    for batch, runner in runners:
        try:
            enabled = task_enabled(batch)
        except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
            logger.warning("%s 计划任务清单不可读, 本次不补跑: %s", batch, exc)
            message = f"任务开关不可读: {str(exc)[:120]}"
            out.append({"batch": batch, "due": None, "ran": False, "ok": False, "message": message})
            blocked_by = blocked_by or batch
            continue
        if not enabled:  # 任务停用: 补跑同样不执行, 不读台账、不告警、不阻断后续批
            out.append({"batch": batch, "ran": False, "disabled": True, "reason": "计划任务已停用"})
            continue
        try:
            state = catchup_due(cfg, batch, day)
        except (OSError, ValueError) as exc:
            logger.warning("%s 月批台账不可读, 本次不判补跑: %s", batch, exc)
            out.append(
                {"batch": batch, "due": None, "ran": False, "ok": False, "message": str(exc)}
            )
            blocked_by = blocked_by or batch
            continue
        if not state["due"]:
            if state.get("exhausted"):
                out.append({**state, "ran": False, "ok": False, "message": state["reason"]})
                exhausted_kinds[batch] = set(_kinds_of(batch))
            else:
                out.append({**state, "ran": False})
            continue
        stale_dep = next(
            (b for b, kinds in exhausted_kinds.items() if kinds & set(_kinds_of(batch))), None
        )
        if blocked_by is not None or stale_dep is not None:
            dep = blocked_by or stale_dep
            out.append({**state, "ran": False, "ok": False, "message": f"前序 {dep} 未完成"})
            continue
        logger.info("%s 本月 (锚定 %s) 无成功记录, 随宿主日批补跑", batch, state["anchor"])
        try:
            result: dict[str, Any] = runner()
            message = str(result.get("message") or "")[:300]
        except Exception as exc:  # 补跑失败不得改写宿主批终态; 显式留痕
            logger.warning("%s 月批补跑异常: %s", batch, exc)
            result, message = {"ok": False}, f"补跑异常: {exc}"
        status = result_status(result)
        try:
            _record_periods(cfg, batch, state["periods"], ran_on=day, mode="catchup", status=status)
        except (OSError, ValueError) as exc:
            logger.warning("%s 月批台账写入失败: %s", batch, exc)
            message = f"{message}; 台账写入失败: {exc}"[:300]
        if status == "failed":
            exhausted_kinds[batch] = set(_kinds_of(batch))
        out.append(
            {
                **state,
                "ran": True,
                "ok": status == "ok",
                "status": status,
                "message": message,
            }
        )
    return out


def anchored_handler(batch: str, handler: Callable[[Any], Any]) -> Callable[[Any], Any]:
    """把月批 handler 包上锚定闸: 计划槽 (无 ``--date``) 非锚定日空跑留痕, 锚定日成功记台账。

    空跑返回 ``ok=True`` 的批结果, 心跳照写 (watchdog 按周五批检查)。锚定日执行结果
    (ok / degraded / failed) 记台账; 台账写失败不改批终态, 只进 ``stats.cadence.ledger_error``
    —— 下一个交易日的补跑判据会再看到「本月未执行」。
    """
    import functools

    @functools.wraps(handler)
    def wrapped(ctx: Any) -> Any:
        if getattr(ctx.args, "date", None):
            return handler(ctx)
        from my_trader_pkg.intel.batch_registry import BatchResult
        from my_trader_pkg.intel.source_registry import business_day

        day = business_day(None)
        decision = slot_decision(day, batch)
        if not decision["run"]:
            return BatchResult(
                batch,
                ok=True,
                message=f"{batch} 空跑: {decision['reason']}",
                stats={"cadence": decision},
            )
        try:
            carried = pending_periods(ctx.cfg, batch, day)
        except (OSError, ValueError) as exc:  # 台账坏: 只记本次锚定周期, 补跑判据另行告警
            logger.warning("%s 月批台账不可读, 不并入待补周期: %s", batch, exc)
            carried = []
        if carried:
            decision = {**decision, "periods": [*decision["periods"], *carried]}
            decision["carried"] = [p["label"] for p in carried]
        result = handler(ctx)
        status = result_status(result)
        decision = {**decision, "status": status}
        try:
            _record_periods(
                ctx.cfg, batch, decision["periods"], ran_on=day, mode="slot", status=status
            )
        except (OSError, ValueError) as exc:
            logger.warning("%s 月批台账写入失败: %s", batch, exc)
            decision = {**decision, "ledger_error": str(exc)}
        result.stats["cadence"] = decision
        return result

    return wrapped


def _lane_runners(cfg: Any, lane: str) -> list[tuple[str, Callable[[], dict[str, Any]]]]:
    """宿主日批补跑的批序列 (依赖序: 快审在前, 重评/晋级在后)。"""
    if lane == "mt":
        from my_trader_pkg.intel.mt.portfolio import run_mt_core
        from my_trader_pkg.intel.mt.review import run_mt_review

        return [
            ("mt_review", lambda: run_mt_review(cfg, today=None)),
            ("mt_core", lambda: run_mt_core(cfg, today=None)),
        ]
    if lane == "lt":
        from my_trader_pkg.intel.lt.promotion import (
            MONTHLY_LOOKBACK_DAYS,
            promote_primary_candidates,
        )
        from my_trader_pkg.intel.lt.review import run_lt_review
        from my_trader_pkg.intel.lt.sectors import run_lt_sector

        return [
            # lt_core 有自己的产物判据补跑 (lt.core_catchup), 不在此列; 赛道评级排在其前
            ("lt_sector", lambda: run_lt_sector(cfg, today=None)),
            ("lt_review", lambda: run_lt_review(cfg, today=None)),
            (
                "lt_promote",
                lambda: promote_primary_candidates(
                    cfg, today=None, lookback_days=MONTHLY_LOOKBACK_DAYS
                ),
            ),
        ]
    if lane in ("ms", "st", "bc"):  # 三泳道月评共用一个实现 (monthly_review.py)
        from my_trader_pkg.intel.monthly_review import run_monthly_review

        batch = f"{lane}_monthly_review"
        return [(batch, lambda: run_monthly_review(cfg, batch))]
    raise ValueError(f"未登记补跑宿主泳道: {lane}")


def attach_month_catchup(cfg: Any, result: dict[str, Any], lane: str) -> dict[str, Any]:
    """宿主日批 (生产当日、已成功) 尾部调用: 补跑到期月批并把结果并入宿主 stats/message。"""
    from my_trader_pkg.intel.source_registry import business_day

    try:
        catchups = run_month_catchup(cfg, business_day(None), _lane_runners(cfg, lane))
    except Exception as exc:  # 补跑装配失败不得改写宿主批终态; 显式留痕
        logger.warning("%s 泳道月批补跑装配失败: %s", lane, exc)
        catchups = [{"batch": lane, "due": None, "ran": False, "ok": False, "message": str(exc)}]
    result.setdefault("stats", {})["month_catchup"] = catchups
    summary = catchup_summary(catchups)
    if summary:
        result["message"] = f"{result.get('message') or ''}; 月批补跑: {summary}"
    return result


def host_catchup(ctx: Any, result: dict[str, Any], lane: str) -> dict[str, Any]:
    """宿主 handler 尾调用: 只在生产计划槽 (无 ``--date``) 且宿主成功时补跑, 否则原样返回。"""
    if getattr(ctx.args, "date", None) or not result.get("ok"):
        return result
    return attach_month_catchup(ctx.cfg, result, lane)


def catchup_summary(results: list[dict[str, Any]]) -> str:
    """补跑结果的一句话摘要 (只列真正跑过或被阻断的批); 无则空串。"""
    parts = []
    for item in results:
        if item.get("ran"):
            parts.append(f"{item['batch']} 补跑{'成功' if item.get('ok') else '未完成'}")
        elif item.get("ok") is False:
            parts.append(f"{item['batch']} 未补跑 ({item.get('message') or ''})")
    return "; ".join(parts)


__all__ = [
    "ANCHORED_BATCHES",
    "BATCH_KINDS",
    "CADENCE_CUTOVER",
    "CATCHUP_HOST_BATCHES",
    "CATCHUP_MAX_ATTEMPTS",
    "CATCHUP_OVERDUE_TRADING_DAYS",
    "first_friday_anchor",
    "first_full_week_friday",
    "first_trading_friday_after",
    "latest_batch_anchor",
    "latest_kind_anchor",
    "MONTH_ANCHOR_BATCHES",
    "overdue_deadline",
    "pending_periods",
    "anchored_handler",
    "attach_month_catchup",
    "host_catchup",
    "catchup_due",
    "catchup_summary",
    "last_friday",
    "latest_anchor",
    "ledger_path",
    "month_anchor",
    "month_done",
    "overdue_state",
    "record_month_result",
    "result_status",
    "run_month_catchup",
    "task_enabled",
    "slot_decision",
]
