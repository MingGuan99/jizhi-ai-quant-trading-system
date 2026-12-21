"""公司行为「已记录未应用」事件的人工补账工具 (R8-A-1, 2026-09-21).

背景（第八波平台缺口复核 R8-A-1）::

    除权因子施加的 ``quantity_before`` 修前取**柜台当日持仓量**，而 xtdata 除权
    因子语义是「作用于除权日前一交易日收盘持仓」。深市红股除权日同日到账等口径下
    柜台量已是除权后数量 ⇒ ``CorporateActionService`` 的基线守卫
    （``position/corporate_actions.py``）fail-closed 拒绝施加，事件停在
    「已记录但未应用」；而 ``replay()`` 走同一守卫 ⇒ **人工也补不了账，事件永久卡死**，
    EOD 每日把它登记为失败项。

    基线取源已在 ``xttrader_lifecycle._reconcile_corporate_actions`` 修成本地账本
    （新事件不再卡死）；本工具负责**存量卡死事件**的显式补账。

安全约束（缺一不可，否则拒绝执行）:

1. 必须显式给 ``--confirm`` —— 真实资金账本改动不接受误触；
2. 事件必须**当前未应用**（已应用的事件不重放，防二次改账）；
3. ``--override-quantity-before`` 为必需参数，本工具**不做任何猜测** ——
   基线必须由值守核对柜台与本地账本后提供。

用法::

    # 1) 列出缺口事件（含事件声明基线与当前本地账本，供核对）
    python -m my_trader_pkg.tools.replay_corporate_action --list

    # 2) 核对柜台持仓后补账（例：本地真实除权前 1000 股）
    python -m my_trader_pkg.tools.replay_corporate_action \\
        --event-id "ACC:600000.SH:20260921:split:2.0:0.0:0.0" \\
        --override-quantity-before 1000 --confirm

退出码: 0 = 补账成功或仅列表; 1 = 参数/前置校验失败或补账未生效。
"""

from __future__ import annotations

import argparse
import logging
import os
from contextlib import contextmanager
import sys
from collections import deque
from dataclasses import fields
from decimal import Decimal
from pathlib import Path
from typing import Any
from collections.abc import Iterator

_project_root = Path(__file__).resolve().parents[2]
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from my_trader_pkg.position.corporate_actions import (
    CorporateActionEvent,
    CorporateActionService,
)
from my_trader_pkg.position.position_source_of_truth import get_position_store
from my_trader_pkg.position.position_tracker import get_position_cost_ledger
from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

logger = logging.getLogger("replay_corporate_action")

_FIELD_NAMES = {f.name for f in fields(CorporateActionEvent)}


def _load_unapplied(event_date: str | None) -> list[dict[str, Any]]:
    """从 journal（含 SQLite 回读）取「已记录未应用」事件."""
    journal = get_daily_journal()
    try:
        # 24h 审计清偿（2026-09-22）：``--date`` 契约是 YYYYMMDD，而
        # ``reload_from_db`` 只认 ``%Y-%m-%d``（strptime 异常被其内部吞成 0 条），
        # 直传会静默回读 0 条并打误导日志 —— 先归一化两种形态。
        restored = journal.reload_from_db(_to_iso_date(event_date))
        logger.info(
            "journal 回读完成: %s 条（event_date=%s）",
            restored,
            _to_iso_date(event_date) or "全历史",
        )
    # ruff BLE001 不适用：—— 回读失败不阻断内存态查询
    except Exception as e:
        logger.warning("journal 回读失败（仅用内存态）: %s", e)
    return list(journal.get_unapplied_corporate_actions(event_date))


def _to_iso_date(raw: str | None) -> str | None:
    """``YYYYMMDD`` / ``YYYY-MM-DD`` → ``YYYY-MM-DD``；其余原样返回（None 透传）。"""
    if raw is None:
        return None
    s = str(raw).strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s


def _describe(event: dict[str, Any]) -> str:
    inst = str(event.get("instrument_id", ""))
    snap = get_position_store().get(inst)
    lots: deque[tuple[Decimal, int]] = get_position_cost_ledger().long.get(inst) or deque()
    ledger_qty = int(sum(q for _p, q in lots))
    store_qty = float(snap.net_quantity) if snap is not None else 0.0
    return (
        f"  event_id={event.get('event_id')}\n"
        f"    {inst} {event.get('action_type')} @ {event.get('event_date')} "
        f"ratio={event.get('ratio')} new_shares={event.get('new_shares')}\n"
        f"    事件声明基线 quantity_before={event.get('quantity_before')} "
        f"→ after={event.get('quantity_after')}\n"
        f"    当前本地: PositionStore={store_qty} / FIFO 账本={ledger_qty}\n"
    )


def _rebuild(event: dict[str, Any]) -> CorporateActionEvent:
    payload = {k: v for k, v in event.items() if k in _FIELD_NAMES}
    return CorporateActionEvent(**payload)


def _tool_conditional_invalidator(
    instrument_id: str, reason: str, *, created_before_ns: int | None = None
) -> bool:
    """工具侧条件单失效 best-effort 提醒（24h 审计清偿，2026-09-22）。

    引擎装配线（engine_assembly）会把 ``ConditionalOrderManager.invalidate_instrument``
    注入生产 Service；本工具是独立进程、拿不到活 manager（自动撤单需要执行客户端），
    修前因此**静默绕过** R8-A-2 的「除权 → 同标的条件单失效」防线 —— 补账成功后
    活跃条件单继续用除权前触发价。此处按 DB 查活跃单并发 critical 告警，把静默
    绕过变成运维可见（有单/查不可知都告警；确无活跃单只留一行 info）。
    """
    from my_trader_pkg.common.clock import clock
    from my_trader_pkg.conditional.service import ConditionalService

    try:
        return ConditionalService().invalidate_instrument(
            instrument_id,
            reason,
            created_before_ns=created_before_ns
            if created_before_ns is not None
            else clock.wall_ns(),
            offline=True,
        )
    except Exception as exc:
        logger.warning("离线条件单失效未完成: %s", exc)
    active: list[dict[str, Any]] | None
    try:
        from my_trader_pkg.engine.persistence import ConditionalOrderRepo

        active = [
            r
            for r in ConditionalOrderRepo.load_active()
            if r.get("instrument_id") == instrument_id
            and (created_before_ns is None or int(r.get("created_at_ns", 0)) <= created_before_ns)
        ]
    # ruff BLE001 不适用：—— 查询失败 ≠ 无条件单，按不可知告警
    except Exception as e:
        active = None
        logger.warning("补账后条件单核查失败（按不可知处理）: %s", e)
    if active:
        msg = (
            f"公司行为人工补账已施加 {instrument_id}（{reason}）：DB 中仍有 "
            f"{len(active)} 条该标的活跃条件单（{[r.get('id') for r in active]}），"
            f"其触发价基于除权前价格 —— 请人工失效或改价，否则可能误触发/永不触发。"
        )
    elif active is not None:
        logger.info("补账后核查: %s 无活跃条件单，无需失效", instrument_id)
        return True
    else:
        msg = (
            f"公司行为人工补账已施加 {instrument_id}（{reason}），但活跃条件单查询不可用 —— "
            f"请人工核对同标的条件单并按需失效（触发价基于除权前价格）。"
        )
    logger.warning("%s", msg)
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(
            title="补账后需人工失效同标的条件单",
            message=msg,
            level="critical",
            category="corporate_action",
        )
    # ruff BLE001 不适用：—— 告警通道故障不阻断补账主链路
    except Exception as e:
        logger.warning("补账后条件单提醒发送失败（non-fatal）: %s", e)
    # 告警不等于失效，保留持久待办供引擎或人工完成。
    return False


@contextmanager
def _offline_account_costs(account_id: str) -> Iterator[None]:
    """恢复账户日损成本并接入既有原子提交，退出时撤销临时订阅。"""
    from my_trader_pkg.position.position_feed import get_position_feed
    from my_trader_pkg.risk.daily_loss_guard import DailyLossGuard

    guard = DailyLossGuard(account_id=account_id, auto_stop=False)
    feed = get_position_feed()
    feed.subscribe_corporate_action(guard.prepare_corporate_action, account_id=account_id)
    try:
        yield
    finally:
        feed.unsubscribe_corporate_action(guard.prepare_corporate_action, account_id=account_id)


@contextmanager
def _exclusive_offline_engine() -> Iterator[None]:
    """复用引擎 PID 入口拒绝运行中补账；不覆盖不可判定 PID 文件。"""
    from my_trader_pkg.engine import engine_config
    from my_trader_pkg.engine.signal_handler import write_pid_file

    path = engine_config.PID_FILE
    if path.exists():
        content = path.read_text(encoding="utf-8").strip()
        if not content.isdigit() or int(content) <= 0:
            raise RuntimeError("引擎 PID 文件不可判定，拒绝离线补账")
    write_pid_file(path)
    if path.read_text(encoding="utf-8").strip() != str(os.getpid()):
        raise RuntimeError("未获得离线引擎身份，拒绝补账")
    # 保持身份到工具进程退出，由 write_pid_file 的既有 atexit 清理；不能提前
    # 删 PID 后让新引擎启动，再由旧 atexit 误删新引擎身份。
    yield


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="公司行为「已记录未应用」事件人工补账 (R8-A-1)")
    parser.add_argument("--list", action="store_true", help="列出缺口事件后退出")
    parser.add_argument("--event-id", default="", help="待补账事件 id（--list 可查）")
    parser.add_argument(
        "--override-quantity-before",
        type=int,
        default=None,
        help="核对柜台后提供的真实除权前数量（必需；本工具不猜基线）",
    )
    parser.add_argument("--date", default=None, help="限定除权日（YYYYMMDD，缺省=全历史）")
    parser.add_argument("--confirm", action="store_true", help="确认执行真实账本改动（必需）")
    args = parser.parse_args(argv)

    unapplied = _load_unapplied(args.date)
    journal = get_daily_journal()
    targets = [
        *unapplied,
        *(
            e
            for e in journal.get_corporate_actions(args.date)
            if e.get("applied") and e.get("conditional_invalidation_pending")
        ),
    ]
    if args.list or not args.event_id:
        if not targets:
            print(f"无待补账或待失效事件（date={args.date or '全历史'}）")
            return 0
        print(f"待补账或待失效事件 {len(targets)} 条:")
        for saved_event in targets:
            print(_describe(saved_event))
        if not args.event_id:
            print("补账: 加 --event-id <id> --override-quantity-before <真实除权前数量> --confirm")
        return 0

    if args.override_quantity_before is None:
        print(
            "[FAIL] 缺少 --override-quantity-before —— 基线必须由人核对柜台后提供", file=sys.stderr
        )
        return 1
    if not args.confirm:
        print("[FAIL] 缺少 --confirm —— 真实账本改动需显式确认", file=sys.stderr)
        return 1

    target = next((e for e in targets if str(e.get("event_id")) == args.event_id), None)
    if target is None:
        print(f"[FAIL] 事件不存在或已全部完成: {args.event_id}", file=sys.stderr)
        return 1
    try:
        with _exclusive_offline_engine(), _offline_account_costs(str(target["account_id"])):
            from my_trader_pkg.common.clock import clock
            from my_trader_pkg.conditional.service import ConditionalService
            from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

            # 已出腿条件单须在运行中的引擎通过既有撤单入口处理；离线先验证整批。
            ConditionalService().invalidate_instrument(
                str(target["instrument_id"]),
                "除权除息自动失效",
                created_before_ns=int(
                    target.get("conditional_invalidation_cutoff_ns") or clock.wall_ns()
                ),
                offline=True,
            )
            get_net_exposure_guard().enable_self_managed_ledger()
            service = CorporateActionService(
                journal, conditional_invalidator=_tool_conditional_invalidator
            )
            rebuilt_event = _rebuild(target)
            if target.get("applied"):
                service.apply(rebuilt_event)
            else:
                service.replay(
                    rebuilt_event, override_quantity_before=args.override_quantity_before
                )
            final = next(
                e for e in journal.get_corporate_actions() if e["event_id"] == args.event_id
            )
            if not final.get("applied") or final.get("conditional_invalidation_pending"):
                print(f"[FAIL] 补账仍未完成: {args.event_id}", file=sys.stderr)
                return 1
    except Exception as exc:
        print(f"[FAIL] 离线补账拒绝或失败: {exc}", file=sys.stderr)
        return 1
    print(f"[OK] 已补账且条件单失效完成: {args.event_id}")
    return 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    )
    sys.exit(main())
